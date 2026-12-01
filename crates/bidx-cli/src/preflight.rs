//! Startup safety and environment pre-flight checks for `bidx`.
//!
//! Catches misconfigured hosts, insufficient storage, missing OS limits, stale
//! locks, unpruned/unsynced Bitcoin Core expectations, and missing ZMQ
//! publishers *before* multi-hour indexing or live tip-tracking runs begin:
//!
//! 1. **1.3x Blockchain Disk Space Check**: every destination filesystem (`--utxo`
//!    and `--out`) must have `(free_bytes + existing_bidx_bytes_on_volume) >=
//!    1.3 * blocks_dir_chain_bytes` so UTXO RocksDB + SST compactions + Parquet /
//!    ClickHouse outputs have at least 30% headroom over the raw blockchain size.
//!    Mount-aware via `st_dev` so separate volumes are checked independently
//!    without double-counting shared volumes.
//! 2. **Open File Descriptor (`RLIMIT_NOFILE`) Check & Auto-Raise**: raises soft
//!    `RLIMIT_NOFILE` toward `65,536` (up to `rlim_max`) and refuses to start if
//!    the resulting limit is below `1,024` (warns below `4,096`).
//! 3. **System Memory Check**: refuses to start bulk ingest below `1 GiB`
//!    `MemAvailable` (warns below `4 GiB`) and warns if explicit
//!    `--block-cache-mb` + `--utxo-cache-mb` exceed `80%` of `MemAvailable`.
//! 4. **Destination Writability & Active RocksDB Lock Check**: verifies output
//!    directories can be created and written to, and probes `<utxo>/LOCK` with
//!    non-blocking `flock(LOCK_EX | LOCK_NB)` so a concurrent `bidx` process is
//!    reported cleanly before any ClickHouse views are dropped.
//! 5. **`bidx live` Bitcoin Core & ZMQ Verification**:
//!    - Verifies a running `bitcoind` process exists in `/proc` when `--rpc-url`
//!      targets loopback (`127.0.0.1` / `localhost` / `[::1]`).
//!    - Queries `getblockchaininfo` to verify RPC liveness, network agreement,
//!      pruning safety against the stored UTXO tip, and IBD status.
//!    - Queries `getzmqnotifications` to verify Bitcoin Core publishes every ZMQ
//!      topic `bidx` subscribes to (`pubhashblock` mandatory, plus `pubrawblock`
//!      / `pubrawtx` / `pubsequence` for the zero-RPC fast paths), auto-adopts
//!      the node's published endpoint when `--zmq` was omitted, verifies port
//!      agreement when `--zmq` was passed explicitly, and probes TCP
//!      reachability on `tcp://` endpoints.

use anyhow::{Context, Result};
use bidx_core::{
    blocks_dir_chain_bytes, dir_size_bytes, ensure_nofile_limit, find_pids_in_proc, fs_stat,
    is_loopback_rpc_url, mem::mem_available_kb, FsStat, Network, NofileLimits,
    MIN_RECOMMENDED_NOFILE, TARGET_NOFILE_SOFT,
};
use bidx_live::{BlockchainInfo, NodeClient, ZmqNotification};
use std::fs;
use std::net::{SocketAddr, TcpStream, ToSocketAddrs};
use std::path::Path;
use std::time::Duration;
use tracing::{info, warn};

/// Hard floor on `RLIMIT_NOFILE` below which RocksDB + Rayon cannot safely run.
pub const HARD_MIN_NOFILE: u64 = 1_024;

/// Hard floor on `MemAvailable` (1 GiB in KiB) for bulk indexing.
pub const HARD_MIN_AVAILABLE_RAM_KB: u64 = 1024 * 1024;

/// Recommended minimum `MemAvailable` (4 GiB in KiB) for mainnet bulk indexing.
pub const WARN_AVAILABLE_RAM_KB: u64 = 4 * 1024 * 1024;

/// Numerator/denominator of the required multiplier of raw `blk*.dat` chain
/// bytes that destination volumes must accommodate (`1.3x` the current
/// blockchain size in `blocks_dir`). Expressed as `13 / 10` so the comparison
/// stays in integer arithmetic (no float rounding at the boundary).
pub const CHAIN_DISK_MULTIPLIER_NUM: u64 = 13;
pub const CHAIN_DISK_MULTIPLIER_DEN: u64 = 10;

/// Human-readable form of the multiplier for logs and error messages.
pub const CHAIN_DISK_MULTIPLIER_LABEL: &str = "1.3x";

/// Pure volume measurement used by [`evaluate_chain_disk_space`].
#[derive(Debug, Clone)]
pub struct VolumeTarget {
    /// Human-readable label for error messages (e.g. `"/data/utxo (--utxo)"`).
    pub label: String,
    pub stat: FsStat,
    /// Bytes already occupied on this volume by `bidx`'s own target directories
    /// (counted toward the 1.3x budget so resuming an existing run is idempotent).
    pub existing_bidx_bytes: u64,
}

/// Pure evaluation of the 1.3x-blockchain-size disk space requirement across one
/// or more destination paths. Groups targets by `dev_id` so two directories on
/// the same filesystem are checked once against their combined existing usage,
/// while separate mounts each verify `free + existing >= 1.3 * chain_bytes`.
pub fn evaluate_chain_disk_space(chain_bytes: u64, targets: &[VolumeTarget]) -> Result<()> {
    if chain_bytes == 0 || targets.is_empty() {
        return Ok(());
    }
    // `chain_bytes * 13 / 10`, guarding against overflow on the multiply.
    let required_bytes = chain_bytes
        .saturating_mul(CHAIN_DISK_MULTIPLIER_NUM)
        .saturating_div(CHAIN_DISK_MULTIPLIER_DEN);

    // Group targets sharing the same underlying filesystem (`dev_id`).
    let mut groups: Vec<(u64, u64, u64, Vec<&str>)> = Vec::new();
    for t in targets {
        if let Some(g) = groups.iter_mut().find(|g| g.0 == t.stat.dev_id) {
            g.2 = g.2.saturating_add(t.existing_bidx_bytes);
            g.3.push(t.label.as_str());
        } else {
            groups.push((
                t.stat.dev_id,
                t.stat.free_bytes,
                t.existing_bidx_bytes,
                vec![t.label.as_str()],
            ));
        }
    }

    let gib = |b: u64| b as f64 / (1u64 << 30) as f64;
    for (_dev, free_bytes, existing_bytes, labels) in groups {
        let effective_capacity = free_bytes.saturating_add(existing_bytes);
        let joined = labels.join(", ");
        if effective_capacity < required_bytes {
            let deficit = required_bytes.saturating_sub(effective_capacity);
            anyhow::bail!(
                "insufficient disk space on destination volume ({joined}): \
                 ingesting {:.2} GiB of blockchain data requires at least {} chain size \
                 ({:.2} GiB), but only {:.2} GiB is available ({:.2} GiB free + {:.2} GiB \
                 existing index; short by {:.2} GiB). Free disk space or pass \
                 `--skip-disk-check` to override.",
                gib(chain_bytes),
                CHAIN_DISK_MULTIPLIER_LABEL,
                gib(required_bytes),
                gib(effective_capacity),
                gib(free_bytes),
                gib(existing_bytes),
                gib(deficit),
            );
        }
        info!(
            targets = %joined,
            chain_gib = format_args!("{:.2}", gib(chain_bytes)),
            required_gib = format_args!("{:.2}", gib(required_bytes)),
            free_gib = format_args!("{:.2}", gib(free_bytes)),
            "{} blockchain disk-space check OK",
            CHAIN_DISK_MULTIPLIER_LABEL,
        );
    }
    Ok(())
}

/// Check that destination directories have at least `1.3x` the size of `blk*.dat`
/// in `blocks_dir`.
pub fn check_chain_disk_space(blocks_dir: &Path, target_dirs: &[(&str, &Path)]) -> Result<()> {
    let chain_bytes = blocks_dir_chain_bytes(blocks_dir);
    let mut targets = Vec::with_capacity(target_dirs.len());
    for &(role, path) in target_dirs {
        if path.as_os_str().is_empty() {
            continue;
        }
        let Some(stat) = fs_stat(path) else {
            // coverage-exempt — `verify_dir_writable` runs before `check_chain_disk_space` so `path` (or an ancestor up to `/`) always exists and `statfs` succeeds.
            anyhow::bail!("could not stat filesystem for {role} ({})", path.display());
        };
        targets.push(VolumeTarget {
            label: format!("{} ({role})", path.display()),
            stat,
            existing_bidx_bytes: dir_size_bytes(path),
        });
    }
    evaluate_chain_disk_space(chain_bytes, &targets)
}

/// Pure evaluation of `RLIMIT_NOFILE` limits after attempting auto-raise.
pub fn evaluate_nofile_limits(limits: NofileLimits) -> Result<()> {
    if limits.soft < HARD_MIN_NOFILE {
        anyhow::bail!(
            "open file descriptor limit (ulimit -n) is too low: soft={}, hard={} \
             (minimum required is {}, recommended >= {}). Run `ulimit -n 65536` or \
             raise `LimitNOFILE=65536` in your systemd unit.",
            limits.soft,
            limits.hard,
            HARD_MIN_NOFILE,
            MIN_RECOMMENDED_NOFILE,
        );
    }
    if limits.soft < MIN_RECOMMENDED_NOFILE {
        warn!(
            soft = limits.soft,
            hard = limits.hard,
            recommended = MIN_RECOMMENDED_NOFILE,
            "open file descriptor limit (ulimit -n) is below recommended threshold; \
             heavy RocksDB compaction may hit EMFILE ('Too many open files')"
        );
    } else {
        info!(
            soft = limits.soft,
            hard = limits.hard,
            "file descriptor limit OK"
        );
    }
    Ok(())
}

/// Raise `RLIMIT_NOFILE` toward `65,536` and verify it meets safety floors.
pub fn check_and_raise_nofile() -> Result<()> {
    if let Some(limits) = ensure_nofile_limit(TARGET_NOFILE_SOFT) {
        evaluate_nofile_limits(limits)?;
    }
    Ok(())
}

/// Fail-fast ClickHouse reachability probe for `bidx run`, so a dead/absent
/// server is reported with the resolved endpoint and a fix hint *before* any
/// schema initialization or bulk ingest begins. `loader` is guaranteed to be
/// able to answer a trivial `SELECT 1` once this returns `Ok`.
pub fn check_clickhouse_connectivity(loader: &bidx_loader::ChLoader) -> Result<()> {
    loader
        .check_connectivity()
        .context("ClickHouse connectivity pre-flight failed")?;
    info!(
        host = %loader.cfg.host,
        port = loader.cfg.port,
        http_port = loader.cfg.http_port,
        database = %loader.cfg.database,
        "ClickHouse connectivity pre-flight OK"
    );
    Ok(())
}

/// Pure evaluation of available host RAM and user-pinned cache overrides.
pub fn evaluate_memory_budget(
    available_kb: u64,
    block_cache_mb: Option<usize>,
    utxo_cache_mb: Option<usize>,
) -> Result<()> {
    if available_kb < HARD_MIN_AVAILABLE_RAM_KB {
        anyhow::bail!(
            "insufficient available system RAM: {:.2} GiB available, require at least \
             {:.2} GiB to run bulk indexing safely without OOM.",
            available_kb as f64 / (1024.0 * 1024.0),
            HARD_MIN_AVAILABLE_RAM_KB as f64 / (1024.0 * 1024.0),
        );
    }
    if available_kb < WARN_AVAILABLE_RAM_KB {
        warn!(
            available_gib = format_args!("{:.2}", available_kb as f64 / (1024.0 * 1024.0)),
            recommended_gib =
                format_args!("{:.1}", WARN_AVAILABLE_RAM_KB as f64 / (1024.0 * 1024.0)),
            "available host RAM is below 4 GiB; bulk-index caches will be heavily constrained"
        );
    }
    let pinned_kb = (block_cache_mb.unwrap_or(0) as u64 + utxo_cache_mb.unwrap_or(0) as u64) * 1024;
    if pinned_kb > available_kb * 80 / 100 {
        warn!(
            pinned_mb = pinned_kb / 1024,
            available_mb = available_kb / 1024,
            "explicit --block-cache-mb + --utxo-cache-mb exceeds 80% of MemAvailable; \
             the memory watchdog may shed caches or abort under compaction spikes"
        );
    }
    Ok(())
}

/// Verify `dir` can be created as a directory and written to (catches read-only
/// mounts, EACCES permission errors, and file-occupying-directory-path mistakes
/// before long header scans or ClickHouse view drops).
pub fn verify_dir_writable(role: &str, dir: &Path) -> Result<()> {
    if dir.as_os_str().is_empty() {
        return Ok(());
    }
    fs::create_dir_all(dir)
        .with_context(|| format!("cannot create {role} directory {}", dir.display()))?;
    let probe = dir.join(format!(".bidx-write-probe-{}", std::process::id()));
    let mut f = fs::OpenOptions::new()
        .write(true)
        .create(true)
        .truncate(true)
        .open(&probe)
        .with_context(|| {
            format!(
                "{role} directory {} is not writable (check permissions or read-only mount)",
                dir.display()
            )
        })?;
    std::io::Write::write_all(&mut f, b"ok")
        // coverage-exempt — writing 2 bytes to a newly created probe file only fails on hardware I/O error or instant ENOSPC mid-syscall.
        .with_context(|| format!("write probe failed in {role} directory {}", dir.display()))?;
    drop(f);
    let _ = fs::remove_file(&probe);
    Ok(())
}

/// Probe `<utxo_dir>/LOCK` using `fcntl(F_GETLK)` if the lock file already
/// exists. RocksDB acquires an advisory `F_WRLCK` record lock via `fcntl(F_SETLK)`
/// on `<db>/LOCK` for the lifetime of an open `UtxoStore`. Checking `F_GETLK`
/// detects another running `bidx` process immediately — before `bidx parse
/// --stream-clickhouse` drops materialized views or scans hundreds of `blk*.dat`
/// files — without perturbing locks inside the current process.
pub fn verify_utxo_not_locked(utxo_dir: &Path) -> Result<()> {
    let lock_path = utxo_dir.join("LOCK");
    if !lock_path.is_file() {
        return Ok(());
    }
    use std::os::unix::io::AsRawFd;
    let file = fs::OpenOptions::new()
        .read(true)
        .write(true)
        .open(&lock_path)
        .with_context(|| format!("cannot open RocksDB lock file {}", lock_path.display()))?;
    let mut fl = libc::flock {
        l_type: libc::F_WRLCK as libc::c_short,
        l_whence: libc::SEEK_SET as libc::c_short,
        l_start: 0,
        l_len: 0,
        l_pid: 0,
    };
    let rc = unsafe { libc::fcntl(file.as_raw_fd(), libc::F_GETLK, &mut fl) };
    if rc == 0 && fl.l_type != libc::F_UNLCK as libc::c_short {
        anyhow::bail!(
            "UTXO RocksDB store at {} is already locked by another running process (pid {}) — \
             stop the other `bidx` instance before starting a new run.",
            utxo_dir.display(),
            fl.l_pid,
        );
    }
    Ok(())
}

/// Run the startup safety suite for `bidx parse`.
pub fn run_parse_preflight(
    blocks_dir: &Path,
    utxo_dir: &Path,
    out_dir: &Path,
    skip_disk_check: bool,
    block_cache_mb: Option<usize>,
    utxo_cache_mb: Option<usize>,
    ch_loader: Option<&bidx_loader::ChLoader>,
) -> Result<()> {
    // 1. Verify blocks_dir exists and actually contains at least one blk*.dat file.
    if !blocks_dir.is_dir() {
        anyhow::bail!(
            "blocks directory {} does not exist or is not a directory",
            blocks_dir.display()
        );
    }
    if blocks_dir_chain_bytes(blocks_dir) == 0 {
        anyhow::bail!(
            "blocks directory {} contains no non-empty `blk*.dat` files",
            blocks_dir.display()
        );
    }

    // 2. Raise and verify file descriptor soft limit (`ulimit -n`).
    check_and_raise_nofile()?;

    // 3. Verify host RAM & cache overrides.
    evaluate_memory_budget(mem_available_kb(), block_cache_mb, utxo_cache_mb)?;

    // 4. Destination writability & concurrent RocksDB lock check.
    verify_dir_writable("--utxo", utxo_dir)?;
    verify_utxo_not_locked(utxo_dir)?;
    if !out_dir.as_os_str().is_empty() {
        verify_dir_writable("--out", out_dir)?;
    }

    // 5. 1.3x blockchain disk-space check across destination volumes.
    if !skip_disk_check {
        let mut targets: Vec<(&str, &Path)> = vec![("--utxo", utxo_dir)];
        if !out_dir.as_os_str().is_empty() {
            targets.push(("--out", out_dir));
        }
        check_chain_disk_space(blocks_dir, &targets)?;
    }

    // 6. ClickHouse connectivity & schema pre-flight if streaming/direct load is enabled.
    if let Some(loader) = ch_loader {
        loader
            .preflight_check()
            .context("ClickHouse startup pre-flight failed")?;
        info!(
            host = %loader.cfg.host,
            port = loader.cfg.port,
            database = %loader.cfg.database,
            "ClickHouse connectivity and schema pre-flight OK"
        );
    }

    Ok(())
}

/// Normalize a Bitcoin Core ZMQ bind address into a client-connectable endpoint
/// when `bitcoind` binds a wildcard address (e.g. `tcp://0.0.0.0:28332` ->
/// `tcp://127.0.0.1:28332`, `tcp://[::]:28332` -> `tcp://[::1]:28332`).
pub fn normalize_zmq_connect_endpoint(bind_addr: &str) -> String {
    if let Some(port) = bind_addr.strip_prefix("tcp://0.0.0.0:") {
        format!("tcp://127.0.0.1:{port}")
    } else if let Some(port) = bind_addr.strip_prefix("tcp://*:") {
        format!("tcp://127.0.0.1:{port}")
    } else if let Some(port) = bind_addr.strip_prefix("tcp://[::]:") {
        format!("tcp://[::1]:{port}")
    } else {
        bind_addr.to_string()
    }
}

/// Extract port from a `tcp://host:port` endpoint string, if present.
fn extract_tcp_port(endpoint: &str) -> Option<u16> {
    let rest = endpoint.strip_prefix("tcp://")?;
    let port_str = rest.rsplit(':').next()?;
    port_str.parse::<u16>().ok()
}

/// Verify TCP reachability of a `tcp://host:port` ZMQ endpoint so typos or
/// firewalled ports fail immediately at startup instead of silently hanging
/// `zmq::Socket::connect` (ZeroMQ connects asynchronously in the background and
/// never returns a connection-refused error on `connect()`).
pub fn verify_zmq_tcp_reachable(endpoint: &str, timeout: Duration) -> Result<()> {
    let Some(host_port) = endpoint.strip_prefix("tcp://") else {
        // `ipc://` or `inproc://` endpoints do not use TCP sockets.
        return Ok(());
    };
    let addrs: Vec<SocketAddr> = host_port
        .to_socket_addrs()
        .with_context(|| format!("invalid ZMQ TCP endpoint '{endpoint}'"))?
        .collect();
    let mut last_err = None;
    for addr in addrs {
        match TcpStream::connect_timeout(&addr, timeout) {
            Ok(stream) => {
                drop(stream);
                return Ok(());
            }
            Err(e) => last_err = Some(e),
        }
    }
    match last_err {
        Some(e) => anyhow::bail!(
            "cannot connect to Bitcoin Core ZMQ endpoint '{endpoint}': {e} — \
             verify `-zmqpubhashblock={endpoint}` is reachable and not blocked by a firewall"
        ),
        // coverage-exempt: `to_socket_addrs` either errors above or yields >=1 address on Linux
        None => anyhow::bail!("ZMQ endpoint '{endpoint}' did not resolve to any socket address"),
    }
}

/// Every ZMQ publisher topic `bidx` relies on, in the order it should be
/// reported. `pubhashblock` is mandatory; the rest are optional fast paths.
/// This is the single source of truth shared by the `live`/`run` preflight and
/// by [`check_zmq_topic_coverage`], which the `serve`/`run` paths call.
pub const REQUIRED_ZMQ_TOPICS: &[(&str, &str)] = &[
    ("pubhashblock", "-zmqpubhashblock"),
    ("pubrawblock", "-zmqpubrawblock"),
    ("pubrawtx", "-zmqpubrawtx"),
    ("pubsequence", "-zmqpubsequence"),
];

/// Topics from [`REQUIRED_ZMQ_TOPICS`] that `zmq_notifications` does not
/// advertise, as `(topic, bitcoin.conf flag)` pairs.
fn missing_zmq_topics(zmq_notifications: &[ZmqNotification]) -> Vec<(&'static str, &'static str)> {
    REQUIRED_ZMQ_TOPICS
        .iter()
        .filter(|(topic, _)| {
            !zmq_notifications
                .iter()
                .any(|n| n.notification_type == *topic)
        })
        .copied()
        .collect()
}

/// Verify that a Bitcoin Core `getzmqnotifications` reply advertises every ZMQ
/// topic `bidx` subscribes to. `pubhashblock` is mandatory (block-arrival
/// wakeup) and missing it aborts; the remaining topics degrade a zero-RPC fast
/// path to RPC polling and are only warned about. `bidx live` and `bidx run`
/// call this (directly or via [`resolve_zmq_endpoint_from_notifications`]).
pub fn check_zmq_topic_coverage(zmq_notifications: &[ZmqNotification]) -> Result<()> {
    let configured_types: Vec<&str> = zmq_notifications
        .iter()
        .map(|n| n.notification_type.as_str())
        .collect();
    let missing = missing_zmq_topics(zmq_notifications);
    if missing.iter().any(|(topic, _)| *topic == "pubhashblock") {
        anyhow::bail!(
            "Bitcoin Core does not have ZMQ `hashblock` event emission enabled \
             (getzmqnotifications returned topics: {:?}). Start `bitcoind` with \
             `-zmqpubhashblock=tcp://127.0.0.1:28332` (or set `zmqpubhashblock=...` in \
             `bitcoin.conf`) and restart `bitcoind`.",
            configured_types
        );
    }
    for (topic, flag) in missing {
        warn!(
            topic,
            configured = ?configured_types,
            "Bitcoin Core is not publishing ZMQ `{topic}`; the matching zero-RPC \
             fast path will fall back to RPC polling. Add `{flag}=tcp://127.0.0.1:28332` \
             to `bitcoin.conf` and restart `bitcoind` to enable it"
        );
    }
    Ok(())
}

/// Warn-only counterpart to [`check_zmq_topic_coverage`] for paths where ZMQ is
/// an optional latency optimization with an RPC fallback (`bidx serve` runs a
/// periodic anti-entropy refresh), so a missing topic — even `pubhashblock` —
/// is logged but never refuses startup.
pub fn warn_zmq_topic_coverage(zmq_notifications: &[ZmqNotification]) {
    let configured_types: Vec<&str> = zmq_notifications
        .iter()
        .map(|n| n.notification_type.as_str())
        .collect();
    for (topic, flag) in missing_zmq_topics(zmq_notifications) {
        warn!(
            topic,
            configured = ?configured_types,
            "Bitcoin Core is not publishing ZMQ `{topic}`; the matching live fast path \
             will fall back to RPC polling. Add `{flag}=tcp://127.0.0.1:28332` to \
             `bitcoin.conf` and restart `bitcoind` to enable it"
        );
    }
}

/// Resolve the ZMQ endpoint a `--zmq`-consuming path (`bidx live`, `bidx run`,
/// `bidx serve`) should connect to from a `getzmqnotifications` reply. Callers
/// decide how strict to be about missing topics by calling
/// [`check_zmq_topic_coverage`] (abort) or [`warn_zmq_topic_coverage`] first.
///
/// When `--zmq` was passed, its port must agree with the node's advertised
/// `pubhashblock` port (a mismatch is a hard error naming the right value to
/// pass). When `--zmq` was omitted, the node's advertised `pubhashblock` bind
/// address is normalized for a local client (wildcard binds like
/// `tcp://0.0.0.0:28332` become `tcp://127.0.0.1:28332`); if the node publishes
/// no `pubhashblock` at all this errors.
pub fn resolve_zmq_endpoint_from_notifications(
    configured_zmq: Option<&str>,
    zmq_notifications: &[ZmqNotification],
) -> Result<String> {
    let hashblock_pubs: Vec<&ZmqNotification> = zmq_notifications
        .iter()
        .filter(|n| n.notification_type == "pubhashblock")
        .collect();
    // When `--zmq` was passed with a TCP port, verify it agrees with the node's
    // advertised `pubhashblock` port (whether or not a separate strict coverage
    // check ran). `None` (no `pubhashblock`) cannot agree with any port, so a
    // TCP `--zmq` there is a mismatch too — never index the empty list.
    if let Some(user_ep) = configured_zmq {
        if let Some(user_port) = extract_tcp_port(user_ep) {
            let node_port = hashblock_pubs
                .iter()
                .find_map(|n| extract_tcp_port(&n.address));
            if node_port != Some(user_port) {
                let node_addrs: Vec<&str> =
                    hashblock_pubs.iter().map(|n| n.address.as_str()).collect();
                let suggested = hashblock_pubs
                    .first()
                    .map(|n| normalize_zmq_connect_endpoint(&n.address))
                    .unwrap_or_else(|| user_ep.to_string());
                anyhow::bail!(
                    "ZMQ endpoint mismatch: `--zmq {user_ep}` uses port {user_port}, \
                     but Bitcoin Core `pubhashblock` is bound to {:?}. Pass `--zmq {}` \
                     to match `bitcoind`.",
                    node_addrs,
                    suggested,
                );
            }
        }
        return Ok(user_ep.to_string());
    }

    let Some(first) = hashblock_pubs.first() else {
        anyhow::bail!(
            "Bitcoin Core advertises no `pubhashblock` ZMQ endpoint \
             (getzmqnotifications returned none); pass `--zmq <endpoint>` or enable \
             `zmqpubhashblock=...` in `bitcoin.conf`."
        );
    };
    let auto_ep = normalize_zmq_connect_endpoint(&first.address);
    info!(
        endpoint = %auto_ep,
        "auto-detected Bitcoin Core ZMQ `pubhashblock` endpoint from getzmqnotifications"
    );
    Ok(auto_ep)
}

///Inputs to the pure `bidx live` Bitcoin Core & ZMQ safety evaluator.
pub struct LiveNodePreflightInput<'a> {
    pub rpc_url: &'a str,
    /// PIDs matching `bitcoind` in `/proc` (consulted when `rpc_url` is loopback).
    pub local_bitcoind_pids: &'a [u32],
    pub expected_network: Option<Network>,
    /// Stored UTXO tip height (`None` on an empty UTXO DB).
    pub utxo_tip_height: Option<u32>,
    pub chain_info: &'a BlockchainInfo,
    pub zmq_notifications: &'a [ZmqNotification],
    /// User-supplied `--zmq` flag, if any.
    pub configured_zmq: Option<&'a str>,
}

/// Validated outcome of [`evaluate_live_node_preflight`], including the
/// resolved ZMQ `hashblock` endpoint to connect `ZmqSubscriber` to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LiveNodePreflightOutcome {
    pub network: Network,
    pub resolved_zmq_endpoint: String,
}

/// Pure evaluation of `bidx live` requirements against Bitcoin Core:
/// 1. Local `bitcoind` process running when RPC URL targets loopback.
/// 2. Network match between `--network` / `blocks_dir` and `getblockchaininfo.chain`.
/// 3. Pruned-node safety: if `bitcoind` is pruned and `pruneheight` is above our
///    stored UTXO tip + 1, catch-up would fail trying to fetch pruned blocks.
/// 4. Initial Block Download warning if `bitcoind` is still syncing.
/// 5. ZMQ event emission enabled: `getzmqnotifications` must contain a
///    `pubhashblock` notification (`-zmqpubhashblock=<endpoint>` in `bitcoin.conf`).
///    Auto-selects the node's advertised `pubhashblock` address if `--zmq` was
///    omitted, or verifies port compatibility when `--zmq` was explicitly set.
pub fn evaluate_live_node_preflight(
    inp: &LiveNodePreflightInput<'_>,
) -> Result<LiveNodePreflightOutcome> {
    // 1. Local `bitcoind` process requirement.
    if is_loopback_rpc_url(inp.rpc_url) {
        if inp.local_bitcoind_pids.is_empty() {
            anyhow::bail!(
                "no running `bitcoind` process found on this host (RPC URL '{}' targets loopback) — \
                 start `bitcoind` before running `bidx live` (or pass `--skip-preflight` if using \
                 an SSH tunnel / container namespace).",
                inp.rpc_url
            );
        }
        info!(
            pids = ?inp.local_bitcoind_pids,
            "verified local `bitcoind` process is running"
        );
    }

    // 2. Chain / network agreement.
    let node_net = Network::from_rpc_chain_name(&inp.chain_info.chain).ok_or_else(|| {
        anyhow::anyhow!(
            "unrecognized Bitcoin Core chain '{}' in getblockchaininfo",
            inp.chain_info.chain
        )
    })?;
    if let Some(expected) = inp.expected_network {
        if expected != node_net {
            anyhow::bail!(
                "network mismatch: bidx is configured for '{}', but bitcoind reports chain '{}' ({})",
                expected.name(),
                inp.chain_info.chain,
                node_net.name(),
            );
        }
    }

    // 3. Pruned node check against stored UTXO tip.
    if inp.chain_info.pruned {
        let prune_h = inp.chain_info.prune_height.unwrap_or(0);
        let next_needed = inp.utxo_tip_height.map_or(0, |h| h.saturating_add(1));
        if prune_h > next_needed {
            anyhow::bail!(
                "bitcoind is pruned up to height {prune_h}, but local UTXO store needs block \
                 {next_needed} to catch up — run `bidx parse` against full blocks or connect to \
                 an archival node."
            );
        }
    }

    // 4. IBD / header-lag warning.
    if inp.chain_info.initial_block_download
        || inp.chain_info.headers.saturating_sub(inp.chain_info.blocks) > 6
    {
        warn!(
            blocks = inp.chain_info.blocks,
            headers = inp.chain_info.headers,
            ibd = inp.chain_info.initial_block_download,
            "bitcoind is still syncing (Initial Block Download or lagging headers); \
             live tip tracking will catch up alongside the node"
        );
    }

    // 5. ZMQ event emission check across every topic `bidx` subscribes to.
    //    `ZmqConfig::all_topics` subscribes to `hashblock`, `rawblock`, `rawtx`,
    //    and `sequence`, so a missing publisher does NOT fail to connect — it
    //    silently never delivers that topic. `pubhashblock` is mandatory (it is
    //    the block-arrival wakeup); the other three degrade the zero-RPC
    //    `rawblock` / mempool / reorg fast paths to RPC polling when absent, so
    //    warn rather than abort. `resolve_zmq_endpoint_from_notifications` also
    //    verifies `--zmq` port agreement (or auto-detects the endpoint).
    check_zmq_topic_coverage(inp.zmq_notifications)?;
    let resolved_zmq_endpoint =
        resolve_zmq_endpoint_from_notifications(inp.configured_zmq, inp.zmq_notifications)?;

    Ok(LiveNodePreflightOutcome {
        network: node_net,
        resolved_zmq_endpoint,
    })
}

/// Run the full `bidx live` startup safety suite against the host, UTXO store,
/// Bitcoin Core RPC, ZMQ socket, and optional ClickHouse / Parquet outputs.
/// Returns the verified `(Network, resolved_zmq_endpoint)`.
#[allow(clippy::too_many_arguments)]
pub fn run_live_preflight(
    proc_root: &Path,
    rpc_url: &str,
    node: &NodeClient,
    configured_zmq: Option<&str>,
    utxo_dir: &Path,
    out_dir: Option<&Path>,
    blocks_dir: Option<&Path>,
    explicit_network: Option<Network>,
    skip_disk_check: bool,
    ch_loader: Option<&bidx_loader::ChLoader>,
) -> Result<(Network, String)> {
    // 1. Raise and verify file descriptor soft limit (`ulimit -n`).
    check_and_raise_nofile()?;

    // 2. Destination writability & concurrent RocksDB lock check.
    verify_dir_writable("--utxo", utxo_dir)?;
    verify_utxo_not_locked(utxo_dir)?;
    if let Some(out) = out_dir {
        verify_dir_writable("--out", out)?;
    }

    // 3. Optional 1.3x blockchain disk check when `--blocks-dir` is supplied.
    if !skip_disk_check {
        if let Some(bdir) = blocks_dir {
            let mut targets: Vec<(&str, &Path)> = vec![("--utxo", utxo_dir)];
            if let Some(out) = out_dir {
                targets.push(("--out", out));
            }
            check_chain_disk_space(bdir, &targets)?;
        }
    }

    // 4. Local `bitcoind` process check + RPC `getblockchaininfo` + `getzmqnotifications`.
    let pids = if is_loopback_rpc_url(rpc_url) {
        find_pids_in_proc(proc_root, "bitcoind")
    } else {
        Vec::new()
    };

    let chain_info = node.get_blockchain_info().with_context(|| {
        format!(
            "cannot reach Bitcoin Core RPC at '{rpc_url}' (getblockchaininfo failed) — \
             verify `bitcoind` is running with `server=1` and valid RPC credentials"
        )
    })?;

    let zmq_notifications = node.get_zmq_notifications().with_context(|| {
        format!(
            "failed to query `getzmqnotifications` from Bitcoin Core at '{rpc_url}' — \
             ensure `bitcoind` was compiled with ZMQ support and started with `-zmqpubhashblock=...`"
        )
    })?;

    let expected_net =
        explicit_network.or_else(|| blocks_dir.and_then(Network::detect_from_blocks_dir));

    // Peek at stored UTXO tip if the DB already exists (read-only safe: we open
    // `UtxoStore::open_live` right after pre-flight, so here we only inspect if
    // already initialized; `None` if fresh).
    let utxo_tip_height = if utxo_dir.join("CURRENT").is_file() {
        bidx_store::UtxoStore::open_live(utxo_dir)
            .ok()
            .and_then(|u| u.tip().ok().flatten().map(|t| t.height))
    } else {
        None
    };

    let outcome = evaluate_live_node_preflight(&LiveNodePreflightInput {
        rpc_url,
        local_bitcoind_pids: &pids,
        expected_network: expected_net,
        utxo_tip_height,
        chain_info: &chain_info,
        zmq_notifications: &zmq_notifications,
        configured_zmq,
    })?;

    // 5. Probe TCP reachability of the ZMQ endpoint so dead/firewalled ports fail immediately.
    verify_zmq_tcp_reachable(&outcome.resolved_zmq_endpoint, Duration::from_secs(3))?;
    info!(
        endpoint = %outcome.resolved_zmq_endpoint,
        network = outcome.network.name(),
        tip = chain_info.blocks,
        "Bitcoin Core RPC + ZMQ `pubhashblock` pre-flight OK"
    );

    // 6. ClickHouse connectivity & schema pre-flight if `--ch-live` is enabled.
    if let Some(loader) = ch_loader {
        loader
            .preflight_check()
            .context("ClickHouse `--ch-live` startup pre-flight failed")?;
        info!(
            host = %loader.cfg.host,
            port = loader.cfg.port,
            database = %loader.cfg.database,
            "ClickHouse live pre-flight OK"
        );
    }

    Ok((outcome.network, outcome.resolved_zmq_endpoint))
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::OnceLock;

    fn init_tracing() {
        static INIT: OnceLock<()> = OnceLock::new();
        INIT.get_or_init(|| {
            let _ = tracing_subscriber::fmt()
                .with_max_level(tracing::Level::INFO)
                .with_test_writer()
                .try_init();
        });
    }

    fn sample_chain_info() -> BlockchainInfo {
        BlockchainInfo {
            chain: "main".into(),
            blocks: 850_000,
            headers: 850_000,
            pruned: false,
            prune_height: None,
            initial_block_download: false,
        }
    }

    fn sample_zmq_pub(addr: &str) -> ZmqNotification {
        ZmqNotification {
            notification_type: "pubhashblock".into(),
            address: addr.into(),
            hwm: Some(1000),
        }
    }

    #[test]
    fn evaluate_chain_disk_space_enforces_1_3x_per_mount_and_combines_shared_mounts() {
        init_tracing();
        let gib = 1u64 << 30;

        // Empty or zero chain bytes -> passes trivially.
        assert!(evaluate_chain_disk_space(0, &[]).is_ok());

        // Single volume: chain = 100 GiB -> requires 130 GiB (1.3x).
        // 150 GiB free + 60 GiB existing bidx data = 210 GiB >= 130 GiB -> OK!
        let ok_shared = vec![
            VolumeTarget {
                label: "/mnt/nvme/utxo (--utxo)".into(),
                stat: FsStat {
                    dev_id: 1,
                    free_bytes: 150 * gib,
                },
                existing_bidx_bytes: 40 * gib,
            },
            VolumeTarget {
                label: "/mnt/nvme/out (--out)".into(),
                stat: FsStat {
                    dev_id: 1,
                    free_bytes: 150 * gib,
                },
                existing_bidx_bytes: 20 * gib,
            },
        ];
        assert!(evaluate_chain_disk_space(100 * gib, &ok_shared).is_ok());

        // Exactly at the boundary: 130 GiB == 1.3 * 100 GiB -> OK (inclusive).
        assert!(evaluate_chain_disk_space(
            100 * gib,
            &[VolumeTarget {
                label: "/mnt/edge/utxo (--utxo)".into(),
                stat: FsStat {
                    dev_id: 3,
                    free_bytes: 130 * gib,
                },
                existing_bidx_bytes: 0,
            }],
        )
        .is_ok());

        // Just below the boundary: 129 GiB < 130 GiB -> fails.
        let below = evaluate_chain_disk_space(
            100 * gib,
            &[VolumeTarget {
                label: "/mnt/short/utxo (--utxo)".into(),
                stat: FsStat {
                    dev_id: 4,
                    free_bytes: 129 * gib,
                },
                existing_bidx_bytes: 0,
            }],
        )
        .unwrap_err();
        assert!(
            format!("{below:#}").contains("1.3x chain size"),
            "got: {below:#}"
        );

        // Separate volumes (`dev_id` 1 vs 2): volume 1 has 250 GiB (OK), volume 2
        // only has 120 GiB (< 130 GiB) -> fails naming volume 2!
        let fail_second_mount = vec![
            VolumeTarget {
                label: "/mnt/fast/utxo (--utxo)".into(),
                stat: FsStat {
                    dev_id: 1,
                    free_bytes: 250 * gib,
                },
                existing_bidx_bytes: 0,
            },
            VolumeTarget {
                label: "/mnt/slow/out (--out)".into(),
                stat: FsStat {
                    dev_id: 2,
                    free_bytes: 120 * gib,
                },
                existing_bidx_bytes: 0,
            },
        ];
        let err = evaluate_chain_disk_space(100 * gib, &fail_second_mount).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("1.3x chain size"), "got: {msg}");
        assert!(msg.contains("/mnt/slow/out"), "got: {msg}");
    }

    #[test]
    fn check_chain_disk_space_skips_empty_paths_and_reads_real_fs() {
        init_tracing();
        let tmp = std::env::temp_dir().join(format!("bidx-pf-disk-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(tmp.join("blocks")).unwrap();
        fs::write(tmp.join("blocks/blk00000.dat"), [0u8; 128]).unwrap();
        let utxo = tmp.join("utxo");
        check_chain_disk_space(
            &tmp.join("blocks"),
            &[("--utxo", &utxo), ("--out", Path::new(""))],
        )
        .unwrap();
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn check_clickhouse_connectivity_reports_ok_and_actionable_failure() {
        let _g = crate::testlock::fork_guard();
        init_tracing();
        use std::os::unix::fs::PermissionsExt;
        fn script(tag: &str, body: &str) -> std::path::PathBuf {
            let path =
                std::env::temp_dir().join(format!("bidx-pf-ch-{tag}-{}", std::process::id()));
            std::fs::write(&path, body).unwrap();
            let mut perms = std::fs::metadata(&path).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&path, perms).unwrap();
            path
        }

        // Reachable -> Ok, and the log line names the resolved endpoint.
        let ok = script("ok", "#!/bin/sh\nexit 0\n");
        let loader =
            bidx_loader::ChLoader::with_client(bidx_loader::ChConfig::default(), ok.clone());
        check_clickhouse_connectivity(&loader).unwrap();
        let _ = std::fs::remove_file(&ok);

        // Unreachable -> error names the endpoint, the database, and the override.
        let down = script("down", "#!/bin/sh\necho 'connection refused' >&2\nexit 1\n");
        let loader =
            bidx_loader::ChLoader::with_client(bidx_loader::ChConfig::default(), down.clone());
        let err = check_clickhouse_connectivity(&loader).unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("connectivity pre-flight failed"), "got: {msg}");
        assert!(msg.contains("cannot reach ClickHouse at http://localhost:8123"), "got: {msg}");
        assert!(msg.contains("BIDX_CLICKHOUSE__HTTP_PORT"), "got: {msg}");
        let _ = std::fs::remove_file(&down);
    }

    #[test]
    fn nofile_and_memory_evaluators_cover_fail_warn_and_ok_bands() {
        init_tracing();
        // Nofile: < 1024 fails, 2048 warns, 65536 passes cleanly.
        assert!(evaluate_nofile_limits(NofileLimits {
            soft: 512,
            hard: 4096
        })
        .is_err());
        assert!(evaluate_nofile_limits(NofileLimits {
            soft: 2048,
            hard: 4096
        })
        .is_ok());
        assert!(evaluate_nofile_limits(NofileLimits {
            soft: 65536,
            hard: 65536
        })
        .is_ok());
        check_and_raise_nofile().unwrap();

        // Memory: < 1 GiB fails, 2 GiB warns, 16 GiB passes, >80% pinned warns.
        assert!(evaluate_memory_budget(512 * 1024, None, None).is_err());
        assert!(evaluate_memory_budget(2 * 1024 * 1024, None, None).is_ok());
        assert!(evaluate_memory_budget(16 * 1024 * 1024, Some(10_000), Some(5_000)).is_ok());
    }

    #[test]
    fn verify_dir_writable_and_utxo_lock_detect_errors_and_external_locks() {
        let _g = crate::testlock::fork_guard();
        let tmp = std::env::temp_dir().join(format!("bidx-pf-lock-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        // Empty path is a no-op.
        verify_dir_writable("--out", Path::new("")).unwrap();

        // Regular file blocking directory creation fails cleanly.
        let blocker = tmp.join("file-blocker");
        fs::write(&blocker, b"x").unwrap();
        assert!(verify_dir_writable("--out", &blocker.join("sub")).is_err());

        // Read-only directory fails the write-probe creation check cleanly.
        {
            use std::os::unix::fs::PermissionsExt;
            let ro_dir = tmp.join("ro-dir");
            fs::create_dir_all(&ro_dir).unwrap();
            let mut perms = fs::metadata(&ro_dir).unwrap().permissions();
            perms.set_mode(0o555);
            fs::set_permissions(&ro_dir, perms).unwrap();
            let err = verify_dir_writable("--out", &ro_dir).unwrap_err();
            assert!(format!("{err:#}").contains("not writable"), "got: {err:#}");
            let mut perms_rw = fs::metadata(&ro_dir).unwrap().permissions();
            perms_rw.set_mode(0o755);
            fs::set_permissions(&ro_dir, perms_rw).unwrap();
        }

        // UTXO dir without LOCK file passes.
        let utxo = tmp.join("utxo");
        verify_dir_writable("--utxo", &utxo).unwrap();
        verify_utxo_not_locked(&utxo).unwrap();

        // Unlocked LOCK file passes; read-only LOCK file surfaces an open error.
        let lock_file = utxo.join("LOCK");
        fs::write(&lock_file, b"").unwrap();
        verify_utxo_not_locked(&utxo).unwrap();
        {
            use std::os::unix::fs::PermissionsExt;
            let mut perms = fs::metadata(&lock_file).unwrap().permissions();
            perms.set_mode(0o444);
            fs::set_permissions(&lock_file, perms).unwrap();
            let err = verify_utxo_not_locked(&utxo).unwrap_err();
            assert!(
                format!("{err:#}").contains("cannot open RocksDB lock file"),
                "got: {err:#}"
            );
            let mut perms_rw = fs::metadata(&lock_file).unwrap().permissions();
            perms_rw.set_mode(0o644);
            fs::set_permissions(&lock_file, perms_rw).unwrap();
        }

        // Fork a short-lived child process holding an advisory `F_WRLCK` on
        // `utxo/LOCK` (exact same lock mechanism RocksDB uses) so `F_GETLK`
        // sees a foreign PID holding the lock and bails!
        use std::os::unix::io::AsRawFd;
        let lf = fs::OpenOptions::new()
            .read(true)
            .write(true)
            .open(&lock_file)
            .unwrap();
        let mut ready_fds = [0i32; 2];
        let mut hold_fds = [0i32; 2];
        assert_eq!(unsafe { libc::pipe(ready_fds.as_mut_ptr()) }, 0);
        assert_eq!(unsafe { libc::pipe(hold_fds.as_mut_ptr()) }, 0);
        let pid = unsafe { libc::fork() };
        assert!(pid >= 0);
        if pid == 0 {
            // coverage-exempt: child process exits via _exit(0) without writing tarpaulin counters
            unsafe {
                libc::close(ready_fds[0]);
                libc::close(hold_fds[1]);
                let fl = libc::flock {
                    l_type: libc::F_WRLCK as libc::c_short,
                    l_whence: libc::SEEK_SET as libc::c_short,
                    l_start: 0,
                    l_len: 0,
                    l_pid: 0,
                };
                let _ = libc::fcntl(lf.as_raw_fd(), libc::F_SETLK, &fl);
                let b = [1u8];
                let _ = libc::write(ready_fds[1], b.as_ptr().cast(), 1);
                let mut sink = [0u8; 1];
                let _ = libc::read(hold_fds[0], sink.as_mut_ptr().cast(), 1);
                libc::_exit(0);
            }
        }
        unsafe {
            libc::close(ready_fds[1]);
            libc::close(hold_fds[0]);
            let mut ack = [0u8; 1];
            let _ = libc::read(ready_fds[0], ack.as_mut_ptr().cast(), 1);
            libc::close(ready_fds[0]);
        }

        let lock_err = verify_utxo_not_locked(&utxo).unwrap_err();
        assert!(
            format!("{lock_err:#}").contains("already locked by another running process"),
            "got: {lock_err:#}"
        );

        unsafe {
            libc::close(hold_fds[1]);
            let mut status = 0;
            libc::waitpid(pid, &mut status, 0);
        }
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn evaluate_live_node_preflight_checks_process_network_pruning_ibd_and_zmq() {
        init_tracing();
        let info = sample_chain_info();
        let zmq = vec![sample_zmq_pub("tcp://0.0.0.0:28332")];

        // 1) Missing local `bitcoind` on loopback URL fails.
        let err = evaluate_live_node_preflight(&LiveNodePreflightInput {
            rpc_url: "http://127.0.0.1:8332",
            local_bitcoind_pids: &[],
            expected_network: None,
            utxo_tip_height: None,
            chain_info: &info,
            zmq_notifications: &zmq,
            configured_zmq: None,
        })
        .unwrap_err();
        assert!(err.to_string().contains("no running `bitcoind` process"));

        // 2) Remote RPC URL does NOT require local `/proc` bitcoind, and wildcard
        //    `tcp://0.0.0.0:28332` auto-normalizes to `tcp://127.0.0.1:28332`.
        let ok = evaluate_live_node_preflight(&LiveNodePreflightInput {
            rpc_url: "http://10.0.0.9:8332",
            local_bitcoind_pids: &[],
            expected_network: Some(Network::Mainnet),
            utxo_tip_height: Some(849_999),
            chain_info: &info,
            zmq_notifications: &zmq,
            configured_zmq: None,
        })
        .unwrap();
        assert_eq!(ok.network, Network::Mainnet);
        assert_eq!(ok.resolved_zmq_endpoint, "tcp://127.0.0.1:28332");

        // Also test wildcard normalization variants (`tcp://*:`, `tcp://[::]:`, literal).
        assert_eq!(
            normalize_zmq_connect_endpoint("tcp://*:28332"),
            "tcp://127.0.0.1:28332"
        );
        assert_eq!(
            normalize_zmq_connect_endpoint("tcp://[::]:28332"),
            "tcp://[::1]:28332"
        );
        assert_eq!(
            normalize_zmq_connect_endpoint("ipc:///tmp/bitcoind.zmq"),
            "ipc:///tmp/bitcoind.zmq"
        );

        // 3) Unrecognized chain string fails.
        let mut bad_chain = info.clone();
        bad_chain.chain = "dogecoin".into();
        assert!(evaluate_live_node_preflight(&LiveNodePreflightInput {
            rpc_url: "http://10.0.0.9:8332",
            local_bitcoind_pids: &[],
            expected_network: None,
            utxo_tip_height: None,
            chain_info: &bad_chain,
            zmq_notifications: &zmq,
            configured_zmq: None,
        })
        .is_err());

        // 4) Network mismatch (`--network signet` vs `main`) fails.
        let err = evaluate_live_node_preflight(&LiveNodePreflightInput {
            rpc_url: "http://127.0.0.1:8332",
            local_bitcoind_pids: &[1234],
            expected_network: Some(Network::Signet),
            utxo_tip_height: None,
            chain_info: &info,
            zmq_notifications: &zmq,
            configured_zmq: None,
        })
        .unwrap_err();
        assert!(err.to_string().contains("network mismatch"));

        // 5) Pruned node above stored UTXO tip fails; pruned below UTXO tip succeeds!
        let pruned_info = BlockchainInfo {
            pruned: true,
            prune_height: Some(800_000),
            initial_block_download: true,
            ..info.clone()
        };
        assert!(evaluate_live_node_preflight(&LiveNodePreflightInput {
            rpc_url: "http://127.0.0.1:8332",
            local_bitcoind_pids: &[1234],
            expected_network: None,
            utxo_tip_height: Some(500_000),
            chain_info: &pruned_info,
            zmq_notifications: &zmq,
            configured_zmq: None,
        })
        .is_err());
        assert!(evaluate_live_node_preflight(&LiveNodePreflightInput {
            rpc_url: "http://127.0.0.1:8332",
            local_bitcoind_pids: &[1234],
            expected_network: None,
            utxo_tip_height: Some(810_000),
            chain_info: &pruned_info,
            zmq_notifications: &zmq,
            configured_zmq: None,
        })
        .is_ok());

        // 6) Missing `pubhashblock` in `getzmqnotifications` fails with `-zmqpubhashblock` hint.
        let only_tx_zmq = vec![ZmqNotification {
            notification_type: "pubhashtx".into(),
            address: "tcp://127.0.0.1:28333".into(),
            hwm: None,
        }];
        let err = evaluate_live_node_preflight(&LiveNodePreflightInput {
            rpc_url: "http://127.0.0.1:8332",
            local_bitcoind_pids: &[1234],
            expected_network: None,
            utxo_tip_height: None,
            chain_info: &info,
            zmq_notifications: &only_tx_zmq,
            configured_zmq: None,
        })
        .unwrap_err();
        assert!(err.to_string().contains("-zmqpubhashblock"));

        // 7) Explicit `--zmq` with wrong port fails; matching port or ipc:// passes.
        let err = evaluate_live_node_preflight(&LiveNodePreflightInput {
            rpc_url: "http://127.0.0.1:8332",
            local_bitcoind_pids: &[1234],
            expected_network: None,
            utxo_tip_height: None,
            chain_info: &info,
            zmq_notifications: &zmq,
            configured_zmq: Some("tcp://127.0.0.1:29999"),
        })
        .unwrap_err();
        assert!(err.to_string().contains("ZMQ endpoint mismatch"));

        let ok_explicit = evaluate_live_node_preflight(&LiveNodePreflightInput {
            rpc_url: "http://127.0.0.1:8332",
            local_bitcoind_pids: &[1234],
            expected_network: None,
            utxo_tip_height: None,
            chain_info: &info,
            zmq_notifications: &zmq,
            configured_zmq: Some("tcp://127.0.0.1:28332"),
        })
        .unwrap();
        assert_eq!(ok_explicit.resolved_zmq_endpoint, "tcp://127.0.0.1:28332");

        let ok_ipc = evaluate_live_node_preflight(&LiveNodePreflightInput {
            rpc_url: "http://127.0.0.1:8332",
            local_bitcoind_pids: &[1234],
            expected_network: None,
            utxo_tip_height: None,
            chain_info: &info,
            zmq_notifications: &zmq,
            configured_zmq: Some("ipc:///tmp/bidx.sock"),
        })
        .unwrap();
        assert_eq!(ok_ipc.resolved_zmq_endpoint, "ipc:///tmp/bidx.sock");
    }

    #[test]
    fn verify_zmq_tcp_reachable_handles_ipc_live_listener_and_refused_port() {
        // Non-TCP (`ipc://`) passes immediately.
        verify_zmq_tcp_reachable("ipc:///tmp/bitcoind.sock", Duration::from_millis(50)).unwrap();

        // Invalid host:port fails resolution.
        assert!(verify_zmq_tcp_reachable("tcp://not a host", Duration::from_millis(50)).is_err());

        // Open ephemeral listener succeeds; closed port fails with actionable error.
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let ep = format!("tcp://{addr}");
        verify_zmq_tcp_reachable(&ep, Duration::from_secs(1)).unwrap();
        drop(listener);
        let err = verify_zmq_tcp_reachable(&ep, Duration::from_millis(200)).unwrap_err();
        assert!(err
            .to_string()
            .contains("cannot connect to Bitcoin Core ZMQ endpoint"));
    }

    #[test]
    fn run_parse_and_live_preflight_end_to_end_happy_and_error_paths() {
        init_tracing();
        let _g = crate::testlock::fork_guard();
        let tmp = std::env::temp_dir().join(format!("bidx-pf-e2e-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        // Missing blocks_dir fails.
        let utxo = tmp.join("utxo");
        let out = tmp.join("out");
        assert!(run_parse_preflight(
            &tmp.join("missing-blocks"),
            &utxo,
            &out,
            false,
            None,
            None,
            None,
        )
        .is_err());

        // Empty blocks_dir (no blk*.dat) fails.
        let bdir = tmp.join("blocks");
        fs::create_dir_all(&bdir).unwrap();
        assert!(
            run_parse_preflight(&bdir, &utxo, &out, false, None, None, None)
                .unwrap_err()
                .to_string()
                .contains("no non-empty `blk*.dat`")
        );

        // Populate a valid mainnet-magic blk00000.dat and fake ClickHouse client.
        let mut blk = vec![0u8; 96];
        blk[..4].copy_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        fs::write(bdir.join("blk00000.dat"), &blk).unwrap();

        let ch_script = tmp.join("fake-ch.sh");
        {
            use std::os::unix::fs::PermissionsExt;
            let script_tmp = tmp.join("fake-ch.tmp");
            fs::write(
                &script_tmp,
                "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *system.tables*) echo 1; exit 0;; esac; done\nexit 0\n",
            )
            .unwrap();
            let mut perms = fs::metadata(&script_tmp).unwrap().permissions();
            perms.set_mode(0o755);
            fs::set_permissions(&script_tmp, perms).unwrap();
            fs::rename(&script_tmp, &ch_script).unwrap();
        }
        let loader =
            bidx_loader::ChLoader::with_client(bidx_loader::ChConfig::default(), ch_script.clone());

        // `run_parse_preflight` succeeds with disk check + ClickHouse preflight!
        run_parse_preflight(&bdir, &utxo, &out, false, None, None, Some(&loader)).unwrap();
        // Also cover `skip_disk_check = true` + empty `out` (`--direct-clickhouse` shape).
        run_parse_preflight(&bdir, &utxo, Path::new(""), true, None, None, None).unwrap();

        // Pre-initialize a real RocksDB UTXO store at `utxo` so `run_live_preflight`
        // exercises the `utxo_dir.join("CURRENT").is_file()` branch too.
        {
            let store = bidx_store::UtxoStore::open_live(&utxo).unwrap();
            drop(store);
        }

        // Fake `/proc` with a running `bitcoind` (pid 777) + live ephemeral TCP
        // listener standing in for `bitcoind`'s ZMQ `pubhashblock` port.
        let fake_proc = tmp.join("proc");
        fs::create_dir_all(fake_proc.join("777")).unwrap();
        fs::write(fake_proc.join("777/comm"), "bitcoind\n").unwrap();

        let zmq_listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let zmq_addr = zmq_listener.local_addr().unwrap();
        let zmq_ep = format!("tcp://{zmq_addr}");

        struct LiveMockRpc {
            zmq_ep: String,
        }
        impl bidx_live::RpcTransport for LiveMockRpc {
            fn roundtrip(
                &self,
                body: &serde_json::Value,
            ) -> Result<serde_json::Value, bidx_live::RpcError> {
                let res = match body["method"].as_str().unwrap_or("") {
                    "getblockchaininfo" => serde_json::json!({
                        "chain": "main",
                        "blocks": 100u32,
                        "headers": 100u32,
                        "pruned": false,
                        "initialblockdownload": false,
                    }),
                    "getzmqnotifications" => serde_json::json!([{
                        "type": "pubhashblock",
                        "address": self.zmq_ep,
                        "hwm": 1000u64,
                    }]),
                    _ => serde_json::Value::Null,
                };
                Ok(serde_json::json!({ "result": res, "error": null }))
            }
        }

        let node = NodeClient::with_transport(Box::new(LiveMockRpc {
            zmq_ep: zmq_ep.clone(),
        }));
        let (net, resolved_ep) = run_live_preflight(
            &fake_proc,
            "http://127.0.0.1:8332",
            &node,
            None,
            &utxo,
            Some(&out),
            Some(&bdir),
            None,
            false,
            Some(&loader),
        )
        .unwrap();
        assert_eq!(net, Network::Mainnet);
        assert_eq!(resolved_ep, zmq_ep);

        // Also cover remote RPC URL + fresh UTXO dir + `skip_disk_check = true` + no out/ch.
        let fresh_utxo = tmp.join("fresh-utxo");
        let (net2, _) = run_live_preflight(
            &fake_proc,
            "http://10.1.2.3:8332",
            &node,
            Some(&zmq_ep),
            &fresh_utxo,
            None,
            None,
            Some(Network::Mainnet),
            true,
            None,
        )
        .unwrap();
        assert_eq!(net2, Network::Mainnet);

        // Exercise RPC failure paths for `getblockchaininfo` and `getzmqnotifications`.
        struct FailChainInfoRpc;
        impl bidx_live::RpcTransport for FailChainInfoRpc {
            fn roundtrip(
                &self,
                _body: &serde_json::Value,
            ) -> Result<serde_json::Value, bidx_live::RpcError> {
                Err(bidx_live::RpcError::Rpc {
                    code: -28,
                    message: "Loading block index...".into(),
                })
            }
        }
        let bad_node1 = NodeClient::with_transport(Box::new(FailChainInfoRpc));
        let e1 = run_live_preflight(
            &fake_proc,
            "http://127.0.0.1:8332",
            &bad_node1,
            None,
            &utxo,
            None,
            None,
            Some(Network::Mainnet),
            true,
            None,
        )
        .unwrap_err();
        assert!(
            format!("{e1:#}").contains("getblockchaininfo failed"),
            "got: {e1:#}"
        );

        struct FailZmqRpc;
        impl bidx_live::RpcTransport for FailZmqRpc {
            fn roundtrip(
                &self,
                body: &serde_json::Value,
            ) -> Result<serde_json::Value, bidx_live::RpcError> {
                match body["method"].as_str().unwrap_or("") {
                    "getblockchaininfo" => Ok(serde_json::json!({
                        "result": {
                            "chain": "main",
                            "blocks": 100u32,
                            "headers": 100u32,
                            "pruned": false,
                            "initialblockdownload": false,
                        },
                        "error": null
                    })),
                    _ => Err(bidx_live::RpcError::Rpc {
                        code: -32601,
                        message: "Method not found".into(),
                    }),
                }
            }
        }
        let bad_node2 = NodeClient::with_transport(Box::new(FailZmqRpc));
        let e2 = run_live_preflight(
            &fake_proc,
            "http://127.0.0.1:8332",
            &bad_node2,
            None,
            &utxo,
            None,
            None,
            Some(Network::Mainnet),
            true,
            None,
        )
        .unwrap_err();
        assert!(
            format!("{e2:#}").contains("getzmqnotifications"),
            "got: {e2:#}"
        );

        drop(zmq_listener);
        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn zmq_topic_coverage_requires_hashblock_and_warns_on_optional_topics() {
        init_tracing();

        // All four topics present -> no error.
        let all = vec![
            sample_zmq_pub("tcp://127.0.0.1:28332"),
            ZmqNotification {
                notification_type: "pubrawblock".into(),
                address: "tcp://127.0.0.1:28332".into(),
                hwm: None,
            },
            ZmqNotification {
                notification_type: "pubrawtx".into(),
                address: "tcp://127.0.0.1:28332".into(),
                hwm: None,
            },
            ZmqNotification {
                notification_type: "pubsequence".into(),
                address: "tcp://127.0.0.1:28332".into(),
                hwm: None,
            },
        ];
        check_zmq_topic_coverage(&all).unwrap();
        warn_zmq_topic_coverage(&all);

        // Only `pubhashblock` -> optional topics warn but do not fail.
        check_zmq_topic_coverage(&[sample_zmq_pub("tcp://127.0.0.1:28332")]).unwrap();
        warn_zmq_topic_coverage(&[sample_zmq_pub("tcp://127.0.0.1:28332")]);

        // Missing `pubhashblock` (even with other topics) -> hard error naming the flag.
        let no_hashblock = vec![ZmqNotification {
            notification_type: "pubhashtx".into(),
            address: "tcp://127.0.0.1:28333".into(),
            hwm: None,
        }];
        let err = check_zmq_topic_coverage(&no_hashblock).unwrap_err();
        assert!(err.to_string().contains("-zmqpubhashblock"), "got: {err}");
        // The warn-only variant never aborts, even with nothing configured.
        warn_zmq_topic_coverage(&[]);
        warn_zmq_topic_coverage(&no_hashblock);
    }

    #[test]
    fn resolve_zmq_endpoint_handles_explicit_match_mismatch_and_auto_detect() {
        init_tracing();
        let pub_ = [sample_zmq_pub("tcp://0.0.0.0:28332")];

        // No `--zmq`: auto-detect and normalize the wildcard bind address.
        assert_eq!(
            resolve_zmq_endpoint_from_notifications(None, &pub_).unwrap(),
            "tcp://127.0.0.1:28332"
        );

        // Explicit `--zmq` with a matching port passes through verbatim.
        assert_eq!(
            resolve_zmq_endpoint_from_notifications(Some("tcp://127.0.0.1:28332"), &pub_).unwrap(),
            "tcp://127.0.0.1:28332"
        );
        // Explicit non-TCP endpoint with no port has nothing to disagree about.
        assert_eq!(
            resolve_zmq_endpoint_from_notifications(Some("ipc:///tmp/bidx.sock"), &pub_).unwrap(),
            "ipc:///tmp/bidx.sock"
        );

        // Explicit `--zmq` with the wrong port fails, naming the node's endpoint.
        let err =
            resolve_zmq_endpoint_from_notifications(Some("tcp://127.0.0.1:29999"), &pub_).unwrap_err();
        assert!(err.to_string().contains("ZMQ endpoint mismatch"), "got: {err}");

        // No `--zmq` and no advertised `pubhashblock` -> error.
        let err = resolve_zmq_endpoint_from_notifications(None, &[]).unwrap_err();
        assert!(
            err.to_string().contains("no `pubhashblock`"),
            "got: {err}"
        );

        // Explicit TCP `--zmq` with no advertised `pubhashblock` at all is a
        // mismatch (and must not panic indexing the empty publisher list).
        let err =
            resolve_zmq_endpoint_from_notifications(Some("tcp://127.0.0.1:28332"), &[]).unwrap_err();
        assert!(err.to_string().contains("ZMQ endpoint mismatch"), "got: {err}");
        // A non-TCP explicit endpoint is passed through even with no publishers.
        assert_eq!(
            resolve_zmq_endpoint_from_notifications(Some("ipc:///tmp/bidx.sock"), &[]).unwrap(),
            "ipc:///tmp/bidx.sock"
        );
    }
}
