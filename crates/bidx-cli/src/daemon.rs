//! `bidx run` — Unified Single-Command Daemon (Project 6).
//!
//! Coordinates the complete lifecycle of a production Bitcoin indexer + API server
//! inside a single binary process with zero race conditions or manual steps:
//!
//! 1. **Schema & Crash-Atomic Recovery**:
//!    - Idempotently initializes the ClickHouse schema (`init_schema`) including
//!      `_bidx_sync_state`.
//!    - Reconciles `UtxoStore::tip()` against `_bidx_sync_state` and
//!      `max_any_base_height()`. If a prior crash left half-committed ClickHouse
//!      rows above the last durable watermark (or above `UtxoStore::tip()`),
//!      auto-retracts `ClickHouse` from `recoverable_height + 1` before resuming!
//! 2. **Bulk Catch-Up (`blk*.dat` -> Direct `RowBinary` ClickHouse)**:
//!    - When the local index is behind on-disk `blk*.dat` by more than
//!      `BULK_HANDOFF_THRESHOLD` blocks (e.g. fresh initial sync), runs the
//!      parallel `run_parse` pipeline in `DirectRowBinary` mode straight into
//!      ClickHouse, exports the live UTXO snapshot, builds derived indexes +
//!      materialized views, and records `_bidx_sync_state` at the bulk tip.
//! 3. **Exact-Once Live Handoff + In-Memory Mempool + Serving API**:
//!    - Opens `UtxoStore::open_live` (with WAL + undo logs), constructs the
//!      shared `Arc<Mempool>`, `Arc<Service>` (with `Mempool`, `NodeClient`,
//!      and `UtxoStore` wired in!), and `Arc<SubscriptionBroker>`.
//!    - Spawns the HTTP/1.1 Esplora + JSON-RPC server, Prometheus/readiness ops
//!      listener, and stateful Electrum 1.4 TCP / TLS / WebSocket listeners.
//!    - Runs the live event loop:
//!      - Applies new blocks & handles reorgs via `LiveTracker::catch_up`,
//!        streaming rows through `LiveChWriter`, recording `_bidx_sync_state`
//!        watermarks, removing confirmed txs from `Mempool`, clearing stale
//!        HTTP cache entries (`svc.invalidate_cache_all()`), and pushing
//!        `blockchain.headers.subscribe` + `blockchain.scripthash.subscribe`
//!        notifications to all subscribed Electrum clients!
//!      - Synchronizes unconfirmed transactions via `Mempool::sync_with_node`,
//!        evicting touched HTTP cache prefixes (`svc.invalidate_cache_prefixes`)
//!        and pushing real-time `blockchain.scripthash.subscribe` deltas!

use crate::pipeline::{run_parse, ParseConfig, StreamChMode, StreamClickHouseConfig};
use anyhow::{Context, Result};
use bidx_core::Network;
use bidx_live::{
    LiveTracker, Mempool, MempoolUpdate, NodeClient, RpcConfig, SequenceKind, TrackerConfig,
    TrackerEvent, ZmqConfig, ZmqEnvelope, ZmqEvent, ZmqSubscriber,
};
use bidx_loader::{live_insert::LiveChWriter, schema::IndexProfile, ChConfig, ChLoader};
use bidx_parser::{
    apply_rev_undo_to_block, build_rev_height_index, parse_block_full_into,
    read_xor_key_from_dir, BlkFile, RevFile,
};
use bidx_serve::config::Config as ServeConfig;
use bidx_serve::electrum_server::{spawn_electrum_listeners, SubscriptionBroker};
use bidx_serve::server::{serve_until, ServerOptions};
use bidx_serve::service::Service;
use bidx_serve::shutdown::{self, Shutdown};
use bidx_store::{
    manifest_path, read_manifest, ManifestStatus, StoreManifest, UtxoStore,
};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tracing::{info, warn};

/// Minimum gap between stored UTXO tip and on-disk `blk*.dat` tip that triggers
/// the parallel `DirectRowBinary` bulk pipeline before switching to live RPC mode.
pub const BULK_HANDOFF_THRESHOLD: u32 = 64;

/// Snapshot-assisted live UTXO handoff for parallel rev-file bulk ingest.
///
/// The snapshot must be based on a block in our local canonical index. We
/// import it into the live-mode store, then replay the local canonical suffix
/// `[base_height + 1, disk_tip]` with undo logging enabled. This preserves the
/// same final UTXO state and undo records as a normal live/apply path.
fn bootstrap_live_utxo_from_snapshot(
    node: &NodeClient,
    blocks_dir: &Path,
    utxo_dir: &Path,
    network: Network,
    chain: &bidx_core::ChainIndex,
    disk_tip: u32,
) -> Result<bool> {
    let t0 = Instant::now();
    // Never merge a snapshot into a pre-existing store. `reconcile_startup_state`
    // treats a valid CURRENT as authoritative; if it exists the daemon would
    // not be starting from genesis anyway. A stale directory without CURRENT
    // is safe to replace.
    if utxo_dir.join("CURRENT").exists() {
        warn!("UTXO store already exists; skipping snapshot handoff");
        return Ok(false);
    }
    let parent = utxo_dir
        .parent()
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    // `dumptxoutset` resolves a relative output path against Bitcoin Core's
    // datadir, while bidx opens it relative to its own cwd. With a custom
    // `datadir` those differ, so send Core an absolute path.
    let parent = if parent.is_absolute() {
        parent
    } else {
        std::env::current_dir()
            .context("resolve current directory for snapshot staging")?
            .join(parent)
    };
    std::fs::create_dir_all(&parent)
        .with_context(|| format!("create snapshot staging dir {}", parent.display()))?;
    let nonce = format!(
        "{}-{}",
        std::process::id(),
        std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_nanos()
    );
    let snapshot_path = parent.join(format!(".bidx-utxo-snapshot-{nonce}.dat"));
    let staging_dir = parent.join(format!(".bidx-utxo-stage-{nonce}"));
    let _ = std::fs::remove_file(&snapshot_path);
    let _ = std::fs::remove_dir_all(&staging_dir);

    let result = (|| -> Result<bool> {
        info!(
            snapshot_path = %snapshot_path.display(),
            disk_tip,
            "starting Bitcoin Core dumptxoutset for snapshot-assisted UTXO handoff"
        );
        let meta = node
            .dump_tx_outset(&snapshot_path)
            .context("Bitcoin Core dumptxoutset failed")?;
        info!(
            snapshot_path = %snapshot_path.display(),
            base_height = meta.base_height,
            base_hash = %meta.base_hash,
            coins_written = meta.coins_written,
            "Bitcoin Core dumptxoutset returned snapshot metadata"
        );
        let base_hash = bidx_core::Hash32::from_hex(&meta.base_hash)
            .map_err(|e| anyhow::anyhow!("snapshot base_hash is invalid hex: {e}"))?;
        let Some(&base_height) = chain.hash_to_height.get(&base_hash) else {
            warn!(
                base_hash = %meta.base_hash,
                "UTXO snapshot base is not in local blk chain; falling back to sharded UTXO build"
            );
            return Ok(false);
        };
        if base_height > disk_tip {
            warn!(
                base_height,
                disk_tip, "UTXO snapshot is ahead of local blk tip; falling back"
            );
            return Ok(false);
        }
        // A snapshot at/near genesis would make the serial tail replay as
        // expensive as the path we are trying to avoid.
        if disk_tip.saturating_sub(base_height) > 10_000 {
            warn!(
                base_height,
                disk_tip, "UTXO snapshot tail is too long; falling back"
            );
            return Ok(false);
        }

        std::fs::create_dir_all(&staging_dir)
            .with_context(|| format!("create staging UTXO dir {}", staging_dir.display()))?;
        let store =
            UtxoStore::open_live(&staging_dir).context("open staging UTXO store for snapshot")?;
        let stats = bidx_store::load_snapshot_into_utxo_store(
            &snapshot_path,
            &store,
            Some(network.magic_bytes()),
            |h| {
                chain
                    .hash_to_height
                    .get(h)
                    .copied()
                    .ok_or_else(|| "snapshot base hash not in local chain".to_string())
            },
        )
        .with_context(|| {
            format!(
                "import UTXO snapshot {} into live store",
                snapshot_path.display()
            )
        })?;

        // Replay only the canonical suffix after the snapshot base. This keeps
        // undo records available for reorg handling while avoiding a full
        // chain replay through RocksDB.
        let xor_key = read_xor_key_from_dir(blocks_dir);
        let mut blk_cache: std::collections::HashMap<u32, BlkFile> = Default::default();
        let mut rev_cache: std::collections::HashMap<u32, RevFile> = Default::default();
        let rev_idx = build_rev_height_index(blocks_dir, chain)
            .context("build rev index for snapshot tail replay")?;
        let mut block = bidx_parser::FullBlock::default();
        for h in (base_height + 1)..=disk_tip {
            let loc = chain
                .by_height
                .get(h as usize)
                .with_context(|| format!("missing local block location at height {h}"))?;
            let blk = match blk_cache.entry(loc.file_id) {
                std::collections::hash_map::Entry::Vacant(v) => v.insert(BlkFile::open_with_key(
                    &blocks_dir.join(format!("blk{:05}.dat", loc.file_id)),
                    loc.file_id,
                    xor_key,
                )?),
                std::collections::hash_map::Entry::Occupied(o) => o.into_mut(),
            };
            let payload = blk.block_bytes(loc)?;
            let header = bidx_core::BlockHeader::parse(
                payload[..80]
                    .try_into()
                    .context("short block header during snapshot tail replay")?,
            );
            let hash = chain.block_hashes[h as usize];
            block.clear_keep_capacity();
            parse_block_full_into(
                payload,
                h,
                hash,
                &header,
                bidx_parser::ParseOptions::default(),
                &mut block,
            )?;
            let rev_loc = rev_idx
                .get(h as usize)
                .and_then(|x| *x)
                .with_context(|| format!("missing rev undo record for tail replay height {h}"))?;
            let rev = match rev_cache.entry(rev_loc.file_id) {
                std::collections::hash_map::Entry::Vacant(v) => v.insert(RevFile::open_with_key(
                    &blocks_dir.join(format!("rev{:05}.dat", rev_loc.file_id)),
                    rev_loc.file_id,
                    xor_key,
                )?),
                std::collections::hash_map::Entry::Occupied(o) => o.into_mut(),
            };
            let (undo_bytes, checksum) = rev.undo_slice(&rev_loc)?;
            if !RevFile::verify_checksum(&header.prev_hash, undo_bytes, &checksum) {
                anyhow::bail!("rev checksum mismatch at tail replay height {h}");
            }
            apply_rev_undo_to_block(&mut block, undo_bytes)
                .with_context(|| format!("apply rev undo during tail replay at height {h}"))?;
            store
                .apply_block_in_place(
                    h,
                    &mut block.block_row,
                    &mut block.txs,
                    &mut block.inputs,
                    &block.outputs,
                )
                .with_context(|| format!("replay block {h} into snapshot UTXO store"))?;
            store
                .set_tip(&bidx_store::TipState { height: h, hash })
                .with_context(|| format!("set snapshot replay tip {h}"))?;
        }
        store.flush()?;
        drop(store);
        info!(
            base_height = stats.base_height,
            disk_tip,
            tail_blocks = disk_tip.saturating_sub(base_height),
            coins = stats.coins_imported,
            elapsed_ms = t0.elapsed().as_millis() as u64,
            "snapshot-assisted UTXO handoff ready"
        );
        Ok(true)
    })();

    let _ = std::fs::remove_file(&snapshot_path);
    match result {
        Ok(true) => {
            if utxo_dir.exists() {
                let _ = std::fs::remove_dir_all(utxo_dir);
            }
            if let Err(e) = std::fs::rename(&staging_dir, utxo_dir) {
                let _ = std::fs::remove_dir_all(&staging_dir);
                return Err(e).with_context(|| {
                    format!(
                        "move staged UTXO store {} -> {}",
                        staging_dir.display(),
                        utxo_dir.display()
                    )
                });
            }
            Ok(true)
        }
        other => {
            let _ = std::fs::remove_dir_all(&staging_dir);
            other
        }
    }
}

/// Configuration for the unified `bidx run` daemon.
pub struct DaemonConfig {
    pub blocks_dir: PathBuf,
    pub utxo_dir: PathBuf,
    pub rpc: RpcConfig,
    pub zmq_endpoint: Option<String>,
    pub ch: ChConfig,
    pub serve_cfg: ServeConfig,
    pub network: Network,
    pub index_profile: IndexProfile,
    pub threads: Option<usize>,
    pub block_cache_mb: Option<usize>,
    pub utxo_cache_mb: Option<usize>,
    /// Hard total memory budget for this `bidx run` process in MiB, overriding
    /// the auto co-resident profile (bitcoind + ClickHouse reserve).
    pub memory_budget_mb: Option<u64>,
    pub capture_witness: bool,
    pub max_reorg_depth: u32,
    pub skip_preflight: bool,
    pub skip_disk_check: bool,
    /// Interval between mempool reconciliations (`getrawmempool`).
    pub mempool_poll_interval: Duration,
    /// Optional bound on live loop iterations (used by deterministic integration
    /// tests; `None` runs until `Shutdown::is_stopping()`).
    pub max_live_ticks: Option<usize>,
    /// When set, `bidx run` auto-starts a local ClickHouse via `docker compose`
    /// when it is unreachable at startup (`--start-clickhouse`).
    pub clickhouse_autostart: Option<crate::clickhouse::StartOptions>,
}

/// Test convenience wrapper defaulting to mainnet manifest validation.
#[cfg(test)]
fn reconcile_startup_state(loader: &ChLoader, utxo_path: &Path) -> Result<Option<u32>> {
    reconcile_startup_state_for_network(loader, utxo_path, Network::Mainnet)
}

/// Reconcile ClickHouse's `_bidx_sync_state` and base-table heights against
/// `utxo_tip` at daemon startup, retracting any half-committed ClickHouse rows
/// left behind by an unclean shutdown or crash.
///
/// Returns the verified canonical resume height (`None` when starting from scratch).

/// [`reconcile_startup_state`] with explicit network validation for the
/// cross-store manifest.
pub fn reconcile_startup_state_for_network(
    loader: &ChLoader,
    utxo_path: &Path,
    network: Network,
) -> Result<Option<u32>> {
    let t0 = Instant::now();
    let manifest = match read_manifest(&manifest_path(utxo_path))
        .context("read cross-store recovery manifest")?
    {
        ManifestStatus::Missing => None,
        ManifestStatus::Corrupt(reason) => {
            warn!(%reason, "ignoring corrupt cross-store recovery manifest");
            None
        }
        ManifestStatus::Valid(m) if m.network_magic != network.magic_bytes() => {
            anyhow::bail!(
                "cross-store recovery manifest network magic {:?} does not match configured network {:?}",
                m.network_magic,
                network.magic_bytes()
            );
        }
        ManifestStatus::Valid(m) => Some(m),
    };

    let utxo_tip = if utxo_path.exists() && utxo_path.join("CURRENT").exists() {
        let store = UtxoStore::open_live(utxo_path).context("open UTXO store for reconciliation")?;
        store.tip()?
    } else {
        None
    };

    let ch_watermark = loader
        .read_sync_watermark()
        .context("read ClickHouse _bidx_sync_state watermark")?;
    let ch_max_base = loader
        .max_any_base_height()
        .context("query ClickHouse max base height")?;

    if let Some(m) = manifest {
        if let Some(tip) = utxo_tip {
            if tip.height == m.utxo_height && tip.hash != m.utxo_hash {
                anyhow::bail!(
                    "UTXO tip hash {} at height {} differs from recovery manifest hash {}",
                    tip.hash,
                    tip.height,
                    m.utxo_hash
                );
            }
        }
        if let Some((wm_h, wm_hash)) = ch_watermark {
            if wm_h == m.ch_height && wm_hash != *m.ch_hash.as_bytes() {
                anyhow::bail!(
                    "ClickHouse watermark hash at height {wm_h} differs from recovery manifest"
                );
            }
        }
        match (utxo_tip, ch_watermark) {
            (Some(tip), Some((wm_h, _)))
                if tip.height < m.utxo_height || wm_h < m.ch_height =>
            {
                warn!(
                    manifest_utxo_height = m.utxo_height,
                    utxo_height = tip.height,
                    manifest_ch_height = m.ch_height,
                    ch_watermark = wm_h,
                    "store state is behind the recovery manifest; reconciling to the highest durable point"
                );
            }
            _ => {}
        }
    }

    if matches!((utxo_tip, ch_watermark, ch_max_base), (None, _, None)) {
        match std::fs::remove_file(manifest_path(utxo_path)) {
            Ok(()) => {}
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => {}
            Err(e) => return Err(e).context("remove stale cross-store recovery manifest"),
        }
    }

    let res = match (utxo_tip, ch_watermark, ch_max_base) {
        (None, _, Some(max_h)) => {
            warn!(
                max_ch_height = max_h,
                "UTXO store is empty but ClickHouse has rows up to {max_h}; retracting ClickHouse from 0"
            );
            loader.retract_from(0)?;
            let _ = std::fs::remove_file(manifest_path(utxo_path));
            Ok(None)
        }
        (None, _, None) => Ok(None),
        (Some(utip), wm, max_base) => {
            // Effective durable height cannot exceed `utip.height`, and if `_bidx_sync_state`
            // recorded a lower watermark (crash mid-flush), retract down to `wm_h + 1`?
            // Wait: if `utip.height > wm_h`, `LiveTracker` already committed `utip` to RocksDB
            // BEFORE ClickHouse finished flushing `utip.height`! Disconnecting RocksDB back to
            // `wm_h` via the undo log AND retracting ClickHouse from `wm_h + 1` restores exact
            // parity across BOTH stores!
            let target_height = match wm {
                Some((wm_h, _)) if wm_h < utip.height => {
                    warn!(
                        utxo_height = utip.height,
                        ch_watermark = wm_h,
                        "crash recovery: UTXO tip ahead of ClickHouse watermark; rolling UTXO undo log back to {wm_h}"
                    );
                    let store = UtxoStore::open_live(utxo_path)?;
                    let mut cur = utip.height;
                    while cur > wm_h {
                        store.disconnect_block(cur)?;
                        cur -= 1;
                    }
                    if let Some((_, wm_hash)) = wm {
                        store.set_tip(&bidx_store::TipState {
                            height: wm_h,
                            hash: bidx_core::Hash32(wm_hash),
                        })?;
                    }
                    wm_h
                }
                _ => utip.height,
            };

            if let Some(max_h) = max_base {
                if max_h > target_height {
                    let retract_floor = target_height + 1;
                    warn!(
                        max_ch_height = max_h,
                        target_height,
                        "crash recovery: retracting half-committed ClickHouse rows >= {retract_floor}"
                    );
                    loader.retract_from(retract_floor)?;
                }
            }
            Ok(Some(target_height))
        }
    };
    if let Ok(ref resumed) = res {
        let utxo_tip_now = if utxo_path.exists() && utxo_path.join("CURRENT").exists() {
            UtxoStore::open_live(utxo_path)
                .ok()
                .and_then(|s| s.tip().ok().flatten())
        } else {
            None
        };
        let ch_watermark_now = loader.read_sync_watermark()?;
        match (utxo_tip_now, ch_watermark_now) {
            (Some(tip), Some((wm_h, wm_hash))) => {
                let manifest = StoreManifest::new(
                    network.magic_bytes(),
                    tip.height,
                    tip.hash,
                    wm_h,
                    bidx_core::Hash32::from_bytes(wm_hash),
                    loader.max_any_base_height().ok().flatten(),
                );
                manifest
                    .write_atomic(&manifest_path(utxo_path))
                    .context("persist cross-store recovery manifest")?;
            }
            _ => {}
        }
        info!(
            resumed_height = ?resumed,
            elapsed_ms = t0.elapsed().as_millis() as u64,
            "startup state reconciliation complete"
        );
    }
    res
}

/// Record the cross-store checkpoint after a durable block commit.
fn write_store_manifest(
    utxo: &UtxoStore,
    network: Network,
    ch_height: u32,
    ch_hash: &bidx_core::Hash32,
    ch_max_base: Option<u32>,
) -> Result<()> {
    let Some(tip) = utxo.tip()? else {
        return Ok(());
    };
    let manifest = StoreManifest::new(
        network.magic_bytes(),
        tip.height,
        tip.hash,
        ch_height,
        *ch_hash,
        ch_max_base,
    );
    manifest
        .write_atomic(&manifest_path(utxo.path()))
        .context("persist cross-store recovery manifest")?;
    Ok(())
}

/// Refresh the manifest after a reorg/disconnect-only cycle.
fn rewrite_manifest_after_disconnect(
    utxo: &UtxoStore,
    loader: &ChLoader,
    network: Network,
) -> Result<()> {
    let Some(tip) = utxo.tip()? else {
        return Ok(());
    };
    loader
        .record_sync_watermark(tip.height, tip.hash.as_bytes())
        .context("lower ClickHouse watermark after reorg")?;
    write_store_manifest(
        utxo,
        network,
        tip.height,
        &tip.hash,
        loader.max_any_base_height().ok().flatten(),
    )
}

/// Convert a wire-order 80-byte raw block header (reconstructed from `BlockRow`)
/// into 160-char hex for `blockchain.headers.subscribe` push notifications.
pub fn block_row_header_hex(b: &bidx_core::BlockRow) -> String {
    let mut hdr = [0u8; 80];
    hdr[0..4].copy_from_slice(&b.version.to_le_bytes());
    hdr[4..36].copy_from_slice(&b.prev_hash);
    hdr[36..68].copy_from_slice(&b.merkle_root);
    hdr[68..72].copy_from_slice(&b.time.to_le_bytes());
    hdr[72..76].copy_from_slice(&b.bits.to_le_bytes());
    hdr[76..80].copy_from_slice(&b.nonce.to_le_bytes());
    bidx_serve::store::to_hex(&hdr)
}

/// Build the list of HTTP response-cache key prefixes to evict when `update`
/// mutates the mempool (or when a block confirms transactions).
pub fn cache_prefixes_for_mempool_update(
    network: Network,
    update: &MempoolUpdate,
) -> Vec<String> {
    if update.added_txids.is_empty() && update.removed_txids.is_empty() {
        return Vec::new();
    }
    let mut prefixes = Vec::with_capacity(
        2 + update.added_txids.len()
            + update.removed_txids.len()
            + update.touched_scripthashes.len()
            + update.touched_addresses.len() * 2,
    );
    prefixes.push("/mempool".to_string());
    prefixes.push("/fee-estimates".to_string());

    for txid in update.added_txids.iter().chain(update.removed_txids.iter()) {
        let mut rev = *txid;
        rev.reverse();
        prefixes.push(format!("/tx/{}", bidx_serve::store::to_hex(&rev)));
    }
    for sh in &update.touched_scripthashes {
        let sh_hex = bidx_serve::store::to_hex(sh);
        prefixes.push(format!("/scripthash/{sh_hex}"));
    }
    for addr_hash in &update.touched_addresses {
        for st in [2u8, 3, 4, 5, 6] {
            if let Some(addr_str) = bidx_serve::address::render_address(network, st, addr_hash) {
                prefixes.push(format!("/address/{addr_str}"));
            }
        }
    }
    prefixes
}

/// Reconstruct forward `SHA256(scriptPubKey)` scripthashes for all standard outputs
/// and spent inputs in a `FullBlock` so subscribed Electrum clients receive instant
/// `blockchain.scripthash.subscribe` notifications on block confirmation!
pub fn collect_block_scripthashes(block: &bidx_parser::FullBlock) -> Vec<[u8; 32]> {
    let mut set = rustc_hash::FxHashSet::default();
    let push_std = |st: u8, ah: &[u8; 32], out: &mut rustc_hash::FxHashSet<[u8; 32]>| {
        if let Some(sh) = bidx_serve::address::scripthash_of(st, ah) {
            out.insert(sh);
        }
    };

    for o in &block.outputs {
        push_std(o.script_type, &o.address_hash, &mut set);
    }
    for i in &block.inputs {
        if !i.is_coinbase {
            push_std(i.spent_script_type, &i.spent_address_hash, &mut set);
        }
    }
    set.into_iter().collect()
}

/// Execute the unified `bidx run` daemon with customisable `NodeClient` factory
/// so full bulk->live->mempool->serve->push flows can be integration-tested
/// hermetically without external sockets or a real `bitcoind`.
pub fn run_daemon(cfg: DaemonConfig) -> Result<()> {
    run_daemon_with_clients(
        cfg,
        |rpc| NodeClient::new(rpc.clone()).context("connect Bitcoin Core RPC"),
        None,
    )
}

pub fn run_daemon_with_clients<F>(
    cfg: DaemonConfig,
    make_node: F,
    injected_service_store: Option<Arc<bidx_serve::store::Store>>,
) -> Result<()>
where
    F: Fn(&RpcConfig) -> Result<NodeClient>,
{
    if !cfg.skip_preflight {
        crate::preflight::check_and_raise_nofile()?;
    }

    // `bidx run` always tracks the tip over ZMQ (unlike `bidx live`, it has no
    // no-ZMQ RPC-poll fallback for block arrival), so verify Bitcoin Core
    // publishes every topic the subscriber needs and auto-resolve the endpoint
    // from `getzmqnotifications` when `--zmq` was omitted. Done before any
    // ClickHouse/schema work so a misconfigured node fails fast.
    let resolved_zmq = if cfg.skip_preflight {
        cfg.zmq_endpoint.clone()
    } else {
        let zmq_node = make_node(&cfg.rpc)?;
        let notifications = zmq_node.get_zmq_notifications().with_context(|| {
            format!(
                "failed to query `getzmqnotifications` from Bitcoin Core at '{}' — \
                 ensure `bitcoind` is running with `server=1` and ZMQ support, started with \
                 `-zmqpubhashblock=...`",
                cfg.rpc.url
            )
        })?;
        crate::preflight::check_zmq_topic_coverage(&notifications)
            .context("Bitcoin Core ZMQ pre-flight failed")?;
        let ep = crate::preflight::resolve_zmq_endpoint_from_notifications(
            cfg.zmq_endpoint.as_deref(),
            &notifications,
        )
        .context("Bitcoin Core ZMQ pre-flight failed")?;
        crate::preflight::verify_zmq_tcp_reachable(&ep, Duration::from_secs(3))?;
        info!(endpoint = %ep, "Bitcoin Core ZMQ pre-flight OK");
        Some(ep)
    };

    let loader = ChLoader::new(cfg.ch.clone()).context("init ClickHouse loader")?;
    if let Some(opts) = &cfg.clickhouse_autostart {
        let mut probe = || {
            loader
                .check_connectivity()
                .map_err(|e| format!("{e}"))
        };
        let cwd = std::env::current_dir().unwrap_or_else(|_| PathBuf::from("."));
        crate::clickhouse::ensure_clickhouse(&cwd, &mut probe, opts)
            .context("auto-start ClickHouse (`--start-clickhouse`)")?;
    } else if !cfg.skip_preflight {
        crate::preflight::check_clickhouse_connectivity(&loader)?;
    }
    info!(db = %cfg.ch.database, "ensuring ClickHouse schema & _bidx_sync_state");
    loader
        .init_schema_with_profile(cfg.index_profile)
        .context("initialize ClickHouse schema")?;

    // Step 1: Crash-atomic reconciliation between UtxoStore and ClickHouse.
    let resumed_height =
        reconcile_startup_state_for_network(&loader, &cfg.utxo_dir, cfg.network)?;

    // Step 2: Check whether on-disk `blk*.dat` files exist and are far enough
    // ahead to warrant running the parallel bulk `DirectRowBinary` ingest pass.
    if cfg.blocks_dir.is_dir() {
        let header_cache_path = cfg.blocks_dir.join(".bidx-header-cache.bin");
        if let Ok((chain_idx, _)) =
            bidx_parser::build_chain_index_cached(&cfg.blocks_dir, &header_cache_path)
        {
            if let Some(disk_tip) = chain_idx.tip_height() {
                let next_start = resumed_height.map(|h| h + 1).unwrap_or(0);
                if disk_tip >= next_start
                    && (next_start == 0 || disk_tip - next_start >= BULK_HANDOFF_THRESHOLD)
                {
                    let t_bulk = Instant::now();
                    info!(
                        start = next_start,
                        disk_tip,
                        "running parallel DirectRowBinary bulk sync before live handoff"
                    );
                    // Fast path: if local rev files are complete and Core can
                    // provide a snapshot aligned to this blk chain, use the
                    // parallel rev-file partitioned ingest for ClickHouse while
                    // bootstrapping the live UTXO store from the snapshot. Any
                    // snapshot/coverage mismatch falls back to the established
                    // sharded-UTXO path, which remains the correctness baseline.
                    // Build the rev index once and hand it to `run_parse` so
                    // the bulk phase does not re-scan every blk/rev pair.
                    let rev_index = match build_rev_height_index(&cfg.blocks_dir, &chain_idx) {
                        Ok(rev_idx)
                            if rev_idx.len() == chain_idx.by_height.len()
                                && rev_idx
                                    .iter()
                                    .enumerate()
                                    .all(|(h, r)| h == 0 || r.is_some()) =>
                        {
                            Some(Arc::new(rev_idx))
                        }
                        Ok(_) => {
                            info!("rev*.dat coverage incomplete; using sharded UTXO bulk path");
                            None
                        }
                        Err(e) => {
                            warn!("rev*.dat index unavailable ({e}); using sharded UTXO bulk path");
                            None
                        }
                    };
                    let use_rev = rev_index.is_some();
                    let mut chain_idx = chain_idx;
                    let mut used_rev = false;
                    // The snapshot handoff needs hash -> height to recognize
                    // Core's snapshot base, so do it BEFORE dropping the hash
                    // index for the bulk parser.
                    if use_rev && next_start == 0 {
                        match bootstrap_live_utxo_from_snapshot(
                            &make_node(&cfg.rpc)?,
                            &cfg.blocks_dir,
                            &cfg.utxo_dir,
                            cfg.network,
                            &chain_idx,
                            disk_tip,
                        ) {
                            Ok(true) => used_rev = true,
                            Ok(false) => {}
                            Err(e) => warn!(
                                "snapshot-assisted rev-file handoff unavailable ({e:#}); using sharded UTXO bulk path"
                            ),
                        }
                    }
                    // `run_parse` only needs the dense height index; the
                    // daemon's rev-coverage and snapshot checks above are done.
                    chain_idx.drop_hash_index();
                    let chain_idx = Arc::new(chain_idx);
                    let parse_cfg = ParseConfig {
                        blocks_dir: cfg.blocks_dir.clone(),
                        out: PathBuf::new(),
                        utxo: cfg.utxo_dir.clone(),
                        start: next_start,
                        end: Some(disk_tip + 1),
                        blocks_per_part: 10_000,
                        threads: cfg.threads,
                        rpc_url: Some(cfg.rpc.url.clone()),
                        rpc_cookie: cfg.rpc.cookie_path.clone(),
                        skip_disk_check: cfg.skip_disk_check,
                        skip_preflight: cfg.skip_preflight,
                        checkpoint_file: None,
                        network: Some(cfg.network),
                        orphan_blocks: None,
                        rpc_transport: None,
                        capture_witness: cfg.capture_witness,
                        block_cache_mb: cfg.block_cache_mb,
                        utxo_cache_mb: cfg.utxo_cache_mb,
                        memory_budget_mb: cfg.memory_budget_mb,
                        stats_interval: 100_000,
                        stream_clickhouse: Some(StreamClickHouseConfig {
                            loader: loader.clone(),
                            mode: StreamChMode::DirectRowBinary,
                            profile: cfg.index_profile,
                        }),
                        use_rev_files: used_rev,
                        sharded_utxo: !used_rev,
                        flat_utxo: false,
                        partition_workers: None,
                        prebuilt_utxo_export: used_rev.then(|| cfg.utxo_dir.clone()),
                        prebuilt_chain_index: Some(chain_idx),
                        prebuilt_rev_index: rev_index,
                    };
                    run_parse(parse_cfg).context("bulk parse phase failed")?;

                    // Record `_bidx_sync_state` watermark at the bulk tip!
                    let store = UtxoStore::open_live(&cfg.utxo_dir)?;
                    if let Some(tip) = store.tip()? {
                        loader.record_sync_watermark(tip.height, tip.hash.as_bytes())?;
                        write_store_manifest(
                            &store,
                            cfg.network,
                            tip.height,
                            &tip.hash,
                            Some(tip.height),
                        )?;
                    } else if !used_rev {
                        return Err(anyhow::anyhow!(
                            "bulk UTXO store has no tip after sharded ingest"
                        ));
                    }
                    info!(
                        start = next_start,
                        disk_tip,
                        elapsed_ms = t_bulk.elapsed().as_millis() as u64,
                        "bulk sync phase complete; handing off to live daemon"
                    );
                }
            }
        }
    }

    // Step 3: Open live UTXO store (WAL + undo log), shared Mempool, and NodeClients.
    std::fs::create_dir_all(&cfg.utxo_dir)
        .with_context(|| format!("create utxo dir {}", cfg.utxo_dir.display()))?;
    let utxo = Arc::new(UtxoStore::open_live(&cfg.utxo_dir)?);
    let mempool = Arc::new(Mempool::new());
    let tracker_node = make_node(&cfg.rpc)?;
    let mempool_node = make_node(&cfg.rpc)?;
    let serve_node = Arc::new(make_node(&cfg.rpc)?);

    // Assemble `Service` with `mempool`, `serve_node`, and `utxo` attached!
    let base_svc = match injected_service_store {
        Some(store) => {
            let tenants: Vec<&str> = cfg
                .serve_cfg
                .auth
                .keys
                .iter()
                .map(|k| k.name.as_str())
                .collect();
            let metrics = Arc::new(bidx_serve::metrics::Metrics::with_tenants(&tenants));
            let health = Arc::new(bidx_serve::health::Health::new());
            Arc::new(Service::new(
                store,
                Arc::new(cfg.serve_cfg.clone()),
                metrics,
                health,
            ))
        }
        None => crate::serve::build_service(cfg.serve_cfg.clone())?,
    };
    let utxo_lookup: Arc<dyn bidx_live::PrevoutLookup> = utxo.clone();
    let raw_chain = base_svc
        .raw_chain
        .clone()
        .or_else(|| Some(Arc::new(bidx_serve::raw_chain::RawChainReader::open(&cfg.blocks_dir))));
    let headers_table = base_svc
        .headers
        .clone()
        .unwrap_or_else(|| Arc::new(bidx_serve::headers_table::DenseHeaderTable::new()));
    let t_hdr_sync = Instant::now();
    let _ = headers_table.sync_from_store(&base_svc.store);
    info!(
        elapsed_ms = t_hdr_sync.elapsed().as_millis() as u64,
        "synced in-memory DenseHeaderTable from ClickHouse"
    );
    let txid_cache = base_svc
        .txid_cache
        .clone()
        .unwrap_or_else(|| Arc::new(bidx_serve::headers_table::BlockTxidCache::default()));
    let broker = Arc::new(SubscriptionBroker::new(
        cfg.serve_cfg.electrum_server.max_clients,
        cfg.serve_cfg.electrum_server.max_subs_per_client,
    ));
    let service = Arc::new(
        Service::new(
            base_svc.store.clone(),
            base_svc.cfg.clone(),
            base_svc.metrics.clone(),
            base_svc.health.clone(),
        )
        .with_mempool(Some(mempool.clone()))
        .with_node(Some(serve_node))
        .with_utxo(Some(utxo_lookup))
        .with_raw_chain(raw_chain)
        .with_headers(Some(headers_table))
        .with_txid_cache(Some(txid_cache))
        .with_broker(Some(broker.clone())),
    );
    service.refresh_health();

    let stop = Arc::new(Shutdown::new());
    if cfg.max_live_ticks.is_none() {
        shutdown::install_signal_handlers().context("install signal handlers")?;
        let (stop_sig, svc_sig) = (stop.clone(), service.clone());
        let drain_delay = Duration::from_secs(cfg.serve_cfg.server.drain_delay_secs);
        // coverage-exempt — signal watcher blocks until SIGINT/SIGTERM in production runs
        std::thread::spawn(move || {
            shutdown::wait_for_signal(Duration::from_millis(100));
            stop_sig.drain(&svc_sig.health, &svc_sig.metrics, drain_delay);
        });
    }

    // Spawn Ops HTTP listener (`/metrics`, `/healthz`, `/readyz`), Main HTTP API
    // listener (Esplora + Electrum HTTP), and Stateful Electrum TCP/TLS/WS listeners!
    let mut bg_threads = Vec::new();
    let ops_stop = Arc::new(Shutdown::new());
    if let Ok(ops_listener) = TcpListenerBind(&cfg.serve_cfg.metrics_addr) {
        let local = ops_listener.local_addr()?;
        ops_stop.register(local);
        info!("daemon metrics/health listening on {local}");
        let svc_ops = service.clone();
        let o_stop = ops_stop.clone();
        bg_threads.push(std::thread::spawn(move || {
            let _ = serve_until(ops_listener, svc_ops, ServerOptions::ops(), o_stop);
        }));
    }

    let api_listener = TcpListenerBind(&cfg.serve_cfg.api_addr)
        .with_context(|| format!("bind api_addr {}", cfg.serve_cfg.api_addr))?;
    let api_local = api_listener.local_addr()?;
    stop.register(api_local);
    info!("daemon Esplora + JSON-RPC HTTP listening on {api_local}");
    {
        let svc_api = service.clone();
        let api_stop = stop.clone();
        let opts = ServerOptions::from(&cfg.serve_cfg.server);
        bg_threads.push(std::thread::spawn(move || {
            let _ = serve_until(api_listener, svc_api, opts, api_stop);
        }));
    }

    let electrum_handle = spawn_electrum_listeners(service.clone(), broker.clone(), stop.clone())
        .map_err(|e| anyhow::anyhow!("{e}"))?;

    // ZMQ subscriber for sub-millisecond new-block wakeups (`resolved_zmq` is
    // `Some` unless `--skip-preflight` was passed with no `--zmq`).
    let zmq = match &resolved_zmq {
        Some(ep) => Some(ZmqSubscriber::connect(&ZmqConfig::all_topics(ep.clone()))?),
        None => None,
    };

    let tracker = LiveTracker::new(
        tracker_node,
        None,
        utxo.clone(),
        TrackerConfig {
            max_reorg_depth: cfg.max_reorg_depth,
            capture_witness: cfg.capture_witness,
        },
    );

    let mut ch_writer = LiveChWriter::open_transport(
        &cfg.ch,
        loader.transport(),
        cfg.capture_witness,
    )
    .context("open live ClickHouse writer")?;
    let mut seen_addresses: rustc_hash::FxHashSet<(u8, [u8; 32])> =
        rustc_hash::FxHashSet::default();

    // Run initial catch-up + initial mempool sync immediately!
    run_one_sync_cycle(
        &tracker,
        &loader,
        &mut ch_writer,
        &mut seen_addresses,
        &mempool,
        &mempool_node,
        &utxo,
        &service,
        &broker,
        cfg.network,
    )?;

    let mut ticks = 0usize;
    let mut last_mempool_sync = Instant::now();
    while !stop.is_stopping() {
        if let Some(max_t) = cfg.max_live_ticks {
            if ticks >= max_t {
                break;
            }
        }
        ticks += 1;

        // Wait briefly on ZMQ (if configured) or sleep `min(mempool_poll_interval, 250ms)`.
        match &zmq {
            Some(z) => match z.recv_event_timeout(200) {
                Ok(Some(env)) => {
                    if let Err(e) = handle_zmq_envelope(
                        env,
                        &tracker,
                        &loader,
                        &mut ch_writer,
                        &mut seen_addresses,
                        &mempool,
                        &mempool_node,
                        &utxo,
                        &service,
                        &broker,
                        cfg.network,
                    ) {
                        warn!(error = %e, "zmq live event handler error");
                    }
                }
                Ok(None) => {}
                Err(e) => warn!(error = %e, "zmq recv_event_timeout error"),
            },
            None => {
                std::thread::sleep(cfg.mempool_poll_interval.min(Duration::from_millis(200)));
                if stop.is_stopping() {
                    break;
                }
                if let Err(e) = catch_up_blocks_and_notify(
                    &tracker,
                    &utxo,
                    &loader,
                    &mut ch_writer,
                    &mut seen_addresses,
                    &mempool,
                    &service,
                    &broker,
                    cfg.network,
                ) {
                    warn!(error = %e, "live block catch_up error");
                }
            }
        }

        if stop.is_stopping() {
            break;
        }

        // When ZMQ is active without sequence gaps, mempool events (`rawtx`, `sequence 'A'/'R'`)
        // stream in real time with zero RPC; run periodic `sync_with_node` only as a slower
        // anti-entropy sweep (`max(mempool_poll_interval, 60s)`), or every `mempool_poll_interval`
        // when ZMQ is disabled.
        let effective_mp_interval = if zmq.is_some() {
            cfg.mempool_poll_interval.max(Duration::from_secs(60))
        } else {
            cfg.mempool_poll_interval
        };
        if last_mempool_sync.elapsed() >= effective_mp_interval || cfg.max_live_ticks.is_some() {
            last_mempool_sync = Instant::now();
            if let Err(e) = sync_mempool_and_notify(
                &mempool,
                &mempool_node,
                &utxo,
                &service,
                &broker,
                cfg.network,
            ) {
                warn!(error = %e, "mempool sync error");
            }
        }
    }

    // Clean shutdown of all listeners + ClickHouse buffers.
    ch_writer.finish().context("finish ClickHouse live writer")?;
    stop.trigger();
    ops_stop.trigger();
    electrum_handle.join();
    for t in bg_threads {
        let _ = t.join();
    }
    info!("bidx run daemon stopped cleanly");
    Ok(())
}

#[allow(non_snake_case)]
fn TcpListenerBind(addr: &str) -> std::io::Result<std::net::TcpListener> {
    std::net::TcpListener::bind(addr)
}

#[allow(clippy::too_many_arguments)]
fn run_one_sync_cycle(
    tracker: &LiveTracker,
    loader: &ChLoader,
    ch_writer: &mut LiveChWriter,
    seen_addresses: &mut rustc_hash::FxHashSet<(u8, [u8; 32])>,
    mempool: &Mempool,
    mempool_node: &NodeClient,
    utxo: &UtxoStore,
    service: &Service,
    broker: &SubscriptionBroker,
    network: Network,
) -> Result<()> {
    catch_up_blocks_and_notify(
        tracker,
        utxo,
        loader,
        ch_writer,
        seen_addresses,
        mempool,
        service,
        broker,
        network,
    )?;
    sync_mempool_and_notify(mempool, mempool_node, utxo, service, broker, network)?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
pub fn handle_zmq_envelope(
    env: ZmqEnvelope,
    tracker: &LiveTracker,
    loader: &ChLoader,
    ch_writer: &mut LiveChWriter,
    seen_addresses: &mut rustc_hash::FxHashSet<(u8, [u8; 32])>,
    mempool: &Mempool,
    mempool_node: &NodeClient,
    utxo: &UtxoStore,
    service: &Service,
    broker: &SubscriptionBroker,
    network: Network,
) -> Result<()> {
    if env.sequence_gap {
        warn!("ZMQ sequence gap detected; running full catch_up + mempool reconciliation");
        catch_up_blocks_and_notify(
            tracker,
            utxo,
            loader,
            ch_writer,
            seen_addresses,
            mempool,
            service,
            broker,
            network,
        )?;
        sync_mempool_and_notify(mempool, mempool_node, utxo, service, broker, network)?;
        return Ok(());
    }

    match env.event {
        ZmqEvent::RawBlock(raw) => {
            if !try_apply_raw_block_and_notify(
                &raw,
                tracker,
                utxo,
                loader,
                ch_writer,
                seen_addresses,
                mempool,
                service,
                broker,
                network,
            )? {
                catch_up_blocks_and_notify(
                    tracker,
                    utxo,
                    loader,
                    ch_writer,
                    seen_addresses,
                    mempool,
                    service,
                    broker,
                    network,
                )?;
            }
        }
        ZmqEvent::HashBlock(hash) => {
            let already_at_tip = utxo
                .tip()
                .ok()
                .flatten()
                .map(|t| t.hash == hash)
                .unwrap_or(false);
            if !already_at_tip {
                catch_up_blocks_and_notify(
                    tracker,
                    utxo,
                    loader,
                    ch_writer,
                    seen_addresses,
                    mempool,
                    service,
                    broker,
                    network,
                )?;
            }
        }
        ZmqEvent::RawTx(raw) => {
            let upd = mempool.insert_raw_tx(&raw, utxo)?;
            notify_mempool_update(upd, service, broker, network);
        }
        ZmqEvent::Sequence { hash, kind } => match kind {
            SequenceKind::BlockConnect | SequenceKind::BlockDisconnect => {
                let already_at_tip = matches!(kind, SequenceKind::BlockConnect)
                    && utxo
                        .tip()
                        .ok()
                        .flatten()
                        .map(|t| t.hash == hash)
                        .unwrap_or(false);
                if !already_at_tip {
                    catch_up_blocks_and_notify(
                        tracker,
                        utxo,
                        loader,
                        ch_writer,
                        seen_addresses,
                        mempool,
                        service,
                        broker,
                        network,
                    )?;
                }
            }
            SequenceKind::MempoolAcceptance { .. } => {
                if !mempool.contains(hash.as_bytes()) {
                    if let Ok(raw) = mempool_node.get_raw_transaction(&hash) {
                        let upd = mempool.insert_raw_tx(&raw, utxo)?;
                        notify_mempool_update(upd, service, broker, network);
                    }
                }
            }
            SequenceKind::MempoolRemoval { .. } => {
                let upd = mempool.remove_evicted_tx(hash.as_bytes());
                notify_mempool_update(upd, service, broker, network);
            }
        },
    }
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn try_apply_raw_block_and_notify(
    raw: &[u8],
    tracker: &LiveTracker,
    utxo: &UtxoStore,
    loader: &ChLoader,
    ch_writer: &mut LiveChWriter,
    seen_addresses: &mut rustc_hash::FxHashSet<(u8, [u8; 32])>,
    mempool: &Mempool,
    service: &Service,
    broker: &SubscriptionBroker,
    network: Network,
) -> Result<bool> {
    let mut block_mutated = false;
    let mut latest_tip_hdr: Option<(u32, String)> = None;
    let mut touched_scripthashes: rustc_hash::FxHashSet<[u8; 32]> =
        rustc_hash::FxHashSet::default();
    let mut io_err: Option<anyhow::Error> = None;

    let applied = tracker.try_apply_raw_block(raw, &mut |event, block| {
        if io_err.is_some() {
            return;
        }
        if let (TrackerEvent::Applied { height, hash }, Some(b)) = (event, block) {
            block_mutated = true;
            if let Err(e) = persist_applied_block(
                utxo,
                height,
                hash,
                b,
                loader,
                ch_writer,
                seen_addresses,
                mempool,
                service,
                network,
                &mut touched_scripthashes,
                &mut latest_tip_hdr,
            ) {
                io_err = Some(e);
            }
        }
    })?;

    if let Some(e) = io_err {
        return Err(e);
    }
    if block_mutated {
        finalize_block_notifications(service, broker, latest_tip_hdr, &touched_scripthashes);
    }
    Ok(applied)
}

#[allow(clippy::too_many_arguments)]
fn persist_applied_block(
    utxo: &UtxoStore,
    height: u32,
    hash: bidx_core::Hash32,
    b: &bidx_parser::FullBlock,
    loader: &ChLoader,
    ch_writer: &mut LiveChWriter,
    seen_addresses: &mut rustc_hash::FxHashSet<(u8, [u8; 32])>,
    mempool: &Mempool,
    service: &Service,
    network: Network,
    touched_scripthashes: &mut rustc_hash::FxHashSet<[u8; 32]>,
    latest_tip_hdr: &mut Option<(u32, String)>,
) -> Result<()> {
    let t_encode = Instant::now();
    ch_writer.write_block(&b.block_row);
    for tx in &b.txs {
        ch_writer.write_tx(tx);
    }
    for i in &b.inputs {
        ch_writer.write_input(i);
    }
    for o in &b.outputs {
        ch_writer.write_output(o);
        if seen_addresses.insert((o.script_type, o.address_hash)) {
            if let Some(addr) =
                bidx_serve::address::render_address(network, o.script_type, &o.address_hash)
            {
                ch_writer.write_address_prefix(&addr, o.script_type, &o.address_hash);
            }
        }
    }
    for w in &b.witnesses {
        ch_writer.write_witness(w);
    }
    let encode_us = t_encode.elapsed().as_micros() as u64;

    let t_flush = Instant::now();
    ch_writer.flush()?;
    let ch_flush_ms = t_flush.elapsed().as_millis() as u64;

    let t_wm = Instant::now();
    loader.record_sync_watermark(height, hash.as_bytes())?;
    write_store_manifest(utxo, network, height, &hash, Some(height))?;
    let watermark_ms = t_wm.elapsed().as_millis() as u64;

    let t_mp = Instant::now();
    let confirmed_txids: Vec<[u8; 32]> = b.txs.iter().map(|t| t.txid).collect();
    if let Some(ht) = &service.headers {
        ht.push_core_block_row(&b.block_row);
    }
    if let Some(tc) = &service.txid_cache {
        tc.put(height, Arc::from(confirmed_txids.clone()));
    }
    let mp_upd = mempool.remove_confirmed_block(&confirmed_txids);
    touched_scripthashes.extend(mp_upd.touched_scripthashes);
    for sh in collect_block_scripthashes(b) {
        touched_scripthashes.insert(sh);
    }
    *latest_tip_hdr = Some((height, block_row_header_hex(&b.block_row)));
    let mempool_evict_us = t_mp.elapsed().as_micros() as u64;

    // coverage-exempt: `tracing::debug!` field expressions evaluate only when debug logging is active.
    tracing::debug!(
        height,
        txs = b.txs.len(),
        inputs = b.inputs.len(),
        outputs = b.outputs.len(),
        encode_us,
        ch_flush_ms,
        watermark_ms,
        mempool_evict_us,
        "persisted live block to ClickHouse"
    );
    Ok(())
}

fn finalize_block_notifications(
    service: &Service,
    broker: &SubscriptionBroker,
    latest_tip_hdr: Option<(u32, String)>,
    touched_scripthashes: &rustc_hash::FxHashSet<[u8; 32]>,
) {
    let t0 = Instant::now();
    service.invalidate_cache_all();
    service.refresh_health();
    if let Some((h, hdr_hex)) = latest_tip_hdr {
        broker.notify_new_tip(h, &hdr_hex);
    }
    if !touched_scripthashes.is_empty() {
        broker.notify_scripthashes(service, touched_scripthashes.iter());
    }
    // coverage-exempt: `tracing::debug!` field expressions evaluate only when debug logging is active.
    tracing::debug!(
        touched_scripthashes = touched_scripthashes.len(),
        notify_ms = t0.elapsed().as_millis() as u64,
        "finalized block cache invalidation and Electrum notifications"
    );
}

fn notify_mempool_update(
    upd: MempoolUpdate,
    service: &Service,
    broker: &SubscriptionBroker,
    network: Network,
) {
    if !upd.added_txids.is_empty() || !upd.removed_txids.is_empty() {
        let prefixes = cache_prefixes_for_mempool_update(network, &upd);
        service.invalidate_cache_prefixes(&prefixes);
        if !upd.touched_scripthashes.is_empty() {
            broker.notify_scripthashes(service, upd.touched_scripthashes.iter());
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn catch_up_blocks_and_notify(
    tracker: &LiveTracker,
    utxo: &UtxoStore,
    loader: &ChLoader,
    ch_writer: &mut LiveChWriter,
    seen_addresses: &mut rustc_hash::FxHashSet<(u8, [u8; 32])>,
    mempool: &Mempool,
    service: &Service,
    broker: &SubscriptionBroker,
    network: Network,
) -> Result<()> {
    let t_total = Instant::now();
    let mut block_mutated = false;
    let mut applied_count = 0u32;
    let mut disconnected_count = 0u32;
    let mut latest_tip_hdr: Option<(u32, String)> = None;
    let mut touched_scripthashes: rustc_hash::FxHashSet<[u8; 32]> =
        rustc_hash::FxHashSet::default();
    let mut io_err: Option<anyhow::Error> = None;

    tracker.catch_up(&mut |event, block| {
        if io_err.is_some() {
            return;
        }
        match event {
            TrackerEvent::Applied { height, hash } => {
                block_mutated = true;
                applied_count += 1;
                if let Some(b) = block {
                    if let Err(e) = persist_applied_block(
                        utxo,
                        height,
                        hash,
                        b,
                        loader,
                        ch_writer,
                        seen_addresses,
                        mempool,
                        service,
                        network,
                        &mut touched_scripthashes,
                        &mut latest_tip_hdr,
                    ) {
                        io_err = Some(e);
                    }
                }
            }
            TrackerEvent::Disconnected { height, .. } => {
                block_mutated = true;
                disconnected_count += 1;
                seen_addresses.clear();
                if let Some(ht) = &service.headers {
                    ht.retract_from(height);
                }
                if let Some(tc) = &service.txid_cache {
                    tc.retract_from(height);
                }
                if let Err(e) = loader.retract_from(height).map_err(anyhow::Error::from) {
                    io_err = Some(e);
                }
            }
            TrackerEvent::ReorgStart { .. } | TrackerEvent::CaughtUp { .. } => {}
        }
    })?;

    if let Some(e) = io_err {
        return Err(e);
    }

    if block_mutated {
        if applied_count == 0 && disconnected_count > 0 {
            rewrite_manifest_after_disconnect(utxo, loader, network)?;
        }
        finalize_block_notifications(service, broker, latest_tip_hdr.clone(), &touched_scripthashes);
        // coverage-exempt: `tracing::info!` field expressions evaluate only when a subscriber is active.
        info!(
            applied = applied_count,
            disconnected = disconnected_count,
            tip_height = latest_tip_hdr.as_ref().map(|(h, _)| *h),
            touched_scripthashes = touched_scripthashes.len(),
            elapsed_ms = t_total.elapsed().as_millis() as u64,
            "live catch-up cycle applied blocks"
        );
    }
    Ok(())
}

fn sync_mempool_and_notify(
    mempool: &Mempool,
    node: &NodeClient,
    utxo: &UtxoStore,
    service: &Service,
    broker: &SubscriptionBroker,
    network: Network,
) -> Result<()> {
    let t_sync = Instant::now();
    let upd = mempool.sync_with_node(node, utxo)?;
    let sync_ms = t_sync.elapsed().as_millis() as u64;
    let added = upd.added_txids.len();
    let removed = upd.removed_txids.len();
    let t_notif = Instant::now();
    notify_mempool_update(upd, service, broker, network);
    if added > 0 || removed > 0 {
        // coverage-exempt: `tracing::debug!` field expressions evaluate only when debug logging is active.
        tracing::debug!(
            added,
            removed,
            mempool_txs = mempool.len(),
            sync_ms,
            notify_ms = t_notif.elapsed().as_millis() as u64,
            "mempool sync cycle updated state"
        );
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use bidx_core::{BlockRow, Hash32};
    use bidx_live::RpcTransport;
    use bidx_store::TipState;
    use parking_lot::Mutex;
    use serde_json::{json, Value};
    use std::io::{BufRead, BufReader, Read, Write};
    use std::net::TcpListener;

    fn temp_dir(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "bidx-daemon-{}-{}-{}",
            tag,
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    /// Minimal local HTTP ClickHouse mock server that records executed SQL and
    /// answers `_bidx_sync_state` + `table_exists` + `max_any_base_height` + JSON queries!
    struct MiniChServer {
        port: u16,
        queries: Arc<Mutex<Vec<String>>>,
        watermark: Arc<Mutex<Option<(u32, String)>>>,
        max_height: Arc<Mutex<Option<u32>>>,
        stop: Arc<std::sync::atomic::AtomicBool>,
        handle: Option<std::thread::JoinHandle<()>>,
    }

    impl MiniChServer {
        fn start() -> Self {
            let listener = TcpListener::bind("127.0.0.1:0").unwrap();
            let port = listener.local_addr().unwrap().port();
            let queries = Arc::new(Mutex::new(Vec::new()));
            let watermark: Arc<Mutex<Option<(u32, String)>>> = Arc::new(Mutex::new(None));
            let max_height: Arc<Mutex<Option<u32>>> = Arc::new(Mutex::new(None));
            let stop = Arc::new(std::sync::atomic::AtomicBool::new(false));

            let q_c = queries.clone();
            let wm_c = watermark.clone();
            let mh_c = max_height.clone();
            let st_c = stop.clone();

            let handle = std::thread::spawn(move || {
                for incoming in listener.incoming() {
                    if st_c.load(std::sync::atomic::Ordering::SeqCst) {
                        break;
                    }
                    let Ok(mut stream) = incoming else { continue };
                    let _ = stream.set_read_timeout(Some(Duration::from_secs(2)));
                    let q_ref = q_c.clone();
                    let wm_ref = wm_c.clone();
                    let mh_ref = mh_c.clone();
                    std::thread::spawn(move || {
                        loop {
                            let mut reader = BufReader::new(match stream.try_clone() {
                                Ok(s) => s,
                                Err(_) => break,
                            });
                            let mut req_line = String::new();
                            if reader.read_line(&mut req_line).unwrap_or(0) == 0 {
                                break;
                            }
                            let mut content_len = 0usize;
                            let mut chunked = false;
                            loop {
                                let mut h = String::new();
                                if reader.read_line(&mut h).unwrap_or(0) == 0
                                    || h == "\r\n"
                                    || h == "\n"
                                {
                                    break;
                                }
                                if let Some((k, v)) = h.split_once(':') {
                                    if k.trim().eq_ignore_ascii_case("content-length") {
                                        content_len = v.trim().parse().unwrap_or(0);
                                    }
                                    if k.trim().eq_ignore_ascii_case("transfer-encoding")
                                        && v.contains("chunked")
                                    {
                                        chunked = true;
                                    }
                                }
                            }
                            let mut body = Vec::new();
                            if chunked {
                                loop {
                                    let mut sz_line = String::new();
                                    if reader.read_line(&mut sz_line).unwrap_or(0) == 0 {
                                        break;
                                    }
                                    let sz = usize::from_str_radix(sz_line.trim(), 16).unwrap_or(0);
                                    if sz == 0 {
                                        let mut crlf = [0u8; 2];
                                        let _ = reader.read_exact(&mut crlf);
                                        break;
                                    }
                                    let mut buf = vec![0u8; sz];
                                    let _ = reader.read_exact(&mut buf);
                                    body.extend_from_slice(&buf);
                                    let mut crlf = [0u8; 2];
                                    let _ = reader.read_exact(&mut crlf);
                                }
                            } else if content_len > 0 {
                                body = vec![0u8; content_len];
                                let _ = reader.read_exact(&mut body);
                            }

                            let sql_text = format!(
                                "{} {}",
                                req_line,
                                String::from_utf8_lossy(&body)
                            );
                            q_ref.lock().push(sql_text.clone());

                            // Parse `INSERT INTO ... _bidx_sync_state ... VALUES (1, H, unhex('HEX'))`
                            if sql_text.contains("INSERT INTO")
                                && sql_text.contains("_bidx_sync_state")
                            {
                                if let Some(after_vals) = sql_text.split("VALUES (1, ").nth(1) {
                                    let h_part: String = after_vals
                                        .chars()
                                        .take_while(|c| c.is_ascii_digit())
                                        .collect();
                                    if let (Ok(h), Some(hex_part)) =
                                        (h_part.parse::<u32>(), after_vals.split("unhex('").nth(1))
                                    {
                                        let hx: String =
                                            hex_part.chars().take(64).collect();
                                        *wm_ref.lock() = Some((h, hx));
                                        *mh_ref.lock() = Some(h);
                                    }
                                }
                            }

                            let resp_body = if sql_text.contains("FORMAT JSON") {
                                let h_val = mh_ref.lock().unwrap_or(0);
                                if sql_text.contains("max(height)") {
                                    format!(r#"{{"data":[{{"height":{h_val}}}],"rows":1}}"#)
                                } else if sql_text.contains("FROM") && sql_text.contains(".blocks") {
                                    let z = "00".repeat(32);
                                    format!(
                                        r#"{{"data":[{{"height":{h_val},"hash":"{z}","prev_hash":"{z}","merkle_root":"{z}","time":1,"version":1,"bits":486604799,"nonce":0,"tx_count":1,"size":100,"weight":400}}],"rows":1}}"#
                                    )
                                } else {
                                    r#"{"data":[],"rows":0}"#.to_string()
                                }
                            } else if sql_text.contains("system.tables") {
                                "1\n".to_string()
                            } else if sql_text.contains("FROM")
                                && sql_text.contains("_bidx_sync_state FINAL")
                            {
                                match &*wm_ref.lock() {
                                    Some((h, hx)) => format!("{h}\t{hx}\n"),
                                    None => String::new(),
                                }
                            } else if sql_text.contains("SELECT greatest(")
                                && sql_text.contains("count()")
                            {
                                if mh_ref.lock().is_some() {
                                    "1\n".to_string()
                                } else {
                                    "0\n".to_string()
                                }
                            } else if sql_text.contains("SELECT greatest(") {
                                format!("{}\n", mh_ref.lock().unwrap_or(0))
                            } else {
                                String::new()
                            };

                            let http_resp = format!(
                                "HTTP/1.1 200 OK\r\nContent-Length: {}\r\nConnection: keep-alive\r\n\r\n{}",
                                resp_body.len(),
                                resp_body
                            );
                            if stream.write_all(http_resp.as_bytes()).is_err() {
                                break;
                            }
                        }
                    });
                }
            });

            MiniChServer {
                port,
                queries,
                watermark,
                max_height,
                stop,
                handle: Some(handle),
            }
        }

        fn ch_config(&self) -> ChConfig {
            ChConfig {
                host: "127.0.0.1".into(),
                port: self.port,
                http_port: Some(self.port),
                user: "default".into(),
                password: None,
                database: "bitcoin".into(),
                secure: false,
            }
        }
    }

    impl Drop for MiniChServer {
        fn drop(&mut self) {
            self.stop.store(true, std::sync::atomic::Ordering::SeqCst);
            let _ = std::net::TcpStream::connect(("127.0.0.1", self.port));
            if let Some(h) = self.handle.take() {
                let _ = h.join();
            }
        }
    }

    fn build_raw_block(prev_hash: Hash32, height: u32, spk: &[u8]) -> (Vec<u8>, Hash32) {
        let mut tx = Vec::new();
        tx.extend_from_slice(&1i32.to_le_bytes());
        tx.push(1); // 1 coinbase input
        tx.extend_from_slice(&[0u8; 32]);
        tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
        tx.push(4);
        tx.extend_from_slice(&height.to_le_bytes());
        tx.extend_from_slice(&0xffff_ffffu32.to_le_bytes());
        tx.push(1); // 1 output
        tx.extend_from_slice(&5_000_000_000u64.to_le_bytes());
        tx.push(spk.len() as u8);
        tx.extend_from_slice(spk);
        tx.extend_from_slice(&0u32.to_le_bytes());

        let txid = bidx_core::dsha256(&tx);
        let mut hdr = [0u8; 80];
        hdr[0..4].copy_from_slice(&1i32.to_le_bytes());
        hdr[4..36].copy_from_slice(prev_hash.as_bytes());
        hdr[36..68].copy_from_slice(txid.as_bytes());
        hdr[68..72].copy_from_slice(&(1_700_000_000u32 + height).to_le_bytes());
        hdr[72..76].copy_from_slice(&0x1d00_ffffu32.to_le_bytes());
        hdr[76..80].copy_from_slice(&height.to_le_bytes());

        let block_hash = bidx_core::dsha256(&hdr);
        let mut raw = Vec::with_capacity(81 + tx.len());
        raw.extend_from_slice(&hdr);
        raw.push(1); // tx_count = 1
        raw.extend_from_slice(&tx);
        (raw, block_hash)
    }

    #[test]
    fn startup_reconciliation_handles_clean_empty_half_committed_and_rollback() {
        let ch = MiniChServer::start();
        let loader = ChLoader::native(ch.ch_config()).unwrap();
        let dir = temp_dir("reconcile");
        let utxo_dir = dir.join("utxo");

        // Case 1: Empty UTXO + empty ClickHouse -> None.
        assert_eq!(reconcile_startup_state(&loader, &utxo_dir).unwrap(), None);

        // Case 2: Empty UTXO + stray rows in ClickHouse -> retracts from 0!
        *ch.max_height.lock() = Some(5);
        assert_eq!(reconcile_startup_state(&loader, &utxo_dir).unwrap(), None);
        assert!(ch
            .queries
            .lock()
            .iter()
            .any(|q| q.contains("DROP PARTITION 0")));

        // Case 3: UTXO at height 1, ClickHouse has half-committed rows at height 2 -> retracts >= 2!
        let mut p2wpkh = vec![0x00, 0x14];
        p2wpkh.extend_from_slice(&[0x33u8; 20]);
        let (b0_raw, b0_hash) = build_raw_block(Hash32::ZERO, 0, &p2wpkh);
        let (b1_raw, b1_hash) = build_raw_block(b0_hash, 1, &p2wpkh);
        {
            let store = UtxoStore::open_live(&utxo_dir).unwrap();
            for (h, raw, bh) in [(0u32, &b0_raw, b0_hash), (1u32, &b1_raw, b1_hash)] {
                let hdr = bidx_core::BlockHeader::parse(raw[..80].try_into().unwrap());
                let mut fb = bidx_parser::parse_block_full(raw, h, bh, &hdr).unwrap();
                store
                    .apply_block_in_place(h, &mut fb.block_row, &mut fb.txs, &mut fb.inputs, &fb.outputs)
                    .unwrap();
                store.set_tip(&TipState { height: h, hash: bh }).unwrap();
            }
        }
        *ch.watermark.lock() = Some((1, bidx_serve::store::to_hex(b1_hash.as_bytes())));
        *ch.max_height.lock() = Some(3);
        assert_eq!(
            reconcile_startup_state(&loader, &utxo_dir).unwrap(),
            Some(1)
        );
        assert!(ch
            .queries
            .lock()
            .iter()
            .any(|q| q.contains("WHERE height >= 2")));

        // Case 4: UTXO ahead at height 1 while `_bidx_sync_state` watermark is at 0 -> rolls back UTXO to 0!
        *ch.watermark.lock() = Some((0, bidx_serve::store::to_hex(b0_hash.as_bytes())));
        *ch.max_height.lock() = Some(0);
        assert_eq!(
            reconcile_startup_state(&loader, &utxo_dir).unwrap(),
            Some(0)
        );
        let store = UtxoStore::open_live(&utxo_dir).unwrap();
        assert_eq!(store.tip().unwrap().unwrap().height, 0);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn manifest_checkpoint_drives_divergence_detection_and_reorg_repair() {
        let ch = MiniChServer::start();
        let loader = ChLoader::native(ch.ch_config()).unwrap();
        let dir = temp_dir("manifest-reconcile");
        let utxo_dir = dir.join("utxo");
        let mut p2wpkh = vec![0x00, 0x14];
        p2wpkh.extend_from_slice(&[0x44u8; 20]);
        let (raw, bh) = build_raw_block(Hash32::ZERO, 0, &p2wpkh);
        let store = UtxoStore::open_live(&utxo_dir).unwrap();
        let hdr = bidx_core::BlockHeader::parse(raw[..80].try_into().unwrap());
        let mut fb = bidx_parser::parse_block_full(&raw, 0, bh, &hdr).unwrap();
        store
            .apply_block_in_place(0, &mut fb.block_row, &mut fb.txs, &mut fb.inputs, &fb.outputs)
            .unwrap();
        store.set_tip(&TipState { height: 0, hash: bh }).unwrap();
        drop(store);

        *ch.watermark.lock() = Some((0, bidx_serve::store::to_hex(bh.as_bytes())));
        *ch.max_height.lock() = Some(0);
        assert_eq!(reconcile_startup_state(&loader, &utxo_dir).unwrap(), Some(0));
        let m = match read_manifest(&manifest_path(&utxo_dir)).unwrap() {
            ManifestStatus::Valid(m) => m,
            other => panic!("expected valid manifest, got {other:?}"),
        };
        assert_eq!(m.utxo_height, 0);
        assert_eq!(m.ch_height, 0);
        assert_eq!(m.utxo_hash, bh);

        // Valid manifest passes again.
        assert_eq!(reconcile_startup_state(&loader, &utxo_dir).unwrap(), Some(0));

        // Network mismatch is rejected.
        let mut wrong_net = m;
        wrong_net.network_magic = [0, 0, 0, 0];
        wrong_net
            .write_atomic(&manifest_path(&utxo_dir))
            .unwrap();
        assert!(reconcile_startup_state(&loader, &utxo_dir)
            .unwrap_err()
            .to_string()
            .contains("network magic"));
        m.write_atomic(&manifest_path(&utxo_dir)).unwrap();

        // Lagging stores are detected and repaired.
        let mut ahead = m;
        ahead.utxo_height = 5;
        ahead.ch_height = 5;
        ahead.ch_max_base = Some(5);
        ahead.write_atomic(&manifest_path(&utxo_dir)).unwrap();
        assert_eq!(reconcile_startup_state(&loader, &utxo_dir).unwrap(), Some(0));
        m.write_atomic(&manifest_path(&utxo_dir)).unwrap();

        // Same-height UTXO hash divergence is a hard error.
        let mut bad = m;
        bad.utxo_hash = Hash32::from_bytes([0x99; 32]);
        bad.write_atomic(&manifest_path(&utxo_dir)).unwrap();
        assert!(reconcile_startup_state(&loader, &utxo_dir)
            .unwrap_err()
            .to_string()
            .contains("differs from recovery manifest"));

        // Corrupt manifest falls back to normal reconciliation and is rewritten.
        std::fs::write(manifest_path(&utxo_dir), b"torn").unwrap();
        assert_eq!(reconcile_startup_state(&loader, &utxo_dir).unwrap(), Some(0));
        assert!(matches!(
            read_manifest(&manifest_path(&utxo_dir)).unwrap(),
            ManifestStatus::Valid(_)
        ));

        // A stale manifest is cleared when both stores are wiped.
        let empty_dir = dir.join("empty-utxo");
        let _ = std::fs::create_dir_all(&empty_dir);
        m.write_atomic(&manifest_path(&empty_dir)).unwrap();
        let ch_empty = MiniChServer::start();
        let loader_empty = ChLoader::native(ch_empty.ch_config()).unwrap();
        assert_eq!(
            reconcile_startup_state(&loader_empty, &empty_dir).unwrap(),
            None
        );
        assert!(matches!(
            read_manifest(&manifest_path(&empty_dir)).unwrap(),
            ManifestStatus::Missing
        ));

        // Disconnect-only reorg repair lowers the watermark and rewrites manifest.
        let store = UtxoStore::open_live(&utxo_dir).unwrap();
        *ch.watermark.lock() = Some((7, bidx_serve::store::to_hex(&[0x77; 32])));
        rewrite_manifest_after_disconnect(&store, &loader, Network::Mainnet).unwrap();
        assert_eq!(ch.watermark.lock().as_ref().map(|x| x.0), Some(0));
        let m = match read_manifest(&manifest_path(&utxo_dir)).unwrap() {
            ManifestStatus::Valid(m) => m,
            other => panic!("expected valid manifest after reorg repair, got {other:?}"),
        };
        assert_eq!(m.ch_height, 0);
        assert_eq!(m.utxo_height, 0);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn helper_functions_cover_all_script_types_and_header_encoding() {
        let br = BlockRow {
            height: 10,
            hash: [0x11; 32],
            prev_hash: [0x22; 32],
            merkle_root: [0x33; 32],
            time: 100,
            bits: 0x1d00ffff,
            nonce: 42,
            version: 2,
            tx_count: 1,
            size: 80,
            weight: 320,
            total_fee: 0,
            coinbase_value: 50,
            blk_file_id: u32::MAX,
            blk_data_offset: 0,
        };
        assert_eq!(block_row_header_hex(&br).len(), 160);

        // Empty update -> empty prefixes.
        assert!(
            cache_prefixes_for_mempool_update(Network::Mainnet, &MempoolUpdate::default())
                .is_empty()
        );

        let mut upd = MempoolUpdate::default();
        upd.added_txids.push([0xaa; 32]);
        upd.touched_scripthashes.insert([0xbb; 32]);
        upd.touched_addresses.insert([0xcc; 32]);
        let pfx = cache_prefixes_for_mempool_update(Network::Mainnet, &upd);
        assert!(pfx.iter().any(|p| p == "/mempool"));
        assert!(pfx.iter().any(|p| p.starts_with("/address/")));
        assert!(pfx.iter().any(|p| p.starts_with("/scripthash/")));
        assert!(pfx.iter().any(|p| p.starts_with("/tx/")));

        // Exercise all script types (2, 3, 4, 5, 6, and non-standard 7) in `collect_block_scripthashes`.
        let fb = bidx_parser::FullBlock {
            block_row: br,
            txs: vec![],
            inputs: vec![bidx_core::InputRow {
                height: 10,
                tx_index: 0,
                input_index: 0,
                prev_txid: [1; 32],
                prev_vout: 0,
                script_sig_len: 0,
                sequence: 0,
                witness_items: 0,
                witness_bytes: 0,
                is_coinbase: false,
                spent_value_sat: 10,
                spent_script_type: 2,
                spent_address_hash: [0x11; 32],
                spent_height: 9,
            }],
            outputs: (2u8..=7)
                .map(|st| bidx_core::OutputRow {
                    height: 10,
                    tx_index: 0,
                    output_index: st as u16,
                    value_sat: 100,
                    script_pubkey_len: 22,
                    script_type: st,
                    address_hash: [st; 32],
                })
                .collect(),
            witnesses: vec![],
        };
        let shs = collect_block_scripthashes(&fb);
        assert_eq!(shs.len(), 6);
    }

    #[test]
    fn run_daemon_end_to_end_live_block_mempool_and_serving() {
        let ch = MiniChServer::start();
        let dir = temp_dir("e2e");
        let utxo_dir = dir.join("utxo");
        let blocks_dir = dir.join("blocks");
        std::fs::create_dir_all(&blocks_dir).unwrap();

        let mut p2wpkh = vec![0x00, 0x14];
        p2wpkh.extend_from_slice(&[0x44u8; 20]);
        let (b0_raw, b0_hash) = build_raw_block(Hash32::ZERO, 0, &p2wpkh);
        let (b1_raw, b1_hash) = build_raw_block(b0_hash, 1, &p2wpkh);

        // Seed genesis block in UTXO store so `LiveTracker::catch_up` advances 0 -> 1!
        {
            let store = UtxoStore::open_live(&utxo_dir).unwrap();
            let hdr = bidx_core::BlockHeader::parse(b0_raw[..80].try_into().unwrap());
            let mut fb = bidx_parser::parse_block_full(&b0_raw, 0, b0_hash, &hdr).unwrap();
            store
                .apply_block_in_place(0, &mut fb.block_row, &mut fb.txs, &mut fb.inputs, &fb.outputs)
                .unwrap();
            store
                .set_tip(&TipState {
                    height: 0,
                    hash: b0_hash,
                })
                .unwrap();
        }
        let loader = ChLoader::native(ch.ch_config()).unwrap();
        loader.init_schema().unwrap();
        loader
            .record_sync_watermark(0, b0_hash.as_bytes())
            .unwrap();

        // Build an unconfirmed mempool transaction spending genesis coinbase output!
        let mut mp_tx = Vec::new();
        mp_tx.extend_from_slice(&2i32.to_le_bytes());
        mp_tx.push(1);
        // Genesis coinbase txid is in `b0_raw[81..]`
        let cb_txid = bidx_core::dsha256(&b0_raw[81..]);
        mp_tx.extend_from_slice(cb_txid.as_bytes());
        mp_tx.extend_from_slice(&0u32.to_le_bytes());
        mp_tx.push(0);
        mp_tx.extend_from_slice(&0xffff_fffdu32.to_le_bytes());
        mp_tx.push(1);
        mp_tx.extend_from_slice(&4_999_990_000u64.to_le_bytes());
        mp_tx.push(p2wpkh.len() as u8);
        mp_tx.extend_from_slice(&p2wpkh);
        mp_tx.extend_from_slice(&0u32.to_le_bytes());
        let mp_txid = bidx_core::dsha256(&mp_tx);

        #[derive(Clone)]
        struct MockNode {
            b0_hash: Hash32,
            b1_hash: Hash32,
            b1_raw: Vec<u8>,
            mp_txid: Hash32,
            mp_raw: Vec<u8>,
        }
        impl RpcTransport for MockNode {
            fn roundtrip(&self, body: &Value) -> Result<Value, bidx_live::RpcError> {
                let method = body["method"].as_str().unwrap_or("");
                let res = match method {
                    "getblockcount" => json!(1u32),
                    "getblockhash" => {
                        let h = body["params"][0].as_u64().unwrap_or(0);
                        if h == 0 {
                            json!(self.b0_hash.to_hex())
                        } else {
                            json!(self.b1_hash.to_hex())
                        }
                    }
                    "getblock" => json!(hex::encode(&self.b1_raw)),
                    "getrawmempool" => json!([self.mp_txid.to_hex()]),
                    "getrawtransaction" => json!(hex::encode(&self.mp_raw)),
                    _ => json!(null),
                };
                Ok(json!({ "result": res, "error": null }))
            }
        }

        let mock_node = MockNode {
            b0_hash,
            b1_hash,
            b1_raw,
            mp_txid,
            mp_raw: mp_tx,
        };

        let mut serve_cfg = ServeConfig {
            api_addr: "127.0.0.1:0".into(),
            metrics_addr: "localhost:0".into(),
            ..ServeConfig::default()
        };
        serve_cfg.clickhouse.host = "127.0.0.1".into();
        serve_cfg.clickhouse.http_port = ch.port;
        serve_cfg.electrum_server.tcp_addr = Some("127.0.0.1:0".into());

        let daemon_cfg = DaemonConfig {
            blocks_dir,
            utxo_dir: utxo_dir.clone(),
            rpc: RpcConfig {
                url: "http://127.0.0.1:8332".into(),
                cookie_path: None,
                user: Some("u".into()),
                password: Some("p".into()),
            },
            zmq_endpoint: None,
            ch: ch.ch_config(),
            serve_cfg,
            network: Network::Mainnet,
            index_profile: IndexProfile::Serving,
            threads: Some(2),
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(8),
            memory_budget_mb: None,
            capture_witness: true,
            max_reorg_depth: 10,
            skip_preflight: true,
            skip_disk_check: true,
            mempool_poll_interval: Duration::from_millis(10),
            max_live_ticks: Some(2),
            clickhouse_autostart: None,
        };

        run_daemon_with_clients(
            daemon_cfg,
            |_| Ok(NodeClient::with_transport(Box::new(mock_node.clone()))),
            None,
        )
        .unwrap();

        // Verify UTXO store advanced to height 1 AND `_bidx_sync_state` watermark updated to 1!
        let store = UtxoStore::open_live(&utxo_dir).unwrap();
        assert_eq!(store.tip().unwrap().unwrap().height, 1);
        assert_eq!(ch.watermark.lock().as_ref().unwrap().0, 1);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_daemon_probes_clickhouse_connectivity_before_schema_init() {
        let ch = MiniChServer::start();
        let dir = temp_dir("preflight");
        let utxo_dir = dir.join("utxo");
        let blocks_dir = dir.join("blocks");
        std::fs::create_dir_all(&blocks_dir).unwrap();

        let mut p2wpkh = vec![0x00, 0x14];
        p2wpkh.extend_from_slice(&[0x66u8; 20]);
        let (b0_raw, b0_hash) = build_raw_block(Hash32::ZERO, 0, &p2wpkh);
        {
            let store = UtxoStore::open_live(&utxo_dir).unwrap();
            let hdr = bidx_core::BlockHeader::parse(b0_raw[..80].try_into().unwrap());
            let mut fb = bidx_parser::parse_block_full(&b0_raw, 0, b0_hash, &hdr).unwrap();
            store
                .apply_block_in_place(0, &mut fb.block_row, &mut fb.txs, &mut fb.inputs, &fb.outputs)
                .unwrap();
            store
                .set_tip(&TipState {
                    height: 0,
                    hash: b0_hash,
                })
                .unwrap();
        }

        // Live ephemeral TCP listener standing in for `bitcoind`'s ZMQ port so
        // the daemon's ZMQ pre-flight (`getzmqnotifications` + TCP reachability)
        // succeeds and auto-detects the endpoint.
        let zmq_listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let zmq_ep = format!("tcp://{}", zmq_listener.local_addr().unwrap());

        #[derive(Clone)]
        struct TipNode {
            b0_hash: Hash32,
            zmq_ep: String,
        }
        impl RpcTransport for TipNode {
            fn roundtrip(&self, body: &Value) -> Result<Value, bidx_live::RpcError> {
                let res = match body["method"].as_str().unwrap_or("") {
                    "getblockcount" => json!(0u32),
                    "getblockhash" => json!(self.b0_hash.to_hex()),
                    "getrawmempool" => json!([]),
                    "getzmqnotifications" => json!([
                        { "type": "pubhashblock", "address": self.zmq_ep, "hwm": 1000u64 },
                        { "type": "pubrawblock", "address": self.zmq_ep, "hwm": 1000u64 },
                        { "type": "pubrawtx", "address": self.zmq_ep, "hwm": 1000u64 },
                        { "type": "pubsequence", "address": self.zmq_ep, "hwm": 1000u64 },
                    ]),
                    _ => json!(null),
                };
                Ok(json!({ "result": res, "error": null }))
            }
        }
        let node = TipNode {
            b0_hash,
            zmq_ep: zmq_ep.clone(),
        };

        let mut serve_cfg = ServeConfig {
            api_addr: "127.0.0.1:0".into(),
            metrics_addr: "localhost:0".into(),
            ..ServeConfig::default()
        };
        serve_cfg.clickhouse.host = "127.0.0.1".into();
        serve_cfg.clickhouse.http_port = ch.port;
        serve_cfg.electrum_server.tcp_addr = Some("127.0.0.1:0".into());

        let daemon_cfg = DaemonConfig {
            blocks_dir,
            utxo_dir: utxo_dir.clone(),
            rpc: RpcConfig {
                url: "http://127.0.0.1:8332".into(),
                cookie_path: None,
                user: Some("u".into()),
                password: Some("p".into()),
            },
            zmq_endpoint: None,
            ch: ch.ch_config(),
            serve_cfg,
            network: Network::Mainnet,
            index_profile: IndexProfile::Serving,
            threads: Some(2),
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(8),
            memory_budget_mb: None,
            capture_witness: true,
            max_reorg_depth: 10,
            // Exercise the connectivity pre-flight branch (all other daemon
            // tests set this to `true` to bypass the probe).
            skip_preflight: false,
            skip_disk_check: true,
            mempool_poll_interval: Duration::from_millis(10),
            max_live_ticks: Some(1),
            clickhouse_autostart: None,
        };

        run_daemon_with_clients(
            daemon_cfg,
            |_| Ok(NodeClient::with_transport(Box::new(node.clone()))),
            None,
        )
        .unwrap();

        // The `SELECT 1` connectivity probe reached ClickHouse before schema init.
        assert!(ch
            .queries
            .lock()
            .iter()
            .any(|q| q.contains("SELECT 1")));
        let store = UtxoStore::open_live(&utxo_dir).unwrap();
        assert_eq!(store.tip().unwrap().unwrap().height, 0);

        drop(zmq_listener);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_daemon_zmq_preflight_fails_when_node_lacks_hashblock_zmq() {
        let ch = MiniChServer::start();
        let dir = temp_dir("zmq-pf");
        let utxo_dir = dir.join("utxo");
        let blocks_dir = dir.join("blocks");
        std::fs::create_dir_all(&blocks_dir).unwrap();

        // Node that answers the ClickHouse/health probes but advertises only a
        // non-`hashblock` ZMQ topic, so the daemon's ZMQ pre-flight must abort
        // before any schema init.
        #[derive(Clone)]
        struct NoHashblockNode;
        impl RpcTransport for NoHashblockNode {
            fn roundtrip(&self, body: &Value) -> Result<Value, bidx_live::RpcError> {
                let res = match body["method"].as_str().unwrap_or("") {
                    "getblockcount" => json!(0u32),
                    "getrawmempool" => json!([]),
                    "getzmqnotifications" => json!([
                        { "type": "pubhashtx", "address": "tcp://127.0.0.1:28333", "hwm": 1000u64 },
                    ]),
                    _ => json!(null),
                };
                Ok(json!({ "result": res, "error": null }))
            }
        }

        let mut serve_cfg = ServeConfig {
            api_addr: "127.0.0.1:0".into(),
            metrics_addr: "localhost:0".into(),
            ..ServeConfig::default()
        };
        serve_cfg.clickhouse.host = "127.0.0.1".into();
        serve_cfg.clickhouse.http_port = ch.port;

        let daemon_cfg = DaemonConfig {
            blocks_dir,
            utxo_dir,
            rpc: RpcConfig {
                url: "http://127.0.0.1:8332".into(),
                cookie_path: None,
                user: Some("u".into()),
                password: Some("p".into()),
            },
            zmq_endpoint: None,
            ch: ch.ch_config(),
            serve_cfg,
            network: Network::Mainnet,
            index_profile: IndexProfile::Serving,
            threads: Some(1),
            block_cache_mb: None,
            utxo_cache_mb: None,
            memory_budget_mb: None,
            capture_witness: false,
            max_reorg_depth: 10,
            skip_preflight: false,
            skip_disk_check: true,
            mempool_poll_interval: Duration::from_millis(10),
            max_live_ticks: Some(1),
            clickhouse_autostart: None,
        };

        let err = run_daemon_with_clients(
            daemon_cfg,
            |_| Ok(NodeClient::with_transport(Box::new(NoHashblockNode))),
            None,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(
            msg.contains("Bitcoin Core ZMQ pre-flight failed"),
            "got: {msg}"
        );
        assert!(msg.contains("-zmqpubhashblock"), "got: {msg}");
        // No schema init happened because the ZMQ check runs first.
        assert!(!ch
            .queries
            .lock()
            .iter()
            .any(|q| q.contains("CREATE TABLE")));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_daemon_autostarts_clickhouse_when_configured_and_already_reachable() {
        let ch = MiniChServer::start();
        let dir = temp_dir("autostart");
        let utxo_dir = dir.join("utxo");
        let blocks_dir = dir.join("blocks");
        std::fs::create_dir_all(&blocks_dir).unwrap();

        let mut p2wpkh = vec![0x00, 0x14];
        p2wpkh.extend_from_slice(&[0x77u8; 20]);
        let (b0_raw, b0_hash) = build_raw_block(Hash32::ZERO, 0, &p2wpkh);
        {
            let store = UtxoStore::open_live(&utxo_dir).unwrap();
            let hdr = bidx_core::BlockHeader::parse(b0_raw[..80].try_into().unwrap());
            let mut fb = bidx_parser::parse_block_full(&b0_raw, 0, b0_hash, &hdr).unwrap();
            store
                .apply_block_in_place(0, &mut fb.block_row, &mut fb.txs, &mut fb.inputs, &fb.outputs)
                .unwrap();
            store
                .set_tip(&TipState {
                    height: 0,
                    hash: b0_hash,
                })
                .unwrap();
        }

        #[derive(Clone)]
        struct TipNode {
            b0_hash: Hash32,
        }
        impl RpcTransport for TipNode {
            fn roundtrip(&self, body: &Value) -> Result<Value, bidx_live::RpcError> {
                let res = match body["method"].as_str().unwrap_or("") {
                    "getblockcount" => json!(0u32),
                    "getblockhash" => json!(self.b0_hash.to_hex()),
                    "getrawmempool" => json!([]),
                    _ => json!(null),
                };
                Ok(json!({ "result": res, "error": null }))
            }
        }
        let node = TipNode { b0_hash };

        let mut serve_cfg = ServeConfig {
            api_addr: "127.0.0.1:0".into(),
            metrics_addr: "localhost:0".into(),
            ..ServeConfig::default()
        };
        serve_cfg.clickhouse.host = "127.0.0.1".into();
        serve_cfg.clickhouse.http_port = ch.port;
        serve_cfg.electrum_server.tcp_addr = Some("127.0.0.1:0".into());

        let daemon_cfg = DaemonConfig {
            blocks_dir,
            utxo_dir: utxo_dir.clone(),
            rpc: RpcConfig {
                url: "http://127.0.0.1:8332".into(),
                cookie_path: None,
                user: Some("u".into()),
                password: Some("p".into()),
            },
            zmq_endpoint: None,
            ch: ch.ch_config(),
            serve_cfg,
            network: Network::Mainnet,
            index_profile: IndexProfile::Serving,
            threads: Some(2),
            block_cache_mb: Some(16),
            utxo_cache_mb: Some(8),
            memory_budget_mb: None,
            capture_witness: true,
            max_reorg_depth: 10,
            skip_preflight: true,
            skip_disk_check: true,
            mempool_poll_interval: Duration::from_millis(10),
            max_live_ticks: Some(1),
            // `--start-clickhouse`: ClickHouse is already reachable, so the probe
            // succeeds and the (deliberately broken) docker binary is never run.
            clickhouse_autostart: Some(crate::clickhouse::StartOptions {
                compose_file: Some(dir.join("docker-compose.yml")),
                docker_bin: "/nonexistent/bidx-docker-not-invoked".into(),
                service: "clickhouse".into(),
                timeout: Duration::from_millis(50),
                ..Default::default()
            }),
        };

        run_daemon_with_clients(
            daemon_cfg,
            |_| Ok(NodeClient::with_transport(Box::new(node.clone()))),
            None,
        )
        .unwrap();

        // The auto-start path still probes connectivity (SELECT 1) before init.
        assert!(ch.queries.lock().iter().any(|q| q.contains("SELECT 1")));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_daemon_autostart_failure_surfaces_cleanly() {
        let dir = temp_dir("autostart-fail");
        let daemon_cfg = DaemonConfig {
            blocks_dir: dir.join("blocks"),
            utxo_dir: dir.join("utxo"),
            rpc: RpcConfig {
                url: "http://127.0.0.1:1".into(),
                cookie_path: None,
                user: None,
                password: None,
            },
            zmq_endpoint: None,
            // Port 1 has nothing listening -> the connectivity probe fails and
            // the auto-start then tries (and fails) to spawn the docker binary.
            ch: ChConfig {
                host: "127.0.0.1".into(),
                port: 1,
                http_port: Some(1),
                user: "default".into(),
                password: None,
                database: "bitcoin".into(),
                secure: false,
            },
            serve_cfg: ServeConfig::default(),
            network: Network::Mainnet,
            index_profile: IndexProfile::Serving,
            threads: Some(1),
            block_cache_mb: None,
            utxo_cache_mb: None,
            memory_budget_mb: None,
            capture_witness: false,
            max_reorg_depth: 10,
            skip_preflight: true,
            skip_disk_check: true,
            mempool_poll_interval: Duration::from_millis(10),
            max_live_ticks: Some(1),
            clickhouse_autostart: Some(crate::clickhouse::StartOptions {
                compose_file: Some(dir.join("docker-compose.yml")),
                docker_bin: "/nonexistent/bidx-docker-xyz".into(),
                service: "clickhouse".into(),
                timeout: Duration::from_millis(50),
                ..Default::default()
            }),
        };

        let err = run_daemon_with_clients(
            daemon_cfg,
            |_| Err(anyhow::anyhow!("node must not be constructed")),
            None,
        )
        .unwrap_err();
        let msg = format!("{err:#}");
        assert!(msg.contains("auto-start ClickHouse"), "got: {msg}");
        assert!(msg.contains("failed to run"), "got: {msg}");

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn handle_zmq_envelope_exercises_zero_rpc_rawblock_rawtx_sequence_and_gap_recovery() {
        let ch = MiniChServer::start();
        let dir = temp_dir("zmq-env");
        let utxo_dir = dir.join("utxo");
        std::fs::create_dir_all(&utxo_dir).unwrap();

        let mut p2wpkh = vec![0x00, 0x14];
        p2wpkh.extend_from_slice(&[0x55u8; 20]);
        let (b0_raw, b0_hash) = build_raw_block(Hash32::ZERO, 0, &p2wpkh);
        let (b1_raw, b1_hash) = build_raw_block(b0_hash, 1, &p2wpkh);
        let (b2_raw, b2_hash) = build_raw_block(b1_hash, 2, &p2wpkh);

        let utxo = Arc::new(UtxoStore::open_live(&utxo_dir).unwrap());
        {
            let hdr = bidx_core::BlockHeader::parse(b0_raw[..80].try_into().unwrap());
            let mut fb = bidx_parser::parse_block_full(&b0_raw, 0, b0_hash, &hdr).unwrap();
            utxo.apply_block_in_place(0, &mut fb.block_row, &mut fb.txs, &mut fb.inputs, &fb.outputs)
                .unwrap();
            utxo.set_tip(&TipState {
                height: 0,
                hash: b0_hash,
            })
            .unwrap();
        }

        let loader = ChLoader::native(ch.ch_config()).unwrap();
        loader.init_schema().unwrap();
        let mut ch_writer = LiveChWriter::open_transport(&ch.ch_config(), loader.transport(), false).unwrap();
        let mut seen_addresses = rustc_hash::FxHashSet::default();
        let mempool = Arc::new(Mempool::new());

        // Build two unconfirmed mempool transactions spending b0 coinbase.
        let cb_txid = bidx_core::dsha256(&b0_raw[81..]);
        let make_mp_tx = |locktime: u32| {
            let mut raw = Vec::new();
            raw.extend_from_slice(&2i32.to_le_bytes());
            raw.push(1);
            raw.extend_from_slice(cb_txid.as_bytes());
            raw.extend_from_slice(&0u32.to_le_bytes());
            raw.push(0);
            raw.extend_from_slice(&0xffff_fffdu32.to_le_bytes());
            raw.push(1);
            raw.extend_from_slice(&4_999_990_000u64.to_le_bytes());
            raw.push(p2wpkh.len() as u8);
            raw.extend_from_slice(&p2wpkh);
            raw.extend_from_slice(&locktime.to_le_bytes());
            let txid = bidx_core::dsha256(&raw);
            (raw, txid)
        };
        let (tx1_raw, tx1_hash) = make_mp_tx(1);
        let (tx2_raw, tx2_hash) = make_mp_tx(2);

        #[derive(Clone)]
        struct FallbackNode {
            b0_hash: Hash32,
            b1_hash: Hash32,
            b2_hash: Hash32,
            b1_raw: Vec<u8>,
            b2_raw: Vec<u8>,
            tx2_hash: Hash32,
            tx2_raw: Vec<u8>,
        }
        impl RpcTransport for FallbackNode {
            fn roundtrip(&self, body: &Value) -> Result<Value, bidx_live::RpcError> {
                let method = body["method"].as_str().unwrap_or("");
                let res = match method {
                    "getblockcount" => json!(2u32),
                    "getblockhash" => match body["params"][0].as_u64().unwrap_or(0) {
                        0 => json!(self.b0_hash.to_hex()),
                        1 => json!(self.b1_hash.to_hex()),
                        _ => json!(self.b2_hash.to_hex()),
                    },
                    "getblock" => {
                        let hx = body["params"][0].as_str().unwrap_or("");
                        if hx == self.b1_hash.to_hex() {
                            json!(hex::encode(&self.b1_raw))
                        } else {
                            json!(hex::encode(&self.b2_raw))
                        }
                    }
                    "getrawmempool" => json!([self.tx2_hash.to_hex()]),
                    "getrawtransaction" => json!(hex::encode(&self.tx2_raw)),
                    _ => json!(null),
                };
                Ok(json!({ "result": res, "error": null }))
            }
        }

        let fb_node = FallbackNode {
            b0_hash,
            b1_hash,
            b2_hash,
            b1_raw: b1_raw.clone(),
            b2_raw: b2_raw.clone(),
            tx2_hash,
            tx2_raw: tx2_raw.clone(),
        };
        let tracker_node = NodeClient::with_transport(Box::new(fb_node.clone()));
        let mp_node = NodeClient::with_transport(Box::new(fb_node));
        let tracker = LiveTracker::new(tracker_node, None, utxo.clone(), TrackerConfig::default());

        let mut serve_cfg = ServeConfig::default();
        serve_cfg.clickhouse.host = "127.0.0.1".into();
        serve_cfg.clickhouse.http_port = ch.port;
        let base_svc = crate::serve::build_service(serve_cfg).unwrap();
        let service = Arc::new(
            Service::new(
                base_svc.store.clone(),
                base_svc.cfg.clone(),
                base_svc.metrics.clone(),
                base_svc.health.clone(),
            )
            .with_mempool(Some(mempool.clone())),
        );
        let broker = SubscriptionBroker::new(16, 16);

        // 1. ZmqEvent::RawTx admits tx1 directly in memory without RPC!
        handle_zmq_envelope(
            ZmqEnvelope {
                event: ZmqEvent::RawTx(tx1_raw),
                sequence_gap: false,
            },
            &tracker,
            &loader,
            &mut ch_writer,
            &mut seen_addresses,
            &mempool,
            &mp_node,
            &utxo,
            &service,
            &broker,
            Network::Mainnet,
        )
        .unwrap();
        assert!(mempool.contains(tx1_hash.as_bytes()));

        // 2. Sequence MempoolRemoval evicts tx1 cleanly!
        handle_zmq_envelope(
            ZmqEnvelope {
                event: ZmqEvent::Sequence {
                    hash: tx1_hash,
                    kind: SequenceKind::MempoolRemoval { mempool_seq: 1 },
                },
                sequence_gap: false,
            },
            &tracker,
            &loader,
            &mut ch_writer,
            &mut seen_addresses,
            &mempool,
            &mp_node,
            &utxo,
            &service,
            &broker,
            Network::Mainnet,
        )
        .unwrap();
        assert!(!mempool.contains(tx1_hash.as_bytes()));

        // 3. Sequence MempoolAcceptance fetches tx2 if not yet received via rawtx.
        handle_zmq_envelope(
            ZmqEnvelope {
                event: ZmqEvent::Sequence {
                    hash: tx2_hash,
                    kind: SequenceKind::MempoolAcceptance { mempool_seq: 2 },
                },
                sequence_gap: false,
            },
            &tracker,
            &loader,
            &mut ch_writer,
            &mut seen_addresses,
            &mempool,
            &mp_node,
            &utxo,
            &service,
            &broker,
            Network::Mainnet,
        )
        .unwrap();
        assert!(mempool.contains(tx2_hash.as_bytes()));

        // 4. ZmqEvent::RawBlock(b1_raw) applies height 1 directly onto height 0 with zero RPC!
        handle_zmq_envelope(
            ZmqEnvelope {
                event: ZmqEvent::RawBlock(b1_raw),
                sequence_gap: false,
            },
            &tracker,
            &loader,
            &mut ch_writer,
            &mut seen_addresses,
            &mempool,
            &mp_node,
            &utxo,
            &service,
            &broker,
            Network::Mainnet,
        )
        .unwrap();
        assert_eq!(utxo.tip().unwrap().unwrap().height, 1);

        // 5. Duplicate HashBlock(b1_hash) and Sequence BlockConnect(b1_hash) short-circuit (`already_at_tip`).
        for ev in [
            ZmqEvent::HashBlock(b1_hash),
            ZmqEvent::Sequence {
                hash: b1_hash,
                kind: SequenceKind::BlockConnect,
            },
        ] {
            handle_zmq_envelope(
                ZmqEnvelope {
                    event: ev,
                    sequence_gap: false,
                },
                &tracker,
                &loader,
                &mut ch_writer,
                &mut seen_addresses,
                &mempool,
                &mp_node,
                &utxo,
                &service,
                &broker,
                Network::Mainnet,
            )
            .unwrap();
        }
        assert_eq!(utxo.tip().unwrap().unwrap().height, 1);

        // 6. Sequence gap (`sequence_gap: true`) triggers full `catch_up` (advancing to height 2) + mempool sync!
        handle_zmq_envelope(
            ZmqEnvelope {
                event: ZmqEvent::HashBlock(b2_hash),
                sequence_gap: true,
            },
            &tracker,
            &loader,
            &mut ch_writer,
            &mut seen_addresses,
            &mempool,
            &mp_node,
            &utxo,
            &service,
            &broker,
            Network::Mainnet,
        )
        .unwrap();
        assert_eq!(utxo.tip().unwrap().unwrap().height, 2);

        let _ = std::fs::remove_dir_all(&dir);
    }
    #[test]
    fn snapshot_bootstrap_replays_tail_and_produces_live_utxo_store() {
        let dir = temp_dir("snapshot-bootstrap");
        let blocks_dir = dir.join("blocks");
        std::fs::create_dir_all(&blocks_dir).unwrap();
        let utxo_dir = dir.join("utxo");

        let mut spk = vec![0x00, 0x14];
        spk.extend_from_slice(&[0x42u8; 20]);
        let (b0_raw, b0_hash) = build_raw_block(Hash32::ZERO, 0, &spk);
        let (b1_raw, b1_hash) = build_raw_block(b0_hash, 1, &spk);
        let (b2_raw, b2_hash) = build_raw_block(b1_hash, 2, &spk);
        let mut blk = Vec::new();
        for raw in [&b0_raw, &b1_raw, &b2_raw] {
            blk.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
            blk.extend_from_slice(&(raw.len() as u32).to_le_bytes());
            blk.extend_from_slice(raw);
        }
        std::fs::write(blocks_dir.join("blk00000.dat"), &blk).unwrap();
        let magic = u32::from_le_bytes(Network::Mainnet.magic_bytes());
        let mut rev = Vec::new();
        bidx_parser::encode_rev_record(magic, &b0_hash, &[], &mut rev);
        bidx_parser::encode_rev_record(magic, &b1_hash, &[], &mut rev);
        std::fs::write(blocks_dir.join("rev00000.dat"), &rev).unwrap();

        let (chain, _) = bidx_parser::build_chain_index(&blocks_dir).unwrap();
        assert_eq!(chain.tip_height(), Some(2));

        // Snapshot at height 0 with the genesis coinbase output. Tail replay
        // must add heights 1 and 2 and leave three live coinbase outputs.
        let genesis_txid = bidx_core::dsha256(&b0_raw[81..]);
        let snapshot_bytes = bidx_store::encode_snapshot_v2(
            Network::Mainnet.magic_bytes(),
            &b0_hash,
            &[(
                *genesis_txid.as_bytes(),
                vec![(0, 0, true, 5_000_000_000, spk.clone())],
            )],
        );
        #[derive(Clone)]
        struct SnapshotNode {
            snapshot_bytes: Vec<u8>,
            base_hash: Hash32,
            fail: bool,
            reject_legacy_call: bool,
            calls: std::sync::Arc<std::sync::Mutex<Vec<Value>>>,
        }
        impl RpcTransport for SnapshotNode {
            fn roundtrip(&self, body: &Value) -> Result<Value, bidx_live::RpcError> {
                assert_eq!(body["method"], "dumptxoutset");
                let call_index = {
                    let mut calls = self.calls.lock().unwrap();
                    calls.push(body["params"].clone());
                    calls.len()
                };
                if self.reject_legacy_call && call_index == 1 {
                    return Ok(json!({
                        "result": null,
                        "error": {"code": -8, "message": "Invalid snapshot type"}
                    }));
                }
                if self.fail {
                    return Ok(json!({
                        "result": null,
                        "error": {"code": -1, "message": "no snapshot"}
                    }));
                }
                let path = body["params"][0].as_str().unwrap();
                std::fs::write(path, &self.snapshot_bytes).unwrap();
                Ok(json!({
                    "result": {
                        "coins_written": 1,
                        "base_hash": self.base_hash.to_hex(),
                        "base_height": 0,
                        "path": path,
                        "txoutset_hash": "00".repeat(32)
                    },
                    "error": null
                }))
            }
        }
        let calls = std::sync::Arc::new(std::sync::Mutex::new(Vec::new()));
        let node = NodeClient::with_transport(Box::new(SnapshotNode {
            snapshot_bytes: snapshot_bytes.clone(),
            base_hash: b0_hash,
            fail: false,
            reject_legacy_call: true,
            calls: std::sync::Arc::clone(&calls),
        }));
        assert!(bootstrap_live_utxo_from_snapshot(
            &node,
            &blocks_dir,
            &utxo_dir,
            Network::Mainnet,
            &chain,
            2,
        )
        .unwrap());
        let calls = calls.lock().unwrap();
        assert_eq!(calls.len(), 2);
        assert_eq!(calls[0].as_array().unwrap().len(), 1);
        assert_eq!(calls[1][1], "latest");
        let sent_path = Path::new(calls[0][0].as_str().unwrap());
        assert!(
            sent_path.is_absolute(),
            "dumptxoutset path must be absolute so Core and bidx resolve it identically: {}",
            sent_path.display()
        );
        drop(calls);
        let store = UtxoStore::open_live(&utxo_dir).unwrap();
        assert_eq!(store.tip().unwrap().unwrap().height, 2);
        assert_eq!(store.tip().unwrap().unwrap().hash, b2_hash);
        assert_eq!(
            store
                .for_each_live_utxo(|_, _, _| Ok::<(), bidx_store::UtxoError>(()))
                .unwrap(),
            3
        );
        drop(store);

        // Regression: the daemon must call the snapshot handoff before
        // `drop_hash_index()`. Once the hash->height map is dropped the base
        // lookup fails and the handoff silently falls back to the sharded path.
        let mut dropped_chain = bidx_parser::build_chain_index(&blocks_dir).unwrap().0;
        dropped_chain.drop_hash_index();
        assert!(dropped_chain.hash_to_height.is_empty());
        let dropped_dir = dir.join("utxo-dropped-hash-index");
        let dropped_node = NodeClient::with_transport(Box::new(SnapshotNode {
            snapshot_bytes: snapshot_bytes.clone(),
            base_hash: b0_hash,
            fail: false,
            reject_legacy_call: false,
            calls: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        }));
        assert!(!bootstrap_live_utxo_from_snapshot(
            &dropped_node,
            &blocks_dir,
            &dropped_dir,
            Network::Mainnet,
            &dropped_chain,
            2,
        )
        .unwrap());
        assert!(!dropped_dir.join("CURRENT").exists());

        // Unknown snapshot base -> clean fallback (false), staging removed.
        let unknown_dir = dir.join("utxo-unknown");
        let unknown = NodeClient::with_transport(Box::new(SnapshotNode {
            snapshot_bytes: snapshot_bytes.clone(),
            base_hash: Hash32([0xAB; 32]),
            fail: false,
            reject_legacy_call: false,
            calls: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        }));
        assert!(!bootstrap_live_utxo_from_snapshot(
            &unknown,
            &blocks_dir,
            &unknown_dir,
            Network::Mainnet,
            &chain,
            2,
        )
        .unwrap());
        assert!(!unknown_dir.join("CURRENT").exists());

        // RPC failure -> error so the daemon can log and fall back.
        let fail_dir = dir.join("utxo-fail");
        let fail = NodeClient::with_transport(Box::new(SnapshotNode {
            snapshot_bytes,
            base_hash: b0_hash,
            fail: true,
            reject_legacy_call: false,
            calls: std::sync::Arc::new(std::sync::Mutex::new(Vec::new())),
        }));
        assert!(bootstrap_live_utxo_from_snapshot(
            &fail,
            &blocks_dir,
            &fail_dir,
            Network::Mainnet,
            &chain,
            2,
        )
        .is_err());
        assert!(!fail_dir.join("CURRENT").exists());

        let _ = std::fs::remove_dir_all(&dir);
    }

}
