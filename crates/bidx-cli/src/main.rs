use anyhow::{Context, Result};
use bench::{run_bench, BenchConfig};
use bidx_core::Network;
use clap::{Parser, Subcommand};

/// CLI-facing derived-index profile (mirrors `bidx_loader::schema::IndexProfile`).
#[derive(Debug, Clone, Copy, Default, clap::ValueEnum, PartialEq, Eq)]
pub enum IndexProfileArg {
    /// Materialize only the indexes consulted by `bidx serve` (default).
    /// Skips `inputs_by_prev_output`, `outputs_by_address`, and `spends_by_address`,
    /// saving ~565 GB of ClickHouse MergeTree storage on mainnet.
    #[default]
    Serving,
    /// Materialize all 19 historical derived index tables.
    Full,
}

impl From<IndexProfileArg> for bidx_loader::schema::IndexProfile {
    fn from(a: IndexProfileArg) -> Self {
        match a {
            IndexProfileArg::Serving => bidx_loader::schema::IndexProfile::Serving,
            IndexProfileArg::Full => bidx_loader::schema::IndexProfile::Full,
        }
    }
}

/// CLI-facing network enum (mirrors bidx_core::Network but is clap-typed).
#[derive(Debug, Clone, Copy, clap::ValueEnum)]
pub enum NetworkArg {
    Mainnet,
    Testnet3,
    Testnet4,
    Signet,
    Regtest,
}

impl From<NetworkArg> for Network {
    fn from(a: NetworkArg) -> Self {
        match a {
            NetworkArg::Mainnet => Network::Mainnet,
            NetworkArg::Testnet3 => Network::Testnet3,
            NetworkArg::Testnet4 => Network::Testnet4,
            NetworkArg::Signet => Network::Signet,
            NetworkArg::Regtest => Network::Regtest,
        }
    }
}
use std::path::PathBuf;
use tracing_subscriber::EnvFilter;

/// ClickHouse connection flags shared by every command that talks to the
/// server through `clickhouse-client`. Each flag falls back to the same
/// `BIDX_CLICKHOUSE__*` variable `bidx serve` reads, so one set of env vars
/// (e.g. a Kubernetes Secret) configures every command.
#[derive(Debug, Clone, clap::Args)]
pub struct ChArgs {
    #[arg(long, env = "BIDX_CLICKHOUSE__HOST", default_value = "localhost")]
    host: String,
    /// ClickHouse protocol port (9000/9440 auto-maps to HTTP 8123/8443 for the native driver).
    #[arg(long, env = "BIDX_CLICKHOUSE__PORT", default_value_t = 9000)]
    port: u16,
    /// Optional explicit HTTP/HTTPS port override (`8123` / `8443`) for the native driver.
    #[arg(long, env = "BIDX_CLICKHOUSE__HTTP_PORT")]
    http_port: Option<u16>,
    #[arg(long, env = "BIDX_CLICKHOUSE__USER", default_value = "default")]
    user: String,
    #[arg(long, env = "BIDX_CLICKHOUSE__PASSWORD", hide_env_values = true)]
    password: Option<String>,
    #[arg(long, env = "BIDX_CLICKHOUSE__DATABASE", default_value = "bitcoin")]
    database: String,
    /// Connect over TLS (required by ClickHouse Cloud; maps to port 8443 / HTTPS).
    #[arg(long, env = "BIDX_CLICKHOUSE__SECURE")]
    secure: bool,
}

impl From<ChArgs> for bidx_loader::ChConfig {
    fn from(a: ChArgs) -> Self {
        bidx_loader::ChConfig {
            host: a.host,
            port: a.port,
            http_port: a.http_port,
            user: a.user,
            password: a.password,
            database: a.database,
            secure: a.secure,
        }
    }
}

mod bench;
mod clickhouse;
mod daemon;
mod diskguard;
mod doctor;
mod interval_stats;
mod live;
mod pipeline;
mod preflight;
mod serve;
mod verify;

/// Test-only helpers shared across this crate's unit tests.
#[cfg(test)]
pub mod testlock {
    /// Tests that spawn a child process (`clickhouse-client`, the fake client,
    /// the live/bench paths) fork the whole test process. A concurrent thread
    /// mid-`fs::write` of an executable would have its write fd inherited by
    /// the child, and `execve` of that inode then fails with ETXTBSY. Holding
    /// this process-wide guard for the body of any test that spawns (or writes
    /// an executable script) keeps the fork and the writes from overlapping.
    static FORK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    pub fn fork_guard() -> std::sync::MutexGuard<'static, ()> {
        FORK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
    }
}

#[derive(Parser)]
#[command(
    name = "bidx",
    version,
    about = "Bitcoin blockchain indexer: blk*.dat -> Parquet -> ClickHouse"
)]
struct Cli {
    #[command(subcommand)]
    cmd: Cmd,

    /// Log filter (e.g. "info", "bidx=debug").
    #[arg(long, global = true, default_value = "info")]
    log: String,
}

#[derive(Subcommand)]
enum Cmd {
    /// Header pass only: scan blk files, reconstruct the main chain, print stats.
    Headers {
        /// Bitcoin Core blocks directory (contains blkNNNNN.dat; auto-resolved
        /// from `bitcoin.conf` / `~/.bitcoin` if omitted).
        #[arg(long)]
        blocks_dir: Option<PathBuf>,
        /// Path to `bitcoin.conf` (defaults to `~/.bitcoin/bitcoin.conf`).
        #[arg(long)]
        bitcoin_conf: Option<PathBuf>,
        /// Chain network hint when resolving `bitcoin.conf` sections/subdirectories.
        #[arg(long, value_enum)]
        network: Option<NetworkArg>,
    },

    /// Full ingest: parse blocks, link spends via UTXO store, write Parquet (or stream directly to ClickHouse).
    Parse {
        /// Bitcoin Core blocks directory (auto-resolved from `bitcoin.conf` /
        /// `~/.bitcoin` if omitted).
        #[arg(long)]
        blocks_dir: Option<PathBuf>,
        /// Path to `bitcoin.conf` (defaults to `~/.bitcoin/bitcoin.conf`).
        #[arg(long)]
        bitcoin_conf: Option<PathBuf>,
        /// Output directory for Parquet part files (optional when `--direct-clickhouse` is set).
        #[arg(long)]
        out: Option<PathBuf>,
        /// RocksDB UTXO store path (created if missing; optional when `--use-rev-files` is set).
        #[arg(long, required_unless_present = "use_rev_files")]
        utxo: Option<PathBuf>,
        /// Start height (inclusive). Default 0 (genesis).
        #[arg(long, default_value_t = 0)]
        start: u32,
        /// End height (exclusive). Default: chain tip.
        #[arg(long)]
        end: Option<u32>,
        /// Blocks per Parquet part file.
        #[arg(long, default_value_t = 10_000)]
        blocks_per_part: u32,
        /// Parser worker threads. Default: num_cpus.
        #[arg(long)]
        threads: Option<usize>,

        /// If given, run the disk-space pre-flight check: query the node's
        /// tip over RPC `getblockcount`, project the index's final size from
        /// the recorded checkpoints, and refuse to start if we'd leave <10 GiB
        /// free on the index filesystem at completion.
        #[arg(long)]
        rpc_url: Option<String>,

        /// Cookie file for the RPC call (used with --rpc-url when no
        /// user/password are needed separately). Defaults to
        /// ~/.bitcoin/.cookie for mainnet.
        #[arg(long)]
        rpc_cookie: Option<PathBuf>,

        /// Skip the disk-space startup check entirely.
        #[arg(long)]
        skip_disk_check: bool,

        /// Skip the *entire* startup pre-flight suite: file-descriptor and
        /// memory checks, directory writability, the RocksDB lock probe, and
        /// the disk-space checks. Intended for containers/CI; production runs
        /// should leave this off.
        #[arg(long)]
        skip_preflight: bool,

        /// Chain network override (auto-detected from the first blk file when
        /// absent: mainnet / testnet3 / testnet4 / signet / regtest).
        #[arg(long, value_enum)]
        network: Option<NetworkArg>,

        /// Override the disk-check checkpoint file path. Defaults to
        /// `<parent-of-utxo>/bidx-disk-checkpoints.txt`.
        #[arg(long)]
        checkpoint_file: Option<PathBuf>,

        /// Also capture raw witness stack elements into an optional
        /// `witnesses` Parquet table (and, when loaded, ClickHouse table).
        /// Off by default: the payload roughly doubles on-disk size and no hot
        /// table needs it.
        #[arg(long)]
        capture_witness: bool,

        /// RocksDB block-cache size in MiB. Default: auto-sized from the
        /// host's available memory. A larger cache is the biggest single lever
        /// on bulk-index throughput, since every spent input is a point lookup
        /// that otherwise reads a data block off disk.
        #[arg(long)]
        block_cache_mb: Option<usize>,

        /// In-memory recent-UTXO cache size in MiB. Default: auto-sized from
        /// the host's available memory. Answers spends of recently created
        /// outputs without a RocksDB lookup. Ignored by `live` (undo) mode.
        #[arg(long)]
        utxo_cache_mb: Option<usize>,

        /// Hard total memory budget for this `bidx parse` process in MiB.
        /// Overrides the auto profile that reserves RAM for a co-resident
        /// bitcoind + ClickHouse.
        #[arg(long)]
        memory_budget_mb: Option<u64>,

        /// Stream completed Parquet part files into ClickHouse in the
        /// background while parsing continues, then build derived indexes and
        /// materialized views at completion (eliminating a separate `bidx load`
        /// pass).
        #[arg(long)]
        stream_clickhouse: bool,

        /// Bypass Parquet files completely: stream enriched rows directly into
        /// ClickHouse over persistent 8 MiB-buffered `RowBinary` pipes, then
        /// export the live UTXO snapshot and build derived indexes at completion.
        #[arg(long)]
        direct_clickhouse: bool,

        /// Derived-index profile to materialize in ClickHouse (`serving` by
        /// default; `full` includes unreferenced analytical index tables).
        #[arg(long, value_enum, default_value_t = IndexProfileArg::Serving)]
        index_profile: IndexProfileArg,

        /// When `--stream-clickhouse` is set, stream Parquet part files over
        /// `clickhouse-client` stdin instead of server-side `file(...)`.
        #[arg(long, env = "BIDX_LOAD__UPLOAD")]
        upload: bool,

        /// When `--stream-clickhouse` is set, delete each Parquet part file as
        /// soon as ClickHouse confirms ingestion so bulk loads do not retain a
        /// second copy of the chain on disk.
        #[arg(long)]
        unlink_loaded_parts: bool,

        /// Emit a periodic performance & RocksDB snapshot every N blocks
        /// (`0` disables periodic output; default `100000`).
        #[arg(long, default_value_t = interval_stats::DEFAULT_STATS_INTERVAL)]
        stats_interval: u32,

        /// Resolve spent prevouts and fees directly from Bitcoin Core's
        /// `revNNNNN.dat` undo files in parallel on Rayon workers (zero RocksDB I/O).
        #[arg(long)]
        use_rev_files: bool,

        /// Partition the in-memory UTXO cache and window resolution across 64
        /// independent parallel shards (`ShardedUtxoEngine`).
        #[arg(long)]
        sharded_utxo: bool,

        /// Use the custom pure-Rust 64-shard Robin-Hood mmap UTXO engine (`FlatUtxoEngine`),
        /// eliminating RocksDB LSM compactions and WAL amplification completely.
        #[arg(long)]
        flat_utxo: bool,

        /// Concurrent partition worker count when `--use-rev-files` is set (`> 1` enables
        /// zero-reorder parallel partition ingestion directly to Parquet or ClickHouse).
        /// Defaults to `min(num_cpus, 8)` when `--use-rev-files` is active, or `1` to force
        /// single-consumer ordered mode.
        #[arg(long)]
        partition_workers: Option<usize>,

        #[command(flatten)]
        ch: ChArgs,
    },

    /// Import a Bitcoin Core `dumptxoutset` (`UTXO\xff` v2) snapshot directly into
    /// `UtxoStore` (RocksDB) or `FlatUtxoEngine` (`--flat-utxo`) so `bidx live` can
    /// start immediately after a `--use-rev-files` bulk sync.
    LoadUtxoSnapshot {
        /// Path to the binary snapshot produced by `bitcoin-cli dumptxoutset <path>`.
        #[arg(long)]
        snapshot: PathBuf,
        /// Target UTXO store directory (RocksDB by default, or `FlatUtxoEngine` with `--flat-utxo`).
        #[arg(long)]
        utxo: PathBuf,
        /// Bitcoin Core blocks directory (used to verify `base_blockhash` and resolve its height
        /// when `--base-height` is omitted).
        #[arg(long)]
        blocks_dir: Option<PathBuf>,
        /// Path to `bitcoin.conf` (defaults to `~/.bitcoin/bitcoin.conf`).
        #[arg(long)]
        bitcoin_conf: Option<PathBuf>,
        /// Optional explicit height of the snapshot's `base_blockhash` (skips scanning `blocks_dir`).
        #[arg(long)]
        base_height: Option<u32>,
        /// Chain network (auto-detected from `blocks_dir` or `bitcoin.conf` if omitted).
        #[arg(long, value_enum)]
        network: Option<NetworkArg>,
        /// Import into `FlatUtxoEngine` (64-shard Robin-Hood mmap table) instead of RocksDB.
        #[arg(long)]
        flat_utxo: bool,
    },

    /// Create ClickHouse schema (idempotent).
    InitDb {
        #[command(flatten)]
        ch: ChArgs,
    },

    /// Bulk-load Parquet files into ClickHouse.
    Load {
        /// Parquet output directory from `parse`.
        #[arg(long)]
        input: PathBuf,
        /// Stream the Parquet from this machine over the client connection
        /// instead of having the server read it from its own `user_files`.
        /// Required for ClickHouse Cloud or any server that cannot see the
        /// output directory.
        #[arg(long, env = "BIDX_LOAD__UPLOAD")]
        upload: bool,
        /// Derived-index profile to materialize (`serving` by default; `full`
        /// includes unreferenced analytical index tables).
        #[arg(long, value_enum, default_value_t = IndexProfileArg::Serving)]
        index_profile: IndexProfileArg,
        /// Chain network used to populate `address_prefix` and `scripthash_map`
        /// in a single fused binary pass after loading.
        #[arg(long, value_enum, default_value = "mainnet")]
        network: NetworkArg,
        #[command(flatten)]
        ch: ChArgs,
    },

    /// Track the chain tip live: reconcile with the node, apply new blocks,
    /// and handle reorgs via the UTXO undo log. Optionally appends to Parquet.
    Live {
        /// Bitcoin Core RPC URL (auto-resolved from `bitcoin.conf` `rpcport` /
        /// `rpcconnect` if omitted; falls back to `http://127.0.0.1:<port>`).
        #[arg(long, env = "BIDX_NODE__RPC_URL")]
        rpc_url: Option<String>,
        /// Path to `bitcoin.conf` (defaults to `~/.bitcoin/bitcoin.conf`).
        #[arg(long)]
        bitcoin_conf: Option<PathBuf>,
        /// Path to the node's .cookie file (used if user/password not given).
        #[arg(long, env = "BIDX_NODE__COOKIE")]
        cookie: Option<PathBuf>,
        #[arg(long, env = "BIDX_NODE__USER")]
        rpc_user: Option<String>,
        #[arg(long, env = "BIDX_NODE__PASSWORD", hide_env_values = true)]
        rpc_password: Option<String>,
        /// ZMQ hashblock endpoint, e.g. tcp://127.0.0.1:28332. If omitted,
        /// auto-detected from Bitcoin Core's `getzmqnotifications` at startup.
        #[arg(long, env = "BIDX_LIVE__ZMQ")]
        zmq: Option<String>,
        /// RocksDB UTXO store path (must match the one used by `parse`).
        #[arg(long, env = "BIDX_LIVE__UTXO")]
        utxo: PathBuf,
        /// Optional Parquet output directory; if set, live blocks append to
        /// rolling part files in the same layout as `parse`.
        #[arg(long)]
        out: Option<PathBuf>,
        /// Max reorg depth to auto-handle before aborting.
        #[arg(long, default_value_t = 100)]
        max_reorg_depth: u32,

        /// Bitcoin Core blocks dir (used only to auto-detect the network for
        /// the disk-space checkpoint section). If omitted, defaults to mainnet.
        #[arg(long)]
        blocks_dir: Option<PathBuf>,
        /// Chain network override (auto-detected from --blocks-dir if not set).
        #[arg(long, value_enum)]
        network: Option<NetworkArg>,
        /// Skip the disk-space startup check.
        #[arg(long)]
        skip_disk_check: bool,
        /// Skip the *entire* startup pre-flight suite: the Bitcoin Core local
        /// process + ZMQ `getzmqnotifications` checks, directory writability &
        /// RocksDB lock probe, and the disk-space checks.
        #[arg(long)]
        skip_preflight: bool,
        /// Override the disk-check checkpoint file path.
        #[arg(long)]
        checkpoint_file: Option<PathBuf>,
        /// Also append raw witness stack elements to the optional
        /// `witnesses` Parquet table (requires `--out`). Off by default.
        #[arg(long)]
        capture_witness: bool,

        /// Insert each applied block directly into ClickHouse over the client's
        /// stdin, bypassing Parquet, so the tip is queryable within the block's
        /// own apply time. Mutually exclusive with `--out`.
        #[arg(long, env = "BIDX_LIVE__CH_LIVE")]
        ch_live: bool,
        #[arg(long, env = "BIDX_CLICKHOUSE__HOST", default_value = "localhost")]
        ch_host: String,
        #[arg(long, env = "BIDX_CLICKHOUSE__PORT", default_value_t = 9000)]
        ch_port: u16,
        #[arg(long, env = "BIDX_CLICKHOUSE__USER", default_value = "default")]
        ch_user: String,
        #[arg(long, env = "BIDX_CLICKHOUSE__PASSWORD", hide_env_values = true)]
        ch_password: Option<String>,
        #[arg(long, env = "BIDX_CLICKHOUSE__DATABASE", default_value = "bitcoin")]
        ch_database: String,
        /// Connect the direct-insert pipes over TLS.
        #[arg(long, env = "BIDX_CLICKHOUSE__SECURE")]
        ch_secure: bool,
    },

    /// Parse a single block at a height and print it as JSON (debug).
    Inspect {
        /// Bitcoin Core blocks directory (auto-resolved from `bitcoin.conf` /
        /// `~/.bitcoin` if omitted).
        #[arg(long)]
        blocks_dir: Option<PathBuf>,
        /// Path to `bitcoin.conf` (defaults to `~/.bitcoin/bitcoin.conf`).
        #[arg(long)]
        bitcoin_conf: Option<PathBuf>,
        /// Chain network hint when resolving `bitcoin.conf`.
        #[arg(long, value_enum)]
        network: Option<NetworkArg>,
        #[arg(long)]
        height: u32,
    },

    /// Inspect and maintain the query-index catalogue.
    Index {
        #[command(subcommand)]
        action: IndexAction,
    },

    /// Print the ClickHouse config fragment that registers the `bidx-udf`
    /// executable UDFs (`bidxAddress` / `bidxParseAddress`) for rendering
    /// addresses from ad-hoc SQL. Drop the output into the server's
    /// `config.d/`.
    UdfConfig {
        /// Path to an installed `bidx-udf` binary.
        #[arg(long, default_value = "bidx-udf")]
        udf_bin: String,
        /// Chain network the UDFs should render for.
        #[arg(long, value_enum, default_value = "mainnet")]
        network: NetworkArg,
    },

    /// Serve the query API: Esplora-compatible REST, Electrum JSON-RPC, and
    /// Prometheus metrics / health endpoints. Configuration comes from a TOML
    /// file plus `BIDX_*` environment overrides.
    Serve {
        /// Path to a TOML config file. Without one, defaults + env are used.
        #[arg(long)]
        config: Option<PathBuf>,
    },

    /// Unified single-command turnkey daemon: initializes ClickHouse schema,
    /// reconciles `_bidx_sync_state` crash watermarks, runs parallel
    /// `DirectRowBinary` bulk catch-up if behind `blk*.dat`, and seamlessly
    /// hands off to live block + mempool sync while serving HTTP Esplora +
    /// stateful Electrum 1.4 TCP/TLS/WS with real-time push notifications.
    Run {
        /// Optional TOML config file for the query/Electrum server (`BIDX_*` env vars override).
        #[arg(long)]
        config: Option<PathBuf>,
        /// Bitcoin Core blocks directory (`blkNNNNN.dat`; auto-resolved from `bitcoin.conf`).
        #[arg(long)]
        blocks_dir: Option<PathBuf>,
        /// Path to `bitcoin.conf` (defaults to `~/.bitcoin/bitcoin.conf`).
        #[arg(long)]
        bitcoin_conf: Option<PathBuf>,
        /// RocksDB UTXO store path.
        #[arg(long, env = "BIDX_LIVE__UTXO")]
        utxo: PathBuf,
        /// Bitcoin Core RPC URL (auto-resolved from `bitcoin.conf` if omitted).
        #[arg(long, env = "BIDX_NODE__RPC_URL")]
        rpc_url: Option<String>,
        /// Path to Bitcoin Core `.cookie` file.
        #[arg(long, env = "BIDX_NODE__COOKIE")]
        cookie: Option<PathBuf>,
        #[arg(long, env = "BIDX_NODE__USER")]
        rpc_user: Option<String>,
        #[arg(long, env = "BIDX_NODE__PASSWORD", hide_env_values = true)]
        rpc_password: Option<String>,
        /// Optional ZMQ `hashblock` endpoint (auto-detected if omitted).
        #[arg(long, env = "BIDX_LIVE__ZMQ")]
        zmq: Option<String>,
        /// Chain network override.
        #[arg(long, value_enum)]
        network: Option<NetworkArg>,
        /// Derived-index profile (`serving` or `full`).
        #[arg(long, value_enum, default_value_t = IndexProfileArg::Serving)]
        index_profile: IndexProfileArg,
        /// Parser worker threads during bulk catch-up.
        #[arg(long)]
        threads: Option<usize>,
        /// RocksDB block-cache size in MiB during bulk catch-up.
        #[arg(long)]
        block_cache_mb: Option<usize>,
        /// In-memory UTXO cache size in MiB during bulk catch-up.
        #[arg(long)]
        utxo_cache_mb: Option<usize>,
        /// Hard total memory budget for the `bidx run` process in MiB. The
        /// default auto profile reserves RAM for co-resident bitcoind and
        /// ClickHouse; set this on dedicated hosts or to enforce a hard cap.
        #[arg(long, env = "BIDX_MEMORY_BUDGET_MB")]
        memory_budget_mb: Option<u64>,
        /// Capture raw witness stack elements.
        #[arg(long)]
        capture_witness: bool,
        /// Maximum reorg depth handled automatically in live mode.
        #[arg(long, default_value_t = 100)]
        max_reorg_depth: u32,
        /// Mempool reconciliation poll interval in milliseconds.
        #[arg(long, default_value_t = 2_000)]
        mempool_poll_ms: u64,
        /// Skip disk-space startup check.
        #[arg(long)]
        skip_disk_check: bool,
        /// Skip startup pre-flight checks.
        #[arg(long)]
        skip_preflight: bool,
        /// If ClickHouse is unreachable at startup, launch a local ClickHouse server
        /// automatically (prefers native `clickhouse` binary on PATH with tuned config;
        /// falls back to `docker compose up -d <service>`) and wait until it answers.
        #[arg(long)]
        start_clickhouse: bool,
        /// Explicit native `clickhouse` server binary path for `--start-clickhouse`.
        #[arg(long)]
        clickhouse_bin: Option<PathBuf>,
        /// Data & generated-config directory for native `--start-clickhouse`.
        #[arg(long, default_value = crate::clickhouse::DEFAULT_CLICKHOUSE_DATA_DIR)]
        clickhouse_data_dir: PathBuf,
        /// Compose service to start when `--start-clickhouse` uses Docker Compose.
        #[arg(long, default_value = crate::clickhouse::DEFAULT_COMPOSE_SERVICE)]
        clickhouse_service: String,
        /// Explicit compose file for `--start-clickhouse` (forces the Docker Compose backend).
        #[arg(long)]
        clickhouse_compose_file: Option<PathBuf>,
        #[command(flatten)]
        ch: ChArgs,
    },

    /// Run non-destructive configuration and dependency diagnostics:
    /// blocks/rev pairing, XOR handling, UTXO writability, disk headroom,
    /// Bitcoin Core RPC/ZMQ, ClickHouse schema state, serve TOML, and bind
    /// ports. Prints a corrective command for every failed check.
    Doctor {
        /// Bitcoin Core blocks directory (auto-resolved from `bitcoin.conf`).
        #[arg(long)]
        blocks_dir: Option<PathBuf>,
        /// Path to `bitcoin.conf` (defaults to `~/.bitcoin/bitcoin.conf`).
        #[arg(long)]
        bitcoin_conf: Option<PathBuf>,
        /// Chain network hint (defaults to the resolved bitcoin.conf network).
        #[arg(long, value_enum)]
        network: Option<NetworkArg>,
        /// RocksDB UTXO directory to check for writability/locks.
        #[arg(long, env = "BIDX_LIVE__UTXO")]
        utxo: Option<PathBuf>,
        /// Parquet output directory to include in the disk-headroom check.
        #[arg(long)]
        out: Option<PathBuf>,
        /// Bitcoin Core RPC URL (auto-resolved from bitcoin.conf).
        #[arg(long, env = "BIDX_NODE__RPC_URL")]
        rpc_url: Option<String>,
        /// Node `.cookie` file (used when rpc user/password are absent).
        #[arg(long, env = "BIDX_NODE__COOKIE")]
        rpc_cookie: Option<PathBuf>,
        #[arg(long, env = "BIDX_NODE__USER")]
        rpc_user: Option<String>,
        #[arg(long, env = "BIDX_NODE__PASSWORD", hide_env_values = true)]
        rpc_password: Option<String>,
        /// Serve TOML file to validate (same format as `bidx serve --config`).
        #[arg(long)]
        config: Option<PathBuf>,
        #[command(flatten)]
        ch: ChArgs,
    },

    /// Verify index integrity: structural invariants (unique heights, one
    /// coinbase per block, spend linking) plus optional agreement with a
    /// Bitcoin Core node tip. Exits non-zero when any hard check fails.
    Verify {
        #[command(flatten)]
        ch: ChArgs,
        /// Bitcoin Core RPC URL for the node-agreement check (auto-resolved
        /// from `bitcoin.conf` when `--bitcoin-conf` is given).
        #[arg(long)]
        rpc_url: Option<String>,
        /// Path to `bitcoin.conf` (defaults to `~/.bitcoin/bitcoin.conf`).
        #[arg(long)]
        bitcoin_conf: Option<PathBuf>,
        /// Node `.cookie` file (used when --rpc-user/--rpc-password are absent).
        #[arg(long)]
        rpc_cookie: Option<PathBuf>,
        #[arg(long)]
        rpc_user: Option<String>,
        #[arg(long)]
        rpc_password: Option<String>,
    },

    /// Apply pending schema migrations and report the schema version.
    Migrate {
        #[command(flatten)]
        ch: ChArgs,
    },

    /// Benchmark the ingest pipeline: run bidx against a blocks directory
    /// and report per-stage timing (header pass, parallel parse, sequential
    /// UTXO apply, Parquet sink) plus wall-clock throughput, CPU utilisation,
    /// and peak RSS. Use mode=headers/parse/utxo/sink to isolate stages.
    Bench(BenchConfig),
}

#[derive(Subcommand)]
enum IndexAction {
    /// List the query-index catalogue (name, mechanism, target table).
    List,
    /// Rebuild a backfilled index. Only `coinstats_by_height`, `scripthash_map`
    /// and `address_prefix` are backfills; every other index is maintained
    /// automatically by its materialized view.
    Rebuild {
        /// Index name (see `bidx index list`).
        name: String,
        /// Chain network, used to render `address_prefix` addresses with the
        /// right base58/bech32 prefix. Ignored by the SQL-only backfills.
        #[arg(long, value_enum, default_value = "mainnet")]
        network: NetworkArg,
        #[command(flatten)]
        ch: ChArgs,
    },
}

// Untested by design (coverage-exempt): `main` is the process entrypoint. It
// parses the real argv and installs the global tracing subscriber exactly once,
// so it cannot run inside a unit-test binary (that would conflict with the test
// harness's own argv and the already-installed subscriber). All logic it
// delegates to is in `run`, which is fully covered; the only uncovered lines
// here are these five glue lines.
// coverage-exempt
fn main() -> Result<()> {
    let cli = Cli::parse();
    tracing_subscriber::fmt()
        .with_env_filter(EnvFilter::new(&cli.log))
        .with_target(false)
        .init();
    run(cli)
}

/// Load and resolve `bitcoin.conf` parameters for CLI commands.
fn resolve_bitcoin_params(
    bitcoin_conf: Option<&std::path::Path>,
    network: Option<Network>,
    default_datadir: Option<&std::path::Path>,
    home_dir: Option<&std::path::Path>,
) -> Result<bidx_core::ResolvedBitcoinParams> {
    let conf = bidx_core::BitcoinCoreConf::load_or_default(bitcoin_conf, default_datadir)?;
    let fallback = default_datadir.unwrap_or_else(|| std::path::Path::new(".bitcoin"));
    Ok(conf.resolve(network, fallback, home_dir))
}

/// Resolve `--blocks-dir` from an explicit flag or `bitcoin.conf` / default datadir.
fn resolve_blocks_dir(
    explicit: Option<PathBuf>,
    params: &bidx_core::ResolvedBitcoinParams,
) -> PathBuf {
    explicit.unwrap_or_else(|| params.blocks_dir.clone())
}

/// Dispatch one parsed CLI invocation. Split from `main` so the command arms
/// are reachable from unit tests (which cannot call `main`, since it parses the
/// process argv and installs a global tracing subscriber).
fn run(cli: Cli) -> Result<()> {
    let home = std::env::var_os("HOME").map(PathBuf::from);
    let def_dir = bidx_core::default_bitcoin_datadir();

    match cli.cmd {
        Cmd::Headers {
            blocks_dir,
            bitcoin_conf,
            network,
        } => {
            let net = network.map(Into::into);
            let params = resolve_bitcoin_params(
                bitcoin_conf.as_deref(),
                net,
                def_dir.as_deref(),
                home.as_deref(),
            )?;
            let blocks_dir = resolve_blocks_dir(blocks_dir, &params);
            let (index, stats) =
                bidx_parser::build_chain_index(&blocks_dir).context("header pass failed")?;
            println!(
                "scanned {} files, {} records, {} unique blocks",
                stats.files_scanned, stats.total_records, stats.unique_blocks
            );
            println!(
                "main chain: height {} tip {}",
                stats.tip_height, stats.tip_hash
            );
            println!("orphans/stale: {}", stats.orphans);
            println!("chain index entries: {}", index.by_height.len());
        }

        Cmd::Parse {
            blocks_dir,
            bitcoin_conf,
            out,
            utxo,
            start,
            end,
            blocks_per_part,
            threads,
            rpc_url,
            rpc_cookie,
            skip_disk_check,
            skip_preflight,
            network,
            checkpoint_file,
            capture_witness,
            block_cache_mb,
            utxo_cache_mb,
            memory_budget_mb,
            stream_clickhouse,
            direct_clickhouse,
            index_profile,
            upload,
            unlink_loaded_parts,
            stats_interval,
            use_rev_files,
            sharded_utxo,
            flat_utxo,
            partition_workers,
            ch,
        } => {
            if stream_clickhouse && direct_clickhouse {
                anyhow::bail!("--stream-clickhouse and --direct-clickhouse are mutually exclusive");
            }
            if unlink_loaded_parts && !stream_clickhouse {
                anyhow::bail!("--unlink-loaded-parts requires --stream-clickhouse");
            }
            if !direct_clickhouse && out.is_none() {
                anyhow::bail!("--out is required unless --direct-clickhouse is set");
            }
            let engine_flags = (use_rev_files as u8) + (sharded_utxo as u8) + (flat_utxo as u8);
            if engine_flags > 1 {
                anyhow::bail!(
                    "--use-rev-files, --sharded-utxo, and --flat-utxo are mutually exclusive"
                );
            }
            let net: Option<Network> = network.map(Into::into);
            let params = resolve_bitcoin_params(
                bitcoin_conf.as_deref(),
                net,
                def_dir.as_deref(),
                home.as_deref(),
            )?;
            let blocks_dir = resolve_blocks_dir(blocks_dir, &params);
            let rpc_cookie = rpc_cookie.or_else(|| {
                bidx_core::discover_cookie_path(
                    None,
                    bitcoin_conf.as_deref(),
                    net,
                    def_dir.as_deref(),
                    home.as_deref(),
                )
            });
            let out = out.unwrap_or_default();
            let utxo = utxo.unwrap_or_default();
            let stream_ch = if direct_clickhouse {
                let loader = bidx_loader::ChLoader::new(ch.into())?;
                Some(pipeline::StreamClickHouseConfig {
                    loader,
                    mode: pipeline::StreamChMode::DirectRowBinary,
                    profile: index_profile.into(),
                })
            } else if stream_clickhouse {
                let loader = bidx_loader::ChLoader::new(ch.into())?;
                let mode = if upload {
                    pipeline::StreamChMode::ParquetUpload {
                        unlink_loaded_parts,
                    }
                } else {
                    pipeline::StreamChMode::ParquetServerFile {
                        unlink_loaded_parts,
                    }
                };
                Some(pipeline::StreamClickHouseConfig {
                    loader,
                    mode,
                    profile: index_profile.into(),
                })
            } else {
                None
            };
            pipeline::run_parse(pipeline::ParseConfig {
                blocks_dir,
                out,
                utxo,
                start,
                end,
                blocks_per_part,
                threads,
                rpc_url,
                rpc_cookie,
                skip_disk_check,
                skip_preflight,
                network: net.or(Some(params.network)),
                checkpoint_file,
                orphan_blocks: None,
                rpc_transport: None,
                capture_witness,
                block_cache_mb,
                utxo_cache_mb,
                memory_budget_mb,
                stats_interval,
                stream_clickhouse: stream_ch,
                use_rev_files,
                sharded_utxo,
                flat_utxo,
                partition_workers,
                prebuilt_utxo_export: None,
                prebuilt_chain_index: None,
                prebuilt_rev_index: None,
            })?;
        }

        Cmd::LoadUtxoSnapshot {
            snapshot,
            utxo,
            blocks_dir,
            bitcoin_conf,
            base_height,
            network,
            flat_utxo,
        } => {
            let net_opt: Option<Network> = network.map(Into::into);
            let params = resolve_bitcoin_params(
                bitcoin_conf.as_deref(),
                net_opt,
                def_dir.as_deref(),
                home.as_deref(),
            )?;
            let resolved_blocks = resolve_blocks_dir(blocks_dir, &params);
            let detected_net = net_opt
                .or_else(|| Network::detect_from_blocks_dir(&resolved_blocks))
                .unwrap_or(params.network);
            let resolve_height = |hash: &bidx_core::Hash32| -> Result<u32, String> {
                if let Some(h) = base_height {
                    return Ok(h);
                }
                let cache_path = resolved_blocks.join(".bidx-header-cache.bin");
                let (idx, _) = bidx_parser::build_chain_index_cached(&resolved_blocks, &cache_path)
                    .map_err(|e| format!("failed to build chain index from {}: {e}", resolved_blocks.display()))?;
                idx.hash_to_height
                    .get(hash)
                    .copied()
                    .ok_or_else(|| format!("snapshot base_blockhash {hash} not found in active chain"))
            };
            let stats = if flat_utxo {
                let engine = bidx_store::FlatUtxoEngine::open(&utxo)
                    .context("open FlatUtxoEngine for snapshot import")?;
                bidx_store::load_snapshot_into_flat_utxo(
                    &snapshot,
                    &engine,
                    Some(detected_net.magic_bytes()),
                    resolve_height,
                )
                .context("import UTXO snapshot into FlatUtxoEngine")?
            } else {
                let planned = bidx_core::plan_memory_for_host();
                let store = bidx_store::UtxoStore::open_planned_bulk(&utxo, &planned)
                    .context("open RocksDB UtxoStore for snapshot import")?;
                let st = bidx_store::load_snapshot_into_utxo_store(
                    &snapshot,
                    &store,
                    Some(detected_net.magic_bytes()),
                    resolve_height,
                )
                .context("import UTXO snapshot into UtxoStore")?;
                store.finalize_bulk_load()?;
                st
            };
            println!(
                "imported {} UTXOs across {} txids at height {} ({})",
                stats.coins_imported, stats.txids_seen, stats.base_height, stats.base_blockhash
            );
        }

        Cmd::InitDb { ch } => {
            let loader = bidx_loader::ChLoader::new(ch.into())?;
            loader.init_schema()?;
            println!("schema initialized");
        }

        Cmd::Load {
            input,
            upload,
            index_profile,
            network,
            ch,
        } => {
            preflight::check_and_raise_nofile()?;
            if !input.join("blocks").is_dir() {
                anyhow::bail!(
                    "Parquet input directory {} is missing `blocks/` subdirectory — \
                     pass the `--out` directory written by `bidx parse`",
                    input.display()
                );
            }
            let loader = bidx_loader::ChLoader::new(ch.into())?;
            loader
                .preflight_check()
                .context("ClickHouse startup pre-flight failed")?;
            let mode = if upload {
                bidx_loader::LoadMode::Upload
            } else {
                bidx_loader::LoadMode::ServerFile
            };
            loader.load_all_with_profile_and_opts(
                &input,
                mode,
                bidx_loader::BulkLoadOptions {
                    profile: index_profile.into(),
                    skip_utxos_by_address: false,
                    skip_scripthash_map: true,
                },
            )?;
            let net: Network = network.into();
            let (addr_n, sh_n) = loader.rebuild_address_and_scripthash_par(
                |ty, hash| bidx_serve::address::render_address(net, ty, hash),
                bidx_serve::address::scripthash_of,
            )?;
            println!("load complete ({addr_n} addresses, {sh_n} scripthashes indexed)");
        }

        Cmd::Inspect {
            blocks_dir,
            bitcoin_conf,
            network,
            height,
        } => {
            let net = network.map(Into::into);
            let params = resolve_bitcoin_params(
                bitcoin_conf.as_deref(),
                net,
                def_dir.as_deref(),
                home.as_deref(),
            )?;
            let blocks_dir = resolve_blocks_dir(blocks_dir, &params);
            pipeline::inspect_block(&blocks_dir, height)?;
        }

        Cmd::Index { action } => match action {
            IndexAction::List => {
                for spec in bidx_loader::schema::index_catalog() {
                    println!("{:<26} {:<20} {}", spec.name, spec.mechanism, spec.target);
                }
            }
            IndexAction::Rebuild { name, network, ch } => {
                let loader = bidx_loader::ChLoader::new(ch.into())?;
                if name == "address_prefix" {
                    // Needs base58/bech32 rendering, which the loader can't do.
                    let net: Network = network.into();
                    let n = loader.rebuild_address_prefix_par(|ty, hash| {
                        bidx_serve::address::render_address(net, ty, hash)
                    })?;
                    println!("rebuilt index {name} ({n} addresses)");
                } else if name == "address_and_scripthash" {
                    let net: Network = network.into();
                    let (addr_n, sh_n) = loader.rebuild_address_and_scripthash_par(
                        |ty, hash| bidx_serve::address::render_address(net, ty, hash),
                        bidx_serve::address::scripthash_of,
                    )?;
                    println!("rebuilt address_prefix ({addr_n}) and scripthash_map ({sh_n})");
                } else {
                    loader.rebuild_index(&name)?;
                    println!("rebuilt index {name}");
                }
            }
        },

        Cmd::Bench(cfg) => run_bench(cfg)?,

        Cmd::UdfConfig { udf_bin, network } => {
            let net: Network = network.into();
            print!("{}", bidx_loader::schema::udf_config_xml(&udf_bin, net));
        }

        Cmd::Serve { config } => serve::run_serve(serve::ServeArgs { config })?,

        Cmd::Run {
            config,
            blocks_dir,
            bitcoin_conf,
            utxo,
            rpc_url,
            cookie,
            rpc_user,
            rpc_password,
            zmq,
            network,
            index_profile,
            threads,
            block_cache_mb,
            utxo_cache_mb,
            memory_budget_mb,
            capture_witness,
            max_reorg_depth,
            mempool_poll_ms,
            skip_disk_check,
            skip_preflight,
            start_clickhouse,
            clickhouse_bin,
            clickhouse_data_dir,
            clickhouse_service,
            clickhouse_compose_file,
            ch,
        } => {
            let serve_cfg =
                bidx_serve::config::Config::load(config.as_deref()).map_err(|e| anyhow::anyhow!("{e}"))?;
            let net_opt: Option<Network> = network.map(Into::into);
            let params = resolve_bitcoin_params(
                bitcoin_conf.as_deref(),
                net_opt,
                def_dir.as_deref(),
                home.as_deref(),
            )?;
            let net = net_opt.unwrap_or(params.network);
            let blocks_dir = resolve_blocks_dir(blocks_dir, &params);
            let cookie = cookie.or_else(|| {
                bidx_core::discover_cookie_path(
                    None,
                    bitcoin_conf.as_deref(),
                    Some(net),
                    def_dir.as_deref(),
                    home.as_deref(),
                )
            });
            let ch_cfg: bidx_loader::ChConfig = ch.into();
            let resolved_http_port = bidx_loader::driver::resolve_http_port(
                ch_cfg.port,
                ch_cfg.secure,
                ch_cfg.http_port,
            );
            let autostart = start_clickhouse.then(|| clickhouse::StartOptions {
                clickhouse_bin,
                data_dir: clickhouse_data_dir,
                http_port: resolved_http_port,
                tcp_port: ch_cfg.port,
                user: ch_cfg.user.clone(),
                password: ch_cfg.password.clone(),
                compose_file: clickhouse_compose_file,
                service: clickhouse_service,
                ..Default::default()
            });
            daemon::run_daemon(daemon::DaemonConfig {
                blocks_dir,
                utxo_dir: utxo,
                rpc: bidx_live::RpcConfig {
                    url: rpc_url.unwrap_or(params.rpc_url),
                    cookie_path: cookie,
                    user: rpc_user.or(params.rpc_user),
                    password: rpc_password.or(params.rpc_password),
                },
                zmq_endpoint: zmq.or(params.zmq_hashblock),
                ch: ch_cfg,
                serve_cfg,
                network: net,
                index_profile: index_profile.into(),
                threads,
                block_cache_mb,
                utxo_cache_mb,
                memory_budget_mb,
                capture_witness,
                max_reorg_depth,
                skip_preflight,
                skip_disk_check: skip_disk_check || skip_preflight,
                mempool_poll_interval: std::time::Duration::from_millis(mempool_poll_ms.max(10)),
                max_live_ticks: None,
                clickhouse_autostart: autostart,
            })?;
        }

        Cmd::Doctor {
            blocks_dir,
            bitcoin_conf,
            network,
            utxo,
            out,
            rpc_url,
            rpc_cookie,
            rpc_user,
            rpc_password,
            config,
            ch,
        } => {
            let net: Network = network.map(Into::into).unwrap_or(Network::Mainnet);
            let params = resolve_bitcoin_params(
                bitcoin_conf.as_deref(),
                Some(net),
                def_dir.as_deref(),
                home.as_deref(),
            )?;
            let net = network.map(Into::into).unwrap_or(params.network);
            let blocks_dir = Some(resolve_blocks_dir(blocks_dir, &params));
            let rpc_url = rpc_url.or_else(|| {
                (bitcoin_conf.is_some() || rpc_cookie.is_some()).then(|| params.rpc_url.clone())
            });
            let rpc_cookie = rpc_cookie.or_else(|| {
                bidx_core::discover_cookie_path(
                    None,
                    bitcoin_conf.as_deref(),
                    Some(net),
                    def_dir.as_deref(),
                    home.as_deref(),
                )
            });
            let rpc = rpc_url.map(|url| {
                doctor::rpc_config(
                    url,
                    rpc_cookie,
                    rpc_user.or(params.rpc_user),
                    rpc_password.or(params.rpc_password),
                )
            });
            // When a serve config is supplied, use its bind addresses for
            // the port checks; otherwise the check is skipped.
            let (api_addr, metrics_addr, tcp_addr, tls_addr, ws_addr) =
                match &config {
                    Some(path) => match bidx_serve::config::Config::load(Some(path)) {
                        Ok(cfg) => (
                            Some(cfg.api_addr),
                            Some(cfg.metrics_addr),
                            cfg.electrum_server.tcp_addr,
                            cfg.electrum_server.tls_addr,
                            cfg.electrum_server.ws_addr,
                        ),
                        Err(_) => (None, None, None, None, None),
                    },
                    None => (None, None, None, None, None),
                };
            doctor::run_doctor_cli(doctor::DoctorArgs {
                blocks_dir,
                utxo_dir: utxo,
                out_dir: out,
                network: net,
                clickhouse: Some(ch.into()),
                rpc,
                api_addr,
                metrics_addr,
                electrum_tcp_addr: tcp_addr,
                electrum_tls_addr: tls_addr,
                electrum_ws_addr: ws_addr,
                serve_config: config,
            })?;
        }

        Cmd::Verify {
            ch,
            rpc_url,
            bitcoin_conf,
            rpc_cookie,
            rpc_user,
            rpc_password,
        } => {
            let params = resolve_bitcoin_params(
                bitcoin_conf.as_deref(),
                None,
                def_dir.as_deref(),
                home.as_deref(),
            )?;
            let rpc_url = rpc_url.or_else(|| {
                if bitcoin_conf.is_some() {
                    Some(params.rpc_url.clone())
                } else {
                    None
                }
            });
            let rpc_cookie = rpc_cookie.or_else(|| {
                bidx_core::discover_cookie_path(
                    None,
                    bitcoin_conf.as_deref(),
                    Some(params.network),
                    def_dir.as_deref(),
                    home.as_deref(),
                )
            });
            verify::run_verify(verify::VerifyArgs {
                ch: ch.into(),
                rpc_url,
                rpc_cookie,
                rpc_user: rpc_user.or(params.rpc_user),
                rpc_password: rpc_password.or(params.rpc_password),
            })?;
        }

        Cmd::Migrate { ch } => {
            let loader = bidx_loader::ChLoader::new(ch.into())?;
            let applied = loader.migrate()?;
            if applied.is_empty() {
                println!(
                    "schema up to date (version {})",
                    bidx_loader::schema::SCHEMA_VERSION
                );
            } else {
                println!("applied migrations: {applied:?}");
            }
        }

        Cmd::Live {
            rpc_url,
            bitcoin_conf,
            cookie,
            rpc_user,
            rpc_password,
            zmq,
            utxo,
            out,
            max_reorg_depth,
            blocks_dir,
            network,
            skip_disk_check,
            skip_preflight,
            checkpoint_file,
            capture_witness,
            ch_live,
            ch_host,
            ch_port,
            ch_user,
            ch_password,
            ch_database,
            ch_secure,
        } => {
            let net: Option<Network> = network.map(Into::into);
            let params = resolve_bitcoin_params(
                bitcoin_conf.as_deref(),
                net,
                def_dir.as_deref(),
                home.as_deref(),
            )?;
            let cookie = cookie.or_else(|| {
                bidx_core::discover_cookie_path(
                    None,
                    bitcoin_conf.as_deref(),
                    net.or(Some(params.network)),
                    def_dir.as_deref(),
                    home.as_deref(),
                )
            });
            live::run_live(live::LiveConfig {
                rpc_url: rpc_url.unwrap_or(params.rpc_url),
                cookie,
                rpc_user: rpc_user.or(params.rpc_user),
                rpc_password: rpc_password.or(params.rpc_password),
                zmq: zmq.or(params.zmq_hashblock),
                utxo,
                out,
                max_reorg_depth,
                blocks_dir: blocks_dir.or_else(|| Some(params.blocks_dir.clone())),
                network: net.or(Some(params.network)),
                // `--skip-preflight` is the umbrella bypass: it also disables
                // the growth-projection disk check that otherwise runs after
                // the live-node suite (both are pre-flight work).
                skip_disk_check: skip_disk_check || skip_preflight,
                skip_preflight,
                checkpoint_file,
                capture_witness,
                ch_live,
                ch: bidx_loader::ChConfig {
                    host: ch_host,
                    port: ch_port,
                    http_port: None,
                    user: ch_user,
                    password: ch_password,
                    database: ch_database,
                    secure: ch_secure,
                },
            })?;
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn network_arg_maps_to_bidx_core_network() {
        let pairs = [
            (NetworkArg::Mainnet, Network::Mainnet),
            (NetworkArg::Testnet3, Network::Testnet3),
            (NetworkArg::Testnet4, Network::Testnet4),
            (NetworkArg::Signet, Network::Signet),
            (NetworkArg::Regtest, Network::Regtest),
        ];
        for (a, expected) in pairs {
            let back: Network = a.into();
            assert_eq!(back, expected);
        }
    }

    #[test]
    fn cli_parses_all_subcommand_shapes() {
        // Headers
        let c = Cli::try_parse_from(["bidx", "headers", "--blocks-dir", "/tmp/x"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // Inspect
        let c = Cli::try_parse_from(["bidx", "inspect", "--blocks-dir", "/tmp/x", "--height", "7"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // Parse (minimal)
        let c = Cli::try_parse_from([
            "bidx",
            "parse",
            "--blocks-dir",
            "/tmp/x",
            "--out",
            "/tmp/y",
            "--utxo",
            "/tmp/z",
        ]);
        assert!(c.is_ok(), "{:?}", c.err());
        // Load
        let c = Cli::try_parse_from(["bidx", "load", "--input", "/tmp/y"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // InitDb
        let c = Cli::try_parse_from(["bidx", "init-db", "--host", "db.example"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // Live (minimal)
        let c = Cli::try_parse_from(["bidx", "live", "--utxo", "/tmp/z"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // Bench with sensible args
        let c = Cli::try_parse_from(["bidx", "bench", "--blocks-dir", "/tmp/x", "--mode", "full"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // The umbrella `--skip-preflight` flag parses on every pre-flight subcommand.
        let c = Cli::try_parse_from([
            "bidx",
            "parse",
            "--blocks-dir",
            "/tmp/x",
            "--out",
            "/tmp/y",
            "--utxo",
            "/tmp/z",
            "--skip-preflight",
        ]);
        assert!(c.is_ok(), "{:?}", c.err());
        let c = Cli::try_parse_from(["bidx", "live", "--utxo", "/tmp/z", "--skip-preflight"]);
        assert!(c.is_ok(), "{:?}", c.err());
        let c = Cli::try_parse_from([
            "bidx",
            "bench",
            "--blocks-dir",
            "/tmp/x",
            "--mode",
            "full",
            "--skip-preflight",
        ]);
        assert!(c.is_ok(), "{:?}", c.err());
        // Serve with no config (defaults + env).
        let c = Cli::try_parse_from(["bidx", "serve"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // Serve with a config path.
        let c = Cli::try_parse_from(["bidx", "serve", "--config", "/etc/bidx/bidx.toml"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // Verify (minimal and with node RPC).
        let c = Cli::try_parse_from(["bidx", "verify"]);
        assert!(c.is_ok(), "{:?}", c.err());
        let c = Cli::try_parse_from(["bidx", "verify", "--rpc-url", "http://127.0.0.1:8332"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // Migrate.
        let c = Cli::try_parse_from(["bidx", "migrate", "--database", "btc"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // UdfConfig (minimal and with args).
        let c = Cli::try_parse_from(["bidx", "udf-config"]);
        assert!(c.is_ok(), "{:?}", c.err());
        let c = Cli::try_parse_from(["bidx", "udf-config", "--network", "signet"]);
        assert!(c.is_ok(), "{:?}", c.err());
        // Reject unknown
        assert!(Cli::try_parse_from(["bidx", "bogus-command"]).is_err());
    }

    #[test]
    fn cli_parse_rejects_conflicting_or_missing_args() {
        // Parse requires --utxo.
        let c = Cli::try_parse_from(["bidx", "parse", "--blocks-dir", "/tmp/x"]);
        assert!(c.is_err());
        // Inspect requires a height.
        let c = Cli::try_parse_from(["bidx", "inspect", "--blocks-dir", "/tmp/x"]);
        assert!(c.is_err());
        // Global log filter accepted.
        let c = Cli::try_parse_from([
            "bidx",
            "--log",
            "bidx=debug",
            "headers",
            "--blocks-dir",
            "/tmp/x",
        ]);
        assert!(c.is_ok());
        assert_eq!(c.unwrap().log, "bidx=debug");
    }

    fn cli(args: &[&str]) -> Cli {
        Cli::try_parse_from(args).unwrap()
    }

    #[test]
    fn run_command_parses_clickhouse_autostart_flags() {
        // Defaults: auto-start off, service defaults to `clickhouse`.
        let c = cli(&["bidx", "run", "--utxo", "/tmp/z"]);
        match c.cmd {
            Cmd::Run {
                start_clickhouse,
                clickhouse_bin,
                clickhouse_data_dir,
                clickhouse_service,
                clickhouse_compose_file,
                ..
            } => {
                assert!(!start_clickhouse);
                assert!(clickhouse_bin.is_none());
                assert_eq!(
                    clickhouse_data_dir,
                    std::path::Path::new(crate::clickhouse::DEFAULT_CLICKHOUSE_DATA_DIR)
                );
                assert_eq!(clickhouse_service, crate::clickhouse::DEFAULT_COMPOSE_SERVICE);
                assert!(clickhouse_compose_file.is_none());
            }
            _ => panic!("expected Run"),
        }

        // Explicit values round-trip.
        let c = cli(&[
            "bidx",
            "run",
            "--utxo",
            "/tmp/z",
            "--start-clickhouse",
            "--clickhouse-bin",
            "/usr/bin/clickhouse",
            "--clickhouse-data-dir",
            "/var/lib/bidx-ch",
            "--clickhouse-service",
            "ch",
            "--clickhouse-compose-file",
            "/etc/bidx/compose.yml",
        ]);
        match c.cmd {
            Cmd::Run {
                start_clickhouse,
                clickhouse_bin,
                clickhouse_data_dir,
                clickhouse_service,
                clickhouse_compose_file,
                ..
            } => {
                assert!(start_clickhouse);
                assert_eq!(
                    clickhouse_bin.as_deref(),
                    Some(std::path::Path::new("/usr/bin/clickhouse"))
                );
                assert_eq!(
                    clickhouse_data_dir,
                    std::path::Path::new("/var/lib/bidx-ch")
                );
                assert_eq!(clickhouse_service, "ch");
                assert_eq!(
                    clickhouse_compose_file.as_deref(),
                    Some(std::path::Path::new("/etc/bidx/compose.yml"))
                );
            }
            _ => panic!("expected Run"),
        }
    }

    #[test]
    fn ch_args_map_onto_loader_config_including_tls() {
        let c = cli(&[
            "bidx",
            "init-db",
            "--host",
            "ch.cloud",
            "--port",
            "9440",
            "--user",
            "ingest",
            "--password",
            "pw",
            "--database",
            "btc",
            "--secure",
        ]);
        let Cmd::InitDb { ch } = c.cmd else {
            panic!("expected init-db")
        };
        let cfg: bidx_loader::ChConfig = ch.into();
        assert_eq!(
            (
                cfg.host.as_str(),
                cfg.port,
                cfg.user.as_str(),
                cfg.password.as_deref(),
                cfg.database.as_str(),
                cfg.secure
            ),
            ("ch.cloud", 9440, "ingest", Some("pw"), "btc", true)
        );
        // Defaults: plain TCP to localhost:9000, no password.
        let Cmd::Migrate { ch } = cli(&["bidx", "migrate"]).cmd else {
            panic!("expected migrate")
        };
        let cfg: bidx_loader::ChConfig = ch.into();
        assert!(!cfg.secure && cfg.password.is_none() && cfg.port == 9000);
        // load --upload and live --ch-secure parse.
        let Cmd::Load { upload, .. } = cli(&["bidx", "load", "--input", "/x", "--upload"]).cmd
        else {
            panic!("expected load")
        };
        assert!(upload);
        let Cmd::Live { ch_secure, .. } = cli(&["bidx", "live", "--utxo", "/x", "--ch-secure"]).cmd
        else {
            panic!("expected live")
        };
        assert!(ch_secure);
    }

    #[test]
    fn run_load_upload_arm_reaches_success_with_a_fake_client() {
        with_fake_client("upload", || {
            let dir = std::env::temp_dir().join(format!("bidx-cli-upload-{}", std::process::id()));
            std::fs::create_dir_all(dir.join("blocks")).unwrap();
            std::fs::write(dir.join("blocks").join("part-00000.parquet"), b"PAR1").unwrap();
            let c = cli(&["bidx", "load", "--upload", "--input", dir.to_str().unwrap()]);
            assert!(run(c).is_ok());
            let _ = std::fs::remove_dir_all(&dir);
        });
    }

    /// Run `f` with `BIDX_CLICKHOUSE_CLIENT` pointing at a fake client that
    /// exits 0, so the ClickHouse-backed dispatch arms reach their success
    /// path. Holds the fork guard so the env mutation and the child spawn don't
    /// race other tests.
    fn with_fake_client(tag: &str, f: impl FnOnce()) {
        let _g = testlock::fork_guard();
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("bidx-cli-ch-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_file(&dir);
        std::fs::write(&dir, "#!/bin/sh\nexit 0\n").unwrap();
        let mut perms = std::fs::metadata(&dir).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&dir, perms).unwrap();

        let saved = std::env::var_os("BIDX_CLICKHOUSE_CLIENT");
        std::env::set_var("BIDX_CLICKHOUSE_CLIENT", &dir);
        f();
        match saved {
            Some(v) => std::env::set_var("BIDX_CLICKHOUSE_CLIENT", v),
            None => std::env::remove_var("BIDX_CLICKHOUSE_CLIENT"),
        }
        let _ = std::fs::remove_file(&dir);
    }

    #[test]
    fn run_index_list_prints_the_catalogue() {
        // Pure: prints every catalogue entry, no I/O.
        let c = cli(&["bidx", "index", "list"]);
        assert!(run(c).is_ok());
    }

    #[test]
    fn run_udf_config_prints_the_fragment_for_the_network() {
        // Pure: prints the XML fragment; no ClickHouse or child process.
        let c = cli(&[
            "bidx",
            "udf-config",
            "--udf-bin",
            "/opt/bidx-udf",
            "--network",
            "regtest",
        ]);
        assert!(run(c).is_ok());
    }

    #[test]
    fn run_headers_reports_a_missing_blocks_dir() {
        let c = cli(&["bidx", "headers", "--blocks-dir", "/definitely/not/here"]);
        let e = run(c).unwrap_err();
        assert!(e.to_string().contains("header pass failed"), "{e}");
    }

    #[test]
    fn run_inspect_fails_on_a_missing_block() {
        let c = cli(&[
            "bidx",
            "inspect",
            "--blocks-dir",
            "/definitely/not/here",
            "--height",
            "0",
        ]);
        assert!(run(c).is_err());
    }

    #[test]
    fn run_initdb_and_migrate_fail_without_a_clickhouse_client() {
        let _g = testlock::fork_guard();
        // No clickhouse-client on PATH in the sandbox → NoClient error, not a
        // panic. Exercises the InitDb and Migrate dispatch arms.
        let c = cli(&["bidx", "init-db", "--host", "localhost"]);
        assert!(run(c).is_err());
        let c = cli(&["bidx", "migrate", "--host", "localhost"]);
        assert!(run(c).is_err());
    }

    #[test]
    fn run_load_fails_without_a_clickhouse_client() {
        let _g = testlock::fork_guard();
        // Missing `blocks/` directory fails pre-flight immediately.
        let c = cli(&["bidx", "load", "--input", "/tmp/nope"]);
        assert!(run(c).is_err());

        // Valid `blocks/` directory fails when no `clickhouse-client` is on PATH.
        let dir = std::env::temp_dir().join(format!("bidx-load-noclient-{}", std::process::id()));
        std::fs::create_dir_all(dir.join("blocks")).unwrap();
        let c2 = cli(&["bidx", "load", "--input", dir.to_str().unwrap()]);
        assert!(run(c2).is_err());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_index_rebuild_fails_without_a_clickhouse_client() {
        let _g = testlock::fork_guard();
        let c = cli(&["bidx", "index", "rebuild", "coinstats_by_height"]);
        assert!(run(c).is_err());
    }

    #[test]
    fn run_serve_propagates_a_bad_config_path() {
        let c = cli(&["bidx", "serve", "--config", "/definitely/not/here.toml"]);
        assert!(run(c).is_err());
    }

    #[test]
    fn run_verify_fails_without_a_clickhouse_client() {
        let _g = testlock::fork_guard();
        let c = cli(&["bidx", "verify", "--host", "localhost"]);
        assert!(run(c).is_err());
    }

    #[test]
    fn run_clickhouse_arms_succeed_with_a_fake_client() {
        // With a fake client on BIDX_CLICKHOUSE_CLIENT every ClickHouse-backed
        // arm reaches its success println.
        with_fake_client("ok", || {
            let load_dir =
                std::env::temp_dir().join(format!("bidx-cli-load-ok-{}", std::process::id()));
            std::fs::create_dir_all(load_dir.join("blocks")).unwrap();
            assert!(run(cli(&["bidx", "init-db"])).is_ok());
            assert!(run(cli(&[
                "bidx",
                "load",
                "--input",
                load_dir.to_str().unwrap(),
                "--index-profile",
                "full"
            ]))
            .is_ok());
            let _ = std::fs::remove_dir_all(&load_dir);
            assert!(run(cli(&["bidx", "index", "rebuild", "coinstats_by_height"])).is_ok());
            // address_prefix routes through the Rust renderer (0 rows here).
            assert!(run(cli(&["bidx", "index", "rebuild", "address_prefix"])).is_ok());
            // fused binary address_prefix + scripthash_map rebuild (0 rows here).
            assert!(run(cli(&["bidx", "index", "rebuild", "address_and_scripthash"])).is_ok());
            // migrate: schema_version parses "0" → reports up to date.
            assert!(run(cli(&["bidx", "migrate"])).is_ok());
        });
    }

    /// Run `f` with `BIDX_CLICKHOUSE_CLIENT` pointing at a fake client that
    /// answers the `address_prefix` source query with one P2PKH row and echoes
    /// any other query, so the CLI's render closure actually runs.
    fn with_address_prefix_client(tag: &str, f: impl FnOnce()) {
        let _g = testlock::fork_guard();
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("bidx-cli-ap-{tag}-{}", std::process::id()));
        let bin_row =
            std::env::temp_dir().join(format!("bidx-cli-ap-{tag}-{}.bin", std::process::id()));
        let _ = std::fs::remove_file(&dir);
        let _ = std::fs::remove_file(&bin_row);
        let mut raw_33 = vec![2u8];
        raw_33.extend_from_slice(&[
            0x62, 0xe9, 0x07, 0xb1, 0x5c, 0xbf, 0x27, 0xd5, 0x42, 0x53, 0x99, 0xeb, 0xf6, 0xf0,
            0xfb, 0x50, 0xeb, 0xb8, 0x8f, 0x18, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0, 0,
        ]);
        std::fs::write(&bin_row, &raw_33).unwrap();
        // hash160 62e907b1... is the genesis P2PKH address on mainnet.
        let body = format!(
            "#!/bin/sh\n\
             for a in \"$@\"; do case \"$a\" in --query=*SELECT*DISTINCT*FORMAT*RowBinary*) cat '{}'; exit 0;; esac; done\n\
             for a in \"$@\"; do case \"$a\" in --query=*DISTINCT*script_type*) printf '2\\t{}' ; exit 0;; esac; done\n\
             for a in \"$@\"; do case \"$a\" in --query=*FORMAT*RowBinary*) cat >/dev/null; exit 0;; esac; done\n\
             for a in \"$@\"; do case \"$a\" in --query=*) echo \"$a\";; esac; done\n\
             exit 0\n",
            bin_row.display(),
            "62e907b15cbf27d5425399ebf6f0fb50ebb88f18000000000000000000000000"
        );
        std::fs::write(&dir, body).unwrap();
        let mut perms = std::fs::metadata(&dir).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&dir, perms).unwrap();

        let saved = std::env::var_os("BIDX_CLICKHOUSE_CLIENT");
        std::env::set_var("BIDX_CLICKHOUSE_CLIENT", &dir);
        f();
        match saved {
            Some(v) => std::env::set_var("BIDX_CLICKHOUSE_CLIENT", v),
            None => std::env::remove_var("BIDX_CLICKHOUSE_CLIENT"),
        }
        let _ = std::fs::remove_file(&bin_row);
        let _ = std::fs::remove_file(&dir);
    }

    #[test]
    fn run_index_rebuild_address_prefix_renders_a_mainnet_address() {
        with_address_prefix_client("mainnet", || {
            let load_dir =
                std::env::temp_dir().join(format!("bidx-cli-load-ap-{}", std::process::id()));
            std::fs::create_dir_all(load_dir.join("blocks")).unwrap();
            assert!(run(cli(&["bidx", "index", "rebuild", "address_prefix"])).is_ok());
            assert!(run(cli(
                &["bidx", "index", "rebuild", "address_and_scripthash",]
            ))
            .is_ok());
            assert!(run(cli(&[
                "bidx",
                "load",
                "--input",
                load_dir.to_str().unwrap()
            ]))
            .is_ok());
            let _ = std::fs::remove_dir_all(&load_dir);
            // An explicit network arg is accepted too.
            assert!(run(cli(&[
                "bidx",
                "index",
                "rebuild",
                "address_prefix",
                "--network",
                "testnet3",
            ]))
            .is_ok());
        });
    }

    /// A fake client that answers the schema-version query with `version` and
    /// exits 0 for everything else, so `migrate` takes a deterministic branch:
    /// a version below `SCHEMA_VERSION` applies the pending migrations (the
    /// "applied" arm), and one at/above it applies nothing (the "up to date"
    /// arm).
    fn with_versioned_client(tag: &str, version: u32, f: impl FnOnce()) {
        let _g = testlock::fork_guard();
        use std::os::unix::fs::PermissionsExt;
        let dir = std::env::temp_dir().join(format!("bidx-cli-ver-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_file(&dir);
        let body = format!(
            "#!/bin/sh\n\
             for a in \"$@\"; do case \"$a\" in --query=*max*version*) echo {version}; exit 0;; esac; done\n\
             exit 0\n"
        );
        std::fs::write(&dir, body).unwrap();
        let mut perms = std::fs::metadata(&dir).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&dir, perms).unwrap();

        let saved = std::env::var_os("BIDX_CLICKHOUSE_CLIENT");
        std::env::set_var("BIDX_CLICKHOUSE_CLIENT", &dir);
        f();
        match saved {
            Some(v) => std::env::set_var("BIDX_CLICKHOUSE_CLIENT", v),
            None => std::env::remove_var("BIDX_CLICKHOUSE_CLIENT"),
        }
        let _ = std::fs::remove_file(&dir);
    }

    #[test]
    fn run_migrate_reports_applied_versions_from_the_fake_client() {
        // A client reporting version 0 has the v2 address_stats rebuild
        // pending, so `migrate` applies it and prints the "applied" arm.
        with_versioned_client("applied", 0, || {
            assert!(run(cli(&["bidx", "migrate", "--database", "btc"])).is_ok());
        });
        // A client already at the current version applies nothing and takes
        // the "schema up to date" arm.
        with_versioned_client("current", bidx_loader::schema::SCHEMA_VERSION, || {
            assert!(run(cli(&["bidx", "migrate", "--database", "btc"])).is_ok());
        });
    }

    #[test]
    fn run_headers_succeeds_over_a_synthetic_blk_file() {
        // A single well-formed record (mainnet magic + 80-byte header) is
        // enough for the header pass to build a one-block chain index and take
        // the success println path.
        let dir = std::env::temp_dir().join(format!("bidx-hdr-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        std::fs::create_dir_all(&dir).unwrap();

        let mut data = Vec::new();
        data.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        data.extend_from_slice(&80u32.to_le_bytes());
        let mut hdr = [0u8; 80];
        hdr[0] = 1; // version
        hdr[79] = 1; // non-zero tail so trailing-zero padding is not trimmed
        data.extend_from_slice(&hdr);
        std::fs::write(dir.join("blk00000.dat"), &data).unwrap();

        let c = cli(&["bidx", "headers", "--blocks-dir", dir.to_str().unwrap()]);
        assert!(run(c).is_ok());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_parse_arm_builds_config_then_fails_on_a_missing_dir() {
        {
            let _g = testlock::fork_guard();
            let c = cli(&[
                "bidx",
                "parse",
                "--blocks-dir",
                "/definitely/not/here",
                "--out",
                "/tmp/bidx-out",
                "--utxo",
                "/tmp/bidx-utxo",
                "--network",
                "regtest",
            ]);
            assert!(run(c).is_err());

            // `--unlink-loaded-parts` without `--stream-clickhouse` is rejected.
            let bad = cli(&[
                "bidx",
                "parse",
                "--blocks-dir",
                "/definitely/not/here",
                "--out",
                "/tmp/bidx-out",
                "--utxo",
                "/tmp/bidx-utxo",
                "--unlink-loaded-parts",
            ]);
            let err = run(bad).unwrap_err();
            assert!(
                err.to_string().contains("--stream-clickhouse"),
                "got: {err}"
            );

            // `--stream-clickhouse` and `--direct-clickhouse` together is rejected.
            let bad_both = cli(&[
                "bidx",
                "parse",
                "--blocks-dir",
                "/definitely/not/here",
                "--out",
                "/tmp/bidx-out",
                "--utxo",
                "/tmp/bidx-utxo",
                "--stream-clickhouse",
                "--direct-clickhouse",
            ]);
            let err_both = run(bad_both).unwrap_err();
            assert!(
                err_both.to_string().contains("mutually exclusive"),
                "got: {err_both}"
            );

            // Omitting `--out` without `--direct-clickhouse` is rejected.
            let bad_no_out = cli(&[
                "bidx",
                "parse",
                "--blocks-dir",
                "/definitely/not/here",
                "--utxo",
                "/tmp/bidx-utxo",
            ]);
            let err_no_out = run(bad_no_out).unwrap_err();
            assert!(
                err_no_out.to_string().contains("--out is required"),
                "got: {err_no_out}"
            );
        }

        // `--stream-clickhouse` and `--direct-clickhouse` resolve the ClickHouse
        // client and map ServerFile, Upload, and DirectRowBinary modes + profiles.
        with_fake_client("parse-stream", || {
            for extra in [
                &["--out", "/tmp/bidx-out", "--stream-clickhouse"][..],
                &[
                    "--out",
                    "/tmp/bidx-out",
                    "--stream-clickhouse",
                    "--upload",
                    "--unlink-loaded-parts",
                    "--index-profile",
                    "full",
                ][..],
                &["--direct-clickhouse", "--index-profile", "serving"][..],
            ] {
                let mut args = vec![
                    "bidx",
                    "parse",
                    "--blocks-dir",
                    "/definitely/not/here",
                    "--utxo",
                    "/tmp/bidx-utxo",
                ];
                args.extend_from_slice(extra);
                assert!(run(cli(&args)).is_err());
            }
        });
    }

    #[test]
    fn run_bench_arm_fails_on_a_missing_blocks_dir() {
        let _g = testlock::fork_guard();
        let c = cli(&[
            "bidx",
            "bench",
            "--blocks-dir",
            "/definitely/not/here",
            "--mode",
            "headers",
        ]);
        assert!(run(c).is_err());
    }

    #[test]
    fn run_live_arm_builds_config_then_fails_on_a_bad_utxo_path() {
        let _g = testlock::fork_guard();
        // Conflicting `--ch-live` + `--out` is rejected before RPC init.
        let conflict = cli(&[
            "bidx",
            "live",
            "--utxo",
            "/tmp/bidx-live-utxo",
            "--out",
            "/tmp/bidx-live-out",
            "--ch-live",
        ]);
        assert!(run(conflict).is_err());

        // run_live fails fast when RPC credentials / UTXO store path are invalid.
        let c = cli(&[
            "bidx",
            "live",
            "--utxo",
            "/proc/definitely/not/writable",
            "--skip-disk-check",
            "--skip-preflight",
        ]);
        assert!(run(c).is_err());
    }

    #[test]
    fn cli_resolves_parameters_from_bitcoin_conf() {
        let dir = std::env::temp_dir().join(format!("bidx-cli-bconf-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir);
        let blocks_base = dir.join("custom-blocks");
        let blocks_dir = blocks_base.join("blocks");
        std::fs::create_dir_all(&blocks_dir).unwrap();

        // Write a valid synthetic blk00000.dat into blocks_dir.
        let mut data = Vec::new();
        data.extend_from_slice(&bidx_core::BLOCK_MAGIC.to_le_bytes());
        data.extend_from_slice(&80u32.to_le_bytes());
        let mut hdr = [0u8; 80];
        hdr[0] = 1;
        hdr[79] = 1;
        data.extend_from_slice(&hdr);
        std::fs::write(blocks_dir.join("blk00000.dat"), &data).unwrap();

        let conf_path = dir.join("bitcoin.conf");
        std::fs::write(
            &conf_path,
            format!(
                "datadir={}\nblocksdir={}\nrpcport=18443\nrpcuser=u\nrpcpassword=p\nzmqpubhashblock=tcp://127.0.0.1:28335\n",
                dir.display(),
                blocks_base.display()
            ),
        )
        .unwrap();

        // `bidx headers --bitcoin-conf <path>` resolves blocks_dir without --blocks-dir!
        let c = cli(&[
            "bidx",
            "headers",
            "--bitcoin-conf",
            conf_path.to_str().unwrap(),
        ]);
        assert!(run(c).is_ok());

        // `bidx inspect --bitcoin-conf <path> --height 99` resolves blocks_dir and fails on missing height.
        let c = cli(&[
            "bidx",
            "inspect",
            "--bitcoin-conf",
            conf_path.to_str().unwrap(),
            "--height",
            "99",
        ]);
        assert!(run(c).is_err());

        // `bidx verify --bitcoin-conf <path>` resolves rpc_url from bitcoin.conf.
        with_fake_client("verify-bconf", || {
            let c = cli(&[
                "bidx",
                "verify",
                "--bitcoin-conf",
                conf_path.to_str().unwrap(),
            ]);
            assert!(run(c).is_ok());
        });

        // `resolve_blocks_dir` falls back to `.bitcoin/blocks` when default_datadir is None and conf is empty.
        let empty_conf = dir.join("empty.conf");
        std::fs::write(&empty_conf, "").unwrap();
        let empty_params = resolve_bitcoin_params(Some(&empty_conf), None, None, None).unwrap();
        assert_eq!(
            resolve_blocks_dir(None, &empty_params),
            std::path::PathBuf::from(".bitcoin/blocks")
        );
        assert_eq!(
            resolve_blocks_dir(Some(std::path::PathBuf::from("/explicit")), &empty_params),
            std::path::PathBuf::from("/explicit")
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn run_subcommand_and_parse_rev_sharded_flags_dispatch_cleanly() {
        // Conflicting `--use-rev-files` and `--sharded-utxo` rejected in `Cmd::Parse`.
        let conflict = cli(&[
            "bidx",
            "parse",
            "--blocks-dir",
            "/tmp/x",
            "--out",
            "/tmp/o",
            "--use-rev-files",
            "--sharded-utxo",
        ]);
        assert!(run(conflict).is_err());

        // `bidx run` rejects a non-existent `--config` file cleanly.
        let bad_cfg = cli(&[
            "bidx",
            "run",
            "--config",
            "/definitely/not/a/bidx.toml",
            "--utxo",
            "/tmp/bidx-run-utxo",
        ]);
        assert!(run(bad_cfg).is_err());

        // `bidx run` resolves params, builds `DaemonConfig`, and fails fast on unreachable ClickHouse port 1.
        let unreachable = cli(&[
            "bidx",
            "run",
            "--utxo",
            "/tmp/bidx-run-utxo2",
            "--host",
            "127.0.0.1",
            "--http-port",
            "1",
            "--network",
            "regtest",
            "--skip-preflight",
        ]);
        assert!(run(unreachable).is_err());
    }

    #[test]
    fn load_utxo_snapshot_cli_subcommand_imports_into_rocksdb_and_flat() {
        let tmp = std::env::temp_dir().join(format!(
            "bidx-cli-snap-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();

        let snap_path = tmp.join("snap.dat");
        let mut p2wpkh = vec![0x00, 0x14];
        p2wpkh.extend_from_slice(&[0xaa; 20]);
        let tip = bidx_core::Hash32([0x55; 32]);
        let raw = bidx_store::encode_snapshot_v2(
            bidx_core::Network::Regtest.magic_bytes(),
            &tip,
            &[([0x11; 32], vec![(0, 10, true, 5_000_000_000, p2wpkh)])],
        );
        std::fs::write(&snap_path, &raw).unwrap();

        let rocks_dir = tmp.join("rocks_utxo");
        let c_rocks = cli(&[
            "bidx",
            "load-utxo-snapshot",
            "--snapshot",
            snap_path.to_str().unwrap(),
            "--utxo",
            rocks_dir.to_str().unwrap(),
            "--base-height",
            "10",
            "--network",
            "regtest",
        ]);
        run(c_rocks).expect("load-utxo-snapshot rocksdb");

        let flat_dir = tmp.join("flat_utxo");
        let c_flat = cli(&[
            "bidx",
            "load-utxo-snapshot",
            "--snapshot",
            snap_path.to_str().unwrap(),
            "--utxo",
            flat_dir.to_str().unwrap(),
            "--base-height",
            "10",
            "--network",
            "regtest",
            "--flat-utxo",
        ]);
        run(c_flat).expect("load-utxo-snapshot flat");

        let _ = std::fs::remove_dir_all(&tmp);
    }
}
