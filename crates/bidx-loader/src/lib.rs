//! ClickHouse schema management and Parquet bulk loader.
//!
//! The loader talks to ClickHouse over its `clickhouse-client` interface. We
//! intentionally shell out to `clickhouse-client` for DDL and use HTTP
//! `INSERT ... SELECT FROM file()`-style queries via the `file()` table
//! function so the heavy lifting stays in ClickHouse's native Parquet reader.
//!
//! Schema shape (see [`schema`]): five base entity tables are bulk-loaded from
//! Parquet. Every derived query index is an auto-maintained table fed by a
//! `MATERIALIZED VIEW` over a base table, so loading the base entities keeps
//! the whole 19-index catalogue in sync. Three indexes are backfills:
//! `coinstats_by_height` and `scripthash_map` are pure SQL and refreshed by
//! [`ChLoader::rebuild_index`]; `address_prefix` needs a Rust-side base58/bech32
//! renderer and is refreshed by [`ChLoader::rebuild_address_prefix`].

pub mod driver;
pub mod live_insert;
pub mod rowbinary;
pub mod schema;

pub use driver::AsyncHttpDriver;

use driver::{CliDriver, NativeHttpDriver, SharedTransport};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Instant;
use thiserror::Error;

#[derive(Debug, Error)]
pub enum LoadError {
    #[error("clickhouse-client not found on PATH")]
    NoClient,
    #[error("clickhouse-client failed: {0}")]
    Client(String),
    #[error("unknown index '{0}'")]
    UnknownIndex(String),
    #[error("io: {0}")]
    Io(#[from] std::io::Error),
}

#[derive(Debug, Clone)]
pub struct ChConfig {
    pub host: String,
    pub port: u16,
    /// Optional explicit HTTP/HTTPS port override (`8123` / `8443`). When
    /// `None`, standard ClickHouse native ports (`9000` / `9440`) auto-map to
    /// `8123` / `8443` in [`NativeHttpDriver`].
    pub http_port: Option<u16>,
    pub user: String,
    pub password: Option<String>,
    pub database: String,
    /// Connect over TLS (`https://` for the native HTTP driver, or
    /// `clickhouse-client --secure`). Required by ClickHouse Cloud.
    pub secure: bool,
}

impl Default for ChConfig {
    fn default() -> Self {
        ChConfig {
            host: "localhost".into(),
            port: 9000,
            http_port: None,
            user: "default".into(),
            password: None,
            database: "bitcoin".into(),
            secure: false,
        }
    }
}

impl ChConfig {
    /// Connection arguments for `clickhouse-client`, shared by every caller
    /// that spawns the client so TLS and credentials are applied uniformly.
    pub fn client_args(&self) -> Vec<String> {
        let mut a = vec![
            format!("--host={}", self.host),
            format!("--port={}", self.port),
            format!("--user={}", self.user),
        ];
        if let Some(p) = &self.password {
            a.push(format!("--password={p}"));
        }
        if self.secure {
            a.push("--secure".to_string());
        }
        a
    }
}

/// How `load_all_with` moves Parquet into ClickHouse.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum LoadMode {
    /// `INSERT ... SELECT FROM file()` — the server reads the files from its
    /// own `user_files` directory. Fastest, but the Parquet must be on the
    /// ClickHouse host.
    ServerFile,
    /// Stream each file from this machine over the client connection. Works
    /// against any reachable server, including ClickHouse Cloud.
    Upload,
}

/// Options controlling deferred derived-index materialization at the end of a
/// bulk or streaming load.
#[derive(Debug, Clone, Copy, Default)]
pub struct BulkLoadOptions {
    pub profile: schema::IndexProfile,
    /// When `true`, skip SQL `outputs UNION ALL spends` for `utxos_by_address`
    /// because live UTXOs were already exported from `UtxoStore`.
    pub skip_utxos_by_address: bool,
    /// When `true`, skip SQL `SELECT DISTINCT ... scripthash_map` because
    /// `scripthash_map` is populated by [`ChLoader::rebuild_address_and_scripthash_par`].
    pub skip_scripthash_map: bool,
}

#[derive(Clone)]
pub struct ChLoader {
    pub cfg: ChConfig,
    /// Optional `clickhouse-client` binary path when backed by [`CliDriver`].
    /// `None` when backed by [`NativeHttpDriver`] (default, zero external CLI deps).
    client: Option<PathBuf>,
    transport: SharedTransport,
}

impl ChLoader {
    /// Construct a ClickHouse loader backed by the built-in native Rust HTTP/HTTPS
    /// driver (`NativeHttpDriver`). If `BIDX_CLICKHOUSE_CLIENT` is explicitly set
    /// to an executable file on disk, uses [`CliDriver`] for compatibility.
    pub fn new(cfg: ChConfig) -> Result<Self, LoadError> {
        if let Some(override_bin) = std::env::var_os("BIDX_CLICKHOUSE_CLIENT") {
            let p = PathBuf::from(override_bin);
            if p.is_file() {
                return Ok(Self::with_client(cfg, p));
            }
        }
        Self::native(cfg)
    }

    /// Construct a ClickHouse loader explicitly using the pure-Rust HTTP/HTTPS
    /// [`NativeHttpDriver`] (never shells out to `clickhouse-client`).
    pub fn native(cfg: ChConfig) -> Result<Self, LoadError> {
        let drv = NativeHttpDriver::new(&cfg)?;
        Ok(ChLoader {
            cfg,
            client: None,
            transport: Arc::new(drv),
        })
    }

    /// Construct with a custom [`ChTransport`] implementation (for example an
    /// in-memory mock or custom transport).
    pub fn with_transport(cfg: ChConfig, transport: SharedTransport) -> Self {
        ChLoader {
            cfg,
            client: None,
            transport,
        }
    }

    /// Construct with an explicit `clickhouse-client` path. Used by subprocess
    /// tests and callers that explicitly opt into a local client binary.
    pub fn with_client(cfg: ChConfig, client: PathBuf) -> Self {
        let transport: SharedTransport = Arc::new(CliDriver::new(&cfg, client.clone()));
        ChLoader {
            cfg,
            client: Some(client),
            transport,
        }
    }

    /// Shared transport handle used by [`live_insert::LiveChWriter`] and bulk streams.
    pub fn transport(&self) -> SharedTransport {
        Arc::clone(&self.transport)
    }

    /// The resolved `clickhouse-client` binary path if configured, or an empty
    /// `PathBuf` when running on the native Rust HTTP driver.
    pub fn client_path(&self) -> PathBuf {
        self.client.clone().unwrap_or_default()
    }

    fn base_args(&self) -> Vec<String> {
        self.cfg.client_args()
    }

    pub fn run_query(&self, sql: &str) -> Result<(), LoadError> {
        self.transport.execute(sql)
    }

    /// Run several statements sequentially or as a multiquery batch.
    pub fn run_multiquery(&self, statements: &[String]) -> Result<(), LoadError> {
        self.transport.execute_batch(statements)
    }

    /// Create database, all base + index tables, and all materialized views
    /// (idempotent), then record the current schema version.
    pub fn init_schema(&self) -> Result<(), LoadError> {
        self.init_schema_with_profile(schema::IndexProfile::Full)
    }

    /// Profile-aware schema creation. [`schema::IndexProfile::Serving`] skips
    /// the full-only analytical projections and the `blocks_by_miner`
    /// materialized view, so a `bidx run` / `bidx load` under the default
    /// profile never pays to create or maintain them.
    pub fn init_schema_with_profile(&self, profile: schema::IndexProfile) -> Result<(), LoadError> {
        self.run_query(&format!(
            "CREATE DATABASE IF NOT EXISTS {}",
            self.cfg.database
        ))?;
        for ddl in schema::all_ddl_for_profile(&self.cfg.database, profile) {
            self.run_query(&ddl)?;
        }
        self.run_query(&schema::meta_schema(&self.cfg.database))?;
        self.run_query(&schema::sync_state_schema(&self.cfg.database))?;
        // A freshly-initialized database is at the current version by
        // construction (`all_ddl` already reflects it).
        self.run_query(&schema::record_schema_version(
            &self.cfg.database,
            schema::SCHEMA_VERSION,
        ))?;
        Ok(())
    }

    /// Run a `SELECT` and return the trimmed scalar output.
    pub fn query_scalar(&self, sql: &str) -> Result<String, LoadError> {
        self.transport.query_scalar(sql)
    }

    /// Retract every base-table and derived-index row at `height` and above, so
    /// a live reorg leaves ClickHouse in exact parity with the canonical chain.
    /// Live mode appends each applied block straight to ClickHouse (firing MVs
    /// into derived tables), so a disconnected height must clean up both the
    /// base tables and the derived serving tables.
    ///
    /// Order matters:
    /// 1. Reconcile `address_stats`, `address_prefix`, and `scripthash_map`
    ///    first while `address_history` and `outputs` still hold the `>= height`
    ///    rows so affected addresses can be identified precisely.
    /// 2. Retract all `height`-bearing derived index tables (`WHERE height >= height`).
    /// 3. Retract the base `ENTITIES` (using `DROP PARTITION` when aligned on a
    ///    10,000-block boundary, `DELETE` otherwise) plus optional `witnesses`.
    pub fn retract_from(&self, height: u32) -> Result<(), LoadError> {
        let t0 = Instant::now();
        let db = &self.cfg.database;

        // 1. Reconcile unkeyed-by-height serving indexes (`address_stats`,
        //    `address_prefix`, `scripthash_map`) when present.
        if self
            .query_scalar(&schema::table_exists(db, "address_stats"))?
            .trim()
            == "1"
        {
            self.run_multiquery(&schema::retract_address_stats_from(db, height))?;
        }
        if self
            .query_scalar(&schema::table_exists(db, "address_prefix"))?
            .trim()
            == "1"
        {
            self.run_query(&schema::retract_orphaned_address_prefix(db, height))?;
        }
        if self
            .query_scalar(&schema::table_exists(db, "scripthash_map"))?
            .trim()
            == "1"
        {
            self.run_query(&schema::retract_orphaned_scripthash_map(db, height))?;
        }

        // 2. Retract height-keyed derived index tables when present.
        for table in schema::HEIGHT_DERIVED_TABLES {
            if self.query_scalar(&schema::table_exists(db, table))?.trim() == "1" {
                self.run_query(&format!(
                    "ALTER TABLE {db}.{table} DELETE WHERE height >= {height} SETTINGS mutations_sync = 1"
                ))?;
            }
        }

        // 3. Retract base tables (`ALTER TABLE ... DELETE` supports tables with
        //    projections such as `blocks`, `outputs`, and `inputs`, unlike
        //    lightweight `DELETE FROM`).
        for table in schema::ENTITIES {
            if height.is_multiple_of(10_000) {
                // Partition-aligned: drop the whole (>= height) partition range
                // cheaply. `PARTITION` takes the partition id (height / 10000).
                let part = height / 10_000;
                self.run_query(&format!("ALTER TABLE {db}.{table} DROP PARTITION {part}"))?;
            } else {
                self.run_query(&format!(
                    "ALTER TABLE {db}.{table} DELETE WHERE height >= {height} SETTINGS mutations_sync = 1"
                ))?;
            }
        }
        // The witness payload table is optional; retract it too when present.
        if self
            .query_scalar(&schema::table_exists(db, schema::WITNESS_ENTITY))?
            .trim()
            == "1"
        {
            self.run_query(&format!(
                "ALTER TABLE {db}.{} DELETE WHERE height >= {height} SETTINGS mutations_sync = 1",
                schema::WITNESS_ENTITY
            ))?;
        }
        let elapsed_ms = t0.elapsed().as_millis() as u64;
        tracing::info!(
            from_height = height,
            elapsed_ms,
            "retracted ClickHouse base & derived tables"
        );
        Ok(())
    }

    /// The highest applied schema version (0 when the table is absent).
    pub fn schema_version(&self) -> Result<u32, LoadError> {
        let out = self.query_scalar(&schema::read_schema_version(&self.cfg.database))?;
        Ok(out.trim().parse().unwrap_or(0))
    }

    /// Record a crash-atomic sync watermark `(height, block_hash_wire)` into `_bidx_sync_state`.
    pub fn record_sync_watermark(
        &self,
        height: u32,
        block_hash_wire: &[u8; 32],
    ) -> Result<(), LoadError> {
        self.run_query(&schema::sync_state_schema(&self.cfg.database))?;
        let mut hex_str = String::with_capacity(64);
        for b in block_hash_wire {
            use std::fmt::Write as _;
            let _ = write!(&mut hex_str, "{b:02x}");
        }
        self.run_query(&schema::record_sync_watermark(
            &self.cfg.database,
            height,
            &hex_str,
        ))
    }

    /// Read the recorded sync watermark `(height, block_hash_wire)` from `_bidx_sync_state`,
    /// returning `Ok(None)` when `_bidx_sync_state` is absent or empty.
    pub fn read_sync_watermark(&self) -> Result<Option<(u32, [u8; 32])>, LoadError> {
        let db = &self.cfg.database;
        if self
            .query_scalar(&schema::table_exists(db, "_bidx_sync_state"))?
            .trim()
            != "1"
        {
            return Ok(None);
        }
        let raw = self.query_scalar(&schema::read_sync_watermark(db))?;
        let trimmed = raw.trim();
        if trimmed.is_empty() {
            return Ok(None);
        }
        let mut parts = trimmed.split_whitespace();
        let Some(h_str) = parts.next() else {
            return Ok(None); // coverage-exempt — non-empty `trimmed` always has >=1 whitespace token
        };
        let Some(hash_hex) = parts.next() else {
            return Ok(None);
        };
        let Ok(height) = h_str.parse::<u32>() else {
            return Ok(None);
        };
        if hash_hex.len() != 64 {
            return Ok(None);
        }
        let mut hash = [0u8; 32];
        for i in 0..32 {
            let Ok(b) = u8::from_str_radix(&hash_hex[2 * i..2 * i + 2], 16) else {
                return Ok(None);
            };
            hash[i] = b;
        }
        Ok(Some((height, hash)))
    }

    /// Query the maximum height present across any of the 4 base entity tables
    /// (`None` when `blocks` has zero rows AND all base tables are at 0).
    pub fn max_any_base_height(&self) -> Result<Option<u32>, LoadError> {
        let db = &self.cfg.database;
        let cnt = self.query_scalar(&format!(
            "SELECT greatest( \
                (SELECT count() FROM {db}.blocks LIMIT 1), \
                (SELECT count() FROM {db}.transactions LIMIT 1), \
                (SELECT count() FROM {db}.inputs LIMIT 1), \
                (SELECT count() FROM {db}.outputs LIMIT 1) \
             )"
        ))?;
        if cnt.trim() == "0" || cnt.trim().is_empty() {
            return Ok(None);
        }
        let max_s = self.query_scalar(&schema::max_any_base_height(db))?;
        Ok(max_s.trim().parse::<u32>().ok())
    }

    /// Startup health check: verify ClickHouse is reachable (`SELECT 1`) and
    /// that the target database schema has been initialized (`blocks` base
    /// table exists).
    pub fn preflight_check(&self) -> Result<(), LoadError> {
        self.run_query("SELECT 1")?;
        let exists = self.query_scalar(&schema::table_exists(&self.cfg.database, "blocks"))?;
        if exists.trim() == "0" {
            return Err(LoadError::Client(format!(
                "ClickHouse database '{}' is missing base table 'blocks' — run `bidx init-db` first",
                self.cfg.database
            )));
        }
        Ok(())
    }

    /// Fail-fast reachability probe for startup: verify ClickHouse answers a
    /// trivial `SELECT 1` and, when it does not, surface an actionable error
    /// naming the resolved endpoint and how to configure it. Unlike
    /// [`preflight_check`](Self::preflight_check) this does **not** require the
    /// schema to exist, so it is safe to run before `init_schema`.
    pub fn check_connectivity(&self) -> Result<(), LoadError> {
        let scheme = if self.cfg.secure { "https" } else { "http" };
        let port = driver::resolve_http_port(self.cfg.port, self.cfg.secure, self.cfg.http_port);
        self.run_query("SELECT 1").map_err(|e| {
            LoadError::Client(format!(
                "cannot reach ClickHouse at {scheme}://{}:{port} (database '{}'): {e}. \
                 Start ClickHouse (for example `docker compose up -d clickhouse`) or point bidx \
                 at it with `--host`/`--http-port` or `BIDX_CLICKHOUSE__HOST`/`BIDX_CLICKHOUSE__HTTP_PORT`",
                self.cfg.host, self.cfg.database
            ))
        })
    }

    /// Apply any migrations newer than the recorded schema version, in order,
    /// then record the new version. Idempotent: re-running with the version
    /// already current applies nothing.
    pub fn migrate(&self) -> Result<Vec<u32>, LoadError> {
        let current = self.schema_version()?;
        let migrations = schema::materialize_migrations(&self.cfg.database);
        self.apply_migrations(current, &migrations)
    }

    /// Apply a supplied migration list against a known current version. Split
    /// from [`migrate`] so the apply loop can be tested with synthetic
    /// migrations (the real list is empty until the first schema change).
    fn apply_migrations(
        &self,
        current: u32,
        migrations: &[(u32, Vec<String>)],
    ) -> Result<Vec<u32>, LoadError> {
        let mut applied = Vec::new();
        for (version, statements) in migrations {
            if *version > current {
                self.run_multiquery(statements)?;
                self.run_query(&schema::record_schema_version(&self.cfg.database, *version))?;
                applied.push(*version);
            }
        }
        Ok(applied)
    }

    /// Bulk-load every part file for a base entity from the Parquet directory
    /// using ClickHouse's `file()` table function with a glob. Derived index
    /// tables are populated by the materialized views defined in the schema.
    pub fn load_entity(&self, entity: &str, parquet_dir: &Path) -> Result<(), LoadError> {
        let glob = parquet_dir.join(entity).join("*.parquet");
        let sql = format!(
            "INSERT INTO {db}.{entity} SELECT * FROM file('{glob}', Parquet)",
            db = self.cfg.database,
            entity = entity,
            glob = glob.display(),
        );
        self.run_query(&sql)
    }

    /// Maximum concurrent `clickhouse-client` streams when uploading Parquet
    /// parts or running independent, low-memory derived-index backfills.
    pub const UPLOAD_CONCURRENCY: usize = 4;
    pub const BACKFILL_CONCURRENCY: usize = 2;

    /// Join/distinct/projection backfills are memory-heavy and run serially.
    /// A 2026-12-02 mainnet run OOM'd a 22.8 GiB ClickHouse server when four
    /// such tasks (including a full-chain `spends_by_spent_outpoint` join) ran
    /// concurrently. Light metadata tasks may still use
    /// [`Self::BACKFILL_CONCURRENCY`].
    pub const HEAVY_BACKFILL_CONCURRENCY: usize = 1;

    /// Upload a single Parquet file to `entity` over the active ClickHouse transport.
    pub fn upload_parquet_file(&self, entity: &str, path: &Path) -> Result<(), LoadError> {
        let sql = format!("INSERT INTO {}.{entity} FORMAT Parquet", self.cfg.database);
        self.transport.insert_file(&sql, path)
    }

    fn collect_parquet_files(dir: &Path) -> Result<Vec<PathBuf>, LoadError> {
        let mut files: Vec<PathBuf> = match std::fs::read_dir(dir) {
            Ok(rd) => rd
                .filter_map(|e| e.ok().map(|e| e.path()))
                .filter(|p| p.extension().is_some_and(|x| x == "parquet"))
                .collect(),
            Err(e) if e.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(e) => return Err(e.into()),
        };
        files.sort_unstable();
        Ok(files)
    }

    /// Upload every part file for an entity from the *client* side: each file
    /// is streamed to `INSERT INTO ... FORMAT Parquet` over the client's
    /// stdin. Unlike [`load_entity`](Self::load_entity) this needs no access to
    /// the server's filesystem, so it works against ClickHouse Cloud or any
    /// remote cluster. Files are sent in name order (part files are named by
    /// block range). Returns the number of files uploaded.
    pub fn upload_entity(&self, entity: &str, parquet_dir: &Path) -> Result<usize, LoadError> {
        let files = Self::collect_parquet_files(&parquet_dir.join(entity))?;
        for path in &files {
            self.upload_parquet_file(entity, path)?;
        }
        Ok(files.len())
    }

    pub fn load_all(&self, parquet_dir: &Path) -> Result<(), LoadError> {
        self.load_all_with(parquet_dir, LoadMode::ServerFile)
    }

    /// Prepare ClickHouse for a bulk or pipelined-streaming load by dropping
    /// all materialized views and base-table projections in one batch so
    /// base-table inserts neither fan out into derived-table writes nor build
    /// inline secondary projections on every inserted block.
    pub fn begin_streaming_load(&self) -> Result<(), LoadError> {
        let t0 = Instant::now();
        tracing::info!("dropping materialized views and base-table projections for deferred build");
        let mut stmts = schema::drop_materialized_views(&self.cfg.database);
        stmts.extend(schema::drop_bulk_projections(&self.cfg.database));
        let count = stmts.len();
        self.run_multiquery(&stmts)?;
        let elapsed_ms = t0.elapsed().as_millis() as u64;
        tracing::info!(
            statements = count,
            elapsed_ms,
            "dropped materialized views and bulk projections"
        );
        Ok(())
    }

    /// Load a single completed part (`part-{part_id:05}.parquet`) across all
    /// base entities (plus `witnesses` when `capture_witness` is set) in
    /// parallel, optionally unlinking each part file once ClickHouse confirms
    /// ingestion so `bidx parse --stream-clickhouse --unlink-loaded-parts`
    /// overlaps ClickHouse ingestion with RocksDB indexing and halves disk use.
    pub fn load_part(
        &self,
        parquet_dir: &Path,
        part_id: u32,
        capture_witness: bool,
        mode: LoadMode,
        unlink_after: bool,
    ) -> Result<(), LoadError> {
        let t0 = Instant::now();
        let mut entities: Vec<&'static str> = schema::ENTITIES.to_vec();
        if capture_witness {
            entities.push(schema::WITNESS_ENTITY);
        }
        let file_name = format!("part-{part_id:05}.parquet");
        run_parallel(
            entities,
            6,
            |entity| entity.to_string(),
            |entity| {
                let path = parquet_dir.join(entity).join(&file_name);
                match mode {
                    LoadMode::ServerFile => {
                        let sql = format!(
                            "INSERT INTO {db}.{entity} SELECT * FROM file('{p}', Parquet)",
                            db = self.cfg.database,
                            p = path.display(),
                        );
                        self.run_query(&sql)?;
                    }
                    LoadMode::Upload => {
                        self.upload_parquet_file(entity, &path)?;
                    }
                }
                if unlink_after {
                    std::fs::remove_file(&path)?;
                }
                Ok(())
            },
        )?;
        let elapsed_ms = t0.elapsed().as_millis() as u64;
        tracing::info!(
            part_id,
            elapsed_ms,
            unlinked = unlink_after,
            "loaded Parquet part into ClickHouse"
        );
        Ok(())
    }

    /// Finalize a bulk or pipelined-streaming load under default
    /// [`BulkLoadOptions`] (`IndexProfile::Full`, all SQL backfills enabled).
    pub fn finish_streaming_load(&self) -> Result<(), LoadError> {
        self.finish_streaming_load_with(BulkLoadOptions::default())
    }

    /// Finalize a bulk or pipelined-streaming load:
    /// 1. Restore base-table projections + build Wave 1 derived index tables in
    ///    parallel;
    /// 2. Compute Wave 2 (`address_stats` in-order from `address_history`);
    /// 3. Recreate the materialized views configured for `opts.profile`.
    ///
    /// This is the serial entry point used by `bidx load` and callers that do
    /// not run post-load lanes. The `bidx run` pipeline calls
    /// [`Self::build_derived_indexes`] concurrently with UTXO export and the
    /// fused address/scripthash rebuild, then calls
    /// [`Self::recreate_materialized_views`] after all lanes finish.
    pub fn finish_streaming_load_with(&self, opts: BulkLoadOptions) -> Result<(), LoadError> {
        let t_total = Instant::now();
        self.build_derived_indexes(opts)?;
        let t_mv = Instant::now();
        self.recreate_materialized_views(opts.profile)?;
        let mv_ms = t_mv.elapsed().as_millis() as u64;
        let total_ms = t_total.elapsed().as_millis() as u64;
        tracing::info!(
            mv_ms,
            total_ms,
            "ClickHouse streaming load finalization complete"
        );
        Ok(())
    }

    /// Wave 1 + Wave 2 derived-index construction only. Materialized views are
    /// left disabled so callers can run independent post-load lanes (live UTXO
    /// export, fused address/scripthash rebuild) concurrently before
    /// [`Self::recreate_materialized_views`].
    ///
    /// Join-heavy backfills are split into disjoint height-range inserts and
    /// run with [`Self::HEAVY_BACKFILL_CONCURRENCY`]; light index builds use
    /// [`Self::BACKFILL_CONCURRENCY`]. Each shared table's `TRUNCATE` is a
    /// barrier before its slices enter the worker pool.
    pub fn build_derived_indexes(&self, opts: BulkLoadOptions) -> Result<(), LoadError> {
        tracing::info!(
            ?opts,
            "restoring projections and building derived index tables in parallel"
        );
        let [mut wave1, wave2] = schema::backfill_derived_index_waves(
            &self.cfg.database,
            opts.profile,
            opts.skip_utxos_by_address,
            opts.skip_scripthash_map,
        );
        let max_height = self.max_any_base_height()?;

        // Remove the two join-based groups that must be range-sliced, leaving
        // their TRUNCATE barriers to run before the inserts.
        let address_history_truncate =
            format!("TRUNCATE TABLE {}.address_history", self.cfg.database);
        let address_history_group = wave1
            .iter()
            .position(|grp| grp.first() == Some(&address_history_truncate))
            .map(|idx| wave1.remove(idx));
        let spends_truncate = format!(
            "TRUNCATE TABLE {}.spends_by_spent_outpoint",
            self.cfg.database
        );
        let spends_group = wave1
            .iter()
            .position(|grp| grp.first() == Some(&spends_truncate))
            .map(|idx| wave1.remove(idx));

        let mut light: Vec<BackfillTask> = Vec::new();
        let mut heavy: Vec<BackfillTask> = Vec::new();
        for grp in
            schema::restore_bulk_projection_groups_for_profile(&self.cfg.database, opts.profile)
        {
            heavy.push(BackfillTask {
                label: sql_group_label(&grp).to_string(),
                statements: grp,
            });
        }
        for grp in wave1 {
            let task = BackfillTask {
                label: sql_group_label(&grp).to_string(),
                statements: grp,
            };
            if is_heavy_backfill(&task.statements) {
                heavy.push(task);
            } else {
                light.push(task);
            }
        }

        if let Some(mut group) = spends_group {
            let slices = max_height
                .map(|h| {
                    schema::spends_by_spent_outpoint_range_inserts(
                        &self.cfg.database,
                        h,
                        schema::SPENDS_BACKFILL_SLICE_BLOCKS,
                    )
                })
                .unwrap_or_default();
            if slices.len() > 1 {
                self.run_query(&group[0])?;
                tracing::info!(
                    slices = slices.len(),
                    max_height,
                    "sliced spends_by_spent_outpoint Wave 1 backfill"
                );
                heavy.extend(slices.into_iter().map(|sql| BackfillTask {
                    label: sql_group_label(std::slice::from_ref(&sql)).to_string(),
                    statements: vec![sql],
                }));
            } else {
                group.truncate(2);
                heavy.push(BackfillTask {
                    label: sql_group_label(&group).to_string(),
                    statements: group,
                });
            }
        }

        if let Some(mut group) = address_history_group {
            let slices = max_height
                .map(|h| {
                    schema::address_history_range_inserts(
                        &self.cfg.database,
                        h,
                        schema::ADDRESS_HISTORY_SLICE_BLOCKS,
                    )
                })
                .unwrap_or_default();
            if slices.len() > 1 {
                // Barrier: slices must not race the shared TRUNCATE.
                self.run_query(&group[0])?;
                tracing::info!(
                    slices = slices.len(),
                    max_height,
                    "sliced address_history Wave 1 backfill"
                );
                heavy.extend(slices.into_iter().map(|sql| BackfillTask {
                    label: sql_group_label(std::slice::from_ref(&sql)).to_string(),
                    statements: vec![sql],
                }));
            } else {
                // Empty/tiny chain or single slice: keep the original
                // truncate+insert group atomic in one worker.
                group.truncate(2);
                heavy.push(BackfillTask {
                    label: sql_group_label(&group).to_string(),
                    statements: group,
                });
            }
        }

        let stage1_count = light.len() + heavy.len();
        let t_wave1 = Instant::now();
        let run_task = |task: BackfillTask| {
            let t_task = Instant::now();
            self.run_multiquery(&task.statements)?;
            let elapsed_ms = t_task.elapsed().as_millis() as u64;
            tracing::info!(
                task = task.label,
                elapsed_ms,
                "completed Wave 1 ClickHouse projection/index backfill"
            );
            Ok(())
        };
        run_parallel(
            light,
            Self::BACKFILL_CONCURRENCY,
            |task: &BackfillTask| task.label.clone(),
            run_task,
        )?;
        run_parallel(
            heavy,
            Self::HEAVY_BACKFILL_CONCURRENCY,
            |task: &BackfillTask| task.label.clone(),
            run_task,
        )?;
        let wave1_ms = t_wave1.elapsed().as_millis() as u64;
        tracing::info!(
            tasks = stage1_count,
            wave1_ms,
            "ClickHouse Wave 1 backfills complete"
        );

        let wave2_count = wave2.len();
        let t_wave2 = Instant::now();
        run_parallel(
            wave2,
            Self::BACKFILL_CONCURRENCY,
            |grp| sql_group_label(grp).to_string(),
            |grp| {
            self.run_multiquery(&grp)?;
            Ok(())
            },
        )?;
        let wave2_ms = t_wave2.elapsed().as_millis() as u64;
        tracing::info!(
            tasks = wave2_count,
            wave2_ms,
            "ClickHouse Wave 2 backfills complete"
        );
        Ok(())
    }

    /// Recreate the materialized views for `profile` after all post-load lanes
    /// (derived indexes, direct UTXO export, fused address/scripthash rebuild)
    /// have completed. Keeping this as the final step prevents live inserts
    /// from fanning out into half-built derived tables.
    pub fn recreate_materialized_views(
        &self,
        profile: schema::IndexProfile,
    ) -> Result<(), LoadError> {
        let t_mv = Instant::now();
        tracing::info!("recreating materialized views for live tracking");
        let mvs = schema::materialized_views_for_profile(&self.cfg.database, profile);
        let mv_count = mvs.len();
        self.run_multiquery(&mvs)?;
        let mv_ms = t_mv.elapsed().as_millis() as u64;
        tracing::info!(mv_count, mv_ms, "materialized views recreated");
        Ok(())
    }

    /// Load every base entity (plus the optional witness table) using `mode`
    /// under [`schema::IndexProfile::Serving`].
    pub fn load_all_with(&self, parquet_dir: &Path, mode: LoadMode) -> Result<(), LoadError> {
        self.load_all_with_profile(parquet_dir, mode, schema::IndexProfile::default())
    }

    /// Load every base entity (plus the optional witness table) using `mode`
    /// and `profile`, parallelizing base-table loads/uploads and derived-index
    /// backfills across concurrent ClickHouse connections while materialized
    /// views and base-table projections are deferred.
    pub fn load_all_with_profile(
        &self,
        parquet_dir: &Path,
        mode: LoadMode,
        profile: schema::IndexProfile,
    ) -> Result<(), LoadError> {
        self.load_all_with_profile_and_opts(
            parquet_dir,
            mode,
            BulkLoadOptions {
                profile,
                skip_utxos_by_address: false,
                skip_scripthash_map: false,
            },
        )
    }

    /// Load every base entity (plus the optional witness table) using `mode`
    /// and explicit [`BulkLoadOptions`] (e.g. skipping SQL `scripthash_map`
    /// when `rebuild_address_and_scripthash_par` runs immediately afterwards).
    pub fn load_all_with_profile_and_opts(
        &self,
        parquet_dir: &Path,
        mode: LoadMode,
        opts: BulkLoadOptions,
    ) -> Result<(), LoadError> {
        let t_total = Instant::now();
        self.begin_streaming_load()?;

        let mut entities: Vec<&'static str> = schema::ENTITIES.to_vec();
        if parquet_dir.join(schema::WITNESS_ENTITY).is_dir() {
            tracing::info!("loading optional witness payload table");
            entities.push(schema::WITNESS_ENTITY);
        } else {
            tracing::info!("no witness payload output present; skipping witnesses table");
        }

        let t_base = Instant::now();
        match mode {
            LoadMode::ServerFile => {
                run_parallel(
                    entities,
                    6,
                    |entity| entity.to_string(),
                    |entity| {
                    let t_ent = Instant::now();
                    tracing::info!(entity, "loading into ClickHouse");
                    self.load_entity(entity, parquet_dir)?;
                    let elapsed_ms = t_ent.elapsed().as_millis() as u64;
                        tracing::info!(
                            entity,
                            elapsed_ms,
                            "finished loading base entity into ClickHouse"
                        );
                    Ok(())
                    },
                )?;
            }
            LoadMode::Upload => {
                // Flatten `(entity, part_path)` across all entities so a pool
                // of `UPLOAD_CONCURRENCY` streams stays saturated on the large
                // `inputs`/`outputs` tables instead of serializing
                // one entity or one part file at a time.
                let mut tasks: Vec<(&'static str, PathBuf)> = Vec::new();
                for entity in entities {
                    for path in Self::collect_parquet_files(&parquet_dir.join(entity))? {
                        tasks.push((entity, path));
                    }
                }
                let total_files = tasks.len();
                run_parallel(
                    tasks,
                    Self::UPLOAD_CONCURRENCY,
                    |(entity, path)| format!("{entity}/{}", path.display()),
                    |(entity, path)| self.upload_parquet_file(entity, &path),
                )?;
                let upload_ms = t_base.elapsed().as_millis() as u64;
                tracing::info!(
                    total_files,
                    upload_ms,
                    "finished uploading Parquet part files"
                );
            }
        }
        let base_ms = t_base.elapsed().as_millis() as u64;
        tracing::info!(base_ms, "base entity ingestion complete");

        self.finish_streaming_load_with(opts)?;
        let total_ms = t_total.elapsed().as_millis() as u64;
        tracing::info!(base_ms, total_ms, "full ClickHouse bulk load complete");
        Ok(())
    }

    /// Default byte buffer threshold (`8 MiB`) before flushing `utxos_by_address`
    /// `RowBinary` batches during direct `UtxoStore` snapshot export.
    pub const UTXO_EXPORT_FLUSH_BYTES: usize = 8 << 20;

    /// Export live UTXOs directly from `UtxoStore::for_each_live_utxo` into
    /// `{db}.utxos_by_address` as `sign = 1` rows (`RowBinary`), bypassing the
    /// 6.17B-row `outputs UNION ALL spends` CollapsingMergeTree churn.
    pub fn stream_utxos_by_address<F>(&self, produce: F) -> Result<usize, LoadError>
    where
        F: FnOnce(
            &mut dyn FnMut(&[u8; 32], u32, u64, u8, u32, &[u8; 32]) -> Result<(), LoadError>,
        ) -> Result<(), LoadError>,
    {
        self.stream_utxos_by_address_with_threshold(Self::UTXO_EXPORT_FLUSH_BYTES, produce)
    }

    /// Truncate `{db}.utxos_by_address` before a multi-stream direct export.
    pub fn truncate_utxos_by_address(&self) -> Result<(), LoadError> {
        let db = &self.cfg.database;
        self.run_query(&format!("TRUNCATE TABLE {db}.utxos_by_address"))
    }

    /// Append one key-range slice of the live-UTXO snapshot without truncating
    /// first. Callers must invoke [`Self::truncate_utxos_by_address`] exactly
    /// once before launching concurrent append streams.
    pub fn stream_utxos_by_address_append<F>(&self, produce: F) -> Result<usize, LoadError>
    where
        F: FnOnce(
            &mut dyn FnMut(&[u8; 32], u32, u64, u8, u32, &[u8; 32]) -> Result<(), LoadError>,
        ) -> Result<(), LoadError>,
    {
        self.stream_utxos_by_address_inner(Self::UTXO_EXPORT_FLUSH_BYTES, false, produce)
    }

    fn spawn_rowbinary_sink(
        &self,
        client_bin: &Path,
        db: &str,
        table: &'static str,
        cols: &str,
    ) -> Result<(std::process::Child, std::process::ChildStdin), LoadError> {
        use std::process::{Command, Stdio};
        let mut args = self.base_args();
        args.push(format!(
            "--query=INSERT INTO {db}.{table} ({cols}) FORMAT RowBinary"
        ));
        let mut child = Command::new(client_bin)
            .args(args)
            .stdin(Stdio::piped())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        // coverage-exempt — `child` is spawned with `Stdio::piped()` for stdin, so `take()` always returns `Some`.
        let Some(stdin) = child.stdin.take() else {
            return Err(LoadError::Client(format!(
                "could not open stdin for {table} insert"
            )));
        };
        Ok((child, stdin))
    }

    fn flush_utxo_buf(
        &self,
        db: &str,
        buf: &mut Vec<u8>,
        sink: &mut Option<(std::process::Child, std::process::ChildStdin)>,
    ) -> Result<(), LoadError> {
        use std::io::Write;
        if buf.is_empty() {
            return Ok(());
        }
        if let Some(ref client_bin) = self.client {
            if sink.is_none() {
                *sink = Some(self.spawn_rowbinary_sink(
                    client_bin,
                    db,
                    "utxos_by_address",
                    rowbinary::UTXOS_BY_ADDRESS_COLS,
                )?);
            }
            if let Some((_, ref mut stdin)) = sink {
                stdin.write_all(buf).map_err(|e| {
                    LoadError::Client(format!("write to utxos_by_address failed: {e}"))
                })?;
            }
        } else {
            let sql = format!(
                "INSERT INTO {db}.utxos_by_address ({}) FORMAT RowBinary",
                rowbinary::UTXOS_BY_ADDRESS_COLS
            );
            self.transport.insert_bytes(&sql, buf)?;
        }
        buf.clear();
        Ok(())
    }

    fn stream_utxos_by_address_with_threshold<F>(
        &self,
        flush_threshold: usize,
        produce: F,
    ) -> Result<usize, LoadError>
    where
        F: FnOnce(
            &mut dyn FnMut(&[u8; 32], u32, u64, u8, u32, &[u8; 32]) -> Result<(), LoadError>,
        ) -> Result<(), LoadError>,
    {
        self.stream_utxos_by_address_inner(flush_threshold, true, produce)
    }

    fn stream_utxos_by_address_inner<F>(
        &self,
        flush_threshold: usize,
        truncate: bool,
        produce: F,
    ) -> Result<usize, LoadError>
    where
        F: FnOnce(
            &mut dyn FnMut(&[u8; 32], u32, u64, u8, u32, &[u8; 32]) -> Result<(), LoadError>,
        ) -> Result<(), LoadError>,
    {
        let t0 = Instant::now();
        let db = self.cfg.database.clone();
        if truncate {
            self.run_query(&format!("TRUNCATE TABLE {db}.utxos_by_address"))?;
        }

        let mut sink: Option<(std::process::Child, std::process::ChildStdin)> = None;
        let mut buf: Vec<u8> = Vec::with_capacity(flush_threshold.clamp(256, 8 << 20));
        let mut count = 0usize;
        let mut flushes = 0usize;
        let mut write_nanos = 0u64;

        let res = (|| -> Result<(), LoadError> {
            produce(
                &mut |txid, vout, value_sat, script_type, height, address_hash| {
                    if script_type == 7 {
                        return Ok(());
                    }
                    rowbinary::utxo_by_address(
                        address_hash,
                        script_type,
                        height,
                        0,
                        vout,
                        txid,
                        value_sat,
                        1,
                        &mut buf,
                    );
                    count += 1;
                    if buf.len() >= flush_threshold {
                        let tw = Instant::now();
                        self.flush_utxo_buf(&db, &mut buf, &mut sink)?;
                        write_nanos += tw.elapsed().as_nanos() as u64;
                        flushes += 1;
                    }
                    Ok(())
                },
            )?;
            if !buf.is_empty() {
                let tw = Instant::now();
                self.flush_utxo_buf(&db, &mut buf, &mut sink)?;
                write_nanos += tw.elapsed().as_nanos() as u64;
                flushes += 1;
            }
            Ok(())
        })();

        if let Err(err) = res {
            if let Some((mut child, stdin)) = sink.take() {
                drop(stdin);
                let _ = child.kill();
                let _ = child.wait();
            }
            return Err(err);
        }

        if let Some((child, stdin)) = sink.take() {
            drop(stdin);
            let tw = Instant::now();
            let out = child.wait_with_output()?;
            write_nanos += tw.elapsed().as_nanos() as u64;
            if !out.status.success() {
                return Err(LoadError::Client(
                    String::from_utf8_lossy(&out.stderr).into_owned(),
                ));
            }
        }
        let total_ms = t0.elapsed().as_millis() as u64;
        let ch_write_ms = write_nanos / 1_000_000;
        let scan_encode_ms = total_ms.saturating_sub(ch_write_ms);
        let rows_per_sec = (count as f64 / t0.elapsed().as_secs_f64().max(1e-6)) as u64;
        tracing::info!(
            live_utxos = count,
            flushes,
            scan_encode_ms,
            ch_write_ms,
            total_ms,
            rows_per_sec,
            "streamed live UTXO snapshot to ClickHouse utxos_by_address"
        );
        Ok(count)
    }

    /// Refresh one backfilled index. Only the *SQL-only* backfill indexes are
    /// valid names here; every other index is maintained automatically by its
    /// MV, and `address_prefix` is handled by [`rebuild_address_prefix`]
    /// because it needs a Rust-side address renderer.
    pub fn rebuild_index(&self, name: &str) -> Result<(), LoadError> {
        match name {
            "coinstats_by_height" => {
                self.run_multiquery(&schema::backfill_coinstats(&self.cfg.database))
            }
            "scripthash_map" => {
                self.run_multiquery(&schema::backfill_scripthash_map(&self.cfg.database))
            }
            // `address_prefix` needs base58/bech32 rendering, which ClickHouse
            // cannot do; see `rebuild_address_prefix`. Refuse it here rather
            // than silently truncating the table.
            other => Err(LoadError::UnknownIndex(other.to_string())),
        }
    }

    /// Rows buffered per streaming `RowBinary` flush when rebuilding
    /// `address_prefix`.
    pub const ADDRESS_PREFIX_BATCH: usize = 4_096;

    /// Rows buffered per streaming `RowBinary` flush in the fused binary
    /// `address_prefix + scripthash_map` rebuild pass (`65_536 * 33 B = 2.06 MiB`
    /// input chunk, amortizing Rayon synchronization across 64k addresses).
    pub const ADDRESS_BINARY_BATCH: usize = 65_536;

    /// Rebuild the `address_prefix` index by streaming distinct
    /// `(script_type, address_hash)` rows line-by-line out of `outputs` in
    /// bounded \(O(1)\) memory and writing rendered rows in `RowBinary` format
    /// into a single persistent `clickhouse-client` insert pipe (avoiding both
    /// buffering ~68 GiB of TSV in RAM and spawning millions of client
    /// processes).
    pub fn rebuild_address_prefix<F>(&self, render: F) -> Result<usize, LoadError>
    where
        F: Fn(u8, &[u8; 32]) -> Option<String>,
    {
        self.rebuild_address_prefix_chunked(|chunk, rb_buf| {
            let mut n = 0usize;
            for &(ty, ref hash) in chunk {
                if let Some(addr) = render(ty, hash) {
                    rowbinary::address_prefix(&addr, ty, hash, rb_buf);
                    n += 1;
                }
            }
            n
        })
    }

    /// Like [`ChLoader::rebuild_address_prefix`], but renders each chunk of
    /// base58/bech32 addresses in parallel across Rayon worker threads.
    pub fn rebuild_address_prefix_par<F>(&self, render: F) -> Result<usize, LoadError>
    where
        F: Fn(u8, &[u8; 32]) -> Option<String> + Sync,
    {
        use rayon::prelude::*;
        let map_fn = |(ty, hash): &(u8, [u8; 32])| render(*ty, hash);
        let mut rendered: Vec<Option<String>> = Vec::with_capacity(Self::ADDRESS_PREFIX_BATCH);
        self.rebuild_address_prefix_chunked(|chunk, rb_buf| {
            chunk.par_iter().map(map_fn).collect_into_vec(&mut rendered);
            let mut n = 0usize;
            for ((ty, hash), maybe_addr) in chunk.iter().zip(rendered.drain(..)) {
                if let Some(addr) = maybe_addr {
                    rowbinary::address_prefix(&addr, *ty, hash, rb_buf);
                    n += 1;
                }
            }
            n
        })
    }

    fn write_rowbinary_sink(
        &self,
        db: &str,
        table: &'static str,
        cols: &'static str,
        buf: &[u8],
        sink: &mut Option<(std::process::Child, std::process::ChildStdin)>,
    ) -> Result<(), LoadError> {
        use std::io::Write;
        if buf.is_empty() {
            return Ok(());
        }
        if let Some(ref client_bin) = self.client {
            if sink.is_none() {
                *sink = Some(self.spawn_rowbinary_sink(client_bin, db, table, cols)?);
            }
            if let Some((_, ref mut stdin)) = sink {
                stdin
                    .write_all(buf)
                    .map_err(|e| LoadError::Client(format!("write to {table} failed: {e}")))?;
            }
        } else {
            let sql = format!("INSERT INTO {db}.{table} ({cols}) FORMAT RowBinary");
            self.transport.insert_bytes(&sql, buf)?;
        }
        Ok(())
    }

    /// Fused binary rebuild of both `address_prefix` and `scripthash_map` in a
    /// single `SELECT DISTINCT script_type, address_hash FROM outputs FORMAT
    /// RowBinary` scan (`33 B/row`, zero hex encoding/decoding, one Rayon pass
    /// computing base58/bech32 + `SHA256(scriptPubKey)` together).
    pub fn rebuild_address_and_scripthash_par<R, S>(
        &self,
        render_addr: R,
        compute_scripthash: S,
    ) -> Result<(usize, usize), LoadError>
    where
        R: Fn(u8, &[u8; 32]) -> Option<String> + Sync,
        S: Fn(u8, &[u8; 32]) -> Option<[u8; 32]> + Sync,
    {
        self.rebuild_address_and_scripthash_par_with_batch(
            Self::ADDRESS_BINARY_BATCH,
            render_addr,
            compute_scripthash,
        )
    }

    fn rebuild_address_and_scripthash_par_with_batch<R, S>(
        &self,
        batch_rows: usize,
        render_addr: R,
        compute_scripthash: S,
    ) -> Result<(usize, usize), LoadError>
    where
        R: Fn(u8, &[u8; 32]) -> Option<String> + Sync,
        S: Fn(u8, &[u8; 32]) -> Option<[u8; 32]> + Sync,
    {
        use std::io::BufReader;
        use std::process::{Child, ChildStdin};

        let t_total = Instant::now();
        let db = self.cfg.database.clone();
        self.run_multiquery(&[
            format!("TRUNCATE TABLE {db}.address_prefix"),
            format!("TRUNCATE TABLE {db}.scripthash_map"),
        ])?;

        let t_query = Instant::now();
        let src_stream = self
            .transport
            .query_stream(&schema::address_prefix_binary_source(&db))?;
        let query_open_ms = t_query.elapsed().as_millis() as u64;

        let batch_rows = batch_rows.max(1);
        let mut reader = BufReader::with_capacity(256 << 10, src_stream);
        let mut state = FusedRebuildState {
            db,
            chunk: Vec::with_capacity(batch_rows),
            computed: Vec::with_capacity(batch_rows),
            addr_buf: Vec::with_capacity(batch_rows * 76),
            sh_buf: Vec::with_capacity(batch_rows * 65),
            addr_sink: None,
            sh_sink: None,
            addr_inserted: 0,
            sh_inserted: 0,
            compute_nanos: 0,
            write_nanos: 0,
            source_rows: 0,
        };

        let stream_res = read_fused_binary_stream(
            self,
            &mut reader,
            batch_rows,
            &mut state,
            &render_addr,
            &compute_scripthash,
        );

        drop(reader);
        let kill_sink = |sink: &mut Option<(Child, ChildStdin)>| {
            if let Some((mut child, stdin)) = sink.take() {
                drop(stdin);
                let _ = child.kill();
                let _ = child.wait();
            }
        };

        if let Err(err) = stream_res {
            kill_sink(&mut state.addr_sink);
            kill_sink(&mut state.sh_sink);
            return Err(err);
        }

        let t_wait = Instant::now();
        let mut addr_sink = state.addr_sink;
        let mut sh_sink = state.sh_sink;
        if let Some((child, stdin)) = addr_sink.take() {
            drop(stdin);
            let out = child.wait_with_output()?;
            if !out.status.success() {
                kill_sink(&mut sh_sink);
                return Err(LoadError::Client(
                    String::from_utf8_lossy(&out.stderr).into_owned(),
                ));
            }
        }
        if let Some((child, stdin)) = sh_sink.take() {
            drop(stdin);
            let out = child.wait_with_output()?;
            if !out.status.success() {
                return Err(LoadError::Client(
                    String::from_utf8_lossy(&out.stderr).into_owned(),
                ));
            }
        }
        state.write_nanos += t_wait.elapsed().as_nanos() as u64;
        let total_ms = t_total.elapsed().as_millis() as u64;
        let compute_ms = state.compute_nanos / 1_000_000;
        let write_ms = state.write_nanos / 1_000_000;
        let stream_read_ms = total_ms.saturating_sub(query_open_ms + compute_ms + write_ms);
        let rows_per_sec =
            (state.source_rows as f64 / t_total.elapsed().as_secs_f64().max(1e-6)) as u64;
        tracing::info!(
            source_rows = state.source_rows,
            address_prefix_rows = state.addr_inserted,
            scripthash_map_rows = state.sh_inserted,
            query_open_ms,
            stream_read_ms,
            compute_ms,
            write_ms,
            total_ms,
            rows_per_sec,
            "completed fused binary address_prefix + scripthash_map rebuild"
        );
        Ok((state.addr_inserted, state.sh_inserted))
    }

    fn flush_address_prefix_chunk<C>(
        &self,
        db: &str,
        chunk: &mut Vec<(u8, [u8; 32])>,
        rb_buf: &mut Vec<u8>,
        sink: &mut Option<(std::process::Child, std::process::ChildStdin)>,
        encode_chunk: &mut C,
    ) -> Result<usize, LoadError>
    where
        C: FnMut(&[(u8, [u8; 32])], &mut Vec<u8>) -> usize,
    {
        if chunk.is_empty() {
            return Ok(0);
        }
        rb_buf.clear();
        let count = encode_chunk(chunk, rb_buf);
        chunk.clear();
        if count == 0 {
            return Ok(0);
        }
        self.write_rowbinary_sink(
            db,
            "address_prefix",
            rowbinary::ADDRESS_PREFIX_COLS,
            rb_buf,
            sink,
        )?;
        Ok(count)
    }

    fn rebuild_address_prefix_chunked<C>(&self, mut encode_chunk: C) -> Result<usize, LoadError>
    where
        C: FnMut(&[(u8, [u8; 32])], &mut Vec<u8>) -> usize,
    {
        use std::io::{BufRead, BufReader};
        use std::process::{Child, ChildStdin};

        let db = self.cfg.database.clone();
        self.run_query(&format!("TRUNCATE TABLE {db}.address_prefix"))?;

        let src_stream = self
            .transport
            .query_stream(&schema::address_prefix_source(&db))?;

        let mut sink: Option<(Child, ChildStdin)> = None;
        let mut chunk: Vec<(u8, [u8; 32])> = Vec::with_capacity(Self::ADDRESS_PREFIX_BATCH);
        let mut rb_buf: Vec<u8> = Vec::with_capacity(Self::ADDRESS_PREFIX_BATCH * 80);
        let mut inserted = 0usize;

        let mut reader = BufReader::new(src_stream);
        let mut line = String::new();
        let stream_res: Result<(), LoadError> = (|| {
            loop {
                let n = reader.read_line(&mut line).map_err(|e| {
                    if e.kind() == std::io::ErrorKind::InvalidData {
                        LoadError::Client(e.to_string())
                    } else {
                        LoadError::Io(e)
                    }
                })?;
                if n == 0 {
                    break;
                }
                let trimmed = line.trim();
                if !trimmed.is_empty() {
                    let (ty_str, hash_hex) = trimmed.split_once('\t').ok_or_else(|| {
                        LoadError::Client(format!("malformed address_prefix row: {trimmed:?}"))
                    })?;
                    let ty: u8 = ty_str.trim().parse().map_err(|_| {
                        LoadError::Client(format!(
                            "bad script_type in address_prefix row: {trimmed:?}"
                        ))
                    })?;
                    let hash = parse_hash32(hash_hex.trim())?;
                    chunk.push((ty, hash));
                    if chunk.len() >= Self::ADDRESS_PREFIX_BATCH {
                        inserted += self.flush_address_prefix_chunk(
                            &db,
                            &mut chunk,
                            &mut rb_buf,
                            &mut sink,
                            &mut encode_chunk,
                        )?;
                    }
                }
                line.clear();
            }
            inserted += self.flush_address_prefix_chunk(
                &db,
                &mut chunk,
                &mut rb_buf,
                &mut sink,
                &mut encode_chunk,
            )?;
            Ok(())
        })();

        drop(reader);
        if let Err(err) = stream_res {
            if let Some((mut child, stdin)) = sink.take() {
                drop(stdin);
                let _ = child.kill();
                let _ = child.wait();
            }
            return Err(err);
        }

        if let Some((child, stdin)) = sink.take() {
            drop(stdin);
            let sink_out = child.wait_with_output()?;
            if !sink_out.status.success() {
                return Err(LoadError::Client(
                    String::from_utf8_lossy(&sink_out.stderr).into_owned(),
                ));
            }
        }
        Ok(inserted)
    }
}

/// Run `items` across up to `concurrency` scoped worker threads, stopping early
/// and returning the first error if any task fails.
///
/// `label` identifies the work item for logs. Completion and failure records
/// come from the same worker that ran the item so a failure cannot be
/// misattributed to whichever sibling happened to finish last.
fn run_parallel<T, F, L>(items: Vec<T>, concurrency: usize, label: L, f: F) -> Result<(), LoadError>
where
    T: Send,
    F: Fn(T) -> Result<(), LoadError> + Sync,
    L: Fn(&T) -> String + Sync,
{
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Mutex;

    if items.is_empty() {
        return Ok(());
    }
    let workers = concurrency.max(1).min(items.len());
    let queue: Mutex<std::collections::VecDeque<T>> = Mutex::new(items.into());
    let failed = AtomicBool::new(false);
    let first_err: Mutex<Option<LoadError>> = Mutex::new(None);

    std::thread::scope(|s| {
        for _ in 0..workers {
            s.spawn(|| {
                while !failed.load(Ordering::Relaxed) {
                    let next = queue.lock().unwrap_or_else(|e| e.into_inner()).pop_front();
                    let Some(item) = next else {
                        return;
                    };
                    let task = label(&item);
                    let t_task = Instant::now();
                    tracing::debug!(task, "starting parallel task");
                    if let Err(e) = f(item) {
                        let elapsed_ms = t_task.elapsed().as_millis() as u64;
                        tracing::error!(task, elapsed_ms, error = %e, "parallel task failed");
                        failed.store(true, Ordering::Relaxed);
                        let mut slot = first_err.lock().unwrap_or_else(|p| p.into_inner());
                        if slot.is_none() {
                            *slot = Some(e);
                        }
                        return;
                    }
                }
            });
        }
    });

    match first_err.into_inner().unwrap_or_else(|p| p.into_inner()) {
        Some(e) => Err(e),
        None => Ok(()),
    }
}

/// Extract a concise human-readable task name from a ClickHouse SQL group
/// (`ALTER TABLE db.foo MATERIALIZE PROJECTION ...` or `INSERT INTO db.bar ...`)
/// so per-query completion logs pinpoint which projection or derived index was slowest.
fn sql_group_label(grp: &[String]) -> &str {
    for stmt in grp.iter().rev() {
        for prefix in ["INSERT INTO ", "ALTER TABLE ", "TRUNCATE TABLE "] {
            if let Some(rest) = stmt.strip_prefix(prefix) {
                let target = rest.split_whitespace().next().unwrap_or(stmt);
                return target.rsplit_once('.').map(|(_, t)| t).unwrap_or(target);
            }
        }
    }
    grp.first().map(|s| s.as_str()).unwrap_or("empty")
}

/// One independently executable Wave 1 unit, with a stable log label.
struct BackfillTask {
    label: String,
    statements: Vec<String>,
}

/// Whether a backfill can build a large in-memory join/distinct/projection
/// state. These tasks run serially; cheap metadata inserts may run in parallel.
fn is_heavy_backfill(statements: &[String]) -> bool {
    statements.iter().any(|sql| {
        let upper = sql.to_ascii_uppercase();
        upper.contains(" JOIN ")
            || upper.contains(" DISTINCT")
            || upper.contains("MATERIALIZE PROJECTION")
    })
}

struct FusedRebuildState {
    db: String,
    chunk: Vec<(u8, [u8; 32])>,
    computed: Vec<(Option<String>, Option<[u8; 32]>)>,
    addr_buf: Vec<u8>,
    sh_buf: Vec<u8>,
    addr_sink: Option<(std::process::Child, std::process::ChildStdin)>,
    sh_sink: Option<(std::process::Child, std::process::ChildStdin)>,
    addr_inserted: usize,
    sh_inserted: usize,
    compute_nanos: u64,
    write_nanos: u64,
    source_rows: usize,
}

impl FusedRebuildState {
    fn flush<R, S>(
        &mut self,
        loader: &ChLoader,
        render_addr: &R,
        compute_scripthash: &S,
    ) -> Result<(), LoadError>
    where
        R: Fn(u8, &[u8; 32]) -> Option<String> + Sync,
        S: Fn(u8, &[u8; 32]) -> Option<[u8; 32]> + Sync,
    {
        use rayon::prelude::*;
        if self.chunk.is_empty() {
            return Ok(());
        }
        let tc = Instant::now();
        self.source_rows += self.chunk.len();
        self.chunk
            .par_iter()
            .map(|(ty, hash)| (render_addr(*ty, hash), compute_scripthash(*ty, hash)))
            .collect_into_vec(&mut self.computed);
        self.addr_buf.clear();
        self.sh_buf.clear();
        for ((ty, hash), (maybe_addr, maybe_sh)) in self.chunk.iter().zip(self.computed.drain(..)) {
            if let Some(addr) = maybe_addr {
                rowbinary::address_prefix(&addr, *ty, hash, &mut self.addr_buf);
                self.addr_inserted += 1;
            }
            if let Some(sh) = maybe_sh {
                rowbinary::scripthash_map(&sh, *ty, hash, &mut self.sh_buf);
                self.sh_inserted += 1;
            }
        }
        self.chunk.clear();
        self.compute_nanos += tc.elapsed().as_nanos() as u64;

        let tw = Instant::now();
        loader.write_rowbinary_sink(
            &self.db,
            "address_prefix",
            rowbinary::ADDRESS_PREFIX_COLS,
            &self.addr_buf,
            &mut self.addr_sink,
        )?;
        loader.write_rowbinary_sink(
            &self.db,
            "scripthash_map",
            rowbinary::SCRIPTHASH_MAP_COLS,
            &self.sh_buf,
            &mut self.sh_sink,
        )?;
        self.write_nanos += tw.elapsed().as_nanos() as u64;
        Ok(())
    }
}

fn read_fused_binary_stream<Rd, R, S>(
    loader: &ChLoader,
    reader: &mut Rd,
    batch_rows: usize,
    state: &mut FusedRebuildState,
    render_addr: &R,
    compute_scripthash: &S,
) -> Result<(), LoadError>
where
    Rd: std::io::Read,
    R: Fn(u8, &[u8; 32]) -> Option<String> + Sync,
    S: Fn(u8, &[u8; 32]) -> Option<[u8; 32]> + Sync,
{
    let mut row = [0u8; 33];
    let mut filled = 0usize;
    loop {
        let n = reader.read(&mut row[filled..]).map_err(|e| {
            if e.kind() == std::io::ErrorKind::InvalidData {
                LoadError::Client(e.to_string())
            } else {
                LoadError::Io(e)
            }
        })?;
        if n == 0 {
            if filled == 0 {
                return state.flush(loader, render_addr, compute_scripthash);
            }
            return Err(LoadError::Client(format!(
                "truncated binary address_prefix row ({filled}/33 bytes)"
            )));
        }
        filled += n;
        if filled == 33 {
            let mut hash = [0u8; 32];
            hash.copy_from_slice(&row[1..33]);
            state.chunk.push((row[0], hash));
            filled = 0;
            if state.chunk.len() >= batch_rows {
                state.flush(loader, render_addr, compute_scripthash)?;
            }
        }
    }
}

/// Parse a 64-char hex string into 32 bytes. The `outputs` source query emits
/// `address_hash` as `hex(...)`, so every pair comes back in this form.
fn parse_hash32(s: &str) -> Result<[u8; 32], LoadError> {
    if s.len() != 64 {
        return Err(LoadError::Client(format!(
            "expected 64 hex chars for address_hash, got {}: {s:?}",
            s.len()
        )));
    }
    let mut out = [0u8; 32];
    for (i, byte) in out.iter_mut().enumerate() {
        *byte = u8::from_str_radix(&s[2 * i..2 * i + 2], 16)
            .map_err(|_| LoadError::Client(format!("bad hex in address_hash: {s:?}")))?;
    }
    Ok(out)
}

/// Resolve an optional explicit client binary override plus a PATH-like string.
pub fn resolve_client_from_env(
    override_path: Option<std::ffi::OsString>,
    path_env: &str,
) -> Option<PathBuf> {
    if let Some(p) = override_path {
        let p = PathBuf::from(p);
        if p.is_file() {
            return Some(p);
        }
    }
    client_from_path(path_env)
}

/// Find a ClickHouse client executable on a PATH-like string. Prefers
/// `clickhouse-client` over the multi-call `clickhouse` binary, and scans
/// directories left to right.
pub fn client_from_path(path_env: &str) -> Option<PathBuf> {
    for dir in std::env::split_paths(path_env) {
        for name in ["clickhouse-client", "clickhouse"] {
            let cand = dir.join(name);
            if cand.is_file() {
                return Some(cand);
            }
        }
    }
    None
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn default_config_uses_local_clickhouse_defaults() {
        let c = ChConfig::default();
        assert_eq!(c.host, "localhost");
        assert_eq!(c.port, 9000);
        assert_eq!(c.user, "default");
        assert!(c.password.is_none());
        assert_eq!(c.database, "bitcoin");
    }

    #[test]
    fn backfill_tasks_are_classified_by_memory_risk() {
        // Join/distinct/projection work is heavy and must not share the
        // lightweight pool's concurrency.
        assert!(is_heavy_backfill(&[
            "SELECT * FROM a JOIN b USING (id)".into()
        ]));
        assert!(is_heavy_backfill(&[
            "SELECT DISTINCT address FROM outputs".into()
        ]));
        assert!(is_heavy_backfill(&[
            "ALTER TABLE db.outputs MATERIALIZE PROJECTION p SETTINGS mutations_sync = 1".into()
        ]));
        // Plain inserts/truncates/aggregations remain light.
        assert!(!is_heavy_backfill(&[
            "TRUNCATE TABLE db.t".into(),
            "INSERT INTO db.t SELECT a, b FROM db.src".into(),
        ]));
        assert!(!is_heavy_backfill(&[
            "INSERT INTO db.stats SELECT address_hash, count() FROM db.history GROUP BY address_hash"
                .into()
        ]));
        assert_eq!(ChLoader::BACKFILL_CONCURRENCY, 2);
        assert_eq!(ChLoader::HEAVY_BACKFILL_CONCURRENCY, 1);
    }

    #[test]
    fn load_error_display() {
        let no = LoadError::NoClient;
        assert_eq!(no.to_string(), "clickhouse-client not found on PATH");
        let cl = LoadError::Client("boom".into());
        assert_eq!(cl.to_string(), "clickhouse-client failed: boom");
        let unk = LoadError::UnknownIndex("nope".into());
        assert_eq!(unk.to_string(), "unknown index 'nope'");
        let io = LoadError::Io(std::io::Error::other("io"));
        assert!(io.to_string().contains("io"));
        assert!(std::error::Error::source(&io).is_some());
        assert!(std::error::Error::source(&no).is_none());
    }

    /// `ChLoader::new` succeeds out of the box using the pure-Rust HTTP driver
    /// without needing `clickhouse-client` installed on `PATH`.
    #[test]
    fn new_loader_builds_native_http_driver_without_external_binary() {
        let _g = fork_guard();
        let saved = std::env::var_os("BIDX_CLICKHOUSE_CLIENT");
        std::env::remove_var("BIDX_CLICKHOUSE_CLIENT");
        let cfg = ChConfig::default();
        let l = ChLoader::new(cfg.clone());
        if let Some(v) = saved {
            std::env::set_var("BIDX_CLICKHOUSE_CLIENT", v);
        }
        let l = l.expect("native driver always constructs without external binary");
        assert!(l.client_path().as_os_str().is_empty());
        let args = l.base_args();
        assert!(args.iter().any(|a| a == &format!("--host={}", cfg.host)));
        assert!(args.iter().any(|a| a == &format!("--port={}", cfg.port)));
        assert!(args.iter().any(|a| a == &format!("--user={}", cfg.user)));
        assert!(!args.iter().any(|a| a.starts_with("--password")));
        // Also exercise pointing BIDX_CLICKHOUSE_CLIENT at a missing file -> falls back to native.
        std::env::set_var("BIDX_CLICKHOUSE_CLIENT", "/nonexistent/ch-bin");
        let l2 = ChLoader::new(cfg).unwrap();
        std::env::remove_var("BIDX_CLICKHOUSE_CLIENT");
        assert!(l2.client_path().as_os_str().is_empty());
    }

    /// `ChLoader::new` honors an explicit `BIDX_CLICKHOUSE_CLIENT` override
    /// when set to a real file on disk.
    #[test]
    fn new_loader_succeeds_with_a_resolvable_client() {
        let _g = fork_guard();
        let client = fake_client("new-ok", false);
        let saved = std::env::var_os("BIDX_CLICKHOUSE_CLIENT");
        std::env::set_var("BIDX_CLICKHOUSE_CLIENT", &client);
        let result = ChLoader::new(ChConfig::default());
        match saved {
            Some(v) => std::env::set_var("BIDX_CLICKHOUSE_CLIENT", v),
            None => std::env::remove_var("BIDX_CLICKHOUSE_CLIENT"),
        }
        let loader = result.expect("a resolvable client must construct the loader");
        assert_eq!(loader.client_path(), client);
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn base_args_includes_optional_password() {
        let _g = fork_guard();
        let cfg = ChConfig {
            host: "h".into(),
            port: 9999,
            http_port: None,
            user: "u".into(),
            password: Some("sekret".into()),
            database: "db".into(),
            secure: false,
        };
        let loader = ChLoader::with_client(
            cfg,
            PathBuf::from("/definitely/not/a/real/binary/clickhouse-client"),
        );
        let args = loader.base_args();
        assert_eq!(
            args,
            vec!["--host=h", "--port=9999", "--user=u", "--password=sekret",]
        );
        // TLS appends `--secure`; no password means no `--password` arg.
        let tls = ChConfig {
            secure: true,
            password: None,
            ..loader.cfg.clone()
        };
        assert_eq!(
            tls.client_args(),
            vec!["--host=h", "--port=9999", "--user=u", "--secure"]
        );
        // run_query must surface Spawn failure as LoadError::Io (the binary
        // does not exist → spawn returns ENOENT).
        let e = loader.run_query("SELECT 1");
        assert!(e.is_err(), "bogus binary must fail");
        assert!(
            matches!(e, Err(LoadError::Io(_)) | Err(LoadError::Client(_))),
            "unexpected error from fake binary: {e:?}"
        );
    }

    #[test]
    fn load_entity_builds_file_glob_query_and_errors_off() {
        let _g = fork_guard();
        let cfg = ChConfig::default();
        let loader = ChLoader::with_client(cfg, PathBuf::from("/definitely/not/a/real/bidx-ch"));
        let tmp = std::env::temp_dir().join(format!("bidx-load-test-{}", std::process::id()));
        std::fs::create_dir_all(&tmp).unwrap();
        let e = loader.load_entity("blocks", &tmp);
        assert!(e.is_err(), "expected spawn failure for bogus binary");
        let _ = std::fs::remove_dir_all(&tmp);
    }

    /// `rebuild_index` rejects names that are not backfilled indexes before
    /// touching the client, so the guard is testable without ClickHouse.
    #[test]
    fn rebuild_index_rejects_non_backfill_names() {
        let _g = fork_guard();
        let loader = ChLoader::with_client(
            ChConfig::default(),
            PathBuf::from("/definitely/not/a/real/bidx-ch"),
        );
        // An MV-maintained index must be refused with UnknownIndex.
        match loader.rebuild_index("transactions_by_txid") {
            Err(LoadError::UnknownIndex(n)) => assert_eq!(n, "transactions_by_txid"),
            other => panic!("expected UnknownIndex, got {:?}", other),
        }
        // A genuinely backfilled name must reach the client (and fail with a
        // spawn error against the bogus binary, not UnknownIndex).
        if let Err(LoadError::UnknownIndex(n)) = loader.rebuild_index("coinstats_by_height") {
            panic!("coinstats should be valid, got {n}");
        }
    }

    /// `run_multiquery` joins statements with `;` and must fail on a bogus
    /// binary the same way `run_query` does.
    #[test]
    fn run_multiquery_errors_on_bogus_client() {
        let _g = fork_guard();
        let loader = ChLoader::with_client(
            ChConfig::default(),
            PathBuf::from("/definitely/not/a/real/bidx-ch"),
        );
        let stmts = vec!["SELECT 1".to_string(), "SELECT 2".to_string()];
        assert!(loader.run_multiquery(&stmts).is_err());
    }

    /// Every backfill name must correspond to an entry in the schema
    /// catalogue, so the two can't drift. `coinstats_by_height` and
    /// `scripthash_map` are SQL backfills; `address_prefix` is the Rust-rendered
    /// one.
    #[test]
    fn backfill_names_are_in_catalogue() {
        let cat = schema::index_catalog();
        for name in ["coinstats_by_height", "address_prefix", "scripthash_map"] {
            assert!(
                cat.iter().any(|s| s.name == name),
                "backfill {name} missing from catalogue"
            );
        }
    }

    /// Build a fake `clickhouse-client`: a script that exits 0 and echoes the
    /// `--query=` argument, or (when `fail` is set) exits 1 with a message.
    /// Returns the path to the script.
    fn fake_client(tag: &str, fail: bool) -> PathBuf {
        let path = std::env::temp_dir().join(format!("bidx-fake-ch-{tag}-{}", std::process::id()));
        let body = if fail {
            "#!/bin/sh\necho 'simulated failure' >&2\nexit 1\n".to_string()
        } else {
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in --query=*) echo \"$a\";; esac; done\nexit 0\n".to_string()
        };
        use std::os::unix::fs::PermissionsExt;
        // Write to a private temp file, set the mode, then rename into place.
        // The script's inode is therefore never open for writing at its final
        // path, so a concurrently-forked test that inherits the write fd cannot
        // make `execve` fail with ETXTBSY.
        let tmp =
            std::env::temp_dir().join(format!("bidx-fake-ch-{tag}-{}-tmp", std::process::id()));
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        path
    }

    fn loader_with(client: PathBuf) -> ChLoader {
        ChLoader::with_client(
            ChConfig {
                database: "db".into(),
                ..ChConfig::default()
            },
            client,
        )
    }

    /// Tests that spawn the fake client must not run concurrently: a fork
    /// snapshots every open fd, so a sibling thread mid-`fs::write` would leave
    /// its write fd inherited by the child, and `execve` of that inode then
    /// fails with ETXTBSY. Holding this guard for the whole test body removes
    /// the overlap.
    static FORK_LOCK: std::sync::Mutex<()> = std::sync::Mutex::new(());

    pub(crate) fn fork_guard() -> std::sync::MutexGuard<'static, ()> {
        FORK_LOCK.lock().unwrap_or_else(|e| e.into_inner())
    }

    #[test]
    fn with_client_uses_the_supplied_path_verbatim() {
        let p = PathBuf::from("/opt/bidx/clickhouse-client");
        let l = ChLoader::with_client(ChConfig::default(), p.clone());
        assert_eq!(l.client, Some(p));
    }

    /// A fake client that logs every `--query=` argument to `<script>.log` and
    /// answers the witness-table probe with `1`. Used to assert the exact SQL a
    /// `retract_from` emits.
    fn logging_client(tag: &str, witness_exists: bool) -> PathBuf {
        let path = std::env::temp_dir().join(format!("bidx-log-ch-{tag}-{}", std::process::id()));
        let probe = if witness_exists { "1" } else { "0" };
        let body = format!(
            "#!/bin/sh\nq=''\nfor a in \"$@\"; do case \"$a\" in --query=*) q=\"$a\";; esac; done\n\
             echo \"$q\" >> \"$0.log\"\n\
             case \"$q\" in *system.tables*) echo '{probe}';; esac\nexit 0\n"
        );
        use std::os::unix::fs::PermissionsExt;
        let tmp =
            std::env::temp_dir().join(format!("bidx-log-ch-{tag}-{}-tmp", std::process::id()));
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        path
    }

    fn read_log(script: &Path) -> String {
        std::fs::read_to_string(format!("{}.log", script.display())).unwrap_or_default()
    }

    /// A client that appends `<query>|<stdin bytes>` per invocation to
    /// `$0.log`, so an upload test can assert which file went to which table
    /// and in what order. `fail` makes every invocation exit 1.
    fn upload_client(tag: &str, fail: bool) -> PathBuf {
        let path = std::env::temp_dir().join(format!("bidx-up-ch-{tag}-{}", std::process::id()));
        let tail = if fail {
            "echo 'upload refused' >&2\nexit 1\n"
        } else {
            "exit 0\n"
        };
        let body = format!(
            "#!/bin/sh\nq=''\nfor a in \"$@\"; do case \"$a\" in --query=*) q=\"$a\";; esac; done\n\
             printf '%s|%s\\n' \"$q\" \"$(cat)\" >> \"$0.log\"\n{tail}"
        );
        use std::os::unix::fs::PermissionsExt;
        let tmp = std::env::temp_dir().join(format!("bidx-up-ch-{tag}-{}-tmp", std::process::id()));
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        path
    }

    fn parquet_tree(tag: &str, with_witness: bool) -> PathBuf {
        let root = std::env::temp_dir().join(format!("bidx-up-tree-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        for entity in schema::ENTITIES {
            let d = root.join(entity);
            std::fs::create_dir_all(&d).unwrap();
            // Written out of order to prove the upload sorts by name.
            std::fs::write(d.join("part-00001.parquet"), format!("{entity}-1")).unwrap();
            std::fs::write(d.join("part-00000.parquet"), format!("{entity}-0")).unwrap();
            std::fs::write(d.join("README.txt"), "not parquet").unwrap();
        }
        if with_witness {
            let d = root.join(schema::WITNESS_ENTITY);
            std::fs::create_dir_all(&d).unwrap();
            std::fs::write(d.join("part-00000.parquet"), "wit-0").unwrap();
        }
        root
    }

    #[test]
    fn upload_entity_streams_each_parquet_file_in_name_order() {
        let _g = fork_guard();
        let client = upload_client("order", false);
        let loader = loader_with(client.clone());
        let root = parquet_tree("order", false);
        assert_eq!(loader.upload_entity("blocks", &root).unwrap(), 2);
        let log = read_log(&client);
        let lines: Vec<&str> = log.lines().collect();
        assert_eq!(
            lines,
            vec![
                "--query=INSERT INTO db.blocks FORMAT Parquet|blocks-0",
                "--query=INSERT INTO db.blocks FORMAT Parquet|blocks-1",
            ],
            "non-parquet files must be skipped and parts sent in order"
        );
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn upload_entity_handles_missing_dir_non_dir_and_client_failure() {
        let _g = fork_guard();
        let client = upload_client("edge", false);
        let loader = loader_with(client.clone());
        let root = std::env::temp_dir().join(format!("bidx-up-edge-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&root);
        std::fs::create_dir_all(&root).unwrap();
        // Missing entity dir → nothing to upload, not an error.
        assert_eq!(loader.upload_entity("blocks", &root).unwrap(), 0);
        assert!(
            read_log(&client).is_empty(),
            "no client call for an absent dir"
        );
        // A *file* where the entity dir should be is a real I/O error.
        std::fs::write(root.join("blocks"), "x").unwrap();
        assert!(matches!(
            loader.upload_entity("blocks", &root),
            Err(LoadError::Io(_))
        ));
        let _ = std::fs::remove_file(&client);

        // A refusing server surfaces the file path and stderr.
        let bad = upload_client("refuse", true);
        let loader = loader_with(bad.clone());
        let tree = parquet_tree("refuse", false);
        match loader.upload_entity("outputs", &tree) {
            Err(LoadError::Client(m)) => {
                assert!(
                    m.contains("part-00000.parquet") && m.contains("upload refused"),
                    "{m}"
                )
            }
            other => panic!("expected Client error, got {other:?}"),
        }
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_dir_all(&tree);
        let _ = std::fs::remove_file(format!("{}.log", bad.display()));
        let _ = std::fs::remove_file(&bad);
    }

    #[test]
    fn load_all_with_upload_sends_every_entity_and_the_witness_table() {
        let _g = fork_guard();
        let client = upload_client("all", false);
        let loader = loader_with(client.clone());
        let root = parquet_tree("all", true);
        loader.load_all_with(&root, LoadMode::Upload).unwrap();
        let log = read_log(&client);
        for entity in schema::ENTITIES {
            assert!(
                log.contains(&format!(
                    "INSERT INTO db.{entity} FORMAT Parquet|{entity}-0"
                )),
                "{log}"
            );
        }
        assert!(
            log.contains("INSERT INTO db.witnesses FORMAT Parquet|wit-0"),
            "{log}"
        );
        // The deferred derived-index build brackets the load: views dropped
        // first, serving views recreated last (default profile is `Serving`).
        assert!(
            log.contains("DROP VIEW IF EXISTS db.outputs_by_address_mv"),
            "{log}"
        );
        assert!(
            !log.contains("CREATE MATERIALIZED VIEW IF NOT EXISTS db.outputs_by_address_mv"),
            "{log}"
        );
        assert!(
            log.contains("CREATE MATERIALIZED VIEW IF NOT EXISTS db.spends_by_spent_outpoint_mv"),
            "{log}"
        );
        // ServerFile never streams stdin: every base entity is loaded via a
        // file() table function and nothing is sent as a Parquet upload.
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
        loader.load_all_with(&root, LoadMode::ServerFile).unwrap();
        let log = read_log(&client);
        for entity in schema::ENTITIES {
            assert!(
                log.contains(&format!("INSERT INTO db.{entity} SELECT * FROM file(")),
                "ServerFile must load {entity} via file(): {log}"
            );
        }
        assert!(
            !log.contains("FORMAT Parquet"),
            "ServerFile must not stream Parquet over stdin: {log}"
        );
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
        let _ = std::fs::remove_file(&client);
    }

    /// The deferred build must bracket the base load in the right order:
    /// drop views → load base entities → backfill derived → recreate views.
    /// A load with the views still live would fan every row out, defeating the
    /// whole point, so the ordering is asserted on the real client log.
    #[test]
    fn load_all_defers_derived_indexes_in_order() {
        let _g = fork_guard();
        let client = logging_client("defer-order", false);
        let loader = loader_with(client.clone());
        let root = parquet_tree("defer-order", false);
        loader
            .load_all_with_profile(&root, LoadMode::ServerFile, schema::IndexProfile::Full)
            .unwrap();
        let log = read_log(&client);

        let at = |needle: &str| {
            log.find(needle)
                .unwrap_or_else(|| panic!("missing {needle}: {log}"))
        };
        let drop_at = at("DROP VIEW IF EXISTS db.scripthash_map_mv");
        let load_at = at("INSERT INTO db.outputs SELECT * FROM file(");
        let backfill_at = at("INSERT INTO db.outputs_by_address ");
        let recreate_at = at("CREATE MATERIALIZED VIEW IF NOT EXISTS db.scripthash_map_mv");
        assert!(drop_at < load_at, "views must be dropped before the load");
        assert!(
            load_at < backfill_at,
            "derived tables must be built after the base load"
        );
        assert!(
            backfill_at < recreate_at,
            "views must be recreated after the backfill"
        );
        // Every MV is dropped and recreated, and every backfill target is hit.
        for name in schema::materialized_view_names() {
            assert!(
                log.contains(&format!("DROP VIEW IF EXISTS db.{name}")),
                "{name}"
            );
            assert!(
                log.contains(&format!("CREATE MATERIALIZED VIEW IF NOT EXISTS db.{name}")),
                "{name}"
            );
        }
        for stmt in schema::backfill_derived_indexes("db") {
            if let Some(rest) = stmt.strip_prefix("INSERT INTO db.") {
                let table = rest.split(' ').next().unwrap();
                assert!(
                    log.contains(&format!("TRUNCATE TABLE db.{table}")),
                    "{table}"
                );
            }
        }
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
        let _ = std::fs::remove_file(&client);
    }

    /// A reorg floor in the middle of a 10,000-block partition cannot drop the
    /// partition (that would take canonical rows below the floor too), so every
    /// base table must get a `DELETE ... WHERE height >= floor`.
    #[test]
    fn retract_from_uses_delete_for_a_mid_partition_height() {
        let _g = fork_guard();
        let client = logging_client("retract-mid", false);
        let loader = loader_with(client.clone());
        loader.retract_from(12_345).unwrap();
        let log = read_log(&client);
        for table in schema::ENTITIES {
            assert!(
                log.contains(&format!(
                    "ALTER TABLE db.{table} DELETE WHERE height >= 12345 SETTINGS mutations_sync = 1"
                )),
                "missing delete for {table}: {log}"
            );
        }
        // No partition drops, and the absent witness table is never touched.
        assert!(!log.contains("DROP PARTITION"));
        assert!(!log.contains("db.witnesses"));
        let _ = std::fs::remove_file(&client);
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
    }

    /// A floor exactly on a 10,000 boundary lets every base table drop the
    /// whole partition (height / 10000), which is far cheaper than a mutation.
    #[test]
    fn retract_from_drops_partition_when_height_is_aligned() {
        let _g = fork_guard();
        let client = logging_client("retract-aligned", true);
        let loader = loader_with(client.clone());
        loader.retract_from(30_000).unwrap();
        let log = read_log(&client);
        for table in schema::ENTITIES {
            assert!(
                log.contains(&format!("ALTER TABLE db.{table} DROP PARTITION 3")),
                "missing partition drop for {table}: {log}"
            );
        }
        // Derived serving tables and optional witness table exist (probe
        // returned 1) and are retracted/reconciled.
        for derived in schema::HEIGHT_DERIVED_TABLES {
            assert!(
                log.contains(&format!(
                    "ALTER TABLE db.{derived} DELETE WHERE height >= 30000 SETTINGS mutations_sync = 1"
                )),
                "missing derived retraction for {derived}: {log}"
            );
        }
        assert!(
            log.contains("ALTER TABLE db.address_stats DELETE")
                && log.contains("INSERT INTO db.address_stats"),
            "address_stats reconciliation missing: {log}"
        );
        assert!(
            log.contains("ALTER TABLE db.address_prefix DELETE"),
            "address_prefix retraction missing: {log}"
        );
        assert!(
            log.contains("ALTER TABLE db.scripthash_map DELETE"),
            "scripthash_map retraction missing: {log}"
        );
        assert!(
            log.contains(
                "ALTER TABLE db.witnesses DELETE WHERE height >= 30000 SETTINGS mutations_sync = 1"
            ),
            "witness retraction missing: {log}"
        );
        let _ = std::fs::remove_file(&client);
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
    }

    #[test]
    fn table_exists_probe_is_a_system_tables_count() {
        let sql = schema::table_exists("db", "witnesses");
        assert!(sql.contains("count() > 0"));
        assert!(sql.contains("database = 'db'"));
        assert!(sql.contains("name = 'witnesses'"));
    }

    #[test]
    fn client_path_exposes_the_resolved_binary() {
        let p = PathBuf::from("/opt/bidx/clickhouse-client");
        let l = ChLoader::with_client(ChConfig::default(), p.clone());
        assert_eq!(l.client_path(), p);
    }

    #[test]
    fn which_client_honours_explicit_override_when_present() {
        let _g = fork_guard();
        // A real file at BIDX_CLICKHOUSE_CLIENT wins over PATH lookup. Exercised
        // through the pure resolver so the process env is never mutated.
        let client = fake_client("override", false);
        let resolved =
            resolve_client_from_env(Some(client.clone().into_os_string()), "/nonexistent");
        assert_eq!(resolved, Some(client.clone()));
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn which_client_ignores_override_pointing_at_a_missing_file() {
        // An override that doesn't exist falls through to the PATH scan.
        let resolved = resolve_client_from_env(
            Some("/definitely/not/here/clickhouse-client".into()),
            "/definitely/empty-dir",
        );
        assert_eq!(resolved, None);
    }

    #[test]
    fn init_schema_runs_database_then_all_ddl_on_success() {
        let _g = fork_guard();
        let client = fake_client("initok", false);
        let loader = loader_with(client.clone());
        loader.init_schema().expect("fake client succeeds");
        // Error path: a failing client surfaces LoadError::Client with stderr.
        let bad = loader_with(fake_client("initbad", true));
        match bad.init_schema() {
            Err(LoadError::Client(msg)) => assert!(msg.contains("simulated failure")),
            other => panic!("expected Client error, got {other:?}"),
        }
        let _ = std::fs::remove_file(&client);

        // Profile-aware init: Serving skips full-only projections + the
        // blocks_by_miner MV; Full still emits the entire catalogue.
        let serving_client = logging_client("init-serving", false);
        loader_with(serving_client.clone())
            .init_schema_with_profile(schema::IndexProfile::Serving)
            .unwrap();
        let log = read_log(&serving_client);
        assert!(log.contains("ADD PROJECTION IF NOT EXISTS blocks_by_hash"));
        assert!(!log.contains("ADD PROJECTION IF NOT EXISTS blocks_by_time"));
        assert!(!log.contains("ADD PROJECTION IF NOT EXISTS outputs_by_script_type"));
        assert!(!log.contains("ADD PROJECTION IF NOT EXISTS spends_by_spent_height"));
        assert!(!log.contains("blocks_by_miner_mv"));
        assert!(log.contains("CREATE MATERIALIZED VIEW IF NOT EXISTS db.scripthash_map_mv"));
        let _ = std::fs::remove_file(&serving_client);
        let _ = std::fs::remove_file(format!("{}.log", serving_client.display()));

        let full_client = logging_client("init-full", false);
        loader_with(full_client.clone())
            .init_schema_with_profile(schema::IndexProfile::Full)
            .unwrap();
        let full_log = read_log(&full_client);
        for needle in [
            "ADD PROJECTION IF NOT EXISTS blocks_by_time",
            "ADD PROJECTION IF NOT EXISTS outputs_by_script_type",
            "ADD PROJECTION IF NOT EXISTS spends_by_spent_height",
            "CREATE MATERIALIZED VIEW IF NOT EXISTS db.blocks_by_miner_mv",
        ] {
            assert!(full_log.contains(needle), "Full init missing {needle}");
        }
        let _ = std::fs::remove_file(&full_client);
        let _ = std::fs::remove_file(format!("{}.log", full_client.display()));
    }

    #[test]
    fn schema_version_reads_scalar_and_migrate_is_forward_only() {
        let _g = fork_guard();
        let client = fake_client("migrate", false);
        let loader = loader_with(client.clone());
        // The fake client echoes its --query= argument; read_schema_version's
        // query has no leading digits, so parsing yields 0 → every migration
        // (currently just v2, the address_stats rebuild) is applied.
        let applied = loader.migrate().expect("fake client succeeds");
        assert_eq!(
            applied,
            vec![2, 4, 5],
            "v2, v4, and v5 migrations are pending at v0"
        );
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn apply_migrations_skips_applied_and_runs_pending_in_order() {
        let _g = fork_guard();
        let client = fake_client("applymig", false);
        let loader = loader_with(client.clone());
        let migrations = vec![
            (1u32, vec!["SELECT 1".to_string()]),
            (2, vec!["SELECT 2".to_string()]),
            (3, vec!["SELECT 3".to_string()]),
        ];
        // Already at version 1: only 2 and 3 are applied, in order.
        let applied = loader.apply_migrations(1, &migrations).unwrap();
        assert_eq!(applied, vec![2, 3]);
        // Already at the newest: nothing applied.
        let applied = loader.apply_migrations(3, &migrations).unwrap();
        assert!(applied.is_empty());
        // From scratch: all three.
        let applied = loader.apply_migrations(0, &migrations).unwrap();
        assert_eq!(applied, vec![1, 2, 3]);
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn query_scalar_surfaces_client_failure() {
        let _g = fork_guard();
        let loader = loader_with(fake_client("qscalarbad", true));
        match loader.query_scalar("SELECT 1") {
            Err(LoadError::Client(m)) => assert!(m.contains("simulated failure")),
            other => panic!("expected Client error, got {other:?}"),
        }
    }

    #[test]
    fn schema_version_and_meta_ddl_are_wellformed() {
        // The version query must select a scalar we can parse.
        let q = schema::read_schema_version("db");
        assert!(q.contains("max(version)"));
        assert!(q.contains("db.meta_schema"));
        // The meta table and the record statement are idempotent / simple.
        assert!(schema::meta_schema("db").contains("CREATE TABLE IF NOT EXISTS db.meta_schema"));
        assert_eq!(
            schema::record_schema_version("db", 3),
            "INSERT INTO db.meta_schema (version) VALUES (3)"
        );
        // Baseline version is at least 1 and no migration targets a version
        // above it (a migration for a future version would be unreachable).
        const { assert!(schema::SCHEMA_VERSION >= 1) };
        for (v, stmts) in schema::migrations() {
            assert!(
                v > 0 && v <= schema::SCHEMA_VERSION,
                "migration {v} out of range"
            );
            assert!(!stmts.is_empty(), "migration {v} has no statements");
        }
    }

    #[test]
    fn load_all_iterates_every_entity_on_success() {
        let _g = fork_guard();
        let client = fake_client("loadall", false);
        let loader = loader_with(client.clone());
        let tmp = std::env::temp_dir().join(format!("bidx-loadall-{}", std::process::id()));
        std::fs::create_dir_all(&tmp).unwrap();
        loader.load_all(&tmp).expect("fake client succeeds");
        let _ = std::fs::remove_dir_all(&tmp);
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn load_all_loads_optional_witnesses_when_dir_present() {
        let _g = fork_guard();
        let client = fake_client("loadall-witness", false);
        let loader = loader_with(client.clone());
        let tmp = std::env::temp_dir().join(format!("bidx-loadall-wit-{}", std::process::id()));
        std::fs::create_dir_all(tmp.join(schema::WITNESS_ENTITY)).unwrap();
        loader.load_all(&tmp).expect("fake client succeeds");
        let _ = std::fs::remove_dir_all(&tmp);
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn rebuild_index_backfills_succeed_and_address_prefix_is_refused() {
        let _g = fork_guard();
        let client = fake_client("rebuild", false);
        let loader = loader_with(client.clone());
        // The SQL-only backfill names reach the client and succeed.
        loader
            .rebuild_index("coinstats_by_height")
            .expect("coinstats ok");
        loader
            .rebuild_index("scripthash_map")
            .expect("scripthash_map ok");
        // `address_prefix` needs a Rust renderer, so it is refused here rather
        // than silently truncating the table (use `rebuild_address_prefix`).
        match loader.rebuild_index("address_prefix") {
            Err(LoadError::UnknownIndex(n)) => assert_eq!(n, "address_prefix"),
            other => panic!("expected UnknownIndex for address_prefix, got {other:?}"),
        }
        // And a failing client surfaces the error.
        let bad = loader_with(fake_client("rebuildbad", true));
        assert!(matches!(
            bad.rebuild_index("coinstats_by_height"),
            Err(LoadError::Client(_))
        ));
        let _ = std::fs::remove_file(&client);
    }

    /// A fake client that answers the address_prefix source query with a fixed
    /// TSV body (so `rebuild_address_prefix` has rows to render) and echoes any
    /// other query. `fail` makes it exit 1.
    fn fake_prefix_client(tag: &str, rows: &str, fail: bool) -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("bidx-fake-prefix-{tag}-{}", std::process::id()));
        let body = if fail {
            "#!/bin/sh\necho 'simulated failure' >&2\nexit 1\n".to_string()
        } else {
            // Emit the fixed rows for the source SELECT; echo the query for
            // anything else (so TRUNCATE/INSERT calls succeed).
            format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do case \"$a\" in --query=*DISTINCT*script_type*) printf '%s' '{rows}'; exit 0;; esac; done\n\
                 for a in \"$@\"; do case \"$a\" in --query=*FORMAT*RowBinary*) cat >/dev/null; exit 0;; esac; done\n\
                 for a in \"$@\"; do case \"$a\" in --query=*) echo \"$a\";; esac; done\n\
                 exit 0\n"
            )
        };
        use std::os::unix::fs::PermissionsExt;
        let tmp =
            std::env::temp_dir().join(format!("bidx-fake-prefix-{tag}-{}-tmp", std::process::id()));
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        path
    }

    #[test]
    fn rebuild_address_prefix_renders_and_inserts_in_batches() {
        let _g = fork_guard();
        // Two renderable rows and one the renderer declines (OP-return-ish).
        let rows = format!(
            "2\t{}\n4\t{}\n7\t{}\n",
            "ab".repeat(32),
            "cd".repeat(32),
            "00".repeat(32)
        );
        let client = fake_prefix_client("ok", &rows, false);
        let loader = loader_with(client.clone());
        // The renderer receives the decoded type/hash and returns an address.
        let n = loader
            .rebuild_address_prefix(|ty, hash| match ty {
                2 => Some(format!("1main{}", hash[0])),
                4 => Some(format!("bc1q{}", hash[0])),
                _ => None,
            })
            .expect("backfill ok");
        // Only the two renderable rows are inserted.
        assert_eq!(n, 2);
        let _ = std::fs::remove_file(&client);

        // A failing client surfaces the error.
        let bad = loader_with(fake_prefix_client("bad", &rows, true));
        assert!(matches!(
            bad.rebuild_address_prefix(|_, _| Some("x".into())),
            Err(LoadError::Client(_))
        ));
    }

    #[test]
    fn rebuild_address_prefix_rejects_malformed_rows() {
        let _g = fork_guard();
        // A row with no tab separator.
        let client = fake_prefix_client("notab", "garbage-no-tab\n", false);
        let loader = loader_with(client.clone());
        assert!(matches!(
            loader.rebuild_address_prefix(|_, _| Some("x".into())),
            Err(LoadError::Client(_))
        ));
        let _ = std::fs::remove_file(&client);

        // A non-numeric script_type.
        let client = fake_prefix_client("badty", &format!("xx\t{}\n", "ab".repeat(32)), false);
        let loader = loader_with(client.clone());
        assert!(matches!(
            loader.rebuild_address_prefix(|_, _| Some("x".into())),
            Err(LoadError::Client(_))
        ));
        let _ = std::fs::remove_file(&client);

        // A short address_hash.
        let client = fake_prefix_client("shorthash", "2\tabcd\n", false);
        let loader = loader_with(client.clone());
        assert!(matches!(
            loader.rebuild_address_prefix(|_, _| Some("x".into())),
            Err(LoadError::Client(_))
        ));
        let _ = std::fs::remove_file(&client);

        // A non-hex address_hash of the right length.
        let client = fake_prefix_client("badhex", &format!("2\t{}\n", "zz".repeat(32)), false);
        let loader = loader_with(client.clone());
        assert!(matches!(
            loader.rebuild_address_prefix(|_, _| Some("x".into())),
            Err(LoadError::Client(_))
        ));
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn rebuild_address_prefix_skips_blank_lines_and_inserts_nothing_when_empty() {
        let _g = fork_guard();
        // No rows at all: `query_scalar` trims, so this is the empty string.
        let client = fake_prefix_client("empty", "\n", false);
        let loader = loader_with(client.clone());
        assert_eq!(
            loader
                .rebuild_address_prefix(|_, _| Some("x".into()))
                .unwrap(),
            0
        );
        let _ = std::fs::remove_file(&client);

        // An internal blank line (survives the outer trim) is skipped.
        let body = format!("2\t{}\n\n4\t{}\n", "ab".repeat(32), "cd".repeat(32));
        let client = fake_prefix_client("blank", &body, false);
        let loader = loader_with(client.clone());
        assert_eq!(
            loader
                .rebuild_address_prefix(|_, _| Some("x".into()))
                .unwrap(),
            2
        );
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn rebuild_address_prefix_flushes_full_batches() {
        let _g = fork_guard();
        // One row past the batch size forces the in-loop flush, then a final
        // partial flush for the remainder.
        let row = format!("2\t{}\n", "ab".repeat(32));
        let body = row.repeat(ChLoader::ADDRESS_PREFIX_BATCH + 1);
        let client = fake_prefix_client("batch", &body, false);
        let loader = loader_with(client.clone());
        let n = loader
            .rebuild_address_prefix(|_, _| Some("1x".into()))
            .unwrap();
        assert_eq!(n, ChLoader::ADDRESS_PREFIX_BATCH + 1);
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn parse_hash32_validates_length_and_hex() {
        assert_eq!(parse_hash32(&"0f".repeat(32)).unwrap()[0], 0x0f);
        assert!(matches!(parse_hash32("abcd"), Err(LoadError::Client(_))));
        assert!(matches!(
            parse_hash32(&"zz".repeat(32)),
            Err(LoadError::Client(_))
        ));
    }

    #[test]
    fn client_from_path_prefers_clickhouse_client_and_scans_order() {
        let _g = fork_guard();
        use std::os::unix::fs::PermissionsExt;
        let dir_a = std::env::temp_dir().join(format!("bidx-path-a-{}", std::process::id()));
        let dir_b = std::env::temp_dir().join(format!("bidx-path-b-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&dir_a);
        let _ = std::fs::remove_dir_all(&dir_b);
        std::fs::create_dir_all(&dir_a).unwrap();
        std::fs::create_dir_all(&dir_b).unwrap();

        // Nothing present → None.
        let p = std::env::join_paths([&dir_a, &dir_b]).unwrap();
        assert_eq!(client_from_path(p.to_str().unwrap()), None);

        // Only `clickhouse` in dir_b → found.
        let ch = dir_b.join("clickhouse");
        std::fs::write(&ch, b"#!/bin/sh\n").unwrap();
        let mut perms = std::fs::metadata(&ch).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&ch, perms.clone()).unwrap();
        let p = std::env::join_paths([&dir_a, &dir_b]).unwrap();
        assert_eq!(client_from_path(p.to_str().unwrap()), Some(ch.clone()));

        // `clickhouse-client` in dir_a wins over `clickhouse` in dir_b.
        let cc = dir_a.join("clickhouse-client");
        std::fs::write(&cc, b"#!/bin/sh\n").unwrap();
        std::fs::set_permissions(&cc, perms).unwrap();
        let p = std::env::join_paths([&dir_a, &dir_b]).unwrap();
        assert_eq!(client_from_path(p.to_str().unwrap()), Some(cc.clone()));

        let _ = std::fs::remove_dir_all(&dir_a);
        let _ = std::fs::remove_dir_all(&dir_b);
    }

    #[test]
    fn run_parallel_handles_empty_success_and_concurrent_errors() {
        run_parallel(Vec::<usize>::new(), 4, |v| v.to_string(), |_| Ok(())).unwrap();

        let sum = std::sync::atomic::AtomicUsize::new(0);
        run_parallel(
            (1usize..=8).collect(),
            3,
            |v| v.to_string(),
            |v| {
            sum.fetch_add(v, std::sync::atomic::Ordering::Relaxed);
            Ok(())
            },
        )
        .unwrap();
        assert_eq!(sum.load(std::sync::atomic::Ordering::Relaxed), 36);

        // Concurrent failure path: workers 0 and 1 fail simultaneously (racing
        // `slot.is_none()`) while worker 2 finishes `Ok(())` afterward and
        // observes `!failed.load(...) == false` on the next loop iteration.
        let barrier = std::sync::Barrier::new(3);
        let err = run_parallel(
            (0usize..16).collect(),
            3,
            |i| i.to_string(),
            |i| {
            if i < 3 {
                barrier.wait();
            }
            if i == 2 {
                std::thread::sleep(std::time::Duration::from_millis(5));
                return Ok(());
            }
            Err(LoadError::Client(format!("boom-{i}")))
            },
        )
        .unwrap_err();
        assert!(matches!(err, LoadError::Client(m) if m.starts_with("boom-")));
    }

    #[test]
    fn load_part_streams_or_loads_server_files_and_optionally_unlinks() {
        let _g = fork_guard();
        let client = upload_client("part-stream", false);
        let loader = loader_with(client.clone());
        let root = parquet_tree("part-stream", true);

        // ServerFile without unlinking keeps part-00000.parquet intact.
        loader
            .load_part(&root, 0, true, LoadMode::ServerFile, false)
            .unwrap();
        assert!(root.join("blocks/part-00000.parquet").exists());
        assert!(root.join("witnesses/part-00000.parquet").exists());

        // Upload with `unlink_after = true` deletes every loaded part-00000
        // file while leaving part-00001 untouched.
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
        loader
            .load_part(&root, 0, true, LoadMode::Upload, true)
            .unwrap();
        let log = read_log(&client);
        for entity in schema::ENTITIES {
            assert!(
                log.contains(&format!(
                    "INSERT INTO db.{entity} FORMAT Parquet|{entity}-0"
                )),
                "{log}"
            );
            assert!(!root.join(entity).join("part-00000.parquet").exists());
            assert!(root.join(entity).join("part-00001.parquet").exists());
        }
        assert!(log.contains("INSERT INTO db.witnesses FORMAT Parquet|wit-0"));
        assert!(!root.join("witnesses/part-00000.parquet").exists());

        // Also cover `capture_witness = false` on part 1.
        loader
            .load_part(&root, 1, false, LoadMode::ServerFile, true)
            .unwrap();
        assert!(!root.join("blocks/part-00001.parquet").exists());

        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn load_all_with_upload_handles_empty_parquet_dir_and_bad_entity_entry() {
        let _g = fork_guard();
        let client = upload_client("empty-all", false);
        let loader = loader_with(client.clone());
        let empty = std::env::temp_dir().join(format!("bidx-up-empty-all-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&empty);
        std::fs::create_dir_all(&empty).unwrap();
        loader.load_all_with(&empty, LoadMode::Upload).unwrap();

        // A file where an entity dir should be propagates `LoadError::Io`.
        std::fs::write(empty.join("blocks"), "not-a-dir").unwrap();
        assert!(matches!(
            loader.load_all_with(&empty, LoadMode::Upload),
            Err(LoadError::Io(_))
        ));
        let _ = std::fs::remove_dir_all(&empty);
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
        let _ = std::fs::remove_file(&client);
    }

    #[test]
    fn rebuild_address_prefix_par_and_streaming_error_paths() {
        let _g = fork_guard();
        use std::os::unix::fs::PermissionsExt;

        let row_ok = format!("2\t{}\n", "ab".repeat(32));
        let row_skip = format!("7\t{}\n", "00".repeat(32));
        let mut body = row_ok.repeat(ChLoader::ADDRESS_PREFIX_BATCH + 3);
        body.push_str(&row_skip);

        let client = fake_prefix_client("par-ok", &body, false);
        let loader = loader_with(client.clone());
        let n = loader
            .rebuild_address_prefix_par(|ty, hash| match ty {
                2 => Some(format!("1par{}", hash[0])),
                _ => None,
            })
            .unwrap();
        assert_eq!(n, ChLoader::ADDRESS_PREFIX_BATCH + 3);

        // Chunk where every row renders to `None` must not spawn an INSERT.
        let none_n = loader.rebuild_address_prefix_par(|_, _| None).unwrap();
        assert_eq!(none_n, 0);
        let _ = std::fs::remove_file(&client);

        let write_script = |tag: &str, script: String| -> PathBuf {
            let p =
                std::env::temp_dir().join(format!("bidx-prefix-err-{tag}-{}", std::process::id()));
            let tmp = std::env::temp_dir()
                .join(format!("bidx-prefix-err-{tag}-{}-tmp", std::process::id()));
            std::fs::write(&tmp, script).unwrap();
            let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&tmp, perms).unwrap();
            std::fs::rename(&tmp, &p).unwrap();
            p
        };

        // 1) Mid-stream malformed row AFTER batch 1 already spawned `sink`.
        let mid_bad_rows = format!("{}garbage\n", row_ok.repeat(ChLoader::ADDRESS_PREFIX_BATCH));
        let mid_bad = fake_prefix_client("mid-bad", &mid_bad_rows, false);
        assert!(matches!(
            loader_with(mid_bad.clone()).rebuild_address_prefix(|_, _| Some("1x".into())),
            Err(LoadError::Client(m)) if m.contains("malformed")
        ));
        let _ = std::fs::remove_file(&mid_bad);

        // 2) Source query exits non-zero AFTER batch 1 already spawned `sink`.
        let src_fail = write_script(
            "src-fail",
            format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do case \"$a\" in --query=*DISTINCT*script_type*) printf '%s' '{}'; echo 'src died' >&2; exit 1;; esac; done\n\
                 for a in \"$@\"; do case \"$a\" in --query=*FORMAT*RowBinary*) cat >/dev/null; exit 0;; esac; done\n\
                 exit 0\n",
                row_ok.repeat(ChLoader::ADDRESS_PREFIX_BATCH)
            ),
        );
        assert!(matches!(
            loader_with(src_fail.clone()).rebuild_address_prefix(|_, _| Some("1x".into())),
            Err(LoadError::Client(m)) if m.contains("src died")
        ));
        let _ = std::fs::remove_file(&src_fail);

        // 3) Sink `FORMAT RowBinary` exits non-zero at EOF.
        let sink_fail = write_script(
            "sink-fail",
            format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do case \"$a\" in --query=*DISTINCT*script_type*) printf '%s' '{row_ok}'; exit 0;; esac; done\n\
                 for a in \"$@\"; do case \"$a\" in --query=*FORMAT*RowBinary*) cat >/dev/null; echo 'sink died' >&2; exit 1;; esac; done\n\
                 exit 0\n"
            ),
        );
        assert!(matches!(
            loader_with(sink_fail.clone()).rebuild_address_prefix(|_, _| Some("1x".into())),
            Err(LoadError::Client(m)) if m.contains("sink died")
        ));
        let _ = std::fs::remove_file(&sink_fail);

        // 4) Sink closes stdin immediately while >64 KiB of batches stream in
        //    (`BrokenPipe` on `stdin.write_all`).
        let long_addr = "1".repeat(256);
        let many_rows = row_ok.repeat(ChLoader::ADDRESS_PREFIX_BATCH * 3);
        let pipe_fail = write_script(
            "pipe-fail",
            format!(
                "#!/bin/sh\n\
                 for a in \"$@\"; do case \"$a\" in --query=*DISTINCT*script_type*) printf '%s' '{many_rows}'; exit 0;; esac; done\n\
                 for a in \"$@\"; do case \"$a\" in --query=*FORMAT*RowBinary*) exit 1;; esac; done\n\
                 exit 0\n"
            ),
        );
        assert!(matches!(
            loader_with(pipe_fail.clone()).rebuild_address_prefix(|_, _| Some(long_addr.clone())),
            Err(LoadError::Client(_))
        ));
        let _ = std::fs::remove_file(&pipe_fail);
    }

    #[test]
    fn build_derived_indexes_leaves_mvs_disabled_until_recreate() {
        let _g = fork_guard();
        // Empty-chain probe: no base rows, so address_history keeps the
        // original single insert and the TRUNCATE stays grouped with it.
        let client = logging_client("lane-split", false);
        let loader = loader_with(client.clone());
        let opts = BulkLoadOptions {
            profile: schema::IndexProfile::Serving,
            skip_utxos_by_address: true,
            skip_scripthash_map: true,
        };
        loader.build_derived_indexes(opts).unwrap();
        let build_log = read_log(&client);
        // Derived construction runs waves but must not re-enable live fan-out.
        assert!(build_log.contains("INSERT INTO db.address_history "));
        assert!(build_log.contains("INSERT INTO db.address_stats "));
        assert!(!build_log.contains("CREATE MATERIALIZED VIEW"));
        // Single-insert fallback: no range predicates.
        assert!(!build_log.contains("o.height >= 0 AND o.height <"));
        // Serving profile omits the full-only analytical objects.
        assert!(!build_log.contains("INSERT INTO db.blocks_by_miner "));
        assert!(!build_log.contains("MATERIALIZE PROJECTION blocks_by_time"));
        assert!(!build_log.contains("MATERIALIZE PROJECTION outputs_by_script_type"));
        assert!(!build_log.contains("MATERIALIZE PROJECTION spends_by_spent_height"));
        assert!(build_log.contains("MATERIALIZE PROJECTION blocks_by_hash"));

        loader
            .recreate_materialized_views(schema::IndexProfile::Serving)
            .unwrap();
        let mv_log = read_log(&client);
        assert!(
            mv_log.contains("CREATE MATERIALIZED VIEW IF NOT EXISTS db.address_history_fund_mv")
        );
        assert!(mv_log.contains("CREATE MATERIALIZED VIEW IF NOT EXISTS db.scripthash_map_mv"));
        assert!(!mv_log.contains("CREATE MATERIALIZED VIEW IF NOT EXISTS db.blocks_by_miner_mv"));
        assert!(
            !mv_log.contains("CREATE MATERIALIZED VIEW IF NOT EXISTS db.inputs_by_prev_output_mv")
        );
        assert!(!mv_log.contains("CREATE MATERIALIZED VIEW IF NOT EXISTS db.outputs_by_address_mv"));
        assert!(!mv_log.contains("CREATE MATERIALIZED VIEW IF NOT EXISTS db.spends_by_address_mv"));
        let _ = std::fs::remove_file(&client);
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
    }

    /// A fake client that reports a populated base chain at `max_height` for
    /// the derived-wave slicing probe (`greatest(count())` then
    /// `greatest(max(height))`), while logging every query.
    fn slicing_client(tag: &str, max_height: u32) -> PathBuf {
        let path = std::env::temp_dir().join(format!("bidx-slice-ch-{tag}-{}", std::process::id()));
        let body = format!(
            "#!/bin/sh\n\
             q=''\n\
             for a in \"$@\"; do case \"$a\" in --query=*) q=\"$a\";; esac; done\n\
             echo \"$q\" >> \"$0.log\"\n\
             case \"$q\" in\n\
               *greatest*count*) echo '1' ;;\n\
               *greatest*max*height*) echo '{max_height}' ;;\n\
             esac\n\
             exit 0\n"
        );
        use std::os::unix::fs::PermissionsExt;
        let tmp =
            std::env::temp_dir().join(format!("bidx-slice-ch-{tag}-{}-tmp", std::process::id()));
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        path
    }

    /// Improvement 9: a populated chain splits `address_history` into
    /// disjoint range inserts, and the shared `TRUNCATE` executes as a barrier
    /// before any slice.
    #[test]
    fn build_derived_indexes_slices_address_history_by_height_range() {
        let _g = fork_guard();
        let client = slicing_client("range", 840_123);
        let loader = loader_with(client.clone());
        let opts = BulkLoadOptions {
            profile: schema::IndexProfile::Serving,
            skip_utxos_by_address: true,
            skip_scripthash_map: true,
        };
        loader.build_derived_indexes(opts).unwrap();
        let log = read_log(&client);

        // 85 disjoint slices for heights 0..=840123 at 10k blocks each.
        // Heavy backfills run serially, but compare the set of ranges rather
        // than relying on incidental log ordering.
        let slice_lines: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("INSERT INTO db.address_history "))
            .collect();
        assert_eq!(
            slice_lines.len(),
            85,
            "expected 85 slices, got {slice_lines:#?}"
        );
        for idx in 0..85u32 {
            let lo = idx * schema::ADDRESS_HISTORY_SLICE_BLOCKS;
            let hi = ((idx + 1) * schema::ADDRESS_HISTORY_SLICE_BLOCKS).min(840_124);
            let fund = format!("o.height >= {lo} AND o.height < {hi} AND ");
            let spend = format!("i.height >= {lo} AND i.height < {hi} AND ");
            let line = slice_lines
                .iter()
                .find(|l| l.contains(&fund))
                .unwrap_or_else(|| panic!("missing fund slice {fund} in {slice_lines:#?}"));
            assert!(line.contains(&spend), "{line}");
        }
        assert!(
            slice_lines
                .iter()
                .all(|l| l.contains("grace_hash") && l.contains("max_bytes_before_external_join")),
            "join backfills must be able to spill to disk"
        );

        // The other full-chain join is sliced too (9 ranges at 100k blocks).
        let spend_slices: Vec<&str> = log
            .lines()
            .filter(|l| l.contains("INSERT INTO db.spends_by_spent_outpoint "))
            .collect();
        assert_eq!(spend_slices.len(), 9, "{spend_slices:#?}");
        for idx in 0..9u32 {
            let lo = idx * schema::SPENDS_BACKFILL_SLICE_BLOCKS;
            let hi = ((idx + 1) * schema::SPENDS_BACKFILL_SLICE_BLOCKS).min(840_124);
            assert!(
                spend_slices.iter().any(|l| l.contains(&format!(
                    "i.height >= {lo} AND i.height < {hi} AND i.is_coinbase = 0"
                ))),
                "missing spends slice {lo}..{hi}"
            );
        }
        // Barrier: the one TRUNCATE precedes every slice.
        let truncate_at = log
            .find("TRUNCATE TABLE db.address_history")
            .expect("address_history must be truncated");
        let first_slice_at = log
            .find("o.height >= 0 AND o.height <")
            .expect("first slice missing");
        assert!(
            truncate_at < first_slice_at,
            "TRUNCATE must run before sliced inserts"
        );
        assert_eq!(
            log.matches("TRUNCATE TABLE db.address_history").count(),
            1,
            "address_history must be truncated exactly once"
        );
        // Wave 2 still aggregates from the fully rebuilt table.
        assert!(log.contains("INSERT INTO db.address_stats "));
        assert!(log.contains("FROM db.address_history"));
        let _ = std::fs::remove_file(&client);
        let _ = std::fs::remove_file(format!("{}.log", client.display()));
    }

    #[test]
    fn stream_utxos_by_address_and_serving_profile_work_with_error_paths() {
        let _g = fork_guard();
        use std::os::unix::fs::PermissionsExt;

        let write_script = |tag: &str, script: String| -> PathBuf {
            let p =
                std::env::temp_dir().join(format!("bidx-utxo-exp-{tag}-{}", std::process::id()));
            let tmp = std::env::temp_dir()
                .join(format!("bidx-utxo-exp-{tag}-{}-tmp", std::process::id()));
            std::fs::write(&tmp, script).unwrap();
            let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&tmp, perms).unwrap();
            std::fs::rename(&tmp, &p).unwrap();
            p
        };

        let ok_client = write_script(
            "ok",
            "#!/bin/sh\n\
             for a in \"$@\"; do case \"$a\" in --query=*INSERT*utxos_by_address*) cat >> \"$0.utxo.bin\"; exit 0;; esac; done\n\
             for a in \"$@\"; do case \"$a\" in --query=*) echo \"$a\" >> \"$0.log\";; esac; done\n\
             exit 0\n"
                .to_string(),
        );
        let loader = loader_with(ok_client.clone());

        // Empty producer spawns no RowBinary sink.
        assert_eq!(loader.stream_utxos_by_address(|_emit| Ok(())).unwrap(), 0);
        // Also cover default `finish_streaming_load()` convenience wrapper.
        loader.finish_streaming_load().unwrap();

        // Multi-flush with OP_RETURN filtered out (`86` bytes per row, threshold `100` forces in-loop + tail flush).
        let n = loader
            .stream_utxos_by_address_with_threshold(100, |emit| {
                emit(&[0x11; 32], 0, 1_000, 4, 10, &[0xAA; 32])?;
                emit(&[0x22; 32], 1, 0, 7, 10, &[0x00; 32])?; // OP_RETURN skipped
                emit(&[0x33; 32], 2, 2_000, 6, 11, &[0xBB; 32])?;
                Ok(())
            })
            .unwrap();
        assert_eq!(n, 2);
        let raw = std::fs::read(format!("{}.utxo.bin", ok_client.display())).unwrap();
        assert_eq!(raw.len(), 2 * 86);

        // Improvement 6: explicit truncate + append streams partition the export.
        std::fs::remove_file(format!("{}.utxo.bin", ok_client.display())).unwrap();
        loader.truncate_utxos_by_address().unwrap();
        let mut append_total = 0usize;
        append_total += loader
            .stream_utxos_by_address_append(|emit| {
                emit(&[0x44; 32], 0, 1, 4, 1, &[0xCC; 32])?;
                emit(&[0x55; 32], 1, 2, 5, 2, &[0xDD; 32])
            })
            .unwrap();
        append_total += loader
            .stream_utxos_by_address_append(|emit| emit(&[0x66; 32], 2, 3, 6, 3, &[0xEE; 32]))
            .unwrap();
        assert_eq!(append_total, 3);
        let raw = std::fs::read(format!("{}.utxo.bin", ok_client.display())).unwrap();
        assert_eq!(raw.len(), 3 * 86);

        // Producer callback failure after spawning sink cleans up and surfaces error.
        let prod_err = loader.stream_utxos_by_address_with_threshold(50, |emit| {
            emit(&[0x11; 32], 0, 1_000, 4, 10, &[0xAA; 32])?;
            Err(LoadError::Client("producer boom".into()))
        });
        assert!(matches!(prod_err, Err(LoadError::Client(m)) if m == "producer boom"));

        // Serving profile load exercises `load_all_with_profile(..., IndexProfile::Serving)`.
        let root = parquet_tree("serving", false);
        loader
            .load_all_with_profile(&root, LoadMode::ServerFile, schema::IndexProfile::Serving)
            .unwrap();
        let log = read_log(&ok_client);
        assert!(log.contains("DROP PROJECTION IF EXISTS blocks_by_hash"));
        assert!(log.contains("MATERIALIZE PROJECTION blocks_by_hash"));
        // Serving restore rebuilds only blocks_by_hash; the three analytical
        // projections are neither restored nor backfilled.
        assert!(!log.contains("MATERIALIZE PROJECTION blocks_by_time"));
        assert!(!log.contains("MATERIALIZE PROJECTION outputs_by_script_type"));
        assert!(!log.contains("MATERIALIZE PROJECTION spends_by_spent_height"));
        assert!(!log.contains("INSERT INTO db.outputs_by_address "));
        assert!(!log.contains("INSERT INTO db.blocks_by_miner "));
        let _ = std::fs::remove_dir_all(&root);
        let _ = std::fs::remove_file(format!("{}.utxo.bin", ok_client.display()));
        let _ = std::fs::remove_file(format!("{}.log", ok_client.display()));
        let _ = std::fs::remove_file(&ok_client);

        // Sink failure at EOF.
        let sink_fail = write_script(
            "sink-fail",
            "#!/bin/sh\n\
             for a in \"$@\"; do case \"$a\" in --query=*INSERT*utxos_by_address*) cat >/dev/null; echo 'utxo sink died' >&2; exit 1;; esac; done\n\
             exit 0\n"
                .to_string(),
        );
        assert!(matches!(
            loader_with(sink_fail.clone()).stream_utxos_by_address(|emit| {
                emit(&[0x11; 32], 0, 1_000, 4, 10, &[0xAA; 32])
            }),
            Err(LoadError::Client(m)) if m.contains("utxo sink died")
        ));
        let _ = std::fs::remove_file(&sink_fail);

        // Broken pipe on large write.
        let pipe_fail = write_script(
            "pipe-fail",
            "#!/bin/sh\n\
             for a in \"$@\"; do case \"$a\" in --query=*INSERT*utxos_by_address*) exit 1;; esac; done\n\
             exit 0\n"
                .to_string(),
        );
        assert!(matches!(
            loader_with(pipe_fail.clone()).stream_utxos_by_address_with_threshold(1024, |emit| {
                for i in 0..4000u32 {
                    emit(&[0x11; 32], i, 1_000, 4, 10, &[0xAA; 32])?;
                }
                Ok(())
            }),
            Err(LoadError::Client(_))
        ));
        let _ = std::fs::remove_file(&pipe_fail);
    }

    #[test]
    fn rebuild_address_and_scripthash_par_handles_batches_and_error_paths() {
        let _g = fork_guard();
        use std::os::unix::fs::PermissionsExt;

        let write_bin_src = |tag: &str, bin_payload: &[u8], mode: &str| -> PathBuf {
            let p = std::env::temp_dir().join(format!("bidx-fused-{tag}-{}", std::process::id()));
            let data =
                std::env::temp_dir().join(format!("bidx-fused-{tag}-{}.bin", std::process::id()));
            std::fs::write(&data, bin_payload).unwrap();
            let script = match mode {
                "ok" => format!(
                    "#!/bin/sh\n\
                     for a in \"$@\"; do case \"$a\" in --query=*SELECT*DISTINCT*FORMAT*RowBinary*) cat '{}'; exit 0;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*address_prefix*) cat >> \"$0.ap.bin\"; exit 0;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*scripthash_map*) cat >> \"$0.sh.bin\"; exit 0;; esac; done\n\
                     exit 0\n",
                    data.display()
                ),
                "src_fail" => format!(
                    "#!/bin/sh\n\
                     for a in \"$@\"; do case \"$a\" in --query=*SELECT*DISTINCT*FORMAT*RowBinary*) cat '{}'; echo 'bin src died' >&2; exit 1;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*FORMAT*RowBinary*) cat >/dev/null; exit 0;; esac; done\n\
                     exit 0\n",
                    data.display()
                ),
                "sink_fail" => format!(
                    "#!/bin/sh\n\
                     for a in \"$@\"; do case \"$a\" in --query=*SELECT*DISTINCT*FORMAT*RowBinary*) cat '{}'; exit 0;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*scripthash_map*) cat >/dev/null; echo 'sh sink died' >&2; exit 1;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*FORMAT*RowBinary*) cat >/dev/null; exit 0;; esac; done\n\
                     exit 0\n",
                    data.display()
                ),
                "ap_eof_fail" => format!(
                    "#!/bin/sh\n\
                     for a in \"$@\"; do case \"$a\" in --query=*SELECT*DISTINCT*FORMAT*RowBinary*) cat '{}'; exit 0;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*address_prefix*) cat >/dev/null; echo 'ap sink died' >&2; exit 1;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*FORMAT*RowBinary*) cat >/dev/null; exit 0;; esac; done\n\
                     exit 0\n",
                    data.display()
                ),
                "ap_pipe_fail" => format!(
                    "#!/bin/sh\n\
                     for a in \"$@\"; do case \"$a\" in --query=*SELECT*DISTINCT*FORMAT*RowBinary*) cat '{}'; exit 0;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*address_prefix*) exit 1;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*FORMAT*RowBinary*) cat >/dev/null; exit 0;; esac; done\n\
                     exit 0\n",
                    data.display()
                ),
                _ => format!(
                    "#!/bin/sh\n\
                     for a in \"$@\"; do case \"$a\" in --query=*SELECT*DISTINCT*FORMAT*RowBinary*) cat '{}'; exit 0;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*scripthash_map*) exit 1;; esac; done\n\
                     for a in \"$@\"; do case \"$a\" in --query=*INSERT*FORMAT*RowBinary*) cat >/dev/null; exit 0;; esac; done\n\
                     exit 0\n",
                    data.display()
                ),
            };
            let tmp =
                std::env::temp_dir().join(format!("bidx-fused-{tag}-{}-tmp", std::process::id()));
            std::fs::write(&tmp, script).unwrap();
            let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&tmp, perms).unwrap();
            std::fs::rename(&tmp, &p).unwrap();
            p
        };

        let mut three_rows = Vec::new();
        // Row 1: P2PKH (both address + scripthash)
        three_rows.push(2u8);
        three_rows.extend_from_slice(&[0x11; 32]);
        // Row 2: P2PK (address only, no scripthash)
        three_rows.push(1u8);
        three_rows.extend_from_slice(&[0x22; 32]);
        // Row 3: unrenderable (neither)
        three_rows.push(7u8);
        three_rows.extend_from_slice(&[0x00; 32]);

        let ok = write_bin_src("ok", &three_rows, "ok");
        let loader = loader_with(ok.clone());
        // Public wrapper with default batch size.
        let (ap, sh) = loader
            .rebuild_address_and_scripthash_par(
                |ty, h| (ty == 1 || ty == 2).then(|| format!("1addr{}", h[0])),
                |ty, h| (ty == 2).then_some(*h),
            )
            .unwrap();
        assert_eq!((ap, sh), (2, 1));
        // Multi-batch with `batch_rows = 2` + all-None run (0 sinks spawned).
        let (ap2, sh2) = loader
            .rebuild_address_and_scripthash_par_with_batch(
                2,
                |ty, h| (ty == 2).then(|| format!("1addr{}", h[0])),
                |ty, h| (ty == 2).then_some(*h),
            )
            .unwrap();
        assert_eq!((ap2, sh2), (1, 1));
        assert_eq!(
            loader
                .rebuild_address_and_scripthash_par(|_, _| None, |_, _| None)
                .unwrap(),
            (0, 0)
        );
        let _ = std::fs::remove_file(format!("{}.ap.bin", ok.display()));
        let _ = std::fs::remove_file(format!("{}.sh.bin", ok.display()));
        let _ = std::fs::remove_file(format!("{}.bin", ok.display()));
        let _ = std::fs::remove_file(&ok);

        // Truncated trailing record after first batch flushed -> stream error.
        let mut trunc = three_rows.clone();
        trunc.extend_from_slice(&[2u8, 0xAA, 0xBB]);
        let trunc_client = write_bin_src("trunc", &trunc, "ok");
        assert!(matches!(
            loader_with(trunc_client.clone()).rebuild_address_and_scripthash_par_with_batch(
                2,
                |_, _| Some("1x".into()),
                |_, h| Some(*h),
            ),
            Err(LoadError::Client(m)) if m.contains("truncated binary")
        ));
        let _ = std::fs::remove_file(format!("{}.ap.bin", trunc_client.display()));
        let _ = std::fs::remove_file(format!("{}.sh.bin", trunc_client.display()));
        let _ = std::fs::remove_file(format!("{}.bin", trunc_client.display()));
        let _ = std::fs::remove_file(&trunc_client);

        // Source non-zero exit after spawning sinks.
        let src_fail = write_bin_src("src-fail", &three_rows, "src_fail");
        assert!(matches!(
            loader_with(src_fail.clone()).rebuild_address_and_scripthash_par_with_batch(
                1,
                |_, _| Some("1x".into()),
                |_, h| Some(*h),
            ),
            Err(LoadError::Client(m)) if m.contains("bin src died")
        ));
        let _ = std::fs::remove_file(format!("{}.bin", src_fail.display()));
        let _ = std::fs::remove_file(&src_fail);

        // Sink non-zero exit at EOF (`scripthash_map` second sink, and `address_prefix` first sink).
        let sink_fail = write_bin_src("sink-fail", &three_rows, "sink_fail");
        assert!(matches!(
            loader_with(sink_fail.clone()).rebuild_address_and_scripthash_par(
                |_, _| Some("1x".into()),
                |_, h| Some(*h),
            ),
            Err(LoadError::Client(m)) if m.contains("sh sink died")
        ));
        let _ = std::fs::remove_file(format!("{}.bin", sink_fail.display()));
        let _ = std::fs::remove_file(&sink_fail);

        let ap_eof_fail = write_bin_src("ap-eof-fail", &three_rows, "ap_eof_fail");
        assert!(matches!(
            loader_with(ap_eof_fail.clone()).rebuild_address_and_scripthash_par(
                |_, _| Some("1x".into()),
                |_, h| Some(*h),
            ),
            Err(LoadError::Client(m)) if m.contains("ap sink died")
        ));
        let _ = std::fs::remove_file(format!("{}.bin", ap_eof_fail.display()));
        let _ = std::fs::remove_file(&ap_eof_fail);

        // Broken pipe on address_prefix and scripthash_map sinks (>64 KiB).
        let mut big = Vec::with_capacity(33 * 1500);
        for _ in 0..1500 {
            big.push(2u8);
            big.extend_from_slice(&[0x33; 32]);
        }
        let long_addr = "1".repeat(200);
        for (tag, mode) in [("ap-pipe", "ap_pipe_fail"), ("sh-pipe", "sh_pipe_fail")] {
            let pf = write_bin_src(tag, &big, mode);
            assert!(matches!(
                loader_with(pf.clone()).rebuild_address_and_scripthash_par_with_batch(
                    256,
                    |_, _| Some(long_addr.clone()),
                    |_, h| Some(*h),
                ),
                Err(LoadError::Client(_))
            ));
            let _ = std::fs::remove_file(format!("{}.bin", pf.display()));
            let _ = std::fs::remove_file(&pf);
        }
    }

    #[test]
    fn preflight_check_verifies_connectivity_and_schema_presence() {
        let _g = fork_guard();
        fn write_script(tag: &str, body: &str) -> PathBuf {
            use std::os::unix::fs::PermissionsExt;
            let path =
                std::env::temp_dir().join(format!("bidx-ch-pf-{tag}-{}", std::process::id()));
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, body).unwrap();
            let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&tmp, perms).unwrap();
            std::fs::rename(&tmp, &path).unwrap();
            path
        }
        // 1) Reachable + schema initialized ("1").
        let ok_script = write_script(
            "preflight-ok",
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *system.tables*) echo 1; exit 0;; esac; done\nexit 0\n",
        );
        assert!(loader_with(ok_script.clone()).preflight_check().is_ok());
        let _ = std::fs::remove_file(&ok_script);

        // 2) Reachable, but `blocks` table missing ("0") -> actionable init-db error.
        let missing_tbl = write_script(
            "preflight-notbl",
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *system.tables*) echo 0; exit 0;; esac; done\nexit 0\n",
        );
        let err = loader_with(missing_tbl.clone())
            .preflight_check()
            .unwrap_err();
        assert!(
            err.to_string().contains("bidx init-db"),
            "expected init-db hint, got: {err}"
        );
        let _ = std::fs::remove_file(&missing_tbl);

        // 3) Unreachable (`SELECT 1` fails).
        let down = write_script(
            "preflight-down",
            "#!/bin/sh\necho 'conn refused' >&2\nexit 1\n",
        );
        assert!(loader_with(down.clone()).preflight_check().is_err());
        let _ = std::fs::remove_file(&down);
    }

    #[test]
    fn check_connectivity_probes_select_and_reports_actionable_error() {
        let _g = fork_guard();
        fn write_script(tag: &str, body: &str) -> PathBuf {
            use std::os::unix::fs::PermissionsExt;
            let path =
                std::env::temp_dir().join(format!("bidx-ch-conn-{tag}-{}", std::process::id()));
            let tmp = path.with_extension("tmp");
            std::fs::write(&tmp, body).unwrap();
            let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
            perms.set_mode(0o755);
            std::fs::set_permissions(&tmp, perms).unwrap();
            std::fs::rename(&tmp, &path).unwrap();
            path
        }

        // Success only when the probe actually issued `SELECT 1` to the endpoint.
        let ok = write_script(
            "ok",
            "#!/bin/sh\nfor a in \"$@\"; do case \"$a\" in *\"SELECT 1\"*) exit 0;; esac; done\necho 'expected SELECT 1' >&2\nexit 1\n",
        );
        assert!(loader_with(ok.clone()).check_connectivity().is_ok());
        let _ = std::fs::remove_file(&ok);

        // Unreachable -> actionable message naming the resolved endpoint and the
        // `--host`/`--http-port` (or env) override so the failure is self-diagnosing.
        let down = write_script("down", "#!/bin/sh\necho 'connection refused' >&2\nexit 1\n");
        let err = loader_with(down.clone()).check_connectivity().unwrap_err();
        let msg = err.to_string();
        assert!(
            msg.contains("cannot reach ClickHouse at http://localhost:8123"),
            "got: {msg}"
        );
        assert!(msg.contains("BIDX_CLICKHOUSE__HTTP_PORT"), "got: {msg}");
        assert!(msg.contains("database 'db'"), "got: {msg}");
        let _ = std::fs::remove_file(&down);
    }

    #[test]
    fn with_transport_drives_full_utxo_and_address_rebuilds_without_subprocesses() {
        struct MemCh {
            stream_data: Vec<u8>,
            inserts: parking_lot::Mutex<Vec<(String, Vec<u8>)>>,
        }
        impl driver::ChTransport for MemCh {
            fn execute(&self, _sql: &str) -> Result<(), LoadError> {
                Ok(())
            }
            // coverage-exempt — scalar queries are not invoked in this test.
            fn query_scalar(&self, _sql: &str) -> Result<String, LoadError> {
                Ok("1".into())
            }
            fn query_stream(&self, _sql: &str) -> Result<Box<dyn std::io::Read + Send>, LoadError> {
                Ok(Box::new(std::io::Cursor::new(self.stream_data.clone())))
            }
            fn insert_bytes(&self, sql: &str, payload: &[u8]) -> Result<(), LoadError> {
                self.inserts
                    .lock()
                    .push((sql.to_string(), payload.to_vec()));
                Ok(())
            }
            // coverage-exempt — file uploads are covered in `driver::tests`.
            fn insert_file(&self, _sql: &str, _path: &Path) -> Result<(), LoadError> {
                Ok(())
            }
        }

        let mut bin_rows = Vec::new();
        bin_rows.push(4u8);
        bin_rows.extend_from_slice(&[0x55; 32]);
        let mem = Arc::new(MemCh {
            stream_data: bin_rows,
            inserts: parking_lot::Mutex::new(Vec::new()),
        });
        let loader = ChLoader::with_transport(ChConfig::default(), mem.clone());
        let _ = loader.transport();
        let utxo_cnt = loader
            .stream_utxos_by_address_with_threshold(10, |emit| {
                emit(&[0x11; 32], 0, 500, 4, 1, &[0x22; 32])
            })
            .unwrap();
        assert_eq!(utxo_cnt, 1);

        let (ap, sh) = loader
            .rebuild_address_and_scripthash_par(|_, _| Some("bc1qtest".into()), |_, h| Some(*h))
            .unwrap();
        assert_eq!((ap, sh), (1, 1));
        assert!(mem.inserts.lock().len() >= 3);
    }
}
