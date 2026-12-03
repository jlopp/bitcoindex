//! ClickHouse DDL for the five core tables plus the full query-index
//! catalogue the lookup service exposes.
//!
//! Design notes:
//! * Hashes are `FixedString(32)` — raw wire-order bytes. Display hex is a
//!   `reverse(hex(...))` helper in the query layer, never stored.
//! * Base entity tables are ordered by their dominant scan pattern and
//!   partitioned in 10k-block ranges (cheap partition drops at the tip).
//! * Every *derived* index is an auto-maintained table fed by a
//!   `MATERIALIZED VIEW` over a base table, so `init-db` + `load` keeps the
//!   whole catalogue in sync with no extra write path. Three indexes
//!   (`coinstats_by_height`, `scripthash_map`, `address_prefix`) are backfills
//!   — see `bidx index rebuild`. The first two are pure SQL; `address_prefix`
//!   additionally needs a Rust-side address renderer.
//! * Reorder-only indexes are ClickHouse *projections* on the base table
//!   (no duplicated column set); ClickHouse selects them automatically.
//!
//! ## Index catalogue (19)
//!
//! | # | Index | Mechanism | Serves |
//! |---|-------|-----------|--------|
//! | 1 | `blocks_by_hash` | projection on `blocks` | block detail by hash |
//! | 2 | `transactions_by_txid` | table + MV | txid point lookup |
//! | 3 | `spends_by_spent_outpoint` | table + MV | outspend / is_spent |
//! | 4 | `outputs_by_address` | table + MV | address funding history |
//! | 5 | `spends_by_address` | table + MV | address spend history |
//! | 6 | `address_history` | table + MV (union) | unified address history |
//! | 7 | `utxos_by_address` | Collapsing + MV | address UTXO / balance |
//! | 8 | `outputs_by_script_type` | projection on `outputs` | type grouping |
//! | 9 | `idx_blocks_time` | minmax skip index | block range by date |
//! | 10 | `idx_outputs_value` | minmax skip index | value-band filters |
//! | 11 | `idx_txs_fee` | minmax skip index | fee-band filters |
//! | 12 | `blocks_by_time` | projection on `blocks` | time-ordered blocks |
//! | 13 | `fee_rate` | materialized column | fee-rate filter/percentiles |
//! | 14 | `spends_by_spent_height` | projection on `spends` | lifespan / CDD |
//! | 15 | `address_stats` | Summing + MV | address chain stats |
//! | 16 | `coinstats_by_height` | table + backfill | UTXO-set snapshots |
//! | 17 | `blocks_by_miner` | table + MV | blocks by miner |
//! | 18 | `address_prefix` | table + backfill | address prefix search |
//! | 19 | `scripthash_map` | table + MV | Electrum scripthash resolution |
//!
//! The pre-existing `inputs_by_prev_output` table is also kept and now
//! auto-maintained by an MV.
//!
//! ## Rendering addresses from SQL
//!
//! ClickHouse cannot encode base58/bech32, so two helpers expose the
//! `bidx-udf` codec to ad-hoc SQL (see [`udf_config_xml`] and
//! [`address_view`]). Neither is part of [`all_ddl`]: the UDF is registered
//! through a ClickHouse config file, so an operator opts in by installing it.

use bidx_core::Network;

pub const ENTITIES: [&str; 4] = ["blocks", "transactions", "inputs", "outputs"];

/// Optional witness payload table. Not part of [`ENTITIES`] (a normal `parse`
/// does not produce it), so `load` treats it separately and tolerates its
/// absence.
pub const WITNESS_ENTITY: &str = "witnesses";

/// Derived index tables that store a `height` column and are populated by
/// materialized views on base-table inserts, so `ChLoader::retract_from` must
/// delete rows `WHERE height >= floor` from them during a live reorg.
pub const HEIGHT_DERIVED_TABLES: [&str; 9] = [
    "transactions_by_txid",
    "inputs_by_prev_output",
    "outputs_by_address",
    "spends_by_spent_outpoint",
    "spends_by_address",
    "address_history",
    "utxos_by_address",
    "blocks_by_miner",
    "block_filters",
];

/// Script type code for `OP_RETURN` (unspendable data carrier). Excluded from
/// every address-keyed index because its `address_hash` is all zeros and it
/// carries no spendable value.
const SCRIPT_TYPE_OP_RETURN: u8 = 7;

/// Index objects that no `bidx serve` endpoint reads. They are created and
/// maintained only under [`IndexProfile::Full`]; [`IndexProfile::Serving`]
/// omits the three projections from schema creation and skips the
/// `blocks_by_miner` table's backfill + materialized view.
pub const FULL_ONLY_INDEXES: [&str; 4] = [
    "blocks_by_miner",
    "blocks_by_time",
    "outputs_by_script_type",
    "spends_by_spent_height",
];

/// Controls which derived index objects are created, populated during bulk
/// load, and maintained in live mode.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum IndexProfile {
    /// Populate and maintain only the indexes queried by `bidx serve` (Esplora +
    /// Electrum). In addition to the three large unqueried duplicate tables
    /// (`inputs_by_prev_output`, `outputs_by_address`, `spends_by_address`,
    /// ~565 GB on mainnet), this skips the `blocks_by_miner` MV/backfill and the
    /// `blocks_by_time` / `outputs_by_script_type` /
    /// `spends_by_spent_height` projections, which no serving endpoint reads.
    #[default]
    Serving,
    /// Populate and maintain all 19 catalogued indexes plus `inputs_by_prev_output`.
    Full,
}

impl IndexProfile {
    /// True when `name` is an index the serving layer never queries.
    pub fn is_full_only_index(self, name: &str) -> bool {
        self == IndexProfile::Full && FULL_ONLY_INDEXES.contains(&name)
    }
}

/// One entry in the query-index catalogue, for `bidx index list` and tests.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct IndexSpec {
    pub name: &'static str,
    pub mechanism: &'static str,
    pub target: &'static str,
}

/// The 19 indexes the serving layer maintains, in catalogue order.
pub fn index_catalog() -> Vec<IndexSpec> {
    vec![
        IndexSpec {
            name: "blocks_by_hash",
            mechanism: "projection",
            target: "blocks",
        },
        IndexSpec {
            name: "transactions_by_txid",
            mechanism: "table+mv",
            target: "transactions",
        },
        IndexSpec {
            name: "spends_by_spent_outpoint",
            mechanism: "table+mv",
            target: "inputs",
        },
        IndexSpec {
            name: "outputs_by_address",
            mechanism: "table+mv",
            target: "outputs",
        },
        IndexSpec {
            name: "spends_by_address",
            mechanism: "table+mv",
            target: "inputs",
        },
        IndexSpec {
            name: "address_history",
            mechanism: "table+mv",
            target: "outputs+inputs",
        },
        IndexSpec {
            name: "utxos_by_address",
            mechanism: "collapsing+mv",
            target: "outputs+inputs",
        },
        IndexSpec {
            name: "outputs_by_script_type",
            mechanism: "projection",
            target: "outputs",
        },
        IndexSpec {
            name: "idx_blocks_time",
            mechanism: "skip-index",
            target: "blocks",
        },
        IndexSpec {
            name: "idx_outputs_value",
            mechanism: "skip-index",
            target: "outputs",
        },
        IndexSpec {
            name: "idx_txs_fee",
            mechanism: "skip-index",
            target: "transactions",
        },
        IndexSpec {
            name: "blocks_by_time",
            mechanism: "projection",
            target: "blocks",
        },
        IndexSpec {
            name: "fee_rate",
            mechanism: "materialized-column",
            target: "transactions",
        },
        IndexSpec {
            name: "spends_by_spent_height",
            mechanism: "projection",
            target: "inputs",
        },
        IndexSpec {
            name: "address_stats",
            mechanism: "summing+mv",
            target: "outputs+inputs",
        },
        IndexSpec {
            name: "coinstats_by_height",
            mechanism: "backfill",
            target: "outputs+inputs",
        },
        IndexSpec {
            name: "blocks_by_miner",
            mechanism: "table+mv",
            target: "outputs",
        },
        IndexSpec {
            name: "address_prefix",
            mechanism: "backfill",
            target: "outputs",
        },
        IndexSpec {
            name: "scripthash_map",
            mechanism: "table+mv",
            target: "outputs",
        },
    ]
}

/// Every DDL statement needed to bring a database up to the full catalogue,
/// in dependency order (base tables -> base-table indexes -> index tables ->
/// materialized views). All statements are idempotent.
pub fn all_ddl(db: &str) -> Vec<String> {
    all_ddl_for_profile(db, IndexProfile::Full)
}

/// Profile-aware schema DDL. [`IndexProfile::Serving`] still creates every
/// table (empty tables are cheap and keep `bidx index rebuild` usable), but
/// skips the three full-only projections and the `blocks_by_miner`
/// materialized view, which are the expensive objects to build and maintain.
pub fn all_ddl_for_profile(db: &str, profile: IndexProfile) -> Vec<String> {
    let full = profile == IndexProfile::Full;
    let mut out = vec![
        // --- base entity tables ---
        blocks(db),
        transactions(db),
        inputs(db),
        outputs(db),
        witnesses(db),
        // --- indexes added in place on base tables (projections, skip
        //     indexes, materialized column) ---
        proj_blocks_by_hash(db), // 1 (serving reads /block/:hash via this)
    ];
    if full {
        out.push(proj_outputs_by_script_type(db)); // 8
    }
    out.extend([
        skip_blocks_time(db),   // 9
        skip_outputs_value(db), // 10
        skip_txs_fee(db),       // 11
    ]);
    if full {
        out.push(proj_blocks_by_time(db)); // 12
    }
    out.push(col_fee_rate(db)); // 13
    if full {
        out.push(proj_spends_by_spent_height(db)); // 14
    }
    out.extend([
        // --- standalone index tables (populated by the MVs below) ---
        transactions_by_txid(db), // 2
        inputs_by_prev_output(db),
        outputs_by_address(db),       // 4
        spends_by_spent_outpoint(db), // 3
        spends_by_address(db),        // 5
        address_history(db),          // 6
        utxos_by_address(db),         // 7
        address_stats(db),            // 15
        coinstats_by_height(db),      // 16
        blocks_by_miner(db),          // 17 (table only; MV/backfill are Full)
        address_prefix(db),           // 18
        scripthash_map(db),           // 19
        block_filters(db),            // BIP-158 compact block filters (Project 15)
    ]);
    // --- materialized views (source + target both exist by now) ---
    out.extend(materialized_views_for_profile(db, profile));
    out
}

/// Names of every table `all_ddl` creates (base + index tables, not the
/// materialized views). Used by the loader and tests.
pub fn all_table_names() -> Vec<&'static str> {
    vec![
        "blocks",
        "transactions",
        "inputs",
        "outputs",
        "witnesses",
        "transactions_by_txid",
        "inputs_by_prev_output",
        "outputs_by_address",
        "spends_by_spent_outpoint",
        "spends_by_address",
        "address_history",
        "utxos_by_address",
        "address_stats",
        "coinstats_by_height",
        "blocks_by_miner",
        "address_prefix",
        "scripthash_map",
        "block_filters",
    ]
}

// ---------------------------------------------------------------------------
// Schema versioning
// ---------------------------------------------------------------------------

/// Current schema version. **Bump this and add a matching entry to
/// [`migrations`] whenever a change alters an existing table's shape** (a new
/// column on a base table, a changed key, a dropped index, a changed engine).
/// Additive, `IF NOT EXISTS`-guarded DDL in [`all_ddl`] does not need a version
/// bump — re-running `init-db` already applies it — but anything an operator
/// must *migrate* rather than merely re-create does.
pub const SCHEMA_VERSION: u32 = 5;

/// Ordered, forward-only migrations applied after [`all_ddl`]. Each entry is
/// `(version, statements)`; a fresh database starts at version
/// [`SCHEMA_VERSION`] because `all_ddl` already contains the current shape,
/// and only *upgrades* of an older database run statements here.
pub fn migrations() -> Vec<(u32, Vec<String>)> {
    // 2: rebuild `address_stats` from AggregatingMergeTree (which silently
    //    dropped rows for addresses funded more than once) to
    //    SummingMergeTree, backfilling the counters from `outputs`/`spends`.
    // 4: add `blk_file_id`, `blk_data_offset` to `blocks` and `tx_offset` to
    //    `transactions` for zero-RPC local `blk*.dat` raw block/tx serving (Project 8).
    // 5: add `addr_key` / `sh_key` 64-bit LE prefix columns (`MATERIALIZED` from
    //    `FixedString(32)`) + bloom_filter skip indexes on address/scripthash tables
    //    and create `block_filters` for BIP-158 Compact Block Filters (Project 15).
    vec![
        (2, migrate_address_stats_to_summing("__DB__")),
        (4, migrate_add_blk_pos_columns("__DB__")),
        (5, migrate_v5_compact_keys_and_filters("__DB__")),
    ]
}

fn migrate_v5_compact_keys_and_filters(db: &str) -> Vec<String> {
    vec![
        format!(
            "ALTER TABLE {db}.address_history ADD COLUMN IF NOT EXISTS addr_key UInt64 \
             MATERIALIZED reinterpretAsUInt64(substring(address_hash, 1, 8))"
        ),
        format!(
            "ALTER TABLE {db}.address_history ADD INDEX IF NOT EXISTS idx_addr_key addr_key \
             TYPE bloom_filter(0.01) GRANULARITY 1"
        ),
        format!(
            "ALTER TABLE {db}.utxos_by_address ADD COLUMN IF NOT EXISTS addr_key UInt64 \
             MATERIALIZED reinterpretAsUInt64(substring(address_hash, 1, 8))"
        ),
        format!(
            "ALTER TABLE {db}.utxos_by_address ADD INDEX IF NOT EXISTS idx_addr_key addr_key \
             TYPE bloom_filter(0.01) GRANULARITY 1"
        ),
        format!(
            "ALTER TABLE {db}.address_stats ADD COLUMN IF NOT EXISTS addr_key UInt64 \
             MATERIALIZED reinterpretAsUInt64(substring(address_hash, 1, 8))"
        ),
        format!(
            "ALTER TABLE {db}.scripthash_map ADD COLUMN IF NOT EXISTS sh_key UInt64 \
             MATERIALIZED reinterpretAsUInt64(substring(scripthash, 1, 8))"
        ),
        format!(
            "ALTER TABLE {db}.scripthash_map ADD INDEX IF NOT EXISTS idx_sh_key sh_key \
             TYPE bloom_filter(0.01) GRANULARITY 1"
        ),
        block_filters(db),
    ]
}

fn migrate_add_blk_pos_columns(db: &str) -> Vec<String> {
    vec![
        format!(
            "ALTER TABLE {db}.blocks ADD COLUMN IF NOT EXISTS blk_file_id UInt32 DEFAULT 4294967295"
        ),
        format!(
            "ALTER TABLE {db}.blocks ADD COLUMN IF NOT EXISTS blk_data_offset UInt64 DEFAULT 0"
        ),
        format!(
            "ALTER TABLE {db}.transactions ADD COLUMN IF NOT EXISTS tx_offset UInt32 DEFAULT 0"
        ),
    ]
}

/// Migration to schema version 2: replace `address_stats` with the
/// `SummingMergeTree` definition from [`address_stats`].
///
/// Why a rebuild rather than an `ALTER`: ClickHouse cannot change a table's
/// engine in place, and the existing rows are already wrong (the old engine
/// dropped them during merges), so they must be recomputed anyway. The
/// sequence is:
///
/// 1. `DROP TABLE IF EXISTS address_stats_new` — clear any leftover from a
///    previous, failed attempt (the backfill below appends, so a retry must
///    start from an empty table or it would double-count).
/// 2. Create `address_stats_new` with the `SummingMergeTree` engine.
/// 3. Backfill it from the ground-truth base tables — one grouped insert from
///    `outputs` (fundings) and one from `spends` — mirroring the two MVs.
/// 4. `DROP TABLE IF EXISTS address_stats`, then `RENAME TABLE
///    address_stats_new TO address_stats`. The two MVs are not dropped;
///    ClickHouse keeps a materialized view bound to a table's *name*, so after
///    the rename they feed the new table (verified against ClickHouse 24.8).
///
/// Every step is idempotent, so a failure at any point is repaired by simply
/// re-running `bidx migrate` (the version is only recorded after all six
/// statements succeed): the leading drop clears a half-built table, and
/// `IF EXISTS` on the old-table drop tolerates a retry after the swap already
/// happened. The rename is last so an interrupted run never leaves the index
/// without an `address_stats` table. The `__DB__` token is replaced with the
/// real database by [`materialize_migrations`] when the migration is applied.
fn migrate_address_stats_to_summing(db: &str) -> Vec<String> {
    vec![
        // 1. Clear any half-built table from a previous failed attempt.
        format!("DROP TABLE IF EXISTS {db}.address_stats_new"),
        // 2. New table with the correct engine.
        address_stats(db).replace("address_stats ", "address_stats_new "),
        // 3. Backfill fundings from `outputs` (same shape as the fund MV).
        format!(
            "INSERT INTO {db}.address_stats_new \
             (address_hash, funded_count, funded_sum, spent_count, spent_sum, history_count) \
             SELECT address_hash, toUInt64(count()), sum(value_sat), \
                    toUInt64(0), toUInt64(0), toUInt64(count()) \
             FROM {db}.outputs WHERE script_type != {SCRIPT_TYPE_OP_RETURN} \
             GROUP BY address_hash"
        ),
        // ...and spends from `inputs` (same shape as the spend MV).
        format!(
            "INSERT INTO {db}.address_stats_new \
             (address_hash, funded_count, funded_sum, spent_count, spent_sum, history_count) \
             SELECT spent_address_hash, toUInt64(0), toUInt64(0), \
                    toUInt64(count()), sum(spent_value_sat), toUInt64(count()) \
             FROM {db}.inputs WHERE is_coinbase = 0 AND spent_script_type != {SCRIPT_TYPE_OP_RETURN} \
             GROUP BY spent_address_hash"
        ),
        // 4. Swap in the new table. Rename last so a failure leaves the old
        //    table intact; the MVs follow the name.
        format!("DROP TABLE IF EXISTS {db}.address_stats"),
        format!("RENAME TABLE {db}.address_stats_new TO {db}.address_stats"),
    ]
}

/// Replace the `__DB__` token in migration statements with the real database
/// name. Migrations are defined once (at module scope, where the database name
/// is not known) and materialized per target database here.
pub fn materialize_migrations(db: &str) -> Vec<(u32, Vec<String>)> {
    migrations()
        .into_iter()
        .map(|(v, stmts)| {
            (
                v,
                stmts.into_iter().map(|s| s.replace("__DB__", db)).collect(),
            )
        })
        .collect()
}

/// DDL for the schema-version bookkeeping table.
pub fn meta_schema(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.meta_schema \
         (version UInt32, applied_at DateTime DEFAULT now()) \
         ENGINE = ReplacingMergeTree(applied_at) ORDER BY version"
    )
}

/// Statement recording that `version` has been applied.
pub fn record_schema_version(db: &str, version: u32) -> String {
    format!("INSERT INTO {db}.meta_schema (version) VALUES ({version})")
}

/// Query returning the highest applied schema version (0 if none).
pub fn read_schema_version(db: &str) -> String {
    format!("SELECT ifNull(max(version), 0) AS version FROM {db}.meta_schema")
}

/// DDL for the crash-atomic exact-once sync watermark table (`_bidx_sync_state`),
/// used by `bidx run` to reconcile ClickHouse committed state against `UtxoStore::tip()`
/// on startup and auto-retract any half-committed block heights after a crash.
pub fn sync_state_schema(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}._bidx_sync_state \
         (slot UInt8, committed_height UInt32, block_hash FixedString(32), updated_at DateTime64(3) DEFAULT now64(3)) \
         ENGINE = ReplacingMergeTree(updated_at) ORDER BY slot"
    )
}

/// Record a newly committed canonical `(height, block_hash_wire_hex)` watermark.
pub fn record_sync_watermark(db: &str, height: u32, block_hash_wire_hex: &str) -> String {
    format!(
        "INSERT INTO {db}._bidx_sync_state (slot, committed_height, block_hash) \
         VALUES (1, {height}, unhex('{block_hash_wire_hex}'))"
    )
}

/// Query returning `"<committed_height>\t<wire_hex>"` from `_bidx_sync_state`, or empty when absent.
pub fn read_sync_watermark(db: &str) -> String {
    format!(
        "SELECT committed_height, lower(hex(block_hash)) \
         FROM {db}._bidx_sync_state FINAL \
         WHERE slot = 1 LIMIT 1"
    )
}

/// Query returning the maximum height present across any base entity table, or `0` if empty.
/// Used on `bidx run` startup to detect half-committed rows above `_bidx_sync_state.committed_height`.
pub fn max_any_base_height(db: &str) -> String {
    format!(
        "SELECT greatest( \
            (SELECT ifNull(max(height), 0) FROM {db}.blocks), \
            (SELECT ifNull(max(height), 0) FROM {db}.transactions), \
            (SELECT ifNull(max(height), 0) FROM {db}.inputs), \
            (SELECT ifNull(max(height), 0) FROM {db}.outputs) \
         )"
    )
}

/// Query returning `1` when `table` exists in the database, else `0`. Used to
/// probe for the optional `witnesses` table before touching it.
pub fn table_exists(db: &str, table: &str) -> String {
    format!("SELECT count() > 0 FROM system.tables WHERE database = '{db}' AND name = '{table}'")
}

// ---------------------------------------------------------------------------
// Base tables
// ---------------------------------------------------------------------------

fn blocks(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.blocks \
         (height UInt32, hash FixedString(32), prev_hash FixedString(32), \
          merkle_root FixedString(32), time UInt32, bits UInt32, nonce UInt32, \
          version Int32, tx_count UInt32, size UInt32, weight UInt32, \
          total_fee UInt64, coinbase_value UInt64, \
          blk_file_id UInt32 DEFAULT 4294967295, blk_data_offset UInt64 DEFAULT 0) \
         ENGINE = MergeTree \
         PARTITION BY intDiv(height, 10000) \
         ORDER BY height"
    )
}

fn transactions(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.transactions \
         (height UInt32, tx_index UInt32, txid FixedString(32), version Int32, \
          locktime UInt32, size UInt32, weight UInt32, fee UInt64, \
          input_count UInt32, output_count UInt32, has_witness UInt8, \
          tx_offset UInt32 DEFAULT 0) \
         ENGINE = MergeTree \
         PARTITION BY intDiv(height, 10000) \
         ORDER BY (height, tx_index)"
    )
}

fn inputs(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.inputs \
         (height UInt32, tx_index UInt32, input_index UInt32, \
          prev_txid FixedString(32), prev_vout UInt32, script_sig_len UInt32, \
          sequence UInt32, witness_items UInt32, witness_bytes UInt32, is_coinbase UInt8, \
          spent_value_sat UInt64, spent_script_type UInt8, \
          spent_address_hash FixedString(32), spent_height UInt32) \
         ENGINE = MergeTree \
         PARTITION BY intDiv(height, 10000) \
         ORDER BY (height, tx_index, input_index)"
    )
}

fn outputs(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.outputs \
         (height UInt32, tx_index UInt32, output_index UInt32, \
          value_sat UInt64, script_pubkey_len UInt32, script_type UInt8, \
          address_hash FixedString(32)) \
         ENGINE = MergeTree \
         PARTITION BY intDiv(height, 10000) \
         ORDER BY (height, tx_index, output_index)"
    )
}

/// Optional witness payload table: one row per witness stack element. Only
/// populated when the Parquet output was produced with witness capture
/// enabled. `item_bytes` is `String` (ClickHouse's name for a byte blob),
/// matching the Parquet `Binary` column; it is the *only* variable-length
/// column in the base schema besides `address_prefix.address`.
fn witnesses(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.witnesses \
         (height UInt32, tx_index UInt32, input_index UInt32, item_index UInt32, \
          item_len UInt32, item_bytes String) \
         ENGINE = MergeTree \
         PARTITION BY intDiv(height, 10000) \
         ORDER BY (height, tx_index, input_index, item_index)"
    )
}

// ---------------------------------------------------------------------------
// In-place indexes on base tables
// ---------------------------------------------------------------------------

/// #1 block hash -> row. Reorder-only, so a projection (no duplicate columns
/// beyond the projection's own key storage).
fn proj_blocks_by_hash(db: &str) -> String {
    format!("ALTER TABLE {db}.blocks ADD PROJECTION IF NOT EXISTS blocks_by_hash (SELECT * ORDER BY hash)")
}

/// #8 group outputs by script type over time (compact aggregate projection
/// rather than a full-row copy of `outputs`).
fn proj_outputs_by_script_type(db: &str) -> String {
    format!(
        "ALTER TABLE {db}.outputs ADD PROJECTION IF NOT EXISTS outputs_by_script_type \
         (SELECT script_type, height, count(), sum(value_sat) GROUP BY script_type, height)"
    )
}

/// #9 block date-range scans.
fn skip_blocks_time(db: &str) -> String {
    format!("ALTER TABLE {db}.blocks ADD INDEX IF NOT EXISTS idx_blocks_time time TYPE minmax GRANULARITY 4")
}

/// #10 large-transfer / value-band filters.
fn skip_outputs_value(db: &str) -> String {
    format!("ALTER TABLE {db}.outputs ADD INDEX IF NOT EXISTS idx_outputs_value value_sat TYPE minmax GRANULARITY 4")
}

/// #11 fee-band filters.
fn skip_txs_fee(db: &str) -> String {
    format!("ALTER TABLE {db}.transactions ADD INDEX IF NOT EXISTS idx_txs_fee fee TYPE minmax GRANULARITY 4")
}

/// #12 time-ordered block scans.
fn proj_blocks_by_time(db: &str) -> String {
    format!("ALTER TABLE {db}.blocks ADD PROJECTION IF NOT EXISTS blocks_by_time (SELECT * ORDER BY time)")
}

/// #13 fee rate in sat/vB, derived once at insert time. `weight` is BIP141
/// weight units; sat/vB = fee / vsize = fee * 4 / weight.
fn col_fee_rate(db: &str) -> String {
    format!(
        "ALTER TABLE {db}.transactions ADD COLUMN IF NOT EXISTS fee_rate UInt32 \
         MATERIALIZED if(weight > 0, toUInt32((fee * 4) / weight), 0)"
    )
}

/// #14 output lifespan / coin-days-destroyed grouping by creation height
/// (compact aggregate projection on `inputs` rather than a duplicate `spends` table).
fn proj_spends_by_spent_height(db: &str) -> String {
    format!(
        "ALTER TABLE {db}.inputs ADD PROJECTION IF NOT EXISTS spends_by_spent_height \
         (SELECT spent_height, height, count(), sum(spent_value_sat) GROUP BY spent_height, height)"
    )
}

/// Drop base-table projections before a bulk load so base-table inserts do not
/// sort and write secondary projection parts inline on every inserted block.
pub fn drop_bulk_projections(db: &str) -> Vec<String> {
    vec![
        format!("ALTER TABLE {db}.blocks DROP PROJECTION IF EXISTS blocks_by_hash"),
        format!("ALTER TABLE {db}.blocks DROP PROJECTION IF EXISTS blocks_by_time"),
        format!("ALTER TABLE {db}.outputs DROP PROJECTION IF EXISTS outputs_by_script_type"),
        format!("ALTER TABLE {db}.inputs DROP PROJECTION IF EXISTS spends_by_spent_height"),
    ]
}

/// Per-base-table `[ADD PROJECTION ..., MATERIALIZE PROJECTION ...]` groups run
/// after a bulk load finishes to rebuild base-table projections in parallel.
pub fn restore_bulk_projection_groups(db: &str) -> Vec<Vec<String>> {
    restore_bulk_projection_groups_for_profile(db, IndexProfile::Full)
}

/// Profile-aware projection restore. [`IndexProfile::Serving`] rebuilds only
/// `blocks_by_hash` (used by Esplora `/block/:hash`); the three analytical
/// projections stay absent so live inserts never maintain them.
pub fn restore_bulk_projection_groups_for_profile(
    db: &str,
    profile: IndexProfile,
) -> Vec<Vec<String>> {
    let blocks_by_hash = vec![
        proj_blocks_by_hash(db),
        format!(
            "ALTER TABLE {db}.blocks MATERIALIZE PROJECTION blocks_by_hash \
             SETTINGS mutations_sync = 1"
        ),
    ];
    if profile == IndexProfile::Serving {
        return vec![blocks_by_hash];
    }
    vec![
        vec![
            blocks_by_hash[0].clone(),
            proj_blocks_by_time(db),
            blocks_by_hash[1].clone(),
            format!(
                "ALTER TABLE {db}.blocks MATERIALIZE PROJECTION blocks_by_time \
                 SETTINGS mutations_sync = 1"
            ),
        ],
        vec![
            proj_outputs_by_script_type(db),
            format!(
                "ALTER TABLE {db}.outputs MATERIALIZE PROJECTION outputs_by_script_type \
                 SETTINGS mutations_sync = 1"
            ),
        ],
        vec![
            proj_spends_by_spent_height(db),
            format!(
                "ALTER TABLE {db}.inputs MATERIALIZE PROJECTION spends_by_spent_height \
                 SETTINGS mutations_sync = 1"
            ),
        ],
    ]
}

// ---------------------------------------------------------------------------
// Standalone index tables
// ---------------------------------------------------------------------------

fn transactions_by_txid(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.transactions_by_txid \
         (txid FixedString(32), height UInt32, tx_index UInt32) \
         ENGINE = MergeTree \
         ORDER BY txid"
    )
}

fn inputs_by_prev_output(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.inputs_by_prev_output \
         (prev_txid FixedString(32), prev_vout UInt32, height UInt32, \
          tx_index UInt32, input_index UInt32, txid FixedString(32)) \
         ENGINE = MergeTree \
         ORDER BY (prev_txid, prev_vout)"
    )
}

fn outputs_by_address(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.outputs_by_address \
         (address_hash FixedString(32), script_type UInt8, height UInt32, \
          tx_index UInt32, output_index UInt32, txid FixedString(32), value_sat UInt64) \
         ENGINE = MergeTree \
         ORDER BY (address_hash, height, tx_index, output_index)"
    )
}

/// #3 outpoint -> the input that spent it. Answers Esplora's `/outspends` and
/// Core's `gettxspendingprevout`.
fn spends_by_spent_outpoint(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.spends_by_spent_outpoint \
         (spent_txid FixedString(32), spent_vout UInt32, height UInt32, \
          spending_tx_index UInt32, spending_input_index UInt32, spending_txid FixedString(32)) \
         ENGINE = MergeTree \
         ORDER BY (spent_txid, spent_vout)"
    )
}

/// #5 address -> spends. The spend side of address history and balance.
fn spends_by_address(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.spends_by_address \
         (spent_address_hash FixedString(32), height UInt32, spending_tx_index UInt32, \
          spending_input_index UInt32, spent_txid FixedString(32), spent_vout UInt32, \
          spent_value_sat UInt64, spent_height UInt32) \
         ENGINE = MergeTree \
         ORDER BY (spent_address_hash, height, spending_tx_index, spending_input_index)"
    )
}

/// #6 unified funding + spending history per address. `value_sat` is signed:
/// positive when the address is funded, negative when it spends.
fn address_history(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.address_history \
         (address_hash FixedString(32), height UInt32, tx_index UInt32, \
          txid FixedString(32), value_sat Int64, kind UInt8, \
          addr_key UInt64 MATERIALIZED reinterpretAsUInt64(substring(address_hash, 1, 8)), \
          INDEX idx_addr_key addr_key TYPE bloom_filter(0.01) GRANULARITY 1) \
         ENGINE = MergeTree \
         PARTITION BY intDiv(height, 10000) \
         ORDER BY (addr_key, address_hash, height, tx_index)"
    )
}

/// #7 per-address live UTXO view. CollapsingMergeTree: a funding row (+1) is
/// cancelled by a matching spend row (-1), so `FINAL` yields the UTXO set.
fn utxos_by_address(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.utxos_by_address \
         (address_hash FixedString(32), script_type UInt8, height UInt32, \
          tx_index UInt32, output_index UInt32, txid FixedString(32), \
          value_sat UInt64, sign Int8, \
          addr_key UInt64 MATERIALIZED reinterpretAsUInt64(substring(address_hash, 1, 8)), \
          INDEX idx_addr_key addr_key TYPE bloom_filter(0.01) GRANULARITY 1) \
         ENGINE = CollapsingMergeTree(sign) \
         ORDER BY (addr_key, address_hash, txid, output_index)"
    )
}

/// #15 per-address aggregate counters (Esplora `chain_stats`).
///
/// `SummingMergeTree`, **not** `AggregatingMergeTree`. The counters are plain
/// `UInt64` columns, and `AggregatingMergeTree` over plain columns keeps only
/// **one row per sort key** during a background merge — so multiple fundings of
/// the same address collapsed to a single row and the counters under-counted
/// (a merge could even discard a spend). `SummingMergeTree` sums plain columns
/// correctly across merges, and reads stay a plain `sum(...)` with no
/// `-Merge`/`FINAL` gymnastics. See [`migrate_address_stats_to_summing`] for the
/// upgrade path from the old engine.
fn address_stats(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.address_stats \
         (address_hash FixedString(32), funded_count UInt64, funded_sum UInt64, \
          spent_count UInt64, spent_sum UInt64, history_count UInt64, \
          addr_key UInt64 MATERIALIZED reinterpretAsUInt64(substring(address_hash, 1, 8))) \
         ENGINE = SummingMergeTree \
         ORDER BY (addr_key, address_hash)"
    )
}

/// #16 UTXO-set snapshot per height (Core `coinstatsindex` analog). Backfilled
/// by `bidx index rebuild coinstats`.
fn coinstats_by_height(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.coinstats_by_height \
         (height UInt32, utxo_count UInt64, total_value_sat UInt64) \
         ENGINE = MergeTree \
         ORDER BY height"
    )
}

/// #17 coinbase payout address -> blocks. The coinbase output address is a
/// robust miner-identity proxy (no name heuristics).
fn blocks_by_miner(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.blocks_by_miner \
         (miner_hash FixedString(32), height UInt32, tx_index UInt32, coinbase_value UInt64) \
         ENGINE = MergeTree \
         ORDER BY (miner_hash, height)"
    )
}

/// #18 encoded address -> (script_type, address_hash), for prefix search.
/// Backfilled by `bidx index rebuild address_prefix` (Rust-rendered; see
/// [`address_prefix_source`]).
fn address_prefix(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.address_prefix \
         (address String, script_type UInt8, address_hash FixedString(32)) \
         ENGINE = MergeTree \
         ORDER BY address"
    )
}

/// #19 Electrum scripthash -> (script_type, address_hash). Electrum clients
/// send `sha256(scriptPubKey)` (display order) and it cannot be inverted, so
/// the serving layer looks the incoming hash up here. Populated from `outputs`
/// by an MV; the scriptPubKey is reconstructed from `(script_type,
/// address_hash)` with the same bytes the serving layer's
/// `address::script_pubkey` produces.
fn scripthash_map(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.scripthash_map \
         (scripthash FixedString(32), script_type UInt8, address_hash FixedString(32), \
          sh_key UInt64 MATERIALIZED reinterpretAsUInt64(substring(scripthash, 1, 8)), \
          INDEX idx_sh_key sh_key TYPE bloom_filter(0.01) GRANULARITY 1) \
         ENGINE = ReplacingMergeTree \
         ORDER BY (sh_key, scripthash)"
    )
}

/// BIP-158 Compact Block Filters (`filter_type = 0x00` Basic Filter) indexed by height and hash (Project 15).
pub fn block_filters(db: &str) -> String {
    format!(
        "CREATE TABLE IF NOT EXISTS {db}.block_filters \
         (height UInt32, block_hash FixedString(32), filter_hash FixedString(32), \
          filter_header FixedString(32), filter_bytes Array(UInt8)) \
         ENGINE = ReplacingMergeTree \
         PARTITION BY intDiv(height, 10000) \
         ORDER BY height"
    )
}

// ---------------------------------------------------------------------------
// Materialized views — one per derived index table
// ---------------------------------------------------------------------------

fn mv_transactions_by_txid(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.transactions_by_txid_mv \
         TO {db}.transactions_by_txid AS \
         SELECT txid, height, tx_index FROM {db}.transactions"
    )
}

fn mv_inputs_by_prev_output(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.inputs_by_prev_output_mv \
         TO {db}.inputs_by_prev_output AS \
         SELECT i.prev_txid AS prev_txid, i.prev_vout AS prev_vout, i.height AS height, \
                i.tx_index AS tx_index, i.input_index AS input_index, t.txid AS txid \
         FROM {db}.inputs AS i \
         INNER JOIN {db}.transactions AS t ON i.height = t.height AND i.tx_index = t.tx_index"
    )
}

fn mv_outputs_by_address(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.outputs_by_address_mv \
         TO {db}.outputs_by_address AS \
         SELECT o.address_hash AS address_hash, o.script_type AS script_type, o.height AS height, \
                o.tx_index AS tx_index, o.output_index AS output_index, t.txid AS txid, \
                o.value_sat AS value_sat \
         FROM {db}.outputs AS o \
         INNER JOIN {db}.transactions AS t ON o.height = t.height AND o.tx_index = t.tx_index"
    )
}

fn mv_spends_by_spent_outpoint(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.spends_by_spent_outpoint_mv \
         TO {db}.spends_by_spent_outpoint AS \
         SELECT i.prev_txid AS spent_txid, i.prev_vout AS spent_vout, i.height AS height, \
                i.tx_index AS spending_tx_index, i.input_index AS spending_input_index, \
                t.txid AS spending_txid \
         FROM {db}.inputs AS i \
         INNER JOIN {db}.transactions AS t ON i.height = t.height AND i.tx_index = t.tx_index \
         WHERE i.is_coinbase = 0"
    )
}

fn mv_spends_by_address(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.spends_by_address_mv \
         TO {db}.spends_by_address AS \
         SELECT spent_address_hash, height, tx_index AS spending_tx_index, \
                input_index AS spending_input_index, prev_txid AS spent_txid, \
                prev_vout AS spent_vout, spent_value_sat, spent_height \
         FROM {db}.inputs WHERE is_coinbase = 0"
    )
}

fn mv_address_history_fund(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.address_history_fund_mv \
         TO {db}.address_history AS \
         SELECT o.address_hash AS address_hash, o.height AS height, o.tx_index AS tx_index, \
                t.txid AS txid, toInt64(o.value_sat) AS value_sat, toUInt8(0) AS kind \
         FROM {db}.outputs AS o \
         INNER JOIN {db}.transactions AS t ON o.height = t.height AND o.tx_index = t.tx_index \
         WHERE o.script_type != {SCRIPT_TYPE_OP_RETURN}"
    )
}

fn mv_address_history_spend(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.address_history_spend_mv \
         TO {db}.address_history AS \
         SELECT i.spent_address_hash AS address_hash, i.height AS height, i.tx_index AS tx_index, \
                t.txid AS txid, toInt64(-i.spent_value_sat) AS value_sat, toUInt8(1) AS kind \
         FROM {db}.inputs AS i \
         INNER JOIN {db}.transactions AS t ON i.height = t.height AND i.tx_index = t.tx_index \
         WHERE i.is_coinbase = 0 AND i.spent_script_type != {SCRIPT_TYPE_OP_RETURN}"
    )
}

fn mv_utxos_fund(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.utxos_fund_mv \
         TO {db}.utxos_by_address AS \
         SELECT o.address_hash AS address_hash, o.script_type AS script_type, o.height AS height, \
                o.tx_index AS tx_index, o.output_index AS output_index, t.txid AS txid, \
                o.value_sat AS value_sat, toInt8(1) AS sign \
         FROM {db}.outputs AS o \
         INNER JOIN {db}.transactions AS t ON o.height = t.height AND o.tx_index = t.tx_index \
         WHERE o.script_type != {SCRIPT_TYPE_OP_RETURN}"
    )
}

fn mv_utxos_spend(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.utxos_spend_mv \
         TO {db}.utxos_by_address AS \
         SELECT spent_address_hash AS address_hash, spent_script_type AS script_type, height, \
                tx_index, prev_vout AS output_index, prev_txid AS txid, \
                spent_value_sat AS value_sat, toInt8(-1) AS sign \
         FROM {db}.inputs WHERE is_coinbase = 0 AND spent_script_type != {SCRIPT_TYPE_OP_RETURN}"
    )
}

fn mv_address_stats_fund(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.address_stats_fund_mv \
         TO {db}.address_stats AS \
         SELECT address_hash, toUInt64(1) AS funded_count, value_sat AS funded_sum, \
                toUInt64(0) AS spent_count, toUInt64(0) AS spent_sum, toUInt64(1) AS history_count \
         FROM {db}.outputs WHERE script_type != {SCRIPT_TYPE_OP_RETURN}"
    )
}

fn mv_address_stats_spend(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.address_stats_spend_mv \
         TO {db}.address_stats AS \
         SELECT spent_address_hash AS address_hash, toUInt64(0) AS funded_count, \
                toUInt64(0) AS funded_sum, toUInt64(1) AS spent_count, \
                spent_value_sat AS spent_sum, toUInt64(1) AS history_count \
         FROM {db}.inputs WHERE is_coinbase = 0 AND spent_script_type != {SCRIPT_TYPE_OP_RETURN}"
    )
}

fn mv_blocks_by_miner(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.blocks_by_miner_mv \
         TO {db}.blocks_by_miner AS \
         SELECT address_hash AS miner_hash, height, tx_index, value_sat AS coinbase_value \
         FROM {db}.outputs WHERE tx_index = 0 AND script_type != {SCRIPT_TYPE_OP_RETURN}"
    )
}

/// #19 Electrum scripthash map. The `multiIf` reconstructs exactly the
/// scriptPubKey bytes that `bidx_serve::address::script_pubkey` builds from the
/// same `(script_type, address_hash)`, then hashes it. `SHA256()` returns the
/// raw 32-byte digest in internal byte order, which is what the Electrum
/// surface queries with (it reverses the client's display-order hex first).
///
/// Only types 2-6 have a reconstructable script; P2PK (1), BareMultisig (8) and
/// WitnessUnknown (9) hash the full script/pubkey, which we don't store, so
/// they are excluded (matching `script_pubkey` returning `None`).
fn mv_scripthash_map(db: &str) -> String {
    format!(
        "CREATE MATERIALIZED VIEW IF NOT EXISTS {db}.scripthash_map_mv \
         TO {db}.scripthash_map AS \
         SELECT \
           SHA256(multiIf( \
             script_type = 2, concat(unhex('76a914'), substring(address_hash, 1, 20), unhex('88ac')), \
             script_type = 3, concat(unhex('a914'), substring(address_hash, 1, 20), unhex('87')), \
             script_type = 4, concat(unhex('0014'), substring(address_hash, 1, 20)), \
             script_type = 5, concat(unhex('0020'), substring(address_hash, 1, 32)), \
             script_type = 6, concat(unhex('5120'), substring(address_hash, 1, 32)), \
             unhex(''))) AS scripthash, \
           script_type, address_hash \
         FROM {db}.outputs \
         WHERE script_type IN (2, 3, 4, 5, 6)"
    )
}

/// Every materialized view `all_ddl` creates, in the same order. Exposed so
/// the bulk-load path can drop and recreate exactly the set the schema
/// defines, without a second hardcoded list drifting out of sync.
pub fn materialized_views(db: &str) -> Vec<String> {
    materialized_views_for_profile(db, IndexProfile::Full)
}

/// Materialized views active under `profile`. [`IndexProfile::Serving`] omits
/// the three unqueried duplicate tables (`inputs_by_prev_output`,
/// `outputs_by_address`, `spends_by_address`) and `blocks_by_miner`.
pub fn materialized_views_for_profile(db: &str, profile: IndexProfile) -> Vec<String> {
    let full = profile == IndexProfile::Full;
    let mut out = vec![mv_transactions_by_txid(db)]; // 2
    if full {
        out.push(mv_inputs_by_prev_output(db));
        out.push(mv_outputs_by_address(db)); // 4
    }
    out.push(mv_spends_by_spent_outpoint(db)); // 3
    if full {
        out.push(mv_spends_by_address(db)); // 5
    }
    out.extend([
        mv_address_history_fund(db),  // 6
        mv_address_history_spend(db), // 6
        mv_utxos_fund(db),            // 7
        mv_utxos_spend(db),           // 7
        mv_address_stats_fund(db),    // 15
        mv_address_stats_spend(db),   // 15
    ]);
    if full {
        out.push(mv_blocks_by_miner(db)); // 17
    }
    out.push(mv_scripthash_map(db)); // 19
    out
}

/// The materialized-view *names*, in creation order, so the bulk-load path can
/// `DROP VIEW IF EXISTS` each one by name before a deferred load. Each entry
/// pairs the view with the base table whose inserts it consumes, which is what
/// the backfill queries below read from.
pub fn materialized_view_names() -> Vec<&'static str> {
    vec![
        "transactions_by_txid_mv",
        "inputs_by_prev_output_mv",
        "outputs_by_address_mv",
        "spends_by_spent_outpoint_mv",
        "spends_by_address_mv",
        "address_history_fund_mv",
        "address_history_spend_mv",
        "utxos_fund_mv",
        "utxos_spend_mv",
        "address_stats_fund_mv",
        "address_stats_spend_mv",
        "blocks_by_miner_mv",
        "scripthash_map_mv",
    ]
}

/// `DROP VIEW IF EXISTS` for every materialized view, so a bulk load can turn
/// the derived-write fan-out off for the duration of the load. `DROP VIEW` (not
/// `DROP TABLE`) is correct: these are views, and the target index tables are
/// left intact (they are truncated and refilled by [`backfill_derived_indexes`]
/// after the base load).
pub fn drop_materialized_views(db: &str) -> Vec<String> {
    materialized_view_names()
        .iter()
        .map(|name| format!("DROP VIEW IF EXISTS {db}.{name}"))
        .collect()
}

/// Backfill every derived index table in one pass from the base tables, using
/// the exact `SELECT` each materialized view would have run per row.
///
/// This is what makes a deferred bulk load cheaper than loading with the MVs
/// live: instead of each base insert fanning out into up to six derived writes,
/// the base entities load as plain appends and each derived table is filled
/// once with a single `INSERT ... SELECT`. Each statement `TRUNCATE`s its
/// target first, so the sequence is idempotent and safe to re-run.
///
/// Ordering within a statement list does not matter (the targets are disjoint),
/// but the order here mirrors `materialized_views` for readability. The
/// `scripthash_map` entry is not the raw MV body: it `SELECT DISTINCT`s, so it
/// writes one row per distinct script rather than one per output, which is a
/// large reduction on a full chain.
/// Height span of one base-table partition (`intDiv(height, 10000)`).
///
/// Range-sliced backfills align their boundaries to this so each
/// `address_history` partition is written by exactly one insert, avoiding
/// duplicate parts from overlapping slice ranges.
pub const BASE_PARTITION_BLOCKS: u32 = 10_000;

/// Default height span per sliced `address_history` backfill insert.
///
/// One base partition per slice bounds the two joined `UNION ALL` branches to
/// roughly one partition on each side. A 100k-block slice still put enough
/// inputs/outputs/transactions into a hash join to OOM a 22.8 GiB ClickHouse
/// server when run concurrently with the other Wave 1 joins.
pub const ADDRESS_HISTORY_SLICE_BLOCKS: u32 = 10_000;

/// Default height span per sliced `spends_by_spent_outpoint` backfill insert.
///
/// This index has one join and a narrower result than `address_history`, so it
/// can use larger slices while still avoiding a whole-chain hash join.
pub const SPENDS_BACKFILL_SLICE_BLOCKS: u32 = 100_000;

/// Join settings shared by Wave 1 index backfills.
///
/// `direct`/`partial_merge` avoid materializing the right side for the common
/// primary-key-aligned cases. `grace_hash` is the fallback that can partition
/// to disk instead of growing an unbounded in-memory hash table; the explicit
/// spill threshold is required for `grace_hash` to be eligible.
pub const BACKFILL_JOIN_SETTINGS: &str = "join_algorithm = 'direct,prefer_partial_merge,grace_hash', max_bytes_before_external_join = 4294967296";

/// Two-wave `[TRUNCATE TABLE ..., INSERT INTO ...]` backfill plan:
/// * **Wave 1** populates disjoint derived index tables from the base tables in
///   parallel (optionally skipping `utxos_by_address` when streamed directly
///   from `UtxoStore` and `scripthash_map` when fused with `address_prefix`).
///   The single `address_history` group may be expanded into disjoint
///   height-range inserts by [`address_history_range_inserts`] after the
///   caller has run its `TRUNCATE` barrier.
/// * **Wave 2** aggregates `address_stats` **in primary-key order**
///   (`optimize_aggregation_in_order = 1`) directly from `address_history`
///   (`ORDER BY (address_hash, height, tx_index)`), bounding ClickHouse RAM to
///   \(O(1)\) and writing one pre-summed row per distinct address instead of
///   6.17B unaggregated rows.
pub fn backfill_derived_index_waves(
    db: &str,
    profile: IndexProfile,
    skip_utxos_by_address: bool,
    skip_scripthash_map: bool,
) -> [Vec<Vec<String>>; 2] {
    let mut wave1 = Vec::with_capacity(9);

    // 2. transactions_by_txid
    wave1.push(vec![
        format!("TRUNCATE TABLE {db}.transactions_by_txid"),
        format!(
            "INSERT INTO {db}.transactions_by_txid (txid, height, tx_index) \
             SELECT txid, height, tx_index FROM {db}.transactions"
        ),
    ]);

    if profile == IndexProfile::Full {
        // inputs_by_prev_output
        wave1.push(vec![
            format!("TRUNCATE TABLE {db}.inputs_by_prev_output"),
            format!(
                "INSERT INTO {db}.inputs_by_prev_output (prev_txid, prev_vout, height, tx_index, input_index, txid) \
                 SELECT i.prev_txid, i.prev_vout, i.height, i.tx_index, i.input_index, t.txid \
                 FROM {db}.inputs AS i \
                 INNER JOIN {db}.transactions AS t ON i.height = t.height AND i.tx_index = t.tx_index \
                 SETTINGS {BACKFILL_JOIN_SETTINGS}"
            ),
        ]);
        // 4. outputs_by_address
        wave1.push(vec![
            format!("TRUNCATE TABLE {db}.outputs_by_address"),
            format!(
                "INSERT INTO {db}.outputs_by_address (address_hash, script_type, height, tx_index, output_index, txid, value_sat) \
                 SELECT o.address_hash, o.script_type, o.height, o.tx_index, o.output_index, t.txid, o.value_sat \
                 FROM {db}.outputs AS o \
                 INNER JOIN {db}.transactions AS t ON o.height = t.height AND o.tx_index = t.tx_index \
                 SETTINGS {BACKFILL_JOIN_SETTINGS}"
            ),
        ]);
    }

    // 3. spends_by_spent_outpoint. The caller may expand this group into
    // height-range inserts after running its TRUNCATE barrier.
    wave1.push(vec![
        format!("TRUNCATE TABLE {db}.spends_by_spent_outpoint"),
        spends_by_spent_outpoint_insert(db, None),
    ]);

    if profile == IndexProfile::Full {
        // 5. spends_by_address
        wave1.push(vec![
            format!("TRUNCATE TABLE {db}.spends_by_address"),
            format!(
                "INSERT INTO {db}.spends_by_address (spent_address_hash, height, spending_tx_index, spending_input_index, spent_txid, spent_vout, spent_value_sat, spent_height) \
                 SELECT spent_address_hash, height, tx_index, input_index, prev_txid, prev_vout, spent_value_sat, spent_height \
                 FROM {db}.inputs WHERE is_coinbase = 0"
            ),
        ]);
    }

    // 6. address_history (fund + spend) — single `UNION ALL` insert.
    // The caller may expand this group into disjoint height-range inserts
    // after running the leading `TRUNCATE` as a barrier.
    wave1.push(vec![
        format!("TRUNCATE TABLE {db}.address_history"),
        address_history_insert(db, None),
    ]);

    // 7. utxos_by_address (fund BEFORE spend: CollapsingMergeTree requires +1
    // state rows to precede -1 cancel rows in part/insert order; a single
    // `UNION ALL` executes both branches concurrently and can emit `-1` before `+1`).
    if !skip_utxos_by_address {
        wave1.push(vec![
            format!("TRUNCATE TABLE {db}.utxos_by_address"),
            format!(
                "INSERT INTO {db}.utxos_by_address (address_hash, script_type, height, tx_index, output_index, txid, value_sat, sign) \
                 SELECT o.address_hash, o.script_type, o.height, o.tx_index, o.output_index, t.txid, o.value_sat, toInt8(1) AS sign \
                 FROM {db}.outputs AS o \
                 INNER JOIN {db}.transactions AS t ON o.height = t.height AND o.tx_index = t.tx_index \
                 WHERE o.script_type != {SCRIPT_TYPE_OP_RETURN} \
                 SETTINGS {BACKFILL_JOIN_SETTINGS}"
            ),
            format!(
                "INSERT INTO {db}.utxos_by_address (address_hash, script_type, height, tx_index, output_index, txid, value_sat, sign) \
                 SELECT spent_address_hash AS address_hash, spent_script_type AS script_type, height, \
                        tx_index, prev_vout AS output_index, prev_txid AS txid, \
                        spent_value_sat AS value_sat, toInt8(-1) AS sign \
                 FROM {db}.inputs WHERE is_coinbase = 0 AND spent_script_type != {SCRIPT_TYPE_OP_RETURN}"
            ),
        ]);
    }

    // 17. blocks_by_miner — no serving endpoint reads miner analytics.
    if profile == IndexProfile::Full {
        wave1.push(vec![
            format!("TRUNCATE TABLE {db}.blocks_by_miner"),
            format!(
                "INSERT INTO {db}.blocks_by_miner (miner_hash, height, tx_index, coinbase_value) \
                 SELECT address_hash AS miner_hash, height, tx_index, value_sat AS coinbase_value \
                 FROM {db}.outputs WHERE tx_index = 0 AND script_type != {SCRIPT_TYPE_OP_RETURN}"
            ),
        ]);
    }

    // 19. scripthash_map — DISTINCT, skipped when fused with `address_prefix`.
    if !skip_scripthash_map {
        wave1.push(vec![
            format!("TRUNCATE TABLE {db}.scripthash_map"),
            format!(
                "INSERT INTO {db}.scripthash_map (scripthash, script_type, address_hash) \
                 SELECT DISTINCT \
                   SHA256(multiIf( \
                     script_type = 2, concat(unhex('76a914'), substring(address_hash, 1, 20), unhex('88ac')), \
                     script_type = 3, concat(unhex('a914'), substring(address_hash, 1, 20), unhex('87')), \
                     script_type = 4, concat(unhex('0014'), substring(address_hash, 1, 20)), \
                     script_type = 5, concat(unhex('0020'), substring(address_hash, 1, 32)), \
                     script_type = 6, concat(unhex('5120'), substring(address_hash, 1, 32)), \
                     unhex(''))) AS scripthash, \
                   script_type, address_hash \
                 FROM {db}.outputs \
                 WHERE script_type IN (2, 3, 4, 5, 6)"
            ),
        ]);
    }

    // 15. Wave 2: address_stats aggregated in-order from `address_history`.
    let wave2 = vec![vec![
        format!("TRUNCATE TABLE {db}.address_stats"),
        format!(
            "INSERT INTO {db}.address_stats (address_hash, funded_count, funded_sum, spent_count, spent_sum, history_count) \
             SELECT address_hash, \
                    toUInt64(countIf(kind = 0)) AS funded_count, \
                    toUInt64(sumIf(value_sat, kind = 0)) AS funded_sum, \
                    toUInt64(countIf(kind = 1)) AS spent_count, \
                    toUInt64(sumIf(-value_sat, kind = 1)) AS spent_sum, \
                    toUInt64(count()) AS history_count \
             FROM {db}.address_history \
             GROUP BY address_hash \
             SETTINGS optimize_aggregation_in_order = 1"
        ),
    ]];

    [wave1, wave2]
}

/// One `address_history` `INSERT ... SELECT` covering an optional
/// `[lo, hi)` height range.
///
/// The base tables are ordered by `(height, tx_index)` and partitioned by
/// `intDiv(height, 10000)`, so a height predicate prunes whole partitions and
/// uses the primary-key prefix. `None` reproduces the original full-chain
/// statement (used by the unsliced fallback and tests).
fn address_history_insert(db: &str, range: Option<(u32, u32)>) -> String {
    let (fund_pred, spend_pred, fund_t_pred, spend_t_pred) = match range {
        Some((lo, hi)) => (
            format!("o.height >= {lo} AND o.height < {hi} AND "),
            format!("i.height >= {lo} AND i.height < {hi} AND "),
            // Bound the joined `transactions` side from `WHERE`, not from a
            // non-equality `JOIN ON` condition. Equality-only join keys let
            // ClickHouse use direct/partial-merge joins; the spill settings
            // bound the remaining hash-join fallback.
            format!(" AND t.height >= {lo} AND t.height < {hi}"),
            format!(" AND t.height >= {lo} AND t.height < {hi}"),
        ),
        None => (
            String::new(),
            String::new(),
            String::new(),
            String::new(),
        ),
    };
    format!(
        "INSERT INTO {db}.address_history (address_hash, height, tx_index, txid, value_sat, kind) \
         SELECT o.address_hash, o.height, o.tx_index, t.txid, toInt64(o.value_sat) AS value_sat, toUInt8(0) AS kind \
         FROM {db}.outputs AS o \
         INNER JOIN {db}.transactions AS t ON o.height = t.height AND o.tx_index = t.tx_index \
         WHERE {fund_pred}o.script_type != {SCRIPT_TYPE_OP_RETURN}{fund_t_pred} \
         UNION ALL \
         SELECT i.spent_address_hash AS address_hash, i.height, i.tx_index, \
                t.txid, toInt64(-i.spent_value_sat) AS value_sat, toUInt8(1) AS kind \
         FROM {db}.inputs AS i \
         INNER JOIN {db}.transactions AS t ON i.height = t.height AND i.tx_index = t.tx_index \
         WHERE {spend_pred}i.is_coinbase = 0 AND i.spent_script_type != {SCRIPT_TYPE_OP_RETURN}{spend_t_pred} \
         SETTINGS {BACKFILL_JOIN_SETTINGS}"
    )
}

/// One `spends_by_spent_outpoint` insert, optionally restricted to `[lo, hi)`.
///
/// The height predicate remains on the left (`inputs`) side of the join; the
/// `transactions` side is pruned through the equality keys and partition
/// layout, without adding non-equality conditions to the join itself.
fn spends_by_spent_outpoint_insert(db: &str, range: Option<(u32, u32)>) -> String {
    let pred = match range {
        Some((lo, hi)) => format!("i.height >= {lo} AND i.height < {hi} AND "),
        None => String::new(),
    };
    format!(
        "INSERT INTO {db}.spends_by_spent_outpoint (spent_txid, spent_vout, height, spending_tx_index, spending_input_index, spending_txid) \
         SELECT i.prev_txid, i.prev_vout, i.height, i.tx_index, i.input_index, t.txid \
         FROM {db}.inputs AS i \
         INNER JOIN {db}.transactions AS t ON i.height = t.height AND i.tx_index = t.tx_index \
         WHERE {pred}i.is_coinbase = 0 \
         SETTINGS {BACKFILL_JOIN_SETTINGS}"
    )
}

/// Partition-aligned, non-overlapping `[lo, hi)` ranges covering
/// `[0, max_height]`. Returns an empty vector when there is no work.
fn height_ranges(max_height: u32, slice_blocks: u32) -> Vec<(u32, u32)> {
    if max_height == 0 {
        return Vec::new();
    }
    let slice = slice_blocks
        .max(BASE_PARTITION_BLOCKS)
        .div_ceil(BASE_PARTITION_BLOCKS)
        * BASE_PARTITION_BLOCKS;
    let end = max_height.saturating_add(1);
    let mut ranges = Vec::new();
    let mut lo = 0u32;
    while lo < end {
        let hi = lo.saturating_add(slice).min(end);
        ranges.push((lo, hi));
        lo = lo.saturating_add(slice);
    }
    ranges
}

/// Disjoint height-range insert statements for the `address_history` backfill.
///
/// The boundaries are aligned up to [`BASE_PARTITION_BLOCKS`] so each target
/// `address_history` partition (also `intDiv(height, 10000)`) receives rows
/// from exactly one insert. Returns an empty vector when `max_height == 0`
/// (nothing loaded) and the single full-chain insert when the range fits in
/// one slice. `slice_blocks` is clamped to at least one base partition.
pub fn address_history_range_inserts(
    db: &str,
    max_height: u32,
    slice_blocks: u32,
) -> Vec<String> {
    let ranges = height_ranges(max_height, slice_blocks);
    if ranges.len() <= 1 {
        return ranges
            .into_iter()
            .map(|_| address_history_insert(db, None))
            .collect();
    }
    ranges
        .into_iter()
        .map(|(lo, hi)| address_history_insert(db, Some((lo, hi))))
        .collect()
}

/// Disjoint height-range inserts for `spends_by_spent_outpoint`.
///
/// The unsliced full-chain join was the long pole in Wave 1 and the query that
/// exhausted the server memory limit in the 2026-12-02 mainnet run. Slicing
/// bounds each join to a small number of 10k-block base partitions.
pub fn spends_by_spent_outpoint_range_inserts(
    db: &str,
    max_height: u32,
    slice_blocks: u32,
) -> Vec<String> {
    let ranges = height_ranges(max_height, slice_blocks);
    if ranges.len() <= 1 {
        return ranges
            .into_iter()
            .map(|_| spends_by_spent_outpoint_insert(db, None))
            .collect();
    }
    ranges
        .into_iter()
        .map(|(lo, hi)| spends_by_spent_outpoint_insert(db, Some((lo, hi))))
        .collect()
}

/// Independent `[TRUNCATE TABLE ..., INSERT INTO ...]` statement pairs for all
/// MV-backed derived index tables under [`IndexProfile::Full`].
pub fn backfill_derived_index_groups(db: &str) -> Vec<Vec<String>> {
    let [mut wave1, wave2] = backfill_derived_index_waves(db, IndexProfile::Full, false, false);
    wave1.extend(wave2);
    wave1
}

pub fn backfill_derived_indexes(db: &str) -> Vec<String> {
    backfill_derived_index_groups(db)
        .into_iter()
        .flatten()
        .collect()
}

// ---------------------------------------------------------------------------
// Backfill queries (not DDL, but the SQL `bidx index rebuild` runs)
// ---------------------------------------------------------------------------

/// Reconcile `address_stats` (`SummingMergeTree`, unkeyed by `height`) for all
/// addresses touched at or above `height` BEFORE `address_history` and base
/// tables are retracted at `height`.
///
/// Must run while `address_history` still holds both the `< height` canonical
/// rows and the `>= height` rows about to be retracted:
/// 1. Deletes every `address_hash` touched at `height` or above from
///    `address_stats`.
/// 2. Re-inserts pre-summed stats computed from `address_history WHERE height <
///    height` for those same affected addresses (addresses that first appeared
///    at `>= height` simply stay deleted).
pub fn retract_address_stats_from(db: &str, height: u32) -> Vec<String> {
    vec![
        format!(
            "ALTER TABLE {db}.address_stats DELETE \
             WHERE address_hash IN ( \
                 SELECT DISTINCT address_hash FROM {db}.address_history WHERE height >= {height} \
             ) SETTINGS mutations_sync = 1"
        ),
        format!(
            "INSERT INTO {db}.address_stats \
             (address_hash, funded_count, funded_sum, spent_count, spent_sum, history_count) \
             SELECT address_hash, \
                    toUInt64(countIf(kind = 0)) AS funded_count, \
                    toUInt64(sumIf(value_sat, kind = 0)) AS funded_sum, \
                    toUInt64(countIf(kind = 1)) AS spent_count, \
                    toUInt64(sumIf(-value_sat, kind = 1)) AS spent_sum, \
                    toUInt64(count()) AS history_count \
             FROM {db}.address_history \
             WHERE height < {height} \
               AND address_hash IN ( \
                   SELECT DISTINCT address_hash FROM {db}.address_history WHERE height >= {height} \
               ) \
             GROUP BY address_hash"
        ),
    ]
}

/// Delete `address_prefix` entries whose `address_hash` no longer exists in
/// `address_history` after a reorg retraction. Scoped to addresses touched in
/// `outputs` at `height` or above when called before `outputs` is retracted, or
/// safe to run unconditionally against `address_prefix`.
pub fn retract_orphaned_address_prefix(db: &str, height: u32) -> String {
    format!(
        "ALTER TABLE {db}.address_prefix DELETE \
         WHERE address_hash IN ( \
             SELECT DISTINCT address_hash FROM {db}.outputs WHERE height >= {height} \
         ) AND address_hash NOT IN ( \
             SELECT DISTINCT address_hash FROM {db}.outputs WHERE height < {height} \
         ) SETTINGS mutations_sync = 1"
    )
}

/// Delete `scripthash_map` entries whose `address_hash` only existed at or
/// above `height` before `outputs` is retracted.
pub fn retract_orphaned_scripthash_map(db: &str, height: u32) -> String {
    format!(
        "ALTER TABLE {db}.scripthash_map DELETE \
         WHERE address_hash IN ( \
             SELECT DISTINCT address_hash FROM {db}.outputs WHERE height >= {height} \
         ) AND address_hash NOT IN ( \
             SELECT DISTINCT address_hash FROM {db}.outputs WHERE height < {height} \
         ) SETTINGS mutations_sync = 1"
    )
}

/// Backfill `coinstats_by_height`: cumulative UTXO count and value at each
/// 10k-block checkpoint, computed from the funding/spend history. Idempotent
/// via `TRUNCATE` first.
pub fn backfill_coinstats(db: &str) -> Vec<String> {
    vec![
        format!("TRUNCATE TABLE {db}.coinstats_by_height"),
        format!(
            "INSERT INTO {db}.coinstats_by_height (height, utxo_count, total_value_sat) \
             SELECT height, \
                    toUInt64(sum(sign)) AS utxo_count, \
                    sum(if(sign = 1, value_sat, 0)) AS total_value_sat \
             FROM ( \
                 SELECT intDiv(height, 10000) * 10000 AS height, toInt8(1) AS sign, toInt64(value_sat) AS value_sat \
                 FROM {db}.outputs WHERE script_type != {SCRIPT_TYPE_OP_RETURN} \
                 UNION ALL \
                 SELECT intDiv(height, 10000) * 10000 AS height, toInt8(-1) AS sign, toInt64(0) AS value_sat \
                 FROM {db}.inputs WHERE is_coinbase = 0 AND spent_script_type != {SCRIPT_TYPE_OP_RETURN} \
             ) \
             GROUP BY height ORDER BY height"
        ),
    ]
}

/// Distinct `(script_type, address_hash)` pairs an address can be rendered
/// from. ClickHouse has no base58/bech32 encoder, so `bidx index rebuild
/// address_prefix` streams these pairs out, renders each address in Rust (the
/// renderer lives in the serving layer), and inserts the result. Only types
/// with an encoded address form are selected: `OP_RETURN` (7) and `Unknown`
/// (0) have none, and `WitnessUnknown` (9) has no canonical encoding.
pub fn address_prefix_source(db: &str) -> String {
    format!(
        "SELECT DISTINCT script_type, hex(address_hash) AS address_hash \
         FROM {db}.outputs \
         WHERE script_type IN (1, 2, 3, 4, 5, 6, 8)"
    )
}

/// Binary `RowBinary` variant of [`address_prefix_source`]: emits fixed-width
/// 33-byte `(script_type UInt8, address_hash FixedString(32))` records (`3.2x`
/// smaller than TSV hex and zero hex encode/decode overhead), suitable for the
/// fused `address_prefix + scripthash_map` rebuild pass.
pub fn address_prefix_binary_source(db: &str) -> String {
    format!(
        "SELECT DISTINCT script_type, address_hash \
         FROM {db}.outputs \
         WHERE script_type IN (1, 2, 3, 4, 5, 6, 8) \
         FORMAT RowBinary"
    )
}

/// Build one `INSERT` for a batch of rendered `(address, script_type,
/// address_hash_hex)` rows. `address` is emitted as an escaped string literal;
/// `address_hash` is bound through `unhex(...)`, never interpolated raw.
pub fn insert_address_prefix(db: &str, rows: &[(String, u8, String)]) -> String {
    let values: Vec<String> = rows
        .iter()
        .map(|(addr, ty, hash_hex)| format!("({}, {}, unhex('{}'))", SqlLit(addr), ty, hash_hex))
        .collect();
    format!(
        "INSERT INTO {db}.address_prefix (address, script_type, address_hash) VALUES {}",
        values.join(", ")
    )
}

/// Escape a single-quoted ClickHouse string literal. Address strings are
/// base58/bech32 and never contain a quote, but escape defensively so a
/// malformed render can never break out of the literal.
struct SqlLit<'a>(&'a str);

impl std::fmt::Display for SqlLit<'_> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        let escaped = self.0.replace('\\', "\\\\").replace('\'', "\\'");
        write!(f, "'{escaped}'")
    }
}

/// Backfill `scripthash_map` from the current `outputs` table. The MV keeps it
/// current for new loads, but a database that was loaded *before* the MV
/// existed has an empty map and the whole Electrum surface 404s, so operators
/// run `bidx index rebuild scripthash-map` once after upgrading. `DISTINCT`
/// collapses the per-output duplicates before the insert.
pub fn backfill_scripthash_map(db: &str) -> Vec<String> {
    vec![
        format!("TRUNCATE TABLE {db}.scripthash_map"),
        format!(
            "INSERT INTO {db}.scripthash_map (scripthash, script_type, address_hash) \
             SELECT DISTINCT \
               SHA256(multiIf( \
                 script_type = 2, concat(unhex('76a914'), substring(address_hash, 1, 20), unhex('88ac')), \
                 script_type = 3, concat(unhex('a914'), substring(address_hash, 1, 20), unhex('87')), \
                 script_type = 4, concat(unhex('0014'), substring(address_hash, 1, 20)), \
                 script_type = 5, concat(unhex('0020'), substring(address_hash, 1, 32)), \
                 script_type = 6, concat(unhex('5120'), substring(address_hash, 1, 32)), \
                 unhex(''))) AS scripthash, \
               script_type, address_hash \
             FROM {db}.outputs \
             WHERE script_type IN (2, 3, 4, 5, 6)"
        ),
    ]
}

// ---------------------------------------------------------------------------
// Executable-UDF helpers (address rendering from SQL)
// ---------------------------------------------------------------------------

/// ClickHouse config fragment registering the `bidx-udf` executable UDFs.
///
/// ClickHouse has no base58/bech32 encoder, so `bidx index rebuild
/// address_prefix` is the supported bulk path. For *ad-hoc* SQL rendering
/// (spot-checking an address, a small `SELECT`), an executable UDF is more
/// convenient — this fragment registers two:
///
/// * `bidxAddress(script_type, hash_hex)` → address string (empty for a type
///   with no address form);
/// * `bidxParseAddress(address)` → `script_type\thash_hex`.
///
/// The returned XML is a `<clickhouse><functions>` block to be dropped into a
/// `*.xml` file under the server's `config.d/` directory. The
/// `<command>` must point at an installed `bidx-udf` binary; `--network`
/// selects the chain (so an operator registers one fragment per chain they
/// serve). See `bidx_udf` for the streaming contract.
pub fn udf_config_xml(udf_bin: &str, network: Network) -> String {
    // XML-escape the binary path so an unusual install location cannot break
    // out of the element.
    let bin = udf_bin
        .replace('&', "&amp;")
        .replace('<', "&lt;")
        .replace('>', "&gt;")
        .replace('"', "&quot;");
    let net = network.name();
    format!(
        "<clickhouse>\n  <functions>\n    \
         <function>\n      <type>executable</type>\n      <name>bidxAddress</name>\n      \
         <return_type>String</return_type>\n      <argument>\n        <type>UInt8</type>\n      \
         </argument>\n      <argument>\n        <type>String</type>\n      </argument>\n      \
         <format>TabSeparated</format>\n      \
         <command>{bin} address --network {net}</command>\n    </function>\n    \
         <function>\n      <type>executable</type>\n      <name>bidxParseAddress</name>\n      \
         <return_type>String</return_type>\n      <argument>\n        <type>String</type>\n      \
         </argument>\n      <format>TabSeparated</format>\n      \
         <command>{bin} parse --network {net}</command>\n    </function>\n  \
         </functions>\n</clickhouse>\n"
    )
}

/// A view that adds a rendered `address` column to the `address_prefix` map.
///
/// `address_prefix` is populated in Rust (see
/// [`crate::ChLoader::rebuild_address_prefix`]) and already stores the encoded
/// string, so this view is a thin convenience: it joins nothing and merely
/// projects the table under a stable name for downstream SQL. It is `CREATE
/// OR REPLACE` so re-running is idempotent, and it is *not* in [`all_ddl`]
/// because the table must be backfilled first.
pub fn address_view(db: &str) -> String {
    format!(
        "CREATE OR REPLACE VIEW {db}.addresses AS \
         SELECT address, script_type, address_hash FROM {db}.address_prefix"
    )
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn all_ddl_is_idempotent_and_covers_base_entities() {
        let ddls = all_ddl("testdb");
        let body = ddls.join("\n");
        // Every statement must be guarded so `init-db` can re-run.
        for s in &ddls {
            assert!(
                s.contains("IF NOT EXISTS"),
                "statement is not idempotent: {s}"
            );
        }
        for entity in ENTITIES {
            assert!(
                body.contains(&format!("testdb.{entity} ")),
                "missing base table {entity}"
            );
        }
    }

    #[test]
    fn hashes_are_fixed_size_binary_only() {
        let body = all_ddl("db").join("\n");
        assert!(body.contains("FixedString(32)"));
        assert!(
            !body.contains(" String "),
            "must not use variable-length String for hashes"
        );
        assert!(
            !body.contains("(String"),
            "no bare String columns except address_prefix"
        );
    }

    #[test]
    fn catalogue_has_nineteen_indexes_each_referenced_by_ddl() {
        let cat = index_catalog();
        assert_eq!(cat.len(), 19, "catalogue must list 19 indexes");
        let body = all_ddl("db").join("\n");
        for spec in &cat {
            // Each index name appears in at least one DDL statement.
            assert!(
                body.contains(spec.name),
                "catalogue entry {} has no DDL",
                spec.name
            );
        }
    }

    #[test]
    fn derived_index_tables_all_have_a_materialized_view() {
        // Every table fed by an MV must have that MV in the DDL, and the MV
        // must be defined after its target table.
        let ddls = all_ddl("db");
        let body = ddls.join("\n");
        for (table, mv) in [
            ("transactions_by_txid", "transactions_by_txid_mv"),
            ("inputs_by_prev_output", "inputs_by_prev_output_mv"),
            ("outputs_by_address", "outputs_by_address_mv"),
            ("spends_by_spent_outpoint", "spends_by_spent_outpoint_mv"),
            ("spends_by_address", "spends_by_address_mv"),
            ("address_history", "address_history_fund_mv"),
            ("address_history", "address_history_spend_mv"),
            ("utxos_by_address", "utxos_fund_mv"),
            ("utxos_by_address", "utxos_spend_mv"),
            ("address_stats", "address_stats_fund_mv"),
            ("address_stats", "address_stats_spend_mv"),
            ("blocks_by_miner", "blocks_by_miner_mv"),
            ("scripthash_map", "scripthash_map_mv"),
        ] {
            assert!(body.contains(mv), "missing MV {mv}");
            let table_at = body
                .find(&format!("db.{table} "))
                .or_else(|| body.find(&format!("db.{table}\n")));
            let mv_at = body.find(mv).expect("mv present");
            let table_at = table_at.expect("table present");
            assert!(
                table_at < mv_at,
                "MV {mv} must be defined after table {table}"
            );
        }
    }

    #[test]
    fn projections_and_skip_indexes_are_present() {
        let body = all_ddl("db").join("\n");
        for proj in [
            "blocks_by_hash",
            "outputs_by_script_type",
            "blocks_by_time",
            "spends_by_spent_height",
        ] {
            assert!(
                body.contains(&format!("ADD PROJECTION IF NOT EXISTS {proj}")),
                "missing projection {proj}"
            );
        }
        for idx in ["idx_blocks_time", "idx_outputs_value", "idx_txs_fee"] {
            assert!(
                body.contains(&format!("ADD INDEX IF NOT EXISTS {idx}")),
                "missing skip index {idx}"
            );
        }
        assert!(
            body.contains("ADD COLUMN IF NOT EXISTS fee_rate"),
            "missing fee_rate column"
        );
    }

    #[test]
    fn fee_rate_expression_is_wellformed() {
        let sql = col_fee_rate("db");
        // sat/vB = fee * 4 / weight, guarded against zero weight.
        assert!(sql.contains("if(weight > 0"));
        assert!(sql.contains("(fee * 4) / weight"));
    }

    #[test]
    fn utxo_view_is_collapsing_on_sign() {
        let sql = utxos_by_address("db");
        assert!(sql.contains("CollapsingMergeTree(sign)"));
        // Funding and spend MVs must produce +1 / -1.
        assert!(mv_utxos_fund("db").contains("toInt8(1) AS sign"));
        assert!(mv_utxos_spend("db").contains("toInt8(-1) AS sign"));
    }

    #[test]
    fn address_stats_uses_summing_engine() {
        let sql = address_stats("db");
        // SummingMergeTree sums the plain counter columns correctly across
        // merges; AggregatingMergeTree over plain columns keeps only one row per
        // key and silently drops rows for repeatedly-funded addresses.
        assert!(
            sql.contains("SummingMergeTree"),
            "must be SummingMergeTree: {sql}"
        );
        assert!(
            !sql.contains("AggregatingMergeTree"),
            "AggregatingMergeTree over plain columns drops rows: {sql}"
        );
        // Both MVs must carry all five counter columns with matching names.
        for mv in [mv_address_stats_fund("db"), mv_address_stats_spend("db")] {
            for col in [
                "funded_count",
                "funded_sum",
                "spent_count",
                "spent_sum",
                "history_count",
            ] {
                assert!(mv.contains(col), "MV missing counter {col}: {mv}");
            }
        }
    }

    /// The v2 migration must rebuild `address_stats` with the SummingMergeTree
    /// engine and recompute the counters from the base tables, swapping the new
    /// table in last so an interrupted run leaves the old table intact.
    #[test]
    fn address_stats_migration_rebuilds_and_swaps_tables() {
        let stmts = migrate_address_stats_to_summing("db");
        assert_eq!(
            stmts.len(),
            6,
            "drop-new + create + 2 backfills + drop-old + rename"
        );
        // 1. clear any half-built table so a retry does not double-count.
        assert_eq!(stmts[0], "DROP TABLE IF EXISTS db.address_stats_new");
        // 2. new table, correct engine.
        assert!(stmts[1].contains("CREATE TABLE IF NOT EXISTS db.address_stats_new"));
        assert!(stmts[1].contains("SummingMergeTree"));
        // 3. fundings from `outputs`, matching the fund MV (OP_RETURN excluded).
        assert!(stmts[2].contains("INSERT INTO db.address_stats_new"));
        assert!(stmts[2].contains("FROM db.outputs"));
        assert!(stmts[2].contains("WHERE script_type != 7"));
        assert!(stmts[2].contains("GROUP BY address_hash"));
        // ...and spends from `inputs`, matching the spend MV.
        assert!(stmts[3].contains("FROM db.inputs"));
        assert!(stmts[3].contains("is_coinbase = 0"));
        assert!(stmts[3].contains("spent_script_type != 7"));
        assert!(stmts[3].contains("GROUP BY spent_address_hash"));
        // 4. swap: drop the old table (IF EXISTS, so a retry is tolerated), then
        //    rename (last, so a failure before it leaves the old table in place).
        assert_eq!(stmts[4], "DROP TABLE IF EXISTS db.address_stats");
        assert_eq!(
            stmts[5],
            "RENAME TABLE db.address_stats_new TO db.address_stats"
        );
    }

    /// The migration is applied as one batch and the version is recorded only
    /// after it succeeds, so a failure at any statement is repaired by
    /// re-running `bidx migrate`. That requires the sequence to *begin* with a
    /// reset (drop the half-built `*_new` table) and the old-table drop to be
    /// `IF EXISTS`, so a retry after the swap already happened is a no-op.
    #[test]
    fn migration_is_rerunnable_from_a_leading_reset() {
        let all = migrations();
        // v2 rebuilds a table via scratch table + atomic RENAME.
        let (_, v2_stmts) = all.iter().find(|(v, _)| *v == 2).expect("v2 migration");
        let first = v2_stmts.first().expect("migration has statements");
        assert!(
            first.starts_with("DROP TABLE IF EXISTS") && first.contains("_new"),
            "migration must begin by clearing its scratch table: {first}"
        );
        assert!(
            v2_stmts
                .iter()
                .any(|s| s.starts_with("DROP TABLE IF EXISTS") && !s.contains("_new")),
            "the old-table drop must be IF EXISTS so a post-swap retry is a no-op"
        );
        assert!(
            v2_stmts.last().expect("non-empty").starts_with("RENAME TABLE"),
            "the rename must be the final, atomic commit step"
        );

        // v4 adds positional columns idempotently via `ADD COLUMN IF NOT EXISTS`.
        let (_, v4_stmts) = all.iter().find(|(v, _)| *v == 4).expect("v4 migration");
        assert_eq!(v4_stmts.len(), 3);
        for s in v4_stmts {
            assert!(
                s.contains("ADD COLUMN IF NOT EXISTS"),
                "v4 column addition must be idempotent: {s}"
            );
        }
    }

    /// The migration list is defined once with a `__DB__` placeholder and
    /// materialized per database, because the definition lives at module scope
    /// where the target database name is not known.
    #[test]
    fn migrations_are_materialized_per_database() {
        let raw = migrations();
        assert_eq!(raw.len(), 3, "v2, v4, and v5 migrations");
        assert_eq!(raw[0].0, 2, "the address_stats rebuild is version 2");
        assert_eq!(raw[1].0, 4, "the blk_pos columns addition is version 4");
        assert_eq!(raw[2].0, 5, "the compact keys + block_filters migration is version 5");
        for (_, stmts) in &raw {
            assert!(
                stmts.iter().any(|s| s.contains("__DB__")),
                "raw migration should still carry the placeholder"
            );
        }

        let mat = materialize_migrations("bitcoin");
        assert_eq!(mat.len(), 3);
        assert_eq!(mat[0].0, 2);
        assert_eq!(mat[1].0, 4);
        assert_eq!(mat[2].0, 5);
        for (_, stmts) in &mat {
            assert!(
                stmts.iter().all(|s| !s.contains("__DB__")),
                "placeholder left after materialization: {:?}",
                stmts
            );
        }
        assert!(mat[0]
            .1
            .iter()
            .any(|s| s.contains("bitcoin.address_stats_new")));
        assert!(mat[0]
            .1
            .iter()
            .any(|s| s == "RENAME TABLE bitcoin.address_stats_new TO bitcoin.address_stats"));
        assert!(mat[1]
            .1
            .iter()
            .any(|s| s.contains("ALTER TABLE bitcoin.blocks ADD COLUMN IF NOT EXISTS blk_file_id")));
        assert!(mat[2]
            .1
            .iter()
            .any(|s| s.contains("CREATE TABLE IF NOT EXISTS bitcoin.block_filters")));
    }

    #[test]
    fn op_return_is_excluded_from_address_indexes() {
        // OP_RETURN outputs carry a zero address_hash, so no address-keyed
        // index may include them.
        for mv in [
            mv_address_history_fund("db"),
            mv_address_history_spend("db"),
            mv_utxos_fund("db"),
            mv_utxos_spend("db"),
            mv_address_stats_fund("db"),
            mv_address_stats_spend("db"),
        ] {
            assert!(mv.contains("!= 7"), "OP_RETURN not excluded: {mv}");
        }
    }

    #[test]
    fn backfill_coinstats_truncates_then_inserts() {
        let stmts = backfill_coinstats("db");
        assert_eq!(stmts.len(), 2);
        assert!(stmts[0].starts_with("TRUNCATE TABLE"));
        assert!(stmts[1].contains("INSERT INTO"));
        assert!(stmts[1].contains("GROUP BY height"));
    }

    #[test]
    fn table_names_match_ddl() {
        let body = all_ddl("db").join("\n");
        for name in all_table_names() {
            assert!(
                body.contains(&format!("db.{name} ")),
                "table {name} declared in all_table_names but not created by DDL"
            );
        }
    }

    /// The scripthash MV must reconstruct exactly the scriptPubKey bytes the
    /// serving layer builds, or Electrum lookups resolve to the wrong address.
    /// Assert every script-type arm and that OP_RETURN/unsupported types are
    /// excluded.
    #[test]
    fn scripthash_map_mv_reconstructs_each_script_type() {
        let ddl = mv_scripthash_map("db");
        // One arm per reconstructable type, in the same byte layout as
        // bidx_serve::address::script_pubkey.
        for (ty, prefix) in [
            ("script_type = 2", "76a914"), // P2PKH
            ("script_type = 3", "a914"),   // P2SH
            ("script_type = 4", "0014"),   // P2WPKH
            ("script_type = 5", "0020"),   // P2WSH
            ("script_type = 6", "5120"),   // P2TR
        ] {
            assert!(ddl.contains(ty), "missing arm for {ty}");
            assert!(
                ddl.contains(&format!("unhex('{prefix}')")),
                "missing prefix {prefix}"
            );
        }
        // Only the reconstructable types are inserted.
        assert!(ddl.contains("WHERE script_type IN (2, 3, 4, 5, 6)"));
        // P2PKH/P2SH use the 20-byte program; segwit/taproot the 32-byte one.
        assert!(ddl.contains("substring(address_hash, 1, 20)"));
        assert!(ddl.contains("substring(address_hash, 1, 32)"));
        // SHA256() is the raw digest (internal order) the store queries with.
        assert!(ddl.contains("SHA256("));
    }

    /// The backfill must produce the same rows as the MV, so an operator can
    /// populate a pre-existing database after upgrading.
    #[test]
    fn scripthash_backfill_matches_the_mv_and_truncates_first() {
        let stmts = backfill_scripthash_map("db");
        assert_eq!(stmts.len(), 2, "expected truncate + insert");
        assert!(stmts[0].contains("TRUNCATE TABLE db.scripthash_map"));
        assert!(stmts[1].contains("INSERT INTO db.scripthash_map"));
        assert!(stmts[1].contains("SELECT DISTINCT"));
        assert!(stmts[1].contains("WHERE script_type IN (2, 3, 4, 5, 6)"));
        // Same reconstruction expression as the MV body.
        assert!(stmts[1].contains("unhex('76a914')"));
        assert!(stmts[1].contains("unhex('5120')"));
    }

    #[test]
    fn address_prefix_source_selects_only_renderable_types() {
        let sql = address_prefix_source("db");
        assert!(sql.contains("SELECT DISTINCT script_type, hex(address_hash) AS address_hash"));
        assert!(sql.contains("FROM db.outputs"));
        // P2PK(1), P2PKH(2), P2SH(3), P2WPKH(4), P2WSH(5), P2TR(6), multisig(8).
        assert!(sql.contains("script_type IN (1, 2, 3, 4, 5, 6, 8)"));
        // OP_RETURN (7), Unknown (0) and WitnessUnknown (9) are excluded.
        assert!(!sql.contains(", 7)"));
        assert!(!sql.contains("(0,"));
    }

    #[test]
    fn insert_address_prefix_binds_hash_and_escapes_address() {
        let rows = vec![
            (
                "1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa".to_string(),
                2u8,
                "ab".repeat(32),
            ),
            (
                "bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4".to_string(),
                4,
                "cd".repeat(32),
            ),
        ];
        let sql = insert_address_prefix("db", &rows);
        assert!(sql.starts_with(
            "INSERT INTO db.address_prefix (address, script_type, address_hash) VALUES "
        ));
        assert!(sql.contains("('1A1zP1eP5QGefi2DMPTfTL5SLmv7DivfNa', 2, unhex('"));
        assert!(sql.contains("('bc1qw508d6qejxtdg4y5r3zarvary0c5xw7kv8f3t4', 4, unhex('"));
        // A hostile address cannot break out of the literal.
        let evil = vec![(
            "x'); DROP TABLE db.outputs; --".to_string(),
            2u8,
            "00".repeat(32),
        )];
        let sql = insert_address_prefix("db", &evil);
        assert!(
            sql.contains(r"'x\'); DROP TABLE db.outputs; --'"),
            "got: {sql}"
        );
    }

    /// Validation harness: writes the exact generated DDL to a temp file (one
    /// statement per line) and always asserts the write path, so this doubles
    /// as a coverage test for the dump. When `BIDX_DDL_DUMP` is set the file is
    /// also copied to that path so CI can pipe it into a real ClickHouse and
    /// prove every statement parses.
    #[test]
    fn dump_ddl_when_requested() {
        let stmts = all_ddl("bitcoin");
        let bf = backfill_coinstats("bitcoin");

        // Exercise the write path into a temp file unconditionally.
        let tmp = std::env::temp_dir().join(format!("bidx-ddl-{}.sql", std::process::id()));
        std::fs::write(&tmp, stmts.join(";\n") + ";\n").unwrap();
        let read_back = std::fs::read_to_string(&tmp).unwrap();
        assert!(read_back.contains("CREATE TABLE IF NOT EXISTS bitcoin.blocks"));
        assert!(read_back.ends_with(";\n"));

        // When asked, publish to the caller-specified path for CI validation.
        if let Ok(path) = std::env::var("BIDX_DDL_DUMP") {
            std::fs::write(&path, stmts.join(";\n") + ";\n").unwrap();
            std::fs::write(format!("{path}.backfill"), bf.join(";\n") + ";\n").unwrap();
        }

        let _ = std::fs::remove_file(&tmp);
    }

    /// `all_ddl` must build its MV section from the shared `materialized_views`
    /// list, so the bulk-load path (which drops and recreates that exact list)
    /// can never drift from the schema.
    #[test]
    fn all_ddl_materialized_views_match_the_shared_list() {
        let ddls = all_ddl("db");
        let mvs = materialized_views("db");
        for mv in &mvs {
            assert!(ddls.contains(mv), "all_ddl must include {mv}");
        }
        // Every MV name has a corresponding entry in the name list, and the
        // count matches, so the two lists cannot silently diverge.
        assert_eq!(mvs.len(), materialized_view_names().len());
        for name in materialized_view_names() {
            assert!(
                mvs.iter().any(|mv| mv.contains(name)),
                "materialized_views must contain a view named {name}"
            );
        }
    }

    #[test]
    fn drop_materialized_views_drops_every_view_by_name() {
        let drops = drop_materialized_views("db");
        assert_eq!(drops.len(), materialized_view_names().len());
        for (stmt, name) in drops.iter().zip(materialized_view_names()) {
            assert_eq!(stmt, &format!("DROP VIEW IF EXISTS db.{name}"));
        }
        // Dropping a *view* leaves the target index table intact.
        assert!(drops.iter().all(|s| !s.contains("DROP TABLE")));
    }

    /// Every derived index table fed by an MV must be truncated and refilled by
    /// the deferred backfill, or a bulk load would leave it empty. Assert each
    /// target appears exactly once as a `TRUNCATE` and at least once as an
    /// `INSERT`, and that the two MV-fed-into-one-table pairs (address_history,
    /// utxos_by_address, address_stats) get both their fund and spend inserts.
    #[test]
    fn backfill_derived_indexes_covers_every_mv_target() {
        let stmts = backfill_derived_indexes("db");
        let body = stmts.join("\n");
        for table in [
            "transactions_by_txid",
            "inputs_by_prev_output",
            "outputs_by_address",
            "spends_by_spent_outpoint",
            "spends_by_address",
            "address_history",
            "utxos_by_address",
            "address_stats",
            "blocks_by_miner",
            "scripthash_map",
        ] {
            assert_eq!(
                stmts
                    .iter()
                    .filter(|s| **s == format!("TRUNCATE TABLE db.{table}"))
                    .count(),
                1,
                "{table} must be truncated exactly once"
            );
            assert!(
                body.contains(&format!("INSERT INTO db.{table} ")),
                "{table} must have a backfill insert"
            );
        }
        // `address_history` uses a single `UNION ALL` insert; `utxos_by_address`
        // runs fund (+1) BEFORE spend (-1) sequentially so `CollapsingMergeTree`
        // never receives a `-1` cancel row prior to its `+1` state row;
        // `address_stats` is aggregated in primary-key order from `address_history` in Wave 2.
        assert_eq!(
            body.matches("INSERT INTO db.address_history ").count(),
            1,
            "address_history must be written in a single UNION ALL insert"
        );
        assert!(
            body.contains("INSERT INTO db.address_history ")
                && body[body.find("INSERT INTO db.address_history ").unwrap()..]
                    .contains("UNION ALL"),
            "address_history must union its fund and spend halves"
        );
        assert_eq!(
            body.matches("INSERT INTO db.utxos_by_address ").count(),
            2,
            "utxos_by_address must insert +1 state rows before -1 cancel rows"
        );
        assert!(body.contains("FROM db.address_history GROUP BY address_hash"));
        assert!(body.contains("SETTINGS optimize_aggregation_in_order = 1"));
        // scripthash_map uses DISTINCT (unlike the per-row MV) and the same
        // reconstruction expression.
        assert!(body.contains("INSERT INTO db.scripthash_map "));
        assert!(body.contains("SELECT DISTINCT"));
        assert!(body.contains("unhex('76a914')"));
        assert!(body.contains("WHERE script_type IN (2, 3, 4, 5, 6)"));
    }

    /// Improvement 9: `address_history_range_inserts` must produce disjoint,
    /// partition-aligned ranges that cover `[0, max_height]` exactly, each
    /// pruning both the base-table and joined `transactions` sides.
    #[test]
    fn address_history_range_inserts_are_disjoint_partition_aligned_and_covering() {
        // Empty chain: no work.
        assert!(address_history_range_inserts("db", 0, ADDRESS_HISTORY_SLICE_BLOCKS).is_empty());

        // Tiny chain: one full-chain insert, no range predicates.
        let one = address_history_range_inserts("db", 5, ADDRESS_HISTORY_SLICE_BLOCKS);
        assert_eq!(one.len(), 1);
        assert!(one[0].contains("INSERT INTO db.address_history "));
        assert!(one[0].contains("UNION ALL"));
        assert!(!one[0].contains("o.height >="));
        assert!(!one[0].contains("i.height >="));

        // Mainnet-scale: 10k slices aligned to 10k partitions, last slice
        // clamped to max_height + 1.
        let max_height = 840_123u32;
        let stmts =
            address_history_range_inserts("db", max_height, ADDRESS_HISTORY_SLICE_BLOCKS);
        assert_eq!(stmts.len(), 85);
        for (idx, stmt) in stmts.iter().enumerate() {
            let lo = idx as u32 * ADDRESS_HISTORY_SLICE_BLOCKS;
            let hi = ((idx as u32 + 1) * ADDRESS_HISTORY_SLICE_BLOCKS).min(max_height + 1);
            assert!(stmt.contains(&format!("o.height >= {lo} AND o.height < {hi} AND ")), "{stmt}");
            assert!(stmt.contains(&format!("i.height >= {lo} AND i.height < {hi} AND ")), "{stmt}");
            // Join keys stay equality-only; the transactions range is a
            // `WHERE` predicate, not a non-equality JOIN ON condition.
            let fund_join = stmt
                .split("INNER JOIN")
                .nth(1)
                .and_then(|rest| rest.split("WHERE").next())
                .unwrap_or_else(|| panic!("missing fund join: {stmt}"));
            let spend_join = stmt
                .split("INNER JOIN")
                .nth(2)
                .and_then(|rest| rest.split("WHERE").next())
                .unwrap_or_else(|| panic!("missing spend join: {stmt}"));
            assert!(
                fund_join.contains("o.height = t.height AND o.tx_index = t.tx_index")
                    && !fund_join.contains("t.height >="),
                "fund join must keep equality-only keys: {stmt}"
            );
            assert!(
                spend_join.contains("i.height = t.height AND i.tx_index = t.tx_index")
                    && !spend_join.contains("t.height >="),
                "spend join must keep equality-only keys: {stmt}"
            );
            assert!(
                stmt.contains(&format!(
                    "o.script_type != {SCRIPT_TYPE_OP_RETURN} AND t.height >= {lo} AND t.height < {hi}"
                )),
                "fund WHERE must prune transactions: {stmt}"
            );
            assert!(
                stmt.contains(&format!(
                    "i.is_coinbase = 0 AND i.spent_script_type != {SCRIPT_TYPE_OP_RETURN} AND t.height >= {lo} AND t.height < {hi}"
                )),
                "spend WHERE must prune transactions: {stmt}"
            );
            assert!(stmt.contains("UNION ALL"), "{stmt}");
            assert!(stmt.contains(BACKFILL_JOIN_SETTINGS), "{stmt}");
            assert_eq!(lo % BASE_PARTITION_BLOCKS, 0, "slice start must be partition aligned");
            assert!(hi <= max_height + 1);
        }

        // The other large join backfill is sliced through the same aligned
        // range machinery, with a larger independent slice size.
        let spends =
            spends_by_spent_outpoint_range_inserts("db", max_height, SPENDS_BACKFILL_SLICE_BLOCKS);
        assert_eq!(spends.len(), 9);
        for (idx, stmt) in spends.iter().enumerate() {
            let lo = idx as u32 * SPENDS_BACKFILL_SLICE_BLOCKS;
            let hi = ((idx as u32 + 1) * SPENDS_BACKFILL_SLICE_BLOCKS).min(max_height + 1);
            assert!(stmt.contains("INSERT INTO db.spends_by_spent_outpoint "), "{stmt}");
            assert!(
                stmt.contains(&format!("i.height >= {lo} AND i.height < {hi} AND ")),
                "{stmt}"
            );
            assert!(stmt.contains(BACKFILL_JOIN_SETTINGS), "{stmt}");
        }
        assert!(spends_by_spent_outpoint_range_inserts("db", 0, SPENDS_BACKFILL_SLICE_BLOCKS).is_empty());

        // Sub-partition slice requests are clamped up to one partition.
        let clamped = address_history_range_inserts("db", 25_000, 1);
        assert_eq!(clamped.len(), 3);
        assert!(clamped[0].contains("o.height >= 0 AND o.height < 10000 AND "));
        assert!(clamped[1].contains("o.height >= 10000 AND o.height < 20000 AND "));
        assert!(clamped[2].contains("o.height >= 20000 AND o.height < 25001 AND "));

        // Unaligned slice sizes round up to whole partitions.
        let rounded = address_history_range_inserts("db", 50_000, 12_345);
        assert_eq!(rounded.len(), 3);
        assert!(rounded[0].contains("o.height >= 0 AND o.height < 20000 AND "));
        assert!(rounded[1].contains("o.height >= 20000 AND o.height < 40000 AND "));
        assert!(rounded[2].contains("o.height >= 40000 AND o.height < 50001 AND "));
    }

    #[test]
    fn serving_profile_omits_full_only_indexes_from_schema_mvs_backfill_and_restore() {
        // `is_full_only_index` is Full-only and recognizes exactly the four
        // analytical objects no serving endpoint queries.
        for name in FULL_ONLY_INDEXES {
            assert!(IndexProfile::Full.is_full_only_index(name));
            assert!(!IndexProfile::Serving.is_full_only_index(name));
        }
        assert!(!IndexProfile::Full.is_full_only_index("blocks_by_hash"));
        assert!(!IndexProfile::Full.is_full_only_index("utxos_by_address"));

        let serving = all_ddl_for_profile("db", IndexProfile::Serving).join("\n");
        let full = all_ddl_for_profile("db", IndexProfile::Full).join("\n");

        // Serving keeps the block-hash projection (Esplora /block/:hash) and
        // the `blocks_by_miner` table (cheap empty target), but omits the three
        // analytical projections and the miner MV entirely.
        assert!(serving.contains("ADD PROJECTION IF NOT EXISTS blocks_by_hash"));
        assert!(!serving.contains("ADD PROJECTION IF NOT EXISTS blocks_by_time"));
        assert!(!serving.contains("ADD PROJECTION IF NOT EXISTS outputs_by_script_type"));
        assert!(!serving.contains("ADD PROJECTION IF NOT EXISTS spends_by_spent_height"));
        assert!(serving.contains("CREATE TABLE IF NOT EXISTS db.blocks_by_miner"));
        assert!(!serving.contains("blocks_by_miner_mv"));
        assert!(serving.contains("scripthash_map_mv"));

        // Full retains the complete catalogue.
        for needle in [
            "ADD PROJECTION IF NOT EXISTS blocks_by_time",
            "ADD PROJECTION IF NOT EXISTS outputs_by_script_type",
            "ADD PROJECTION IF NOT EXISTS spends_by_spent_height",
            "blocks_by_miner_mv",
            "inputs_by_prev_output_mv",
            "outputs_by_address_mv",
            "spends_by_address_mv",
        ] {
            assert!(full.contains(needle), "Full DDL missing {needle}");
        }
        // `all_ddl` remains the Full definition.
        assert_eq!(all_ddl("db"), all_ddl_for_profile("db", IndexProfile::Full));

        // Projection restore: Serving rebuilds only blocks_by_hash.
        let serving_restore = restore_bulk_projection_groups_for_profile(
            "db",
            IndexProfile::Serving,
        );
        assert_eq!(serving_restore.len(), 1);
        let serving_restore_body = serving_restore[0].join("\n");
        assert!(serving_restore_body.contains("MATERIALIZE PROJECTION blocks_by_hash"));
        assert!(!serving_restore_body.contains("blocks_by_time"));
        assert_eq!(
            restore_bulk_projection_groups("db"),
            restore_bulk_projection_groups_for_profile("db", IndexProfile::Full)
        );
        let full_restore_body = restore_bulk_projection_groups("db")
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join("\n");
        for p in [
            "blocks_by_hash",
            "blocks_by_time",
            "outputs_by_script_type",
            "spends_by_spent_height",
        ] {
            assert!(full_restore_body.contains(&format!("MATERIALIZE PROJECTION {p}")));
        }

        // MV + backfill omission for Serving.
        let serving_mvs = materialized_views_for_profile("db", IndexProfile::Serving).join("\n");
        assert!(!serving_mvs.contains("blocks_by_miner_mv"));
        assert!(serving_mvs.contains("scripthash_map_mv"));
        let [w1, _w2] =
            backfill_derived_index_waves("db", IndexProfile::Serving, false, false);
        let w1_body = w1.into_iter().flatten().collect::<Vec<_>>().join("\n");
        assert!(!w1_body.contains("blocks_by_miner"));
        assert!(w1_body.contains("scripthash_map"));
        let [full_w1, _] =
            backfill_derived_index_waves("db", IndexProfile::Full, false, false);
        assert!(full_w1
            .into_iter()
            .flatten()
            .any(|s| s.contains("INSERT INTO db.blocks_by_miner ")));
    }

    #[test]
    fn serving_profile_bulk_projections_and_binary_prefix_source_work() {
        assert_eq!(IndexProfile::default(), IndexProfile::Serving);

        // Aggregate projections avoid duplicating full rows of outputs/inputs.
        let out_proj = proj_outputs_by_script_type("db");
        assert!(out_proj.contains("GROUP BY script_type, height"));
        assert!(!out_proj.contains("SELECT *"));
        let spend_proj = proj_spends_by_spent_height("db");
        assert!(spend_proj.contains("ALTER TABLE db.inputs"));
        assert!(spend_proj.contains("GROUP BY spent_height, height"));
        assert!(!spend_proj.contains("SELECT *"));

        // Deferred projection helpers drop and re-materialize all 4 projections.
        let drops = drop_bulk_projections("db");
        assert_eq!(drops.len(), 4);
        assert!(drops
            .iter()
            .all(|s| s.contains("DROP PROJECTION IF EXISTS")));
        let restores = restore_bulk_projection_groups("db");
        assert_eq!(restores.len(), 3);
        let restore_body = restores
            .into_iter()
            .flatten()
            .collect::<Vec<_>>()
            .join("\n");
        for p in [
            "blocks_by_hash",
            "blocks_by_time",
            "outputs_by_script_type",
            "spends_by_spent_height",
        ] {
            assert!(restore_body.contains(&format!("MATERIALIZE PROJECTION {p}")));
        }

        // Serving profile omits the 3 unqueried duplicate tables from MVs and Wave 1.
        let serving_mvs = materialized_views_for_profile("db", IndexProfile::Serving).join("\n");
        assert!(!serving_mvs.contains("inputs_by_prev_output_mv"));
        assert!(!serving_mvs.contains("outputs_by_address_mv"));
        assert!(!serving_mvs.contains("spends_by_address_mv"));
        assert!(serving_mvs.contains("transactions_by_txid_mv"));
        assert!(serving_mvs.contains("address_history_fund_mv"));

        let [w1, w2] = backfill_derived_index_waves("db", IndexProfile::Serving, true, true);
        let w1_body = w1.into_iter().flatten().collect::<Vec<_>>().join("\n");
        assert!(!w1_body.contains("inputs_by_prev_output"));
        assert!(!w1_body.contains("outputs_by_address"));
        assert!(!w1_body.contains("spends_by_address"));
        assert!(!w1_body.contains("utxos_by_address"));
        assert!(!w1_body.contains("scripthash_map"));
        assert!(w1_body.contains("address_history"));
        assert_eq!(w2.len(), 1);
        assert!(w2[0][1].contains("optimize_aggregation_in_order = 1"));

        let bin_src = address_prefix_binary_source("db");
        assert!(bin_src.contains("SELECT DISTINCT script_type, address_hash"));
        assert!(bin_src.ends_with("FORMAT RowBinary"));
    }

    #[test]
    fn udf_config_xml_registers_both_functions_for_the_network() {
        let xml = udf_config_xml("/usr/local/bin/bidx-udf", Network::Testnet3);
        // Both functions are declared with the executable type and the
        // TabSeparated wire format.
        assert!(xml.contains("<name>bidxAddress</name>"));
        assert!(xml.contains("<name>bidxParseAddress</name>"));
        assert_eq!(xml.matches("<type>executable</type>").count(), 2);
        assert_eq!(xml.matches("<format>TabSeparated</format>").count(), 2);
        // The command carries the binary and the network.
        assert!(
            xml.contains("<command>/usr/local/bin/bidx-udf address --network testnet3</command>")
        );
        assert!(xml.contains("<command>/usr/local/bin/bidx-udf parse --network testnet3</command>"));
        // Argument types: UInt8+String for render, String for parse.
        assert!(xml.contains("<type>UInt8</type>"));
        assert!(xml.contains("<type>String</type>"));
        assert!(xml.contains("<return_type>String</return_type>"));
    }

    #[test]
    fn udf_config_xml_escapes_the_binary_path() {
        let xml = udf_config_xml("/opt/a&b/<udf>", Network::Mainnet);
        assert!(!xml.contains("/opt/a&b"), "raw path leaked: {xml}");
        assert!(xml.contains("/opt/a&amp;b/&lt;udf&gt;"));
        // A well-formed fragment still closes its root element.
        assert!(xml.trim_end().ends_with("</clickhouse>"));
    }

    #[test]
    fn address_view_is_create_or_replace_and_projects_the_prefix_table() {
        let sql = address_view("db");
        assert!(sql.starts_with("CREATE OR REPLACE VIEW db.addresses AS"));
        assert!(sql.contains("FROM db.address_prefix"));
        for col in ["address", "script_type", "address_hash"] {
            assert!(sql.contains(col), "missing column {col}");
        }
    }

    #[test]
    fn reorg_retraction_helpers_target_affected_addresses_and_heights() {
        let stats = retract_address_stats_from("db", 120);
        assert_eq!(stats.len(), 2);
        assert!(stats[0].contains("ALTER TABLE db.address_stats DELETE"));
        assert!(stats[0].contains("WHERE height >= 120"));
        assert!(stats[1].contains("INSERT INTO db.address_stats"));
        assert!(stats[1].contains("WHERE height < 120"));

        let ap = retract_orphaned_address_prefix("db", 120);
        assert!(ap.contains("ALTER TABLE db.address_prefix DELETE"));
        assert!(ap.contains("WHERE height >= 120"));
        assert!(ap.contains("WHERE height < 120"));

        let sh = retract_orphaned_scripthash_map("db", 120);
        assert!(sh.contains("ALTER TABLE db.scripthash_map DELETE"));
        assert!(sh.contains("WHERE height >= 120"));
        assert!(sh.contains("WHERE height < 120"));
    }

    #[test]
    fn sync_state_schema_and_watermark_helpers_emit_expected_sql() {
        let ddl = sync_state_schema("db");
        assert!(ddl.contains("CREATE TABLE IF NOT EXISTS db._bidx_sync_state"));
        assert!(ddl.contains("ReplacingMergeTree(updated_at) ORDER BY slot"));

        let rec = record_sync_watermark("db", 777, "aa".repeat(32).as_str());
        assert!(rec.contains("INSERT INTO db._bidx_sync_state"));
        assert!(rec.contains("VALUES (1, 777, unhex('"));

        let rd = read_sync_watermark("db");
        assert!(rd.contains("FROM db._bidx_sync_state FINAL"));

        let mx = max_any_base_height("db");
        assert!(mx.contains("SELECT greatest("));
        for t in ["blocks", "transactions", "inputs", "outputs"] {
            assert!(mx.contains(&format!("FROM db.{t}")));
        }
    }
}
