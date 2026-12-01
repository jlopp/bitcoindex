//! Core types and primitives shared across the Bitcoin indexer.

pub mod bitcoin_conf;
pub mod cursor;
pub mod disk;
pub mod filter;
pub mod hash;
pub mod mem;
pub mod script;
pub mod sys;
pub mod types;

pub use bitcoin_conf::{
    default_bitcoin_conf_path, default_bitcoin_datadir, default_rpc_port, discover_cookie_path,
    expand_tilde, network_subdir, BitcoinCoreConf, ResolvedBitcoinParams,
};
pub use cursor::Cursor;
pub use disk::{
    append_checkpoint, blocks_dir_chain_bytes, dir_size_bytes, free_space_bytes, fs_stat,
    projected_total_bytes, read_checkpoints, DiskCheckpoint, FsStat, Network,
    CHECKPOINT_HEIGHT_STEP, MIN_FREE_BYTES,
};
pub use filter::{
    addr_key64, bip158_key_from_block_hash, fast_range64, siphash24, Bip158Filter, FilterError,
    BIP158_BASIC_M, BIP158_BASIC_P,
};
pub use hash::{
    dsha256, dsha256_64_x8, dsha256_80_x8, dsha256_batch, dsha256_split3, hash160,
    merkle_root_simd, Hash32,
};
pub use mem::{
    drop_file_page_cache, plan_cache_budget, plan_memory, plan_memory_for_host, trim_allocator,
    CacheBudget, MemoryPlan,
};
pub use script::{classify_script, AddressHash, ScriptType};
pub use sys::{
    ensure_nofile_limit, find_bitcoind_pids, find_pids_in_proc, get_nofile_limits,
    is_loopback_rpc_url, NofileLimits, MIN_RECOMMENDED_NOFILE, TARGET_NOFILE_SOFT,
};
pub use types::*;
