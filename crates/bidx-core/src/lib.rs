//! Core types and primitives shared across the Bitcoin indexer.

pub mod cursor;
pub mod disk;
pub mod hash;
pub mod mem;
pub mod script;
pub mod sys;
pub mod types;

pub use cursor::Cursor;
pub use disk::{
    append_checkpoint, blocks_dir_chain_bytes, dir_size_bytes, free_space_bytes, fs_stat,
    projected_total_bytes, read_checkpoints, DiskCheckpoint, FsStat, Network,
    CHECKPOINT_HEIGHT_STEP, MIN_FREE_BYTES,
};
pub use hash::{dsha256, hash160, Hash32};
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
