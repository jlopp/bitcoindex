//! Raw blk*.dat reading, header-pass chain reconstruction, and full block parsing.

pub mod blkfile;
pub mod chain;
pub mod revfile;
pub mod tx;

pub use blkfile::{read_xor_key_from_dir, scan_blk_headers, BlkFile, BlkRecord};
pub use chain::{build_chain_index, ChainBuildStats};
pub use revfile::{
    apply_rev_undo_to_block, build_rev_height_index, discover_rev_files, encode_rev_record,
    RevCoin, RevError, RevFile, RevRecordLoc,
};
pub use tx::{
    parse_block_full, parse_block_full_into, parse_block_full_opts, parse_raw_tx, FullBlock,
    ParseOptions, ParsedTx,
};
