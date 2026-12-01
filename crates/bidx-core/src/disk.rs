//! Disk-space accounting for the indexer's startup disk-space guard.
//!
//! Two jobs:
//!   1. Record how much disk the indexer consumes at each 100,000-height
//!      boundary, per network, so we can estimate how large the DB will be
//!      when indexing completes.
//!   2. On startup, project the final size against available free space and
//!      refuse to start if we'd run out (<10 GB free by completion).
//!
//! The checkpoint history is a plain append-only text file. The format is
//! line-based for easy inspection:
//!
//! ```text
//! # bidx disk checkpoints v1
//! network       mainnet
//! 100000        318705664
//! 200000        673185792
//! ```
//!
//! Heights are absolute block heights; the second column is the total size
//! in bytes of the indexer's disk footprint at that height (sum of the
//! directory sizes for the UTXO store + each Parquet out directory). A
//! linear regression through these checkpoints gives us the growth rate in
//! bytes/block, which is what the startup projection uses.

use std::fs;
use std::io::{BufRead, Write};
use std::path::{Path, PathBuf};

use crate::{
    BLOCK_MAGIC, BLOCK_MAGIC_REGTEST, BLOCK_MAGIC_SIGNET, BLOCK_MAGIC_TESTNET3,
    BLOCK_MAGIC_TESTNET4,
};

/// Height bucket for checkpoint recording — every 100,000 blocks.
pub const CHECKPOINT_HEIGHT_STEP: u32 = 100_000;

/// Effective checkpoint step. Reads `BIDX_DISK_CHECKPOINT_STEP` if set (used
/// only in tests to avoid having to simulate 100k blocks).
pub fn checkpoint_step() -> u32 {
    std::env::var("BIDX_DISK_CHECKPOINT_STEP")
        .ok()
        .and_then(|s| s.parse().ok())
        .unwrap_or(CHECKPOINT_HEIGHT_STEP)
}
/// Refuse startup if projected free space at completion is below this.
pub const MIN_FREE_BYTES: u64 = 10 * 1024 * 1024 * 1024; // 10 GiB

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Network {
    Mainnet,
    Testnet3,
    Testnet4,
    Signet,
    Regtest,
}

impl Network {
    pub fn name(&self) -> &'static str {
        match self {
            Network::Mainnet => "mainnet",
            Network::Testnet3 => "testnet3",
            Network::Testnet4 => "testnet4",
            Network::Signet => "signet",
            Network::Regtest => "regtest",
        }
    }

    pub fn magic_u32(&self) -> u32 {
        match self {
            Network::Mainnet => BLOCK_MAGIC,
            Network::Testnet3 => BLOCK_MAGIC_TESTNET3,
            Network::Signet => BLOCK_MAGIC_SIGNET,
            Network::Testnet4 => BLOCK_MAGIC_TESTNET4,
            Network::Regtest => BLOCK_MAGIC_REGTEST,
        }
    }

    pub fn magic_bytes(&self) -> [u8; 4] {
        self.magic_u32().to_le_bytes()
    }

    pub fn from_magic(magic: u32) -> Option<Self> {
        match magic {
            BLOCK_MAGIC => Some(Network::Mainnet),
            BLOCK_MAGIC_TESTNET3 => Some(Network::Testnet3),
            BLOCK_MAGIC_SIGNET => Some(Network::Signet),
            BLOCK_MAGIC_TESTNET4 => Some(Network::Testnet4),
            BLOCK_MAGIC_REGTEST => Some(Network::Regtest),
            _ => None,
        }
    }

    /// Bitcoin Core `getblockchaininfo.chain` string for this network.
    pub fn rpc_chain_name(&self) -> &'static str {
        match self {
            Network::Mainnet => "main",
            Network::Testnet3 => "test",
            Network::Testnet4 => "testnet4",
            Network::Signet => "signet",
            Network::Regtest => "regtest",
        }
    }

    pub fn from_rpc_chain_name(chain: &str) -> Option<Self> {
        match chain {
            "main" => Some(Network::Mainnet),
            "test" => Some(Network::Testnet3),
            "testnet4" => Some(Network::Testnet4),
            "signet" => Some(Network::Signet),
            "regtest" => Some(Network::Regtest),
            _ => None,
        }
    }

    /// Detect the network a `blocks_dir` belongs to by reading the first
    /// blk record's magic. Returns `None` if no blk file can be read.
    pub fn detect_from_blocks_dir(blocks_dir: &Path) -> Option<Self> {
        // Find the first blk*.dat file (sorted for determinism).
        let mut entries: Vec<PathBuf> = fs::read_dir(blocks_dir)
            .ok()?
            .filter_map(|e| {
                let p = e.ok()?.path();
                let name = p.file_name()?.to_str()?;
                if name.starts_with("blk") && name.ends_with(".dat") {
                    Some(p.to_path_buf())
                } else {
                    None
                }
            })
            .collect();
        entries.sort();
        let first = entries.into_iter().next()?;
        let data = fs::read(&first).ok()?;
        if data.len() < 4 {
            return None;
        }
        let magic = u32::from_le_bytes(data[..4].try_into().ok()?);
        Self::from_magic(magic)
    }
}

/// Size of a directory tree in bytes, recursive. Best-effort: ignores
/// symlinks (doesn't follow them) and any file that errors.
pub fn dir_size_bytes(path: &Path) -> u64 {
    fn inner(path: &Path) -> u64 {
        let mut total = 0u64;
        let Ok(rd) = fs::read_dir(path) else { return 0 };
        for entry in rd.flatten() {
            let Ok(ft) = entry.file_type() else { continue };
            if ft.is_symlink() {
                continue;
            }
            let p = entry.path();
            if ft.is_dir() {
                total = total.saturating_add(inner(&p));
            } else if let Ok(m) = entry.metadata() {
                total = total.saturating_add(m.len());
            }
        }
        total
    }
    if !path.exists() {
        return 0;
    }
    inner(path)
}

/// Sum of all `blk*.dat` files directly inside `blocks_dir` (the raw Bitcoin
/// blockchain payload we ingest, excluding `rev*.dat` undo logs and `index/`
/// LevelDB files). Returns `0` if `blocks_dir` does not exist or has no
/// `blk*.dat` files.
pub fn blocks_dir_chain_bytes(blocks_dir: &Path) -> u64 {
    let Ok(rd) = fs::read_dir(blocks_dir) else {
        return 0;
    };
    let mut total = 0u64;
    for entry in rd.flatten() {
        let Ok(ft) = entry.file_type() else { continue };
        if ft.is_symlink() || ft.is_dir() {
            continue;
        }
        let os_name = entry.file_name();
        let Some(name) = os_name.to_str() else {
            continue;
        };
        if name.starts_with("blk") && name.ends_with(".dat") {
            if let Ok(m) = entry.metadata() {
                total = total.saturating_add(m.len());
            }
        }
    }
    total
}

/// Filesystem device ID and free space available to unprivileged callers.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct FsStat {
    /// Device ID (`st_dev`) of the existing mount/directory ancestor, used to
    /// determine whether two output paths share the same underlying volume.
    pub dev_id: u64,
    /// Unprivileged available bytes (`f_bavail * f_bsize`).
    pub free_bytes: u64,
}

/// Query filesystem device ID and free space for `path` (walking up to the
/// nearest existing parent directory when `path` does not exist yet).
pub fn fs_stat(path: &Path) -> Option<FsStat> {
    use std::ffi::CString;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::MetadataExt;

    let mut p: &Path = path;
    loop {
        if let Ok(meta) = fs::metadata(p) {
            let s = CString::new(p.as_os_str().as_bytes()).ok()?;
            let mut b: libc::statfs = unsafe { std::mem::zeroed() };
            let r = unsafe { libc::statfs(s.as_ptr(), &mut b) };
            if r == 0 {
                let avail = b.f_bavail as u64;
                let size = b.f_bsize as u64;
                return Some(FsStat {
                    dev_id: meta.dev(),
                    free_bytes: avail.saturating_mul(size),
                });
            }
        }
        match p.parent() {
            Some(parent) => p = parent,
            None => return None,
        }
    }
}

/// Free bytes available to an unprivileged user on the filesystem containing `path`.
pub fn free_space_bytes(path: &Path) -> Option<u64> {
    fs_stat(path).map(|s| s.free_bytes)
}

/// A single recorded (height, total_bytes) checkpoint.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiskCheckpoint {
    pub height: u32,
    pub total_bytes: u64,
}

/// Read the checkpoint history for one network. Returns an empty vec if the
/// file doesn't exist yet or the network isn't recorded in it.
///
/// The file may contain checkpoints for multiple networks — only the section
/// under `network <name>` matching `net` is returned.
pub fn read_checkpoints(path: &Path, net: Network) -> Vec<DiskCheckpoint> {
    let Ok(f) = fs::File::open(path) else {
        return Vec::new();
    };
    let r = std::io::BufReader::new(f);
    let mut out = Vec::new();
    let mut cur_net: Option<String> = None;
    for line in r.lines().map_while(Result::ok) {
        let line = line.trim().to_string();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let parts: Vec<&str> = line.split_whitespace().collect();
        if parts[0] == "network" && parts.len() == 2 {
            cur_net = Some(parts[1].to_string());
            continue;
        }
        if parts.len() == 2 {
            if cur_net.as_deref() == Some(net.name()) {
                if let (Ok(h), Ok(b)) = (parts[0].parse::<u32>(), parts[1].parse::<u64>()) {
                    out.push(DiskCheckpoint {
                        height: h,
                        total_bytes: b,
                    });
                }
            }
        }
    }
    out.sort_by_key(|c| c.height);
    out
}

/// Append a checkpoint under the section `network <name>`. Creates the file
/// (with a header comment) if it doesn't exist; appends a new `network` block
/// if the network isn't recorded yet.
pub fn append_checkpoint(path: &Path, net: Network, cp: DiskCheckpoint) -> std::io::Result<()> {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent)?;
    }
    let existing = read_checkpoints(path, net);
    // Don't record the same height twice.
    if existing.iter().any(|c| c.height == cp.height) {
        return Ok(());
    }
    let section = format!("network {}", net.name());
    let has_section = !existing.is_empty()
        || fs::read_to_string(path).is_ok_and(|s| s.lines().any(|l| l.trim() == section));

    let need_header = !path.exists();
    let mut f = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(path)?;
    if need_header {
        writeln!(f, "# bidx disk checkpoints v1")?;
        writeln!(
            f,
            "# one 'network <name>' section per chain; lines are '<height> <total_bytes>'"
        )?;
    }
    if !has_section {
        writeln!(f, "{section}")?;
    }
    writeln!(f, "{} {}", cp.height, cp.total_bytes)?;
    Ok(())
}

/// Fit a simple linear regression `bytes = a + b * height` through the
/// checkpoints and return the slope (bytes per block) + intercept.
///
/// Falls back to a coarse single-segment slope when <2 points, then 0 when
/// no data. The projection is honest: it only needs to be a rough upper
/// bound to catch the "incomplete mainnet on a small disk" case early.
fn linreg(pts: &[DiskCheckpoint]) -> (f64, f64) {
    if pts.is_empty() {
        return (0.0, 0.0);
    }
    if pts.len() == 1 {
        // A single checkpoint still yields the documented "coarse single-segment
        // slope": treat it as a line through the origin, slope = bytes/height.
        // The slope slot must be divided by the height — returning the raw
        // total_bytes there (as this once did) multiplies the size by the target
        // height and makes the startup guard refuse to start on any disk.
        let p = pts[0];
        if p.height == 0 {
            return (p.total_bytes as f64, 0.0);
        }
        let b = p.total_bytes as f64 / p.height as f64;
        return (0.0, b);
    }
    let n = pts.len() as f64;
    let mut sx = 0.0f64;
    let mut sy = 0.0f64;
    let mut sxy = 0.0f64;
    let mut sxx = 0.0f64;
    for p in pts {
        let x = p.height as f64;
        let y = p.total_bytes as f64;
        sx += x;
        sy += y;
        sxy += x * y;
        sxx += x * x;
    }
    let denom = n * sxx - sx * sx;
    if denom.abs() < f64::EPSILON {
        // All points share one height (or there is no x-variance): no growth
        // rate is derivable, so project flat at the mean size. As above, the
        // mean belongs in the intercept — a slope here would multiply the size
        // by the target height.
        return (sy / n, 0.0);
    }
    let b = (n * sxy - sx * sy) / denom;
    let a = (sy - b * sx) / n;
    (a, b.max(0.0))
}

/// Project the total index size (bytes) at `target_height` using the
/// recorded checkpoint history.
pub fn projected_total_bytes(pts: &[DiskCheckpoint], target_height: u32) -> u64 {
    let (a, b) = linreg(pts);
    (a + b * target_height as f64).max(0.0) as u64
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn network_detection_mainnet() {
        // 16-byte buffer beginning with the mainnet magic.
        let mut v = vec![0u8; 16];
        v[..4].copy_from_slice(&BLOCK_MAGIC.to_le_bytes());
        let tmp = std::env::temp_dir().join(format!("bidx-disk-test-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        std::fs::write(tmp.join("blk00000.dat"), &v).unwrap();
        assert_eq!(
            Network::detect_from_blocks_dir(&tmp),
            Some(Network::Mainnet)
        );
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn from_magic_covers_all_known_networks() {
        assert_eq!(Network::from_magic(BLOCK_MAGIC), Some(Network::Mainnet));
        assert_eq!(
            Network::from_magic(BLOCK_MAGIC_TESTNET3),
            Some(Network::Testnet3)
        );
        assert_eq!(
            Network::from_magic(BLOCK_MAGIC_SIGNET),
            Some(Network::Signet)
        );
        assert_eq!(
            Network::from_magic(BLOCK_MAGIC_TESTNET4),
            Some(Network::Testnet4)
        );
        assert_eq!(
            Network::from_magic(BLOCK_MAGIC_REGTEST),
            Some(Network::Regtest)
        );
        assert_eq!(Network::from_magic(0xDEAD_BEEF), None);
    }

    #[test]
    fn detect_from_blocks_dir_returns_none_on_missing_or_garbage() {
        let empty = std::env::temp_dir().join(format!("bidx-detect-none-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&empty);
        std::fs::create_dir_all(&empty).unwrap();
        // Empty directory → None.
        assert_eq!(Network::detect_from_blocks_dir(&empty), None);
        // Garbage (too short) → None.
        std::fs::write(empty.join("blk00000.dat"), b"ab").unwrap();
        assert_eq!(Network::detect_from_blocks_dir(&empty), None);
        let _ = std::fs::remove_dir_all(&empty);
    }

    #[test]
    fn checkpoints_roundtrip_and_growth() {
        let tmp = std::env::temp_dir().join(format!("bidx-disk-ckpt-{}", std::process::id()));
        let _ = std::fs::remove_file(&tmp);
        append_checkpoint(
            &tmp,
            Network::Mainnet,
            DiskCheckpoint {
                height: 100_000,
                total_bytes: 1_000,
            },
        )
        .unwrap();
        append_checkpoint(
            &tmp,
            Network::Mainnet,
            DiskCheckpoint {
                height: 200_000,
                total_bytes: 2_000,
            },
        )
        .unwrap();
        append_checkpoint(
            &tmp,
            Network::Mainnet,
            DiskCheckpoint {
                height: 100_000,
                total_bytes: 1_000,
            },
        )
        .unwrap();
        let v = read_checkpoints(&tmp, Network::Mainnet);
        assert_eq!(v.len(), 2, "duplicate height not re-recorded");
        // Slope between the two points: 1000 bytes / 100_000 blocks = 0.01 B/blk.
        let proj = projected_total_bytes(&v, 300_000);
        assert_eq!(proj, 3_000);
        let _ = std::fs::remove_file(&tmp);
    }

    #[test]
    fn append_reuses_an_empty_section_and_adds_one_for_a_new_network() {
        let tmp = std::env::temp_dir().join(format!("bidx-disk-sect-{}", std::process::id()));
        std::fs::write(&tmp, "# header\nnetwork testnet4\n").unwrap();
        let cp = |height| DiskCheckpoint {
            height,
            total_bytes: 7,
        };
        // Section exists but holds no checkpoints: must not be written twice.
        append_checkpoint(&tmp, Network::Testnet4, cp(10)).unwrap();
        // File exists without a signet section: one is appended.
        append_checkpoint(&tmp, Network::Signet, cp(20)).unwrap();
        let body = std::fs::read_to_string(&tmp).unwrap();
        assert_eq!(
            body,
            "# header\nnetwork testnet4\n10 7\nnetwork signet\n20 7\n"
        );
        assert_eq!(read_checkpoints(&tmp, Network::Testnet4), vec![cp(10)]);
        assert_eq!(read_checkpoints(&tmp, Network::Signet), vec![cp(20)]);
        let _ = std::fs::remove_file(&tmp);
    }

    #[test]
    fn every_network_has_a_stable_name() {
        // `name()` is written into the checkpoint file and matched when reading
        // it back, so every variant must round-trip through its own string.
        for (net, want, rpc_chain) in [
            (Network::Mainnet, "mainnet", "main"),
            (Network::Testnet3, "testnet3", "test"),
            (Network::Testnet4, "testnet4", "testnet4"),
            (Network::Signet, "signet", "signet"),
            (Network::Regtest, "regtest", "regtest"),
        ] {
            assert_eq!(net.name(), want);
            assert_eq!(net.rpc_chain_name(), rpc_chain);
            assert_eq!(Network::from_rpc_chain_name(rpc_chain), Some(net));
            // And the name maps back to the same magic-derived network.
            assert_eq!(
                Network::from_magic(match net {
                    Network::Mainnet => BLOCK_MAGIC,
                    Network::Testnet3 => BLOCK_MAGIC_TESTNET3,
                    Network::Testnet4 => BLOCK_MAGIC_TESTNET4,
                    Network::Signet => BLOCK_MAGIC_SIGNET,
                    Network::Regtest => BLOCK_MAGIC_REGTEST,
                }),
                Some(net)
            );
        }
        assert_eq!(Network::from_rpc_chain_name("unknown-chain"), None);
    }

    #[test]
    fn blocks_dir_chain_bytes_counts_only_blk_dat_files_and_skips_symlinks() {
        let missing =
            std::env::temp_dir().join(format!("bidx-blkbytes-miss-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&missing);
        assert_eq!(blocks_dir_chain_bytes(&missing), 0);

        let tmp = std::env::temp_dir().join(format!("bidx-blkbytes-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(tmp.join("blk99999.dat")).unwrap(); // directory named blk*.dat ignored
        std::fs::write(tmp.join("blk00000.dat"), [0u8; 40]).unwrap();
        std::fs::write(tmp.join("blk00001.dat"), [0u8; 60]).unwrap();
        std::fs::write(tmp.join("rev00000.dat"), [0u8; 999]).unwrap(); // undo log ignored
        std::fs::write(tmp.join("xor.dat"), [0u8; 8]).unwrap();
        let _ = std::os::unix::fs::symlink(tmp.join("blk00000.dat"), tmp.join("blk00002.dat"));
        {
            use std::ffi::OsStr;
            use std::os::unix::ffi::OsStrExt;
            let _ = std::fs::write(tmp.join(OsStr::from_bytes(b"blk\xff.dat")), [0u8; 12]);
        }
        assert_eq!(blocks_dir_chain_bytes(&tmp), 100);

        // `fs_stat` reports identical device IDs for two subdirectories on the same mount.
        let s1 = fs_stat(&tmp.join("sub1/nested")).unwrap();
        let s2 = fs_stat(&tmp.join("sub2/nested")).unwrap();
        assert_eq!(s1.dev_id, s2.dev_id);
        assert!(s1.free_bytes > 0);

        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn detect_from_blocks_dir_ignores_non_blk_files() {
        // The directory walk filters out anything that is not blk*.dat; make
        // sure a present-but-irrelevant file is skipped rather than parsed.
        let tmp = std::env::temp_dir().join(format!("bidx-detect-skip-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(&tmp).unwrap();
        // A non-blk file with a valid-looking magic must be ignored.
        let mut v = vec![0u8; 16];
        v[..4].copy_from_slice(&BLOCK_MAGIC.to_le_bytes());
        std::fs::write(tmp.join("not-a-block.dat"), &v).unwrap();
        assert_eq!(Network::detect_from_blocks_dir(&tmp), None);
        // Adding a real blk file makes detection succeed despite the decoy.
        std::fs::write(tmp.join("blk00000.dat"), &v).unwrap();
        assert_eq!(
            Network::detect_from_blocks_dir(&tmp),
            Some(Network::Mainnet)
        );
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn dir_size_bytes_of_missing_path_is_zero() {
        let missing = std::env::temp_dir().join(format!("bidx-nope-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&missing);
        assert_eq!(dir_size_bytes(&missing), 0);
    }

    #[test]
    fn dir_size_bytes_sums_files_and_recurses_skipping_symlinks() {
        let tmp = std::env::temp_dir().join(format!("bidx-size-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&tmp);
        std::fs::create_dir_all(tmp.join("sub")).unwrap();
        std::fs::write(tmp.join("a.bin"), [0u8; 10]).unwrap();
        std::fs::write(tmp.join("sub/b.bin"), [0u8; 25]).unwrap();
        // A symlink must not be followed (it would double-count or loop).
        let _ = std::os::unix::fs::symlink(tmp.join("sub"), tmp.join("link"));
        assert_eq!(dir_size_bytes(&tmp), 35);
        let _ = std::fs::remove_dir_all(&tmp);
    }

    #[test]
    fn free_space_walks_up_to_an_existing_parent() {
        // A path whose parents do not exist still resolves by walking up to the
        // nearest existing directory; the result must be a real, positive size.
        let deep = std::env::temp_dir()
            .join(format!("bidx-free-{}", std::process::id()))
            .join("does/not/exist");
        let free = free_space_bytes(&deep).expect("walk-up should find a mount");
        assert!(free > 0);
    }

    #[test]
    fn free_space_returns_none_when_no_ancestor_exists() {
        // The empty path has no parent at all, so the walk terminates with no
        // successful statfs and the function reports None rather than panicking.
        assert_eq!(free_space_bytes(Path::new("")), None);
    }

    #[test]
    fn projection_handles_degenerate_checkpoint_sets() {
        // No checkpoints → zero projection.
        assert_eq!(projected_total_bytes(&[], 500_000), 0);
        // One checkpoint → coarse slope through the origin: slope = bytes/height,
        // so the projection at a target height scales linearly from zero.
        // Regression guard: the slope must be bytes/height, NOT the raw byte
        // count, or the disk guard refuses to start on any disk.
        let one = [DiskCheckpoint {
            height: 100_000,
            total_bytes: 4_242,
        }];
        assert_eq!(projected_total_bytes(&one, 200_000), 8_484);
        assert_eq!(projected_total_bytes(&one, 0), 0);
        // A single checkpoint at height 0 has no derivable slope: project flat.
        let at_zero = [DiskCheckpoint {
            height: 0,
            total_bytes: 4_242,
        }];
        assert_eq!(projected_total_bytes(&at_zero, 999_999), 4_242);
        // Two points at the same height make the regression denominator zero;
        // it must fall back to the mean instead of dividing by zero.
        let flat = [
            DiskCheckpoint {
                height: 50_000,
                total_bytes: 100,
            },
            DiskCheckpoint {
                height: 50_000,
                total_bytes: 300,
            },
        ];
        assert_eq!(projected_total_bytes(&flat, 50_000), 200);
    }

    #[test]
    fn network_magic_roundtrips_all_variants() {
        for net in [
            Network::Mainnet,
            Network::Testnet3,
            Network::Testnet4,
            Network::Signet,
            Network::Regtest,
        ] {
            let m = net.magic_u32();
            assert_eq!(Network::from_magic(m), Some(net));
            assert_eq!(u32::from_le_bytes(net.magic_bytes()), m);
        }
    }
}
