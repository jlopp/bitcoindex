//! Host system requirement probes: open-file limits (`RLIMIT_NOFILE`) and
//! local process detection (`/proc/<pid>/comm` + `/proc/<pid>/cmdline`).
//!
//! Kept pure-first (`find_pids_in_proc`, `check_nofile_sufficient`) with thin
//! OS wrappers so every branch is 100% unit-testable without root or a real
//! `bitcoind` daemon.

use std::fs;
use std::path::Path;

/// Minimum recommended open-file descriptor soft limit (`RLIMIT_NOFILE`) for
/// `bidx`. RocksDB SST handles + Rayon `ThreadFileCache` + Parquet writers +
/// ClickHouse pipes easily exceed Linux's legacy 1,024 default during mainnet
/// compaction waves.
pub const MIN_RECOMMENDED_NOFILE: u64 = 4_096;

/// Target soft limit we attempt to raise `RLIMIT_NOFILE` to at startup (capped
/// at the kernel's `rlim_max` hard limit).
pub const TARGET_NOFILE_SOFT: u64 = 65_536;

/// Current `(soft, hard)` `RLIMIT_NOFILE` limits for this process.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct NofileLimits {
    pub soft: u64,
    pub hard: u64,
}

/// Query the process's current `(soft, hard)` `RLIMIT_NOFILE` limits.
pub fn get_nofile_limits() -> Option<NofileLimits> {
    let mut rlim = libc::rlimit {
        rlim_cur: 0,
        rlim_max: 0,
    };
    let rc = unsafe { libc::getrlimit(libc::RLIMIT_NOFILE, &mut rlim) };
    if rc == 0 {
        Some(NofileLimits {
            soft: rlim.rlim_cur as u64,
            hard: rlim.rlim_max as u64,
        })
    } else {
        // coverage-exempt: getrlimit(RLIMIT_NOFILE) cannot fail with a valid struct pointer on Linux
        None
    }
}

/// Best-effort raise of the process's soft `RLIMIT_NOFILE` toward `target`
/// (clamped to `hard` so unprivileged processes never fail with `EPERM`).
/// Returns the resulting `NofileLimits`.
pub fn ensure_nofile_limit(target: u64) -> Option<NofileLimits> {
    let cur = get_nofile_limits()?;
    let desired = target.min(cur.hard);
    if desired > cur.soft {
        let rlim = libc::rlimit {
            rlim_cur: desired as libc::rlim_t,
            rlim_max: cur.hard as libc::rlim_t,
        };
        // Best-effort: ignore setrlimit errors and re-read actual limits below.
        let _ = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &rlim) };
        get_nofile_limits()
    } else {
        Some(cur)
    }
}

/// Scan a `/proc`-shaped directory for running processes whose `comm` equals
/// `proc_name` OR whose NUL-separated `cmdline` argv[0] basename equals
/// `proc_name`. Returns sorted PIDs.
///
/// Accepting `proc_root` as a `&Path` allows unit tests to build synthetic
/// `/proc/<pid>/{comm,cmdline}` fixtures in a temp directory without needing a
/// real `bitcoind` process on the host.
pub fn find_pids_in_proc(proc_root: &Path, proc_name: &str) -> Vec<u32> {
    let Ok(rd) = fs::read_dir(proc_root) else {
        return Vec::new();
    };
    let mut pids = Vec::new();
    for entry in rd.flatten() {
        let os_name = entry.file_name();
        let Some(name_str) = os_name.to_str() else {
            continue;
        };
        let Ok(pid) = name_str.parse::<u32>() else {
            continue;
        };
        let pid_dir = entry.path();
        if matches_proc_entry(&pid_dir, proc_name) {
            pids.push(pid);
        }
    }
    pids.sort_unstable();
    pids
}

fn matches_proc_entry(pid_dir: &Path, proc_name: &str) -> bool {
    // 1. Check `/proc/<pid>/comm` (kernel task name, truncated to 15 chars;
    //    "bitcoind" is 8 chars so it always fits intact).
    if let Ok(comm) = fs::read_to_string(pid_dir.join("comm")) {
        if comm.trim() == proc_name {
            return true;
        }
    }
    // 2. Fallback: check argv[0] basename in `/proc/<pid>/cmdline` (e.g. when
    //    comm was renamed by a thread or wrapper).
    if let Ok(cmdline) = fs::read(pid_dir.join("cmdline")) {
        if let Some(arg0) = cmdline.split(|&b| b == 0).next() {
            if !arg0.is_empty() {
                if let Ok(arg0_str) = std::str::from_utf8(arg0) {
                    let base = arg0_str.rsplit('/').next().unwrap_or(arg0_str);
                    if base == proc_name {
                        return true;
                    }
                }
            }
        }
    }
    false
}

/// Return all local PIDs matching `bitcoind` in `/proc`.
pub fn find_bitcoind_pids() -> Vec<u32> {
    find_pids_in_proc(Path::new("/proc"), "bitcoind")
}

/// Returns `true` when `url` points at the local machine (`localhost`,
/// `127.0.0.0/8`, `[::1]`, or `0.0.0.0`), where a local `bitcoind` process
/// must exist in `/proc`. Remote RPC URLs cannot be checked via local `/proc`.
pub fn is_loopback_rpc_url(url: &str) -> bool {
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .unwrap_or(url);
    // Strip optional user:pass@ credentials.
    let host_port = match rest.rfind('@') {
        Some(idx) => &rest[idx + 1..],
        None => rest,
    };
    // Strip path suffix.
    let host_port = host_port.split('/').next().unwrap_or(host_port);
    let host = if let Some(bracketed) = host_port.strip_prefix('[') {
        bracketed.split(']').next().unwrap_or(bracketed)
    } else {
        host_port.split(':').next().unwrap_or(host_port)
    };
    host.eq_ignore_ascii_case("localhost")
        || host == "::1"
        || host == "0.0.0.0"
        || host.starts_with("127.")
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn nofile_limits_read_and_ensure_are_consistent() {
        let cur = get_nofile_limits().expect("RLIMIT_NOFILE readable on Linux");
        assert!(cur.soft > 0);
        assert!(cur.hard >= cur.soft);

        // Requesting a target <= current soft is a no-op and returns `cur`.
        let same = ensure_nofile_limit(cur.soft).unwrap();
        assert_eq!(same.soft, cur.soft);

        // Temporarily lower soft by 1 (if > 64) then raise it back via
        // `ensure_nofile_limit` so the `desired > cur.soft` setrlimit branch is
        // exercised deterministically without needing root.
        if cur.soft > 64 {
            let lowered = libc::rlimit {
                rlim_cur: (cur.soft - 1) as libc::rlim_t,
                rlim_max: cur.hard as libc::rlim_t,
            };
            let rc = unsafe { libc::setrlimit(libc::RLIMIT_NOFILE, &lowered) };
            assert_eq!(rc, 0);
            let raised = ensure_nofile_limit(cur.soft).unwrap();
            assert_eq!(raised.soft, cur.soft);
        }
    }

    #[test]
    fn find_pids_in_proc_matches_comm_and_cmdline_and_skips_noise() {
        let tmp = std::env::temp_dir().join(format!("bidx-proc-test-{}", std::process::id()));
        let _ = fs::remove_dir_all(&tmp);
        fs::create_dir_all(&tmp).unwrap();

        // Missing proc root returns empty.
        assert!(find_pids_in_proc(&tmp.join("missing"), "bitcoind").is_empty());

        // Non-numeric entries ("self", "meminfo") and invalid UTF-8 entries are ignored.
        fs::create_dir_all(tmp.join("self")).unwrap();
        fs::write(tmp.join("meminfo"), b"MemTotal: 1000 kB\n").unwrap();
        {
            use std::ffi::OsStr;
            use std::os::unix::ffi::OsStrExt;
            let bad = tmp.join(OsStr::from_bytes(b"bad\xffname"));
            let _ = fs::write(&bad, b"x");
        }

        // PID 101: matches via `comm`.
        fs::create_dir_all(tmp.join("101")).unwrap();
        fs::write(tmp.join("101/comm"), "bitcoind\n").unwrap();

        // PID 42: comm is a thread/wrapper name, matches via `cmdline` argv[0].
        fs::create_dir_all(tmp.join("42")).unwrap();
        fs::write(tmp.join("42/comm"), "b-init\n").unwrap();
        fs::write(
            tmp.join("42/cmdline"),
            b"/usr/local/bin/bitcoind\0-daemon\0-txindex=0\0",
        )
        .unwrap();

        // PID 200: unrelated daemon (neither comm nor cmdline matches).
        fs::create_dir_all(tmp.join("200")).unwrap();
        fs::write(tmp.join("200/comm"), "sshd\n").unwrap();
        fs::write(tmp.join("200/cmdline"), b"/usr/sbin/sshd\0-D\0").unwrap();

        // PID 201: empty cmdline + missing comm -> false.
        fs::create_dir_all(tmp.join("201")).unwrap();
        fs::write(tmp.join("201/cmdline"), b"").unwrap();

        // PID 202: non-UTF8 cmdline -> false.
        fs::create_dir_all(tmp.join("202")).unwrap();
        fs::write(tmp.join("202/cmdline"), b"\xff\xfe\0").unwrap();

        let pids = find_pids_in_proc(&tmp, "bitcoind");
        assert_eq!(pids, vec![42, 101]);

        // Also exercise the live `/proc` wrapper (`find_bitcoind_pids`): must not
        // panic whether or not `bitcoind` happens to be running on the build host.
        let _ = find_bitcoind_pids();

        let _ = fs::remove_dir_all(&tmp);
    }

    #[test]
    fn loopback_rpc_url_detection_covers_ipv4_ipv6_auth_and_remote() {
        assert!(is_loopback_rpc_url("http://127.0.0.1:8332"));
        assert!(is_loopback_rpc_url("http://127.0.1.1:18443/wallet/default"));
        assert!(is_loopback_rpc_url("https://user:pass@localhost:8332"));
        assert!(is_loopback_rpc_url("http://[::1]:8332"));
        assert!(is_loopback_rpc_url("http://0.0.0.0:8332"));
        assert!(is_loopback_rpc_url("localhost:8332"));

        assert!(!is_loopback_rpc_url("http://10.0.0.5:8332"));
        assert!(!is_loopback_rpc_url("https://btc-node.internal:8332"));
        assert!(!is_loopback_rpc_url("http://[2001:db8::1]:8332"));
    }
}
