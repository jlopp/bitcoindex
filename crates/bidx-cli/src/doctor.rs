//! `bidx doctor` — non-destructive configuration and dependency diagnostics.
//!
//! Runs the same classes of checks as daemon preflight, but reports every
//! finding instead of failing fast. Each check yields a [`CheckStatus`] and a
//! corrective hint so an operator can fix a bad host, missing blk/rev pair,
//! stale schema, or port collision before starting a multi-hour sync.
//!
//! The command never mutates chain state: it only reads config, probes
//! sockets, and runs read-only queries.

use anyhow::Result;
use bidx_core::{blocks_dir_chain_bytes, dir_size_bytes, fs_stat, Network};
use bidx_loader::{ChConfig, ChLoader};
use bidx_live::{NodeClient, RpcConfig};
use std::net::{TcpListener, ToSocketAddrs};
use std::path::{Path, PathBuf};

/// Outcome of one diagnostic check.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum CheckStatus {
    Pass,
    Warn,
    Fail,
}

impl CheckStatus {
    pub fn label(&self) -> &'static str {
        match self {
            CheckStatus::Pass => "PASS",
            CheckStatus::Warn => "WARN",
            CheckStatus::Fail => "FAIL",
        }
    }
}

/// A single named finding, optionally with the command that fixes it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Check {
    pub name: String,
    pub status: CheckStatus,
    pub detail: String,
    pub fix: Option<String>,
}

impl Check {
    fn pass(name: impl Into<String>, detail: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            status: CheckStatus::Pass,
            detail: detail.into(),
            fix: None,
        }
    }

    fn warn(name: impl Into<String>, detail: impl Into<String>, fix: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            status: CheckStatus::Warn,
            detail: detail.into(),
            fix: Some(fix.into()),
        }
    }

    fn fail(name: impl Into<String>, detail: impl Into<String>, fix: impl Into<String>) -> Self {
        Self {
            name: name.into(),
            status: CheckStatus::Fail,
            detail: detail.into(),
            fix: Some(fix.into()),
        }
    }
}

/// Aggregated doctor report.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct DoctorReport {
    pub checks: Vec<Check>,
}

impl DoctorReport {
    pub fn push(&mut self, check: Check) {
        self.checks.push(check);
    }

    pub fn failures(&self) -> usize {
        self.checks
            .iter()
            .filter(|c| c.status == CheckStatus::Fail)
            .count()
    }

    pub fn warnings(&self) -> usize {
        self.checks
            .iter()
            .filter(|c| c.status == CheckStatus::Warn)
            .count()
    }

    pub fn healthy(&self) -> bool {
        self.failures() == 0
    }

    /// Human-readable report with one line per check and a summary footer.
    pub fn render(&self) -> String {
        let mut out = String::new();
        for c in &self.checks {
            out.push_str(&format!("[{}] {}: {}", c.status.label(), c.name, c.detail));
            if let Some(fix) = &c.fix {
                out.push_str(&format!("\n       fix: {fix}"));
            }
            out.push('\n');
        }
        out.push_str(&format!(
            "{} checks: {} failed, {} warnings\n",
            self.checks.len(),
            self.failures(),
            self.warnings()
        ));
        out
    }
}

/// Inputs for a doctor run. All fields are optional so a caller can check only
/// the subsystems it has configured.
#[derive(Debug, Clone)]
pub struct DoctorConfig {
    pub blocks_dir: Option<PathBuf>,
    pub utxo_dir: Option<PathBuf>,
    pub out_dir: Option<PathBuf>,
    pub network: Network,
    pub clickhouse: Option<ChConfig>,
    pub rpc: Option<RpcConfig>,
    pub api_addr: Option<String>,
    pub metrics_addr: Option<String>,
    pub electrum_tcp_addr: Option<String>,
    pub electrum_tls_addr: Option<String>,
    pub electrum_ws_addr: Option<String>,
    pub serve_config: Option<PathBuf>,
}

impl Default for DoctorConfig {
    fn default() -> Self {
        Self {
            blocks_dir: None,
            utxo_dir: None,
            out_dir: None,
            network: Network::Mainnet,
            clickhouse: None,
            rpc: None,
            api_addr: None,
            metrics_addr: None,
            electrum_tcp_addr: None,
            electrum_tls_addr: None,
            electrum_ws_addr: None,
            serve_config: None,
        }
    }
}

/// Run every configured check and return the aggregate report.
pub fn run_doctor(cfg: &DoctorConfig) -> DoctorReport {
    let mut report = DoctorReport::default();
    report.push(check_blocks_dir(cfg.blocks_dir.as_deref(), cfg.network));
    if let Some(dir) = cfg.utxo_dir.as_deref() {
        report.push(check_utxo_dir(dir));
    }
    report.push(check_disk_headroom(cfg));
    report.push(check_nofile());
    report.push(check_memory());
    if let Some(rpc) = &cfg.rpc {
        report.push(check_rpc(rpc, cfg.network));
    }
    if let Some(ch) = &cfg.clickhouse {
        report.push(check_clickhouse(ch));
    }
    if let Some(path) = &cfg.serve_config {
        report.push(check_serve_config(path));
    }
    for (name, addr) in [
        ("api", &cfg.api_addr),
        ("metrics", &cfg.metrics_addr),
        ("electrum-tcp", &cfg.electrum_tcp_addr),
        ("electrum-tls", &cfg.electrum_tls_addr),
        ("electrum-ws", &cfg.electrum_ws_addr),
    ] {
        if let Some(addr) = addr {
            report.push(check_port_available(name, addr));
        }
    }
    report
}

/// Blocks directory: exists, has blk files, xor key handling, and rev pairing.
pub fn check_blocks_dir(dir: Option<&Path>, network: Network) -> Check {
    let name = "blocks-dir";
    let Some(dir) = dir else {
        return Check::warn(
            name,
            "no blocks directory configured",
            "pass --blocks-dir or configure bitcoin.conf",
        );
    };
    if !dir.is_dir() {
        return Check::fail(
            name,
            format!("{} is not a readable directory", dir.display()),
            "mount the Bitcoin Core blocks directory or correct --blocks-dir",
        );
    }
    let entries = match std::fs::read_dir(dir) {
        Ok(e) => e,
        Err(e) => {
            return Check::fail(
                name,
                format!("cannot read {}: {e}", dir.display()),
                "grant read permission on the blocks directory",
            )
        }
    };
    let mut blk = 0usize;
    let mut rev = 0usize;
    let mut xor = false;
    for entry in entries.flatten() {
        let fname = entry.file_name();
        let Some(s) = fname.to_str() else {
            continue;
        };
        if s.starts_with("blk") && s.ends_with(".dat") {
            blk += 1;
        } else if s.starts_with("rev") && s.ends_with(".dat") {
            rev += 1;
        } else if s == "xor.dat" {
            xor = true;
        }
    }
    if blk == 0 {
        return Check::fail(
            name,
            format!("no blk*.dat files in {}", dir.display()),
            "point --blocks-dir at Bitcoin Core's blocks directory",
        );
    }
    let key = bidx_parser::read_xor_key_from_dir(dir);
    let mut detail = format!(
        "{} blk files, {} rev files, xor.dat={}, xor_key={}",
        blk,
        rev,
        if xor { "present" } else { "absent" },
        if key.is_some() { "active" } else { "none" }
    );
    if xor && key.is_none() {
        return Check::warn(
            name,
            format!("{detail}; xor.dat is present but no usable key was read"),
            "verify xor.dat is the 8-byte obfuscation key for this datadir",
        );
    }
    if rev == 0 {
        detail.push_str("; undo data missing (rev files)");
        return Check::warn(
            name,
            detail,
            "use a non-pruned node with undo files, or run with --use-rev-files disabled",
        );
    }
    let _ = network;
    Check::pass(name, detail)
}

/// UTXO directory: either absent (fresh) or writable and unlocked.
pub fn check_utxo_dir(dir: &Path) -> Check {
    let name = "utxo-dir";
    if let Err(e) = crate::preflight::verify_dir_writable("utxo", dir) {
        return Check::fail(
            name,
            format!("{}: {e}", dir.display()),
            "choose a writable --utxo path",
        );
    }
    if let Err(e) = crate::preflight::verify_utxo_not_locked(dir) {
        return Check::fail(
            name,
            format!("{e}"),
            "stop the other bidx process using this UTXO store",
        );
    }
    let has_current = dir.join("CURRENT").is_file();
    Check::pass(
        name,
        if has_current {
            format!("{} holds an existing UTXO store",
                dir.display())
        } else {
            format!("{} is writable (new store)", dir.display())
        },
    )
}

/// Disk headroom across all configured destinations.
pub fn check_disk_headroom(cfg: &DoctorConfig) -> Check {
    let name = "disk-space";
    let mut targets: Vec<(&str, &Path)> = Vec::new();
    if let Some(d) = cfg.utxo_dir.as_deref() {
        targets.push(("utxo", d));
    }
    if let Some(d) = cfg.out_dir.as_deref() {
        targets.push(("out", d));
    }
    if targets.is_empty() {
        return Check::pass(name, "no destination directories configured");
    }
    let Some(blocks) = cfg.blocks_dir.as_deref() else {
        return Check::pass(name, "no blocks directory; skipping chain-size projection");
    };
    let chain_bytes = blocks_dir_chain_bytes(blocks);
    for (role, path) in &targets {
        if path.as_os_str().is_empty() {
            continue;
        }
        if let Err(e) = crate::preflight::verify_dir_writable(role, path) {
            return Check::fail(name, format!("{e}"), "choose a writable destination");
        }
        if fs_stat(path).is_none() {
            return Check::warn(
                name,
                format!("cannot stat {}", path.display()),
                "verify the destination filesystem is mounted",
            );
        }
        let _ = dir_size_bytes(path);
    }
    if let Err(e) = crate::preflight::check_chain_disk_space(blocks, &targets) {
        return Check::fail(
            name,
            format!("{e}"),
            "free disk space or pass --skip-disk-check",
        );
    }
    Check::pass(
        name,
        format!(
            "destinations satisfy 1.3x chain-size headroom ({} chain bytes)",
            chain_bytes
        ),
    )
}

/// Open-file-descriptor limit, using the same evaluation as preflight.
pub fn check_nofile() -> Check {
    let name = "nofile";
    if let Some(limits) = bidx_core::ensure_nofile_limit(bidx_core::TARGET_NOFILE_SOFT) {
        if let Err(e) = crate::preflight::evaluate_nofile_limits(limits) {
            return Check::fail(
                name,
                format!("{e}"),
                "raise `ulimit -n` to at least 1024 (65536 recommended)",
            );
        }
        return Check::pass(
            name,
            format!("soft={} hard={}", limits.soft, limits.hard),
        );
    }
    Check::pass(name, "rlimit query unavailable; assuming defaults")
}

/// Available RAM check (same thresholds as preflight).
pub fn check_memory() -> Check {
    let name = "memory";
    let kb = bidx_core::mem::mem_available_kb();
    if kb == 0 {
        return Check::warn(
            name,
            "could not read MemAvailable",
            "verify the host has at least 4 GiB RAM for mainnet sync",
        );
    }
    let gib = kb as f64 / (1024.0 * 1024.0);
    if kb < crate::preflight::HARD_MIN_AVAILABLE_RAM_KB {
        return Check::fail(
            name,
            format!("{gib:.2} GiB available"),
            "add RAM or reduce --block-cache-mb/--utxo-cache-mb",
        );
    }
    if kb < crate::preflight::WARN_AVAILABLE_RAM_KB {
        return Check::warn(
            name,
            format!("{gib:.2} GiB available (4 GiB recommended)"),
            "add RAM for mainnet sync; regtest/testnet are fine",
        );
    }
    Check::pass(name, format!("{gib:.2} GiB available"))
}

/// Bitcoin Core RPC reachability, network agreement, and ZMQ publications.
pub fn check_rpc(cfg: &RpcConfig, network: Network) -> Check {
    let name = "bitcoin-rpc";
    let node = match NodeClient::new(cfg.clone()) {
        Ok(n) => n,
        Err(e) => {
            return Check::fail(
                name,
                format!("cannot construct RPC client: {e}"),
                "verify --rpc-url and cookie/user credentials",
            )
        }
    };
    let info = match node.get_blockchain_info() {
        Ok(i) => i,
        Err(e) => {
            return Check::fail(
                name,
                format!("getblockchaininfo failed: {e}"),
                "start bitcoind or correct --rpc-url / --rpc-cookie",
            )
        }
    };
    if info.chain != network.rpc_chain_name() {
        return Check::fail(
            name,
            format!(
                "node chain '{}' does not match configured network '{}'",
                info.chain,
                network.rpc_chain_name()
            ),
            "point bidx at the matching bitcoind or pass --network",
        );
    }
    let zmq = node.get_zmq_notifications().unwrap_or_default();
    let has_hashblock = zmq
        .iter()
        .any(|n| n.notification_type == "pubhashblock");
    if !has_hashblock {
        return Check::warn(
            name,
            format!(
                "chain={} height={} but no pubhashblock ZMQ publisher",
                info.chain, info.blocks
            ),
            "add zmqpubhashblock=tcp://127.0.0.1:28332 to bitcoin.conf",
        );
    }
    Check::pass(
        name,
        format!(
            "chain={} height={} headers={} zmq_topics={}",
            info.chain,
            info.blocks,
            info.headers,
            zmq.len()
        ),
    )
}

/// ClickHouse connectivity and schema-version state.
pub fn check_clickhouse(cfg: &ChConfig) -> Check {
    let name = "clickhouse";
    let loader = match ChLoader::new(cfg.clone()) {
        Ok(l) => l,
        Err(e) => {
            return Check::fail(
                name,
                format!("cannot construct ClickHouse client: {e}"),
                "verify --host/--http-port and credentials",
            )
        }
    };
    if let Err(e) = loader.check_connectivity() {
        return Check::fail(
            name,
            format!("{e}"),
            "start ClickHouse or fix BIDX_CLICKHOUSE__HOST/PORT",
        );
    }
    let version = match loader.schema_version() {
        Ok(v) => v,
        Err(e) => {
            return Check::warn(
                name,
                format!("connected but schema_version query failed: {e}"),
                "run `bidx init-db` or `bidx migrate`",
            )
        }
    };
    let target = bidx_loader::schema::SCHEMA_VERSION;
    if version == 0 {
        return Check::warn(
            name,
            format!("connected; no bidx schema in database '{}'", cfg.database),
            "run `bidx init-db` to create the schema",
        );
    }
    if version < target {
        return Check::warn(
            name,
            format!("schema v{version} is behind v{target}"),
            "run `bidx migrate` (use `--migrate=check` to preview)",
        );
    }
    if version > target {
        return Check::fail(
            name,
            format!("schema v{version} is newer than this binary's v{target}"),
            "upgrade bidx to a build that understands schema v{version}",
        );
    }
    Check::pass(
        name,
        format!("connected; schema v{version} current in '{}'", cfg.database),
    )
}

/// Validate the serve TOML file if supplied.
pub fn check_serve_config(path: &Path) -> Check {
    let name = "serve-config";
    match bidx_serve::config::Config::load(Some(path)) {
        Ok(cfg) => Check::pass(
            name,
            format!(
                "{} valid (network={}, api={}, metrics={})",
                path.display(),
                cfg.network.as_str(),
                cfg.api_addr,
                cfg.metrics_addr
            ),
        ),
        Err(e) => Check::fail(
            name,
            format!("{}: {e}", path.display()),
            "fix the TOML syntax/values reported above",
        ),
    }
}

/// Check a configured bind address is currently free.
pub fn check_port_available(name: &str, addr: &str) -> Check {
    let check_name = format!("port-{name}");
    let Ok(mut addrs) = addr.to_socket_addrs() else {
        return Check::fail(
            check_name,
            format!("'{addr}' is not a valid socket address"),
            "use host:port form, e.g. 127.0.0.1:8080",
        );
    };
    let Some(sock) = addrs.next() else {
        return Check::fail(
            check_name,
            format!("'{addr}' resolved to no addresses"),
            "use an explicit IP address",
        );
    };
    match TcpListener::bind(sock) {
        Ok(listener) => {
            drop(listener);
            Check::pass(check_name, format!("{addr} is available"))
        }
        Err(e) => Check::fail(
            check_name,
            format!("{addr} is not bindable: {e}"),
            "stop the process using this port or choose another address",
        ),
    }
}

/// Build a `DoctorConfig` from the CLI's resolved values.
pub struct DoctorArgs {
    pub blocks_dir: Option<PathBuf>,
    pub utxo_dir: Option<PathBuf>,
    pub out_dir: Option<PathBuf>,
    pub network: Network,
    pub clickhouse: Option<ChConfig>,
    pub rpc: Option<RpcConfig>,
    pub api_addr: Option<String>,
    pub metrics_addr: Option<String>,
    pub electrum_tcp_addr: Option<String>,
    pub electrum_tls_addr: Option<String>,
    pub electrum_ws_addr: Option<String>,
    pub serve_config: Option<PathBuf>,
}

/// CLI entry point: run checks, print the report, and fail on hard errors.
pub fn run_doctor_cli(args: DoctorArgs) -> Result<()> {
    let report = run_doctor(&DoctorConfig {
        blocks_dir: args.blocks_dir,
        utxo_dir: args.utxo_dir,
        out_dir: args.out_dir,
        network: args.network,
        clickhouse: args.clickhouse,
        rpc: args.rpc,
        api_addr: args.api_addr,
        metrics_addr: args.metrics_addr,
        electrum_tcp_addr: args.electrum_tcp_addr,
        electrum_tls_addr: args.electrum_tls_addr,
        electrum_ws_addr: args.electrum_ws_addr,
        serve_config: args.serve_config,
    });
    print!("{}", report.render());
    if report.healthy() {
        Ok(())
    } else {
        anyhow::bail!("doctor found {} failing check(s)", report.failures())
    }
}

/// Convenience constructor for the common `RpcConfig` shape.
pub fn rpc_config(url: String, cookie: Option<PathBuf>, user: Option<String>, password: Option<String>) -> RpcConfig {
    RpcConfig {
        url,
        cookie_path: cookie,
        user,
        password,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::io::Write;

    fn temp_dir(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!(
            "bidx-doctor-{tag}-{}-{}",
            std::process::id(),
            std::time::SystemTime::now()
                .duration_since(std::time::UNIX_EPOCH)
                .unwrap()
                .as_nanos()
        ));
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    #[test]
    fn report_counts_and_render_failures_and_warnings() {
        let mut r = DoctorReport::default();
        assert!(r.healthy());
        r.push(Check::pass("a", "ok"));
        r.push(Check::warn("b", "careful", "do x"));
        r.push(Check::fail("c", "broken", "do y"));
        assert_eq!(r.failures(), 1);
        assert_eq!(r.warnings(), 1);
        assert!(!r.healthy());
        let text = r.render();
        assert!(text.contains("[PASS] a: ok"));
        assert!(text.contains("[WARN] b: careful\n       fix: do x"));
        assert!(text.contains("[FAIL] c: broken\n       fix: do y"));
        assert!(text.contains("3 checks: 1 failed, 1 warnings"));
    }

    #[test]
    fn blocks_dir_reports_missing_empty_xor_and_rev_states() {
        let net = Network::Regtest;
        let missing = check_blocks_dir(Some(Path::new("/no/such/bidx/blocks")), net);
        assert_eq!(missing.status, CheckStatus::Fail);
        assert!(check_blocks_dir(None, net).status == CheckStatus::Warn);

        let empty = temp_dir("empty");
        let c = check_blocks_dir(Some(&empty), net);
        assert_eq!(c.status, CheckStatus::Fail);
        assert!(c.detail.contains("no blk*.dat"));

        // blk without rev -> warning.
        std::fs::write(empty.join("blk00000.dat"), [0u8; 16]).unwrap();
        let c = check_blocks_dir(Some(&empty), net);
        assert_eq!(c.status, CheckStatus::Warn);
        assert!(c.detail.contains("undo data missing"));

        // blk + rev -> pass.
        std::fs::write(empty.join("rev00000.dat"), [0u8; 16]).unwrap();
        let c = check_blocks_dir(Some(&empty), net);
        assert_eq!(c.status, CheckStatus::Pass);
        assert!(c.detail.contains("1 blk files, 1 rev files"));

        // xor.dat with a zero/invalid key -> warning.
        std::fs::write(empty.join("xor.dat"), []).unwrap();
        let c = check_blocks_dir(Some(&empty), net);
        assert_eq!(c.status, CheckStatus::Warn);
        assert!(c.detail.contains("xor.dat"));
        let _ = std::fs::remove_dir_all(&empty);
    }

    #[test]
    fn utxo_dir_detects_writable_and_locked_states() {
        let dir = temp_dir("utxo");
        let c = check_utxo_dir(&dir);
        assert_eq!(c.status, CheckStatus::Pass);
        assert!(c.detail.contains("new store"));
        std::fs::write(dir.join("CURRENT"), b"x").unwrap();
        let c = check_utxo_dir(&dir);
        assert!(c.detail.contains("existing UTXO store"));
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn disk_headroom_skips_without_targets_or_blocks() {
        let cfg = DoctorConfig::default();
        assert_eq!(check_disk_headroom(&cfg).status, CheckStatus::Pass);
        let cfg = DoctorConfig {
            utxo_dir: Some(temp_dir("disk-no-blocks")),
            ..Default::default()
        };
        let c = check_disk_headroom(&cfg);
        assert_eq!(c.status, CheckStatus::Pass);
        assert!(c.detail.contains("skipping"));
    }

    #[test]
    fn disk_headroom_passes_for_tiny_fixture() {
        let dir = temp_dir("disk");
        let blocks = dir.join("blocks");
        std::fs::create_dir_all(&blocks).unwrap();
        std::fs::write(blocks.join("blk00000.dat"), [0u8; 128]).unwrap();
        let cfg = DoctorConfig {
            blocks_dir: Some(blocks),
            utxo_dir: Some(dir.join("utxo")),
            out_dir: Some(dir.join("out")),
            ..Default::default()
        };
        let c = check_disk_headroom(&cfg);
        assert_eq!(c.status, CheckStatus::Pass, "{:?}", c);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn nofile_and_memory_checks_return_known_status() {
        let n = check_nofile();
        assert!(matches!(n.status, CheckStatus::Pass | CheckStatus::Fail));
        let m = check_memory();
        assert!(matches!(
            m.status,
            CheckStatus::Pass | CheckStatus::Warn | CheckStatus::Fail
        ));
    }

    #[test]
    fn rpc_check_reports_unreachable_node() {
        let cfg = RpcConfig {
            url: "http://127.0.0.1:1".into(),
            cookie_path: None,
            user: Some("u".into()),
            password: Some("p".into()),
        };
        let c = check_rpc(&cfg, Network::Regtest);
        assert_eq!(c.status, CheckStatus::Fail);
        assert!(c.fix.is_some());
    }

    #[test]
    fn clickhouse_check_reports_unreachable_server() {
        let cfg = ChConfig {
            host: "127.0.0.1".into(),
            port: 1,
            http_port: Some(1),
            user: "default".into(),
            password: None,
            database: "bitcoin".into(),
            secure: false,
        };
        let c = check_clickhouse(&cfg);
        assert_eq!(c.status, CheckStatus::Fail);
        assert!(c.detail.contains("127.0.0.1") || c.detail.contains("cannot"));
    }

    #[test]
    fn serve_config_check_accepts_valid_and_rejects_missing() {
        let dir = temp_dir("cfg");
        let path = dir.join("bidx.toml");
        let mut f = std::fs::File::create(&path).unwrap();
        writeln!(f, "api_addr = \"127.0.0.1:18080\"").unwrap();
        writeln!(f, "metrics_addr = \"127.0.0.1:19100\"").unwrap();
        let c = check_serve_config(&path);
        assert_eq!(c.status, CheckStatus::Pass, "{:?}", c);
        let c = check_serve_config(&dir.join("missing.toml"));
        assert_eq!(c.status, CheckStatus::Fail);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn port_check_binds_ephemeral_and_rejects_bad_address() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let c = check_port_available("test", &addr.to_string());
        assert_eq!(c.status, CheckStatus::Fail);
        drop(listener);
        let c = check_port_available("test", &addr.to_string());
        assert_eq!(c.status, CheckStatus::Pass);
        assert_eq!(
            check_port_available("bad", "not-an-addr").status,
            CheckStatus::Fail
        );
    }

    #[test]
    fn rpc_config_helper_preserves_fields() {
        let cfg = rpc_config(
            "http://localhost:8332".into(),
            Some(PathBuf::from("/cookie")),
            Some("u".into()),
            Some("p".into()),
        );
        assert_eq!(cfg.url, "http://localhost:8332");
        assert_eq!(cfg.cookie_path, Some(PathBuf::from("/cookie")));
        assert_eq!(cfg.user.as_deref(), Some("u"));
        assert_eq!(cfg.password.as_deref(), Some("p"));
    }
}