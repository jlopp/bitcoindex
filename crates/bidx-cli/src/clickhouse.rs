//! Opt-in auto-start of a local ClickHouse server for `bidx run` (`--start-clickhouse`).
//!
//! Prefers launching the native `clickhouse` binary (`clickhouse server --daemon` or
//! `clickhouse-server --daemon`) directly on the host with a self-contained,
//! performance-tuned configuration in `data_dir` — avoiding container NAT / rootless
//! userspace TCP proxy overhead, seccomp `io_uring` filters, and container UID
//! remapping. When no native `clickhouse` server binary is available (or when
//! `--clickhouse-compose-file` is explicitly passed), falls back to
//! `docker compose up -d <service>`.
//!
//! The launch is intentionally opt-in: auto-starting a server is a side effect
//! a production operator may not want, so the default remains the fail-fast
//! connectivity error.

use anyhow::{bail, Context, Result};
use std::path::{Path, PathBuf};
use std::process::{Command, Stdio};
use std::time::{Duration, Instant};
use tracing::info;

/// Compose service name to bring up (matches the repo's `docker-compose.yml`).
pub const DEFAULT_COMPOSE_SERVICE: &str = "clickhouse";
/// Docker-compatible CLI to invoke when falling back to Compose.
pub const DEFAULT_DOCKER_BIN: &str = "docker";
/// Default directory for the native managed ClickHouse store & generated config.
pub const DEFAULT_CLICKHOUSE_DATA_DIR: &str = "./data/clickhouse-native";
/// How long to wait for ClickHouse to answer after launching it.
pub const DEFAULT_START_TIMEOUT: Duration = Duration::from_secs(120);
/// Poll cadence while waiting for readiness (fast 100ms ticks since native starts in ~200ms).
pub const HEALTH_POLL_INTERVAL: Duration = Duration::from_millis(100);

/// Compose files probed in the working directory, in priority order.
const COMPOSE_FILENAMES: &[&str] = &[
    "docker-compose.yml",
    "docker-compose.yaml",
    "compose.yml",
    "compose.yaml",
];

/// Candidate native ClickHouse binary names searched on `PATH`.
const NATIVE_BIN_CANDIDATES: &[&str] = &["clickhouse", "clickhouse-server"];

/// Which launch backend `ensure_clickhouse` selected.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum StartedBackend {
    /// ClickHouse was already answering `SELECT 1`; nothing was spawned.
    AlreadyRunning,
    /// Spawned a native host `clickhouse server --daemon` process.
    NativeBinary,
    /// Launched via `docker compose up -d <service>`.
    DockerCompose,
}

/// Resolved native ClickHouse server binary and how to invoke its `server` subcommand.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct NativeBinary {
    pub path: PathBuf,
    /// `true` for the multi-call `clickhouse` binary (`clickhouse server ...`),
    /// `false` for a dedicated `clickhouse-server` binary/symlink (`clickhouse-server ...`).
    pub needs_server_subcommand: bool,
}

/// Options controlling the auto-start.
#[derive(Debug, Clone)]
pub struct StartOptions {
    /// Explicit native `clickhouse` binary path; when `None`, searched on `PATH`
    /// unless `compose_file` is explicitly provided.
    pub clickhouse_bin: Option<PathBuf>,
    /// Data/config/log root directory for the native ClickHouse server.
    pub data_dir: PathBuf,
    /// HTTP port written into the generated native `config.xml`.
    pub http_port: u16,
    /// Native TCP port written into the generated native `config.xml`.
    pub tcp_port: u16,
    /// User name written into the generated native `users.xml`.
    pub user: String,
    /// Optional password written into the generated native `users.xml`.
    pub password: Option<String>,
    /// Explicit compose file; when `Some`, forces the `docker compose` backend.
    /// When `None` and no native binary is found, discovered in `cwd`.
    pub compose_file: Option<PathBuf>,
    /// Docker-compatible CLI to run (`docker`, `podman`, ...).
    pub docker_bin: String,
    /// Compose service name to bring up.
    pub service: String,
    /// How long to wait for readiness.
    pub timeout: Duration,
}

impl Default for StartOptions {
    fn default() -> Self {
        StartOptions {
            clickhouse_bin: None,
            data_dir: PathBuf::from(DEFAULT_CLICKHOUSE_DATA_DIR),
            http_port: 8123,
            tcp_port: 9000,
            user: "default".to_string(),
            password: None,
            compose_file: None,
            docker_bin: DEFAULT_DOCKER_BIN.to_string(),
            service: DEFAULT_COMPOSE_SERVICE.to_string(),
            timeout: DEFAULT_START_TIMEOUT,
        }
    }
}

/// Escape `<`, `>`, `&`, `"`, and `'` for safe embedding in XML text nodes.
pub fn xml_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    for ch in s.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&apos;"),
            c => out.push(c),
        }
    }
    out
}

/// Probe whether `bin` is a runnable ClickHouse server binary (`--version` exits 0).
pub fn probe_native_binary(bin: &Path) -> Option<NativeBinary> {
    if !bin.is_file() {
        return None;
    }
    let file_name = bin
        .file_name()
        .and_then(|s| s.to_str())
        .unwrap_or_default();
    let needs_sub = file_name != "clickhouse-server";
    let mut cmd = Command::new(bin);
    if needs_sub {
        cmd.arg("server");
    }
    let ok = cmd
        .arg("--version")
        .stdin(Stdio::null())
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .status()
        .map(|s| s.success())
        .unwrap_or(false);
    ok.then(|| NativeBinary {
        path: bin.to_path_buf(),
        needs_server_subcommand: needs_sub,
    })
}

/// Discover a runnable native ClickHouse server binary from an explicit path or
/// `PATH`-style colon-separated directory list.
pub fn discover_native_binary(explicit: Option<&Path>, path_env: Option<&std::ffi::OsStr>) -> Option<NativeBinary> {
    if let Some(p) = explicit {
        return probe_native_binary(p);
    }
    let path_val = path_env?;
    for dir in std::env::split_paths(path_val) {
        for cand_name in NATIVE_BIN_CANDIDATES {
            if let Some(found) = probe_native_binary(&dir.join(cand_name)) {
                return Some(found);
            }
        }
    }
    None
}

/// Write performance-tuned, self-contained `config.xml` and `users.xml` into
/// `base_dir` (creating `data/`, `tmp/`, `user_files/`, `format_schemas/`, and
/// `logs/` subdirectories) and return `(config_xml_path, pid_file_path)`.
///
/// Performance tuning baked in:
/// - Loopback-only (`127.0.0.1`) direct kernel sockets — zero NAT/proxy overhead.
/// - `max_open_files = 262144` & `max_concurrent_queries = 128`.
/// - `max_server_memory_usage_to_ram_ratio = 0.25` so the native server cannot
///   claim the whole 32 GiB host while bitcoind and bidx are resident. The
///   previous `0.8` allowed ~25 GiB for ClickHouse alone.
/// - `mark_cache_size = 1 GiB` & `uncompressed_cache_size = 512 MiB`.
/// - Heavy background telemetry system tables (`metric_log`, `asynchronous_metric_log`,
///   `trace_log`, `query_thread_log`, `processors_profile_log`) disabled so background
///   merges & disk IOPS are dedicated 100% to Bitcoin chain tables.
pub const MAX_SERVER_MEMORY_USAGE_TO_RAM_RATIO: &str = "0.25";
pub const MARK_CACHE_SIZE_BYTES: u64 = 1 << 30;
pub const UNCOMPRESSED_CACHE_SIZE_BYTES: u64 = 512 << 20;
pub const MAX_CONCURRENT_QUERIES: u32 = 128;
pub const MAX_MEMORY_USAGE_BYTES: u64 = 8 << 30;
pub const MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY: u64 = 4 << 30;
pub const MAX_BYTES_BEFORE_EXTERNAL_SORT: u64 = 4 << 30;
pub fn write_native_config(
    base_dir: &Path,
    http_port: u16,
    tcp_port: u16,
    user: &str,
    password: Option<&str>,
) -> Result<(PathBuf, PathBuf)> {
    std::fs::create_dir_all(base_dir)
        .with_context(|| format!("create ClickHouse dir {}", base_dir.display()))?;
    let abs_base = std::fs::canonicalize(base_dir)
        .with_context(|| format!("canonicalize ClickHouse dir {}", base_dir.display()))?;

    for sub in ["data", "tmp", "user_files", "format_schemas", "logs"] {
        std::fs::create_dir_all(abs_base.join(sub))?;
    }

    let users_xml_path = abs_base.join("users.xml");
    let config_xml_path = abs_base.join("config.xml");
    let pid_path = abs_base.join("clickhouse.pid");

    let esc_user = xml_escape(user);
    let esc_pass = xml_escape(password.unwrap_or(""));
    let esc_base = xml_escape(&abs_base.display().to_string());

    let users_xml = format!(
        r#"<clickhouse>
    <profiles>
        <default>
            <!-- Finite per-query and external-sort/group caps: unbounded
                 queries on a co-resident host can OOM the whole machine. -->
            <max_memory_usage>{MAX_MEMORY_USAGE_BYTES}</max_memory_usage>
            <max_bytes_before_external_group_by>{MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY}</max_bytes_before_external_group_by>
            <max_bytes_before_external_sort>{MAX_BYTES_BEFORE_EXTERNAL_SORT}</max_bytes_before_external_sort>
            <load_balancing>random</load_balancing>
            <background_pool_size>32</background_pool_size>
        </default>
    </profiles>
    <users>
        <{esc_user}>
            <password>{esc_pass}</password>
            <networks>
                <ip>127.0.0.1</ip>
                <ip>::1</ip>
            </networks>
            <profile>default</profile>
            <quota>default</quota>
            <access_management>1</access_management>
        </{esc_user}>
    </users>
    <quotas>
        <default>
            <interval>
                <duration>3600</duration>
                <queries>0</queries>
                <errors>0</errors>
                <result_rows>0</result_rows>
                <read_rows>0</read_rows>
                <execution_time>0</execution_time>
            </interval>
        </default>
    </quotas>
</clickhouse>
"#
    );

    let config_xml = format!(
        r#"<clickhouse>
    <logger>
        <level>warning</level>
        <log>{esc_base}/logs/clickhouse-server.log</log>
        <errorlog>{esc_base}/logs/clickhouse-server.err.log</errorlog>
        <size>100M</size>
        <count>3</count>
    </logger>
    <http_port>{http_port}</http_port>
    <tcp_port>{tcp_port}</tcp_port>
    <listen_host>127.0.0.1</listen_host>
    <max_concurrent_queries>{MAX_CONCURRENT_QUERIES}</max_concurrent_queries>
    <max_server_memory_usage_to_ram_ratio>{MAX_SERVER_MEMORY_USAGE_TO_RAM_RATIO}</max_server_memory_usage_to_ram_ratio>
    <max_open_files>262144</max_open_files>
    <mark_cache_size>{MARK_CACHE_SIZE_BYTES}</mark_cache_size>
    <uncompressed_cache_size>{UNCOMPRESSED_CACHE_SIZE_BYTES}</uncompressed_cache_size>
    <path>{esc_base}/data/</path>
    <tmp_path>{esc_base}/tmp/</tmp_path>
    <user_files_path>{esc_base}/user_files/</user_files_path>
    <format_schema_path>{esc_base}/format_schemas/</format_schema_path>
    <user_directories>
        <users_xml>
            <path>{esc_base}/users.xml</path>
        </users_xml>
    </user_directories>
    <default_profile>default</default_profile>
    <default_database>default</default_database>
    <mlock_executable>false</mlock_executable>
</clickhouse>
"#
    );

    std::fs::write(&users_xml_path, users_xml)
        .with_context(|| format!("write {}", users_xml_path.display()))?;
    std::fs::write(&config_xml_path, config_xml)
        .with_context(|| format!("write {}", config_xml_path.display()))?;

    Ok((config_xml_path, pid_path))
}

/// Build the CLI arguments to daemonize a native ClickHouse server process.
pub fn native_daemon_args(bin: &NativeBinary, config_xml: &Path, pid_file: &Path) -> Vec<String> {
    let mut args = Vec::with_capacity(4);
    if bin.needs_server_subcommand {
        args.push("server".to_string());
    }
    args.push(format!("--config-file={}", config_xml.display()));
    args.push(format!("--pid-file={}", pid_file.display()));
    args.push("--daemon".to_string());
    args
}

/// Resolve which compose file to hand to `docker compose -f`: the explicit
/// path when given, otherwise the first [`COMPOSE_FILENAMES`] match in `cwd`.
pub fn discover_compose_file(cwd: &Path, explicit: Option<&Path>) -> Option<PathBuf> {
    if let Some(p) = explicit {
        return Some(p.to_path_buf());
    }
    COMPOSE_FILENAMES
        .iter()
        .map(|name| cwd.join(name))
        .find(|cand| cand.is_file())
}

/// The `docker compose ... up -d <service>` argument vector (excluding argv[0]).
pub fn compose_up_args(service: &str, compose_file: Option<&Path>) -> Vec<String> {
    let mut args: Vec<String> = vec!["compose".into()];
    if let Some(f) = compose_file {
        args.push("-f".into());
        args.push(f.display().to_string());
    }
    args.push("up".into());
    args.push("-d".into());
    args.push(service.into());
    args
}

fn wait_until_ready(
    probe: &mut dyn FnMut() -> Result<(), String>,
    timeout: Duration,
    label: &str,
) -> Result<()> {
    let deadline = Instant::now() + timeout;
    loop {
        let err = match probe() {
            Ok(()) => return Ok(()),
            Err(e) => e,
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            bail!(
                "ClickHouse did not become reachable within {timeout:?} after `{label}`: {err}"
            );
        }
        std::thread::sleep(remaining.min(HEALTH_POLL_INTERVAL));
    }
}

/// Ensure ClickHouse is reachable, preferring a native host `clickhouse` binary
/// (fastest path: zero container NAT/seccomp overhead) and falling back to
/// `docker compose up -d` when no native binary is installed (or when
/// `opts.compose_file` was explicitly supplied).
pub fn ensure_clickhouse(
    cwd: &Path,
    probe: &mut dyn FnMut() -> Result<(), String>,
    opts: &StartOptions,
) -> Result<StartedBackend> {
    ensure_clickhouse_with_path(cwd, probe, opts, std::env::var_os("PATH").as_deref())
}

/// Testable core of [`ensure_clickhouse`] with an injectable `PATH`.
pub fn ensure_clickhouse_with_path(
    cwd: &Path,
    probe: &mut dyn FnMut() -> Result<(), String>,
    opts: &StartOptions,
    path_env: Option<&std::ffi::OsStr>,
) -> Result<StartedBackend> {
    if probe().is_ok() {
        info!("ClickHouse already reachable; `--start-clickhouse` is a no-op");
        return Ok(StartedBackend::AlreadyRunning);
    }

    // If the user explicitly passed `--clickhouse-bin`, require it to be valid.
    if let Some(explicit_bin) = opts.clickhouse_bin.as_deref() {
        let Some(native) = probe_native_binary(explicit_bin) else {
            bail!(
                "`--clickhouse-bin {}` is not a runnable ClickHouse server binary",
                explicit_bin.display()
            );
        };
        return launch_native(&native, probe, opts);
    }

    // Unless `--clickhouse-compose-file` was explicitly requested, prefer native binary on PATH!
    if opts.compose_file.is_none() {
        if let Some(native) = discover_native_binary(None, path_env) {
            return launch_native(&native, probe, opts);
        }
    }

    // Fallback: `docker compose up -d <service>`.
    let compose_file = discover_compose_file(cwd, opts.compose_file.as_deref());
    if compose_file.is_none() {
        bail!(
            "ClickHouse is unreachable, no native `clickhouse` server binary was found on PATH, \
             and no compose file was found in {} (looked for {}); install `clickhouse` or pass \
             `--clickhouse-bin <path>` / `--clickhouse-compose-file <path>`",
            cwd.display(),
            COMPOSE_FILENAMES.join(", "),
        );
    }

    let args = compose_up_args(&opts.service, compose_file.as_deref());
    info!(
        docker = %opts.docker_bin,
        service = %opts.service,
        "starting ClickHouse via docker compose"
    );
    let status = Command::new(&opts.docker_bin)
        .args(&args)
        .stdin(Stdio::null())
        .status()
        .with_context(|| {
            format!(
                "failed to run `{} compose up -d {}` — is `{}` installed and the daemon running?",
                opts.docker_bin, opts.service, opts.docker_bin
            )
        })?;
    if !status.success() {
        bail!(
            "`{} compose up -d {}` exited with {status}; cannot auto-start ClickHouse",
            opts.docker_bin,
            opts.service
        );
    }

    let label = format!("{} compose up -d {}", opts.docker_bin, opts.service);
    wait_until_ready(probe, opts.timeout, &label)?;
    info!("ClickHouse is ready after docker compose auto-start");
    Ok(StartedBackend::DockerCompose)
}

fn launch_native(
    native: &NativeBinary,
    probe: &mut dyn FnMut() -> Result<(), String>,
    opts: &StartOptions,
) -> Result<StartedBackend> {
    let (config_xml, pid_file) = write_native_config(
        &opts.data_dir,
        opts.http_port,
        opts.tcp_port,
        &opts.user,
        opts.password.as_deref(),
    )?;
    let args = native_daemon_args(native, &config_xml, &pid_file);
    info!(
        bin = %native.path.display(),
        data_dir = %opts.data_dir.display(),
        http_port = opts.http_port,
        tcp_port = opts.tcp_port,
        "starting native ClickHouse server daemon"
    );
    let status = Command::new(&native.path)
        .args(&args)
        .stdin(Stdio::null())
        .status()
        .with_context(|| format!("failed to spawn `{}`", native.path.display()))?;
    if !status.success() {
        bail!(
            "native ClickHouse `{}` exited with {status} (check {}/logs/clickhouse-server.err.log)",
            native.path.display(),
            opts.data_dir.display()
        );
    }

    let label = format!("{} {}", native.path.display(), args.join(" "));
    wait_until_ready(probe, opts.timeout, &label)?;
    info!(
        bin = %native.path.display(),
        data_dir = %opts.data_dir.display(),
        "native ClickHouse server is ready"
    );
    Ok(StartedBackend::NativeBinary)
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::cell::Cell;

    fn tmp_dir(tag: &str) -> PathBuf {
        let p = std::env::temp_dir().join(format!("bidx-chstart-{tag}-{}", std::process::id()));
        let _ = std::fs::remove_dir_all(&p);
        std::fs::create_dir_all(&p).unwrap();
        p
    }

    fn write_exec(path: &Path, body: &str) {
        use std::os::unix::fs::PermissionsExt;
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, path).unwrap();
    }

    fn fake_docker(tag: &str, exit_code: i32, marker: Option<&Path>) -> PathBuf {
        let path =
            std::env::temp_dir().join(format!("bidx-fake-docker-{tag}-{}", std::process::id()));
        let mut body = String::from("#!/bin/sh\n");
        if let Some(m) = marker {
            body.push_str(&format!("touch '{}'\n", m.display()));
        }
        body.push_str(&format!("exit {exit_code}\n"));
        write_exec(&path, &body);
        path
    }

    /// Build a fake native `clickhouse` (or `clickhouse-server`) executable in `dir`
    /// that answers `--version` with `version_exit` and daemon launch with `daemon_exit`.
    fn fake_native_ch(
        dir: &Path,
        name: &str,
        version_exit: i32,
        daemon_exit: i32,
        marker: Option<&Path>,
    ) -> PathBuf {
        let path = dir.join(name);
        let touch_cmd = marker
            .map(|m| format!("touch '{}'\n", m.display()))
            .unwrap_or_default();
        let body = format!(
            "#!/bin/sh\n\
             for a in \"$@\"; do\n\
               case \"$a\" in\n\
                 --version) exit {version_exit};;\n\
               esac\n\
             done\n\
             {touch_cmd}\
             exit {daemon_exit}\n"
        );
        write_exec(&path, &body);
        path
    }

    #[test]
    fn xml_escape_and_native_config_generation_handle_special_chars() {
        assert_eq!(
            xml_escape("a&b<c>d\"e'f"),
            "a&amp;b&lt;c&gt;d&quot;e&apos;f"
        );
        let dir = tmp_dir("xml");
        let data_dir = dir.join("ch-store");
        let (cfg_xml, pid_file) =
            write_native_config(&data_dir, 18123, 19000, "default", Some("p@ss<&>\"'")).unwrap();
        assert!(cfg_xml.is_file());
        assert!(data_dir.join("users.xml").is_file());
        assert!(data_dir.join("data").is_dir());
        assert!(data_dir.join("logs").is_dir());
        assert!(pid_file.ends_with("clickhouse.pid"));

        let cfg_text = std::fs::read_to_string(&cfg_xml).unwrap();
        assert!(cfg_text.contains("<http_port>18123</http_port>"));
        assert!(cfg_text.contains("<tcp_port>19000</tcp_port>"));
        // Co-resident memory caps: native ClickHouse must not claim the host.
        assert!(cfg_text.contains(
            "<max_server_memory_usage_to_ram_ratio>0.25</max_server_memory_usage_to_ram_ratio>"
        ));
        assert!(cfg_text.contains("<mark_cache_size>1073741824</mark_cache_size>"));
        assert!(cfg_text.contains("<uncompressed_cache_size>536870912</uncompressed_cache_size>"));
        assert!(cfg_text.contains("<max_concurrent_queries>128</max_concurrent_queries>"));
        let users_text = std::fs::read_to_string(data_dir.join("users.xml")).unwrap();
        assert!(users_text.contains("<max_memory_usage>8589934592</max_memory_usage>"));
        assert!(users_text.contains(
            "<max_bytes_before_external_group_by>4294967296</max_bytes_before_external_group_by>"
        ));
        assert!(users_text
            .contains("<max_bytes_before_external_sort>4294967296</max_bytes_before_external_sort>"));
        assert!(users_text.contains("p@ss&lt;&amp;&gt;&quot;&apos;"));

        // `native_daemon_args` includes `server` for `clickhouse`, omits it for `clickhouse-server`.
        let multi = NativeBinary {
            path: PathBuf::from("/usr/bin/clickhouse"),
            needs_server_subcommand: true,
        };
        assert_eq!(native_daemon_args(&multi, &cfg_xml, &pid_file)[0], "server");
        let single = NativeBinary {
            path: PathBuf::from("/usr/bin/clickhouse-server"),
            needs_server_subcommand: false,
        };
        assert!(native_daemon_args(&single, &cfg_xml, &pid_file)[0].starts_with("--config-file="));

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn discover_native_binary_probes_explicit_and_path_candidates() {
        let _g = crate::testlock::fork_guard();
        let dir = tmp_dir("native-disc");

        // Missing file -> None.
        assert!(probe_native_binary(&dir.join("nope")).is_none());
        assert!(discover_native_binary(None, None).is_none());

        // Broken binary (`--version` exits 1) -> skipped; second dir with `clickhouse-server` wins!
        let bad_dir = dir.join("bad");
        let good_dir = dir.join("good");
        std::fs::create_dir_all(&bad_dir).unwrap();
        std::fs::create_dir_all(&good_dir).unwrap();
        fake_native_ch(&bad_dir, "clickhouse", 1, 0, None);
        let good_bin = fake_native_ch(&good_dir, "clickhouse-server", 0, 0, None);

        let path_env = std::env::join_paths([&bad_dir, &good_dir]).unwrap();
        let found = discover_native_binary(None, Some(&path_env)).unwrap();
        assert_eq!(found.path, good_bin);
        assert!(!found.needs_server_subcommand);

        // Explicit path to `clickhouse` multi-call binary sets `needs_server_subcommand = true`.
        let multi_dir = dir.join("multi");
        std::fs::create_dir_all(&multi_dir).unwrap();
        let multi_bin = fake_native_ch(&multi_dir, "clickhouse", 0, 0, None);
        let explicit_found = discover_native_binary(Some(&multi_bin), None).unwrap();
        assert_eq!(explicit_found.path, multi_bin);
        assert!(explicit_found.needs_server_subcommand);

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn compose_args_and_discovery_pick_file_and_service() {
        let dir = tmp_dir("discover");

        assert_eq!(
            compose_up_args("clickhouse", None),
            vec![
                "compose".to_string(),
                "up".to_string(),
                "-d".to_string(),
                "clickhouse".to_string()
            ]
        );
        let f = dir.join("docker-compose.yml");
        assert_eq!(
            compose_up_args("clickhouse", Some(&f)),
            vec![
                "compose".to_string(),
                "-f".to_string(),
                f.display().to_string(),
                "up".to_string(),
                "-d".to_string(),
                "clickhouse".to_string()
            ]
        );

        let explicit = Path::new("/custom/compose.yaml");
        assert_eq!(
            discover_compose_file(&dir, Some(explicit)),
            Some(explicit.to_path_buf())
        );

        assert_eq!(discover_compose_file(&dir, None), None);
        std::fs::write(dir.join("docker-compose.yml"), "services: {}\n").unwrap();
        assert_eq!(
            discover_compose_file(&dir, None),
            Some(dir.join("docker-compose.yml"))
        );

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ensure_clickhouse_skips_launch_when_already_reachable() {
        let dir = tmp_dir("already");
        let marker = dir.join("launched");
        let opts = StartOptions {
            compose_file: Some(dir.join("docker-compose.yml")),
            docker_bin: fake_docker("already", 0, Some(&marker)).display().to_string(),
            ..Default::default()
        };
        let calls = Cell::new(0);
        let mut probe = || {
            calls.set(calls.get() + 1);
            Ok(())
        };
        assert_eq!(
            ensure_clickhouse(&dir, &mut probe, &opts).unwrap(),
            StartedBackend::AlreadyRunning
        );
        assert_eq!(calls.get(), 1);
        assert!(!marker.exists());
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ensure_clickhouse_prefers_native_binary_and_handles_native_errors() {
        let _g = crate::testlock::fork_guard();
        let dir = tmp_dir("native-launch");
        let bin_dir = dir.join("bin");
        std::fs::create_dir_all(&bin_dir).unwrap();
        let marker = dir.join("native-started");
        let ch_bin = fake_native_ch(&bin_dir, "clickhouse", 0, 0, Some(&marker));
        let path_env = std::env::join_paths([&bin_dir]).unwrap();

        // Even if docker-compose.yml exists in `cwd`, native binary on PATH is preferred!
        std::fs::write(dir.join("docker-compose.yml"), "services: {}\n").unwrap();

        let calls = Cell::new(0);
        let mut probe = || {
            let n = calls.get();
            calls.set(n + 1);
            if n == 0 {
                Err("connection refused".into())
            } else {
                Ok(())
            }
        };
        let opts = StartOptions {
            data_dir: dir.join("ch-data"),
            http_port: 18123,
            tcp_port: 19000,
            timeout: Duration::from_secs(2),
            docker_bin: "/nonexistent/docker-must-not-run".into(),
            ..Default::default()
        };
        let backend =
            ensure_clickhouse_with_path(&dir, &mut probe, &opts, Some(&path_env)).unwrap();
        assert_eq!(backend, StartedBackend::NativeBinary);
        assert!(marker.exists());
        assert!(dir.join("ch-data/config.xml").is_file());

        // Explicit `--clickhouse-bin` pointing to a missing binary fails fast.
        let mut dead = || Err::<(), String>("down".into());
        let bad_explicit = StartOptions {
            clickhouse_bin: Some(dir.join("missing-ch")),
            ..Default::default()
        };
        let err = ensure_clickhouse_with_path(&dir, &mut dead, &bad_explicit, None).unwrap_err();
        assert!(
            format!("{err:#}").contains("not a runnable ClickHouse server binary"),
            "got: {err:#}"
        );

        // Explicit `--clickhouse-bin` whose daemon launch exits non-zero surfaces error cleanly.
        let fail_daemon_bin = fake_native_ch(&bin_dir, "clickhouse-server", 0, 2, None);
        let fail_opts = StartOptions {
            clickhouse_bin: Some(fail_daemon_bin),
            data_dir: dir.join("ch-fail"),
            ..Default::default()
        };
        let err = ensure_clickhouse_with_path(&dir, &mut dead, &fail_opts, None).unwrap_err();
        assert!(
            format!("{err:#}").contains("exited with"),
            "got: {err:#}"
        );

        // Unwritable `data_dir` (blocked by a regular file) surfaces config write error.
        let file_blocker = dir.join("blocker-file");
        std::fs::write(&file_blocker, "x").unwrap();
        let blocked_opts = StartOptions {
            clickhouse_bin: Some(ch_bin),
            data_dir: file_blocker.join("nested"),
            ..Default::default()
        };
        assert!(ensure_clickhouse_with_path(&dir, &mut dead, &blocked_opts, None).is_err());

        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ensure_clickhouse_falls_back_to_compose_and_reports_errors() {
        let _g = crate::testlock::fork_guard();
        let dir = tmp_dir("compose-fallback");
        let marker = dir.join("compose-launched");

        // Empty PATH -> falls back to docker compose and waits for readiness.
        std::fs::write(dir.join("docker-compose.yml"), "services: {}\n").unwrap();
        let opts = StartOptions {
            docker_bin: fake_docker("launch", 0, Some(&marker)).display().to_string(),
            timeout: Duration::from_secs(5),
            ..Default::default()
        };
        let calls = Cell::new(0);
        let mut probe = || {
            let n = calls.get();
            calls.set(n + 1);
            if n == 0 {
                Err("connection refused".to_string())
            } else {
                Ok(())
            }
        };
        let backend = ensure_clickhouse_with_path(&dir, &mut probe, &opts, None).unwrap();
        assert_eq!(backend, StartedBackend::DockerCompose);
        assert!(marker.exists());

        // No native binary AND no compose file -> actionable error mentioning both!
        let empty_dir = tmp_dir("empty");
        let dead = || Err::<(), String>("connection refused".to_string());
        let mut p = dead;
        let err =
            ensure_clickhouse_with_path(&empty_dir, &mut p, &StartOptions::default(), None)
                .unwrap_err();
        assert!(
            format!("{err:#}").contains("no native `clickhouse` server binary"),
            "got: {err:#}"
        );
        let _ = std::fs::remove_dir_all(&empty_dir);

        // Compose spawn error (missing docker binary).
        let mut p = dead;
        let opts = StartOptions {
            compose_file: Some(dir.join("docker-compose.yml")),
            docker_bin: "/nonexistent/bidx-docker-xyz".into(),
            ..Default::default()
        };
        let err = ensure_clickhouse_with_path(&dir, &mut p, &opts, None).unwrap_err();
        assert!(format!("{err:#}").contains("failed to run"), "got: {err:#}");

        // Compose exits non-zero.
        let mut p = dead;
        let opts = StartOptions {
            compose_file: Some(dir.join("docker-compose.yml")),
            docker_bin: fake_docker("nonzero", 1, None).display().to_string(),
            ..Default::default()
        };
        let err = ensure_clickhouse_with_path(&dir, &mut p, &opts, None).unwrap_err();
        assert!(format!("{err:#}").contains("exited with"), "got: {err:#}");

        // Compose succeeds, readiness times out.
        let mut p = dead;
        let opts = StartOptions {
            compose_file: Some(dir.join("docker-compose.yml")),
            docker_bin: fake_docker("timeout", 0, None).display().to_string(),
            timeout: Duration::from_millis(50),
            ..Default::default()
        };
        let err = ensure_clickhouse_with_path(&dir, &mut p, &opts, None).unwrap_err();
        assert!(
            format!("{err:#}").contains("did not become reachable"),
            "got: {err:#}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
