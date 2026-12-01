//! Opt-in auto-start of a local ClickHouse for `bidx run` (`--start-clickhouse`).
//!
//! When ClickHouse is unreachable at daemon startup, this brings it up with
//! `docker compose up -d <service>` and polls until the server answers, so a
//! single `bidx run --start-clickhouse` can go from a cold machine to a serving
//! index. The compose file is discovered in the current directory
//! (`docker-compose.yml`/`.yaml`, `compose.yml`/`.yaml`) unless one is passed
//! explicitly.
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
/// Docker-compatible CLI to invoke; override for `podman` or a wrapper.
pub const DEFAULT_DOCKER_BIN: &str = "docker";
/// How long to wait for ClickHouse to answer after launching it.
pub const DEFAULT_START_TIMEOUT: Duration = Duration::from_secs(120);
/// Poll cadence while waiting for readiness.
pub const HEALTH_POLL_INTERVAL: Duration = Duration::from_millis(500);

/// Compose files probed in the working directory, in priority order.
const COMPOSE_FILENAMES: &[&str] = &[
    "docker-compose.yml",
    "docker-compose.yaml",
    "compose.yml",
    "compose.yaml",
];

/// Options controlling the auto-start.
#[derive(Debug, Clone)]
pub struct StartOptions {
    /// Explicit compose file; when `None`, one is discovered in the cwd.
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
            compose_file: None,
            docker_bin: DEFAULT_DOCKER_BIN.to_string(),
            service: DEFAULT_COMPOSE_SERVICE.to_string(),
            timeout: DEFAULT_START_TIMEOUT,
        }
    }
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

/// Ensure ClickHouse is reachable, launching it via `docker compose up -d` when
/// it is not. `probe` performs a single reachability check (returning `Ok(())`
/// when the server answers, `Err(detail)` otherwise). Returns `true` when it
/// actually launched the service, `false` when ClickHouse was already up.
pub fn ensure_clickhouse(
    cwd: &Path,
    probe: &mut dyn FnMut() -> Result<(), String>,
    opts: &StartOptions,
) -> Result<bool> {
    if probe().is_ok() {
        info!("ClickHouse already reachable; `--start-clickhouse` is a no-op");
        return Ok(false);
    }

    let compose_file = discover_compose_file(cwd, opts.compose_file.as_deref());
    if compose_file.is_none() {
        bail!(
            "ClickHouse is unreachable and no compose file was found in {} (looked for {}); \
             pass `--clickhouse-compose-file <path>`",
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

    let deadline = Instant::now() + opts.timeout;
    loop {
        let err = match probe() {
            Ok(()) => {
                info!("ClickHouse is ready after auto-start");
                return Ok(true);
            }
            Err(e) => e,
        };
        let remaining = deadline.saturating_duration_since(Instant::now());
        if remaining.is_zero() {
            bail!(
                "ClickHouse did not become reachable within {:?} after `{} compose up -d {}`: {err}",
                opts.timeout,
                opts.docker_bin,
                opts.service
            );
        }
        std::thread::sleep(remaining.min(HEALTH_POLL_INTERVAL));
    }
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

    /// A fake `docker`/`podman` script that optionally touches `marker` and then
    /// exits with `exit_code`.
    fn fake_docker(tag: &str, exit_code: i32, marker: Option<&Path>) -> PathBuf {
        use std::os::unix::fs::PermissionsExt;
        let path =
            std::env::temp_dir().join(format!("bidx-fake-docker-{tag}-{}", std::process::id()));
        let mut body = String::from("#!/bin/sh\n");
        if let Some(m) = marker {
            body.push_str(&format!("touch '{}'\n", m.display()));
        }
        body.push_str(&format!("exit {exit_code}\n"));
        let tmp = path.with_extension("tmp");
        std::fs::write(&tmp, body).unwrap();
        let mut perms = std::fs::metadata(&tmp).unwrap().permissions();
        perms.set_mode(0o755);
        std::fs::set_permissions(&tmp, perms).unwrap();
        std::fs::rename(&tmp, &path).unwrap();
        path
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

        // An explicit path is returned verbatim.
        let explicit = Path::new("/custom/compose.yaml");
        assert_eq!(
            discover_compose_file(&dir, Some(explicit)),
            Some(explicit.to_path_buf())
        );

        // Empty dir -> nothing; then `docker-compose.yml` is discovered.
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
        assert!(!ensure_clickhouse(&dir, &mut probe, &opts).unwrap());
        assert_eq!(calls.get(), 1, "exactly one probe when already reachable");
        assert!(
            !marker.exists(),
            "docker must not be invoked when ClickHouse is already up"
        );
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ensure_clickhouse_launches_and_waits_for_readiness() {
        let dir = tmp_dir("launch");
        let marker = dir.join("launched");
        let opts = StartOptions {
            compose_file: Some(dir.join("docker-compose.yml")),
            docker_bin: fake_docker("launch", 0, Some(&marker)).display().to_string(),
            timeout: Duration::from_secs(5),
            ..Default::default()
        };
        // The pre-check probe fails; the post-launch probe succeeds.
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
        assert!(ensure_clickhouse(&dir, &mut probe, &opts).unwrap());
        assert!(marker.exists(), "docker compose must have been invoked");
        assert_eq!(calls.get(), 2);
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn ensure_clickhouse_reports_missing_file_spawn_error_nonzero_and_timeout() {
        let dir = tmp_dir("errs");
        let dead = || Err::<(), String>("connection refused".to_string());

        // No compose file anywhere -> bail before invoking docker.
        let mut probe = dead;
        let err = ensure_clickhouse(&dir, &mut probe, &StartOptions::default()).unwrap_err();
        assert!(
            format!("{err:#}").contains("no compose file was found"),
            "got: {err:#}"
        );

        // Explicit compose file, but the docker binary is missing -> spawn error.
        let mut probe = dead;
        let opts = StartOptions {
            compose_file: Some(dir.join("docker-compose.yml")),
            docker_bin: "/nonexistent/bidx-docker-xyz".into(),
            ..Default::default()
        };
        let err = ensure_clickhouse(&dir, &mut probe, &opts).unwrap_err();
        assert!(format!("{err:#}").contains("failed to run"), "got: {err:#}");

        // docker exits non-zero -> bail.
        let mut probe = dead;
        let opts = StartOptions {
            compose_file: Some(dir.join("docker-compose.yml")),
            docker_bin: fake_docker("nonzero", 1, None).display().to_string(),
            ..Default::default()
        };
        let err = ensure_clickhouse(&dir, &mut probe, &opts).unwrap_err();
        assert!(format!("{err:#}").contains("exited with"), "got: {err:#}");

        // docker succeeds but the server never answers -> timeout.
        let mut probe = dead;
        let opts = StartOptions {
            compose_file: Some(dir.join("docker-compose.yml")),
            docker_bin: fake_docker("timeout", 0, None).display().to_string(),
            timeout: Duration::from_millis(50),
            ..Default::default()
        };
        let err = ensure_clickhouse(&dir, &mut probe, &opts).unwrap_err();
        assert!(
            format!("{err:#}").contains("did not become reachable"),
            "got: {err:#}"
        );

        let _ = std::fs::remove_dir_all(&dir);
    }
}
