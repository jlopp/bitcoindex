//! `bidx serve` — run the REST + Electrum JSON-RPC + metrics service.
//!
//! [`build_service`] assembles the service from configuration with no socket
//! I/O (and is unit-tested); [`run_serve`] adds the listener loop and the
//! periodic health refresh.

use anyhow::{Context, Result};
use bidx_serve::config::Config;
use bidx_serve::health::Health;
use bidx_serve::metrics::Metrics;
use bidx_serve::server::{serve, serve_until, ServerOptions};
use bidx_serve::service::Service;
use bidx_serve::shutdown::{self, Shutdown};
use bidx_serve::store::{ChHttpTransport, Store};
use std::path::PathBuf;
use std::sync::Arc;
use std::time::Duration;

pub struct ServeArgs {
    /// Optional TOML config file; `BIDX_*` env vars override it.
    pub config: Option<PathBuf>,
}

/// Assemble a `Service` from configuration. No sockets are opened here, so
/// this is directly testable.
pub fn build_service(cfg: Config) -> Result<Arc<Service>> {
    cfg.validate().map_err(|e| anyhow::anyhow!("{e}"))?;
    let ch = &cfg.clickhouse;
    let Ok(transport) = ChHttpTransport::with_endpoints(
        &ch.scheme,
        &ch.hosts(),
        ch.http_port,
        &ch.user,
        ch.password.clone(),
        &ch.database,
        ch.timeout_secs,
    ) else {
        // coverage-exempt — `cfg.validate()` above already rejected empty hosts and invalid schemes, and `Client::builder().build()` only fails on OS RNG/TLS fault.
        anyhow::bail!("failed to initialise ClickHouse HTTP transport");
    };
    tracing::info!(endpoints = ?transport.endpoint_urls(), "clickhouse transport");
    let store = Arc::new(Store::new(Box::new(transport), ch.database.clone()));
    let tenants: Vec<&str> = cfg.auth.keys.iter().map(|k| k.name.as_str()).collect();
    let metrics = Arc::new(Metrics::with_tenants(&tenants));
    let health = Arc::new(Health::new());
    Ok(Arc::new(Service::new(
        store,
        Arc::new(cfg),
        metrics,
        health,
    )))
}

pub fn run_serve(args: ServeArgs) -> Result<()> {
    let cfg = Config::load(args.config.as_deref()).map_err(|e| anyhow::anyhow!("{e}"))?;
    run_serve_with(cfg, serve)
}

/// The serve setup, split from [`run_serve`] so the health priming, background
/// refresh, and ops-listener wiring can be exercised with a serve loop that
/// returns immediately instead of blocking on `accept`. `serve_fn` is the
/// blocking API loop (`serve` in production).
pub fn run_serve_with<F>(cfg: Config, serve_fn: F) -> Result<()>
where
    F: FnOnce(&str, Arc<Service>, Arc<Shutdown>) -> std::io::Result<()>,
{
    crate::preflight::check_and_raise_nofile()?;
    let metrics_addr = cfg.metrics_addr.clone();
    let api_addr = cfg.api_addr.clone();
    let drain_delay = Duration::from_secs(cfg.server.drain_delay_secs);
    let service = build_service(cfg)?;

    // SIGTERM → not-ready → drain delay → stop accepting → finish in-flight.
    let stop = Arc::new(Shutdown::new());
    shutdown::install_signal_handlers().context("installing signal handlers")?;
    {
        let (stop, svc) = (stop.clone(), service.clone());
        std::thread::spawn(move || {
            shutdown::wait_for_signal(Duration::from_millis(100));
            stop.drain(&svc.health, &svc.metrics, drain_delay);
        });
    }

    // Prime readiness/metrics before accepting traffic.
    service.refresh_health();

    // Periodic health + metrics refresh (node height, lag).
    // coverage-exempt — detached 10s daemon loop runs for the process lifetime and cannot tick inside fast unit tests (`svc.refresh_health()` is tested directly above).
    {
        let svc = service.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(Duration::from_secs(10));
            svc.refresh_health();
        });
    }

    // Ops listener (metrics/health) on its own address and small pool. Bind
    // synchronously so a bad address is logged immediately rather than
    // surfacing later inside a detached thread. It is never stopped: probes
    // must keep seeing `/readyz` = 503 for the whole drain.
    match std::net::TcpListener::bind(&metrics_addr) {
        Err(e) => tracing::error!("failed to bind metrics addr {metrics_addr}: {e}"),
        // coverage-exempt: 104 — `Ok(listener)` arm runs (lines 105-115 hit), LLVM omits counter on pattern header
        Ok(listener) => {
            tracing::info!("bidx metrics listening on {metrics_addr}");
            let svc = service.clone();
            std::thread::spawn(move || {
                serve_until(
                    listener,
                    svc,
                    ServerOptions::ops(),
                    Arc::new(Shutdown::new()),
                )
            });
        }
    }

    // Stateful Electrum 1.4 TCP / TLS / WebSocket listeners (optional).
    let broker = Arc::new(bidx_serve::electrum_server::SubscriptionBroker::new(
        service.cfg.electrum_server.max_clients,
        service.cfg.electrum_server.max_subs_per_client,
    ));
    let electrum_handle = bidx_serve::electrum_server::spawn_electrum_listeners(
        service.clone(),
        broker,
        stop.clone(),
    )
    .map_err(|e| anyhow::anyhow!("{e}"))?;

    // Main API listener (blocks until drained).
    serve_fn(&api_addr, service, stop.clone()).context("serve failed")?;
    stop.trigger();
    electrum_handle.join();
    tracing::info!("bidx serve stopped");
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn build_service_succeeds_with_default_config() {
        let svc = build_service(Config::default()).unwrap();
        // No ClickHouse reachable, so the service starts but is not ready.
        assert!(!svc.health.ready());
        // The ops surface still answers.
        let req = bidx_serve::service::Request::new("GET", "/healthz", "");
        assert_eq!(svc.handle(&req).status, 200);
    }

    #[test]
    fn build_service_rejects_invalid_config() {
        let mut cfg = Config::default();
        cfg.metrics_addr = cfg.api_addr.clone();
        let e = build_service(cfg).err().unwrap();
        assert!(e.to_string().contains("must differ"));
    }

    #[test]
    fn run_serve_fails_fast_on_missing_config_file() {
        let e = run_serve(ServeArgs {
            config: Some(PathBuf::from("/definitely/not/here.toml")),
        })
        .unwrap_err();
        assert!(e.to_string().contains("not/here.toml"));
    }

    #[test]
    fn run_serve_with_primes_health_and_starts_ops_listener() {
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();
        // Bind the ops listener on an ephemeral port so the test can't collide
        // with a real service; the API loop is a stub that returns at once.
        let mut cfg = Config::default();
        cfg.api_addr = "127.0.0.1:0".into();
        cfg.metrics_addr = "127.0.0.1:0".into();
        // validate() rejects equal addrs, so give them distinct-but-ephemeral
        // shapes (both parse; only the metrics one is actually bound).
        cfg.api_addr = "127.0.0.1:18432".into();

        let mut primed = false;
        let res = run_serve_with(cfg, |addr, svc, _stop| {
            // The API address is forwarded verbatim.
            assert_eq!(addr, "127.0.0.1:18432");
            // Startup must have primed the metrics/health state already.
            primed = svc
                .metrics
                .registry
                .render()
                .contains("bidx_indexed_height");
            Ok(())
        });
        assert!(res.is_ok(), "{res:?}");
        assert!(primed, "refresh_health should run before serving");
    }

    #[test]
    fn run_serve_with_logs_bad_metrics_addr_and_propagates_serve_error() {
        let mut cfg = Config::default();
        // An unparseable bind address makes the ops-listener bind fail; that
        // path must log rather than panic and must not stop the API loop.
        cfg.metrics_addr = "not-a-valid-addr:99999".into();
        cfg.api_addr = "127.0.0.1:18433".into();

        let res = run_serve_with(cfg, |_, _, _| {
            Err(std::io::Error::new(std::io::ErrorKind::AddrInUse, "boom"))
        });
        let e = res.unwrap_err();
        assert!(e.to_string().contains("serve failed"), "{e}");
    }

    #[test]
    fn run_serve_propagates_bind_failure_from_the_real_loop() {
        // Point the API listener at an unparseable address so the real `serve`
        // bind fails immediately instead of blocking on accept. The config
        // file is used (not env) to avoid racing other tests.
        let dir = std::env::temp_dir().join(format!("bidx-serve-{}", std::process::id()));
        std::fs::create_dir_all(&dir).unwrap();
        let cfg_path = dir.join("bad.toml");
        std::fs::write(
            &cfg_path,
            "api_addr = \"not-a-valid-addr:99999\"\nmetrics_addr = \"127.0.0.1:19101\"\n",
        )
        .unwrap();

        let e = run_serve(ServeArgs {
            config: Some(cfg_path),
        })
        .unwrap_err();
        assert!(e.to_string().contains("serve failed"), "{e}");
        let _ = std::fs::remove_dir_all(&dir);
    }

    #[test]
    fn sigterm_drains_then_stops_the_api_listener() {
        let mut cfg = Config {
            api_addr: "127.0.0.1:18434".into(),
            metrics_addr: "127.0.0.1:0".into(),
            ..Config::default()
        };
        cfg.server.drain_delay_secs = 0;
        let res = run_serve_with(cfg, |_, svc, stop| {
            assert!(!stop.is_stopping());
            // SAFETY: run_serve_with installed a handler for SIGTERM.
            unsafe {
                libc::raise(libc::SIGTERM);
            }
            for _ in 0..500 {
                if stop.is_stopping() {
                    break;
                }
                std::thread::sleep(Duration::from_millis(10));
            }
            assert!(stop.is_stopping(), "watcher drained and stopped");
            assert!(svc.health.draining());
            Ok(())
        });
        assert!(res.is_ok(), "{res:?}");
    }

    #[test]
    fn build_service_wires_replica_list_and_tenant_metrics() {
        let mut cfg = Config::default();
        cfg.clickhouse.host = "a, b:8443".into();
        cfg.clickhouse.scheme = "https".into();
        cfg.auth.keys = vec![bidx_serve::config::ApiKey {
            name: "acme".into(),
            token_sha256: bidx_serve::config::ApiKey::hash_token("t"),
            rate_per_sec: 0.0,
            burst: 1.0,
        }];
        let svc = build_service(cfg).unwrap();
        assert!(svc
            .metrics
            .render()
            .contains("bidx_tenant_requests_total{tenant=\"acme\"} 0\n"));
    }
}
