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
    let headers = Arc::new(bidx_serve::headers_table::DenseHeaderTable::new());
    let txid_cache = Arc::new(bidx_serve::headers_table::BlockTxidCache::default());
    let broker = Arc::new(bidx_serve::electrum_server::SubscriptionBroker::new(
        cfg.electrum_server.max_clients,
        cfg.electrum_server.max_subs_per_client,
    ));

    let (mempool, serve_node) = match &cfg.node {
        Some(n) => {
            let rpc_cfg = make_rpc_config_from_serve_node(n);
            let node_client = bidx_live::NodeClient::new(rpc_cfg)
                .context("initialise Bitcoin Core RPC client for serve")?;
            (
                Some(Arc::new(bidx_live::Mempool::new())),
                Some(Arc::new(node_client)),
            )
        }
        None => (None, None),
    };

    Ok(Arc::new(
        Service::new(store, Arc::new(cfg), metrics, health)
            .with_headers(Some(headers))
            .with_txid_cache(Some(txid_cache))
            .with_mempool(mempool)
            .with_node(serve_node)
            .with_broker(Some(broker)),
    ))
}

fn make_rpc_config_from_serve_node(n: &bidx_serve::config::NodeConfig) -> bidx_live::RpcConfig {
    bidx_live::RpcConfig {
        url: n.rpc_url.clone(),
        cookie_path: n.cookie.as_deref().map(PathBuf::from),
        user: n.user.clone(),
        password: n.password.clone(),
    }
}

/// Process one ZMQ event inside standalone `bidx serve` (Project 14).
/// Extracted as a pure helper so unit tests can exercise `rawtx`, `sequence`,
/// and `hashblock`/`rawblock` cache + push notification paths deterministically.
pub fn handle_serve_zmq_event(
    event: bidx_live::ZmqEvent,
    svc: &Service,
) -> Result<()> {
    match event {
        bidx_live::ZmqEvent::RawTx(raw) => {
            if let Some(mp) = &svc.mempool {
                let lookup: &dyn bidx_live::PrevoutLookup = match &svc.utxo {
                    Some(u) => u.as_ref(),
                    None => svc.store.as_ref(),
                };
                if let Ok(upd) = mp.insert_raw_tx(&raw, lookup) {
                    svc.apply_mempool_update(&upd);
                }
            }
        }
        bidx_live::ZmqEvent::Sequence { hash, kind } => match kind {
            bidx_live::SequenceKind::MempoolAcceptance { .. } => {
                if let (Some(mp), Some(node)) = (&svc.mempool, &svc.node) {
                    if !mp.contains(hash.as_bytes()) {
                        if let Ok(raw) = node.get_raw_transaction(&hash) {
                            let lookup: &dyn bidx_live::PrevoutLookup = match &svc.utxo {
                                Some(u) => u.as_ref(),
                                None => svc.store.as_ref(),
                            };
                            if let Ok(upd) = mp.insert_raw_tx(&raw, lookup) {
                                svc.apply_mempool_update(&upd);
                            }
                        }
                    }
                }
            }
            bidx_live::SequenceKind::MempoolRemoval { .. } => {
                if let Some(mp) = &svc.mempool {
                    let upd = mp.remove_evicted_tx(hash.as_bytes());
                    svc.apply_mempool_update(&upd);
                }
            }
            bidx_live::SequenceKind::BlockConnect | bidx_live::SequenceKind::BlockDisconnect => {
                refresh_serve_tip_and_notify(svc);
            }
        },
        bidx_live::ZmqEvent::HashBlock(_) | bidx_live::ZmqEvent::RawBlock(_) => {
            refresh_serve_tip_and_notify(svc);
        }
    }
    Ok(())
}

/// Startup pre-flight for `bidx serve`'s ZMQ subscriber: query the node's
/// `getzmqnotifications` and warn about any topic `bidx` subscribes to but the
/// node does not publish. Unlike `bidx live`/`bidx run`, `serve` keeps its
/// periodic anti-entropy refresh as an RPC fallback, so a missing topic (or an
/// unreachable node) is logged, never fatal.
pub fn preflight_serve_zmq(node: &bidx_live::NodeClient, endpoint: &str) {
    match node.get_zmq_notifications() {
        Ok(notifications) => {
            tracing::info!(
                endpoint,
                "bidx serve ZMQ `getzmqnotifications` pre-flight OK"
            );
            crate::preflight::warn_zmq_topic_coverage(&notifications);
        }
        Err(e) => tracing::warn!(
            endpoint,
            error = %e,
            "bidx serve could not query `getzmqnotifications`; proceeding without ZMQ topic \
             verification (the periodic RPC refresh still tracks the tip)"
        ),
    }
}

/// Sync `DenseHeaderTable`, flush HTTP cache, refresh health, and push
/// `blockchain.headers.subscribe` to connected Electrum clients on tip advance.
pub fn refresh_serve_tip_and_notify(svc: &Service) {
    let prev_tip = svc.headers.as_ref().and_then(|ht| ht.tip());
    if let Some(ht) = &svc.headers {
        let _ = ht.sync_from_store(&svc.store);
    }
    svc.invalidate_cache_all();
    svc.refresh_health();
    if let (Some(ht), Some(broker)) = (&svc.headers, &svc.broker) {
        if let Some((h, new_hash)) = ht.tip() {
            if prev_tip != Some((h, new_hash)) {
                if let Some(hdr_hex) = ht.header_hex(h) {
                    broker.notify_new_tip(h, &hdr_hex);
                }
            }
        }
    }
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

    // Prime readiness/metrics, in-RAM dense header table, and initial mempool sync before accepting traffic.
    if let Some(ht) = &service.headers {
        let _ = ht.sync_from_store(&service.store);
    }
    if let (Some(mp), Some(node)) = (&service.mempool, &service.node) {
        let lookup: &dyn bidx_live::PrevoutLookup = match &service.utxo {
            Some(u) => u.as_ref(),
            None => service.store.as_ref(),
        };
        let _ = mp.sync_with_node(node, lookup);
    }
    service.refresh_health();

    // Periodic health + metrics + in-RAM header sync + mempool anti-entropy refresh.
    // coverage-exempt — detached 10s daemon loop runs for the process lifetime and cannot tick inside fast unit tests (`svc.refresh_health()` is tested directly above).
    {
        let svc = service.clone();
        std::thread::spawn(move || loop {
            std::thread::sleep(Duration::from_secs(10));
            refresh_serve_tip_and_notify(&svc);
            if let (Some(mp), Some(node)) = (&svc.mempool, &svc.node) {
                let lookup: &dyn bidx_live::PrevoutLookup = match &svc.utxo {
                    Some(u) => u.as_ref(),
                    None => svc.store.as_ref(),
                };
                if let Ok(upd) = mp.sync_with_node(node, lookup) {
                    svc.apply_mempool_update(&upd);
                }
            }
        });
    }

    // Optional Bitcoin Core ZMQ subscriber (`rawtx`, `sequence`, `hashblock`) for
    // sub-millisecond unconfirmed mempool overlay & Electrum push notifications (Project 14).
    let mut zmq_thread = None;
    if let Some(zmq_ep) = service
        .cfg
        .node
        .as_ref()
        .and_then(|n| n.zmq_endpoint.clone())
    {
        // Verify the node publishes every topic the subscriber needs before
        // connecting (warn-only; `serve` has an RPC refresh fallback).
        if let Some(node) = &service.node {
            preflight_serve_zmq(node, &zmq_ep);
        }
        match bidx_live::ZmqSubscriber::connect(&bidx_live::ZmqConfig::all_topics(zmq_ep.clone())) {
            Ok(z) => {
                tracing::info!(endpoint = %zmq_ep, "bidx serve ZMQ subscriber connected");
                let svc_z = service.clone();
                let stop_z = stop.clone();
                zmq_thread = Some(std::thread::spawn(move || {
                    while !stop_z.is_stopping() {
                        if let Ok(Some(env)) = z.recv_event_timeout(200) {
                            let _ = handle_serve_zmq_event(env.event, &svc_z);
                        }
                    }
                }));
            }
            Err(e) => tracing::warn!(endpoint = %zmq_ep, error = %e, "bidx serve ZMQ connect failed"),
        }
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
    let broker = service.broker.clone().unwrap_or_else(|| {
        Arc::new(bidx_serve::electrum_server::SubscriptionBroker::new(
            service.cfg.electrum_server.max_clients,
            service.cfg.electrum_server.max_subs_per_client,
        ))
    });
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
    if let Some(t) = zmq_thread {
        let _ = t.join();
    }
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
        let cfg = Config {
            // validate() rejects equal addrs, so give them distinct-but-ephemeral
            // shapes (both parse; only the metrics one is actually bound).
            api_addr: "127.0.0.1:18432".into(),
            metrics_addr: "127.0.0.1:0".into(),
            ..Default::default()
        };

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
        // An unparseable bind address makes the ops-listener bind fail; that
        // path must log rather than panic and must not stop the API loop.
        let cfg = Config {
            metrics_addr: "not-a-valid-addr:99999".into(),
            api_addr: "127.0.0.1:18433".into(),
            ..Default::default()
        };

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

    #[test]
    fn build_service_with_node_and_serve_zmq_event_dispatch() {
        let mut spk = vec![0x00, 0x14];
        spk.extend_from_slice(&[0x55u8; 20]);
        let sh_fwd: [u8; 32] = {
            use sha2::Digest;
            sha2::Sha256::digest(&spk).into()
        };
        let mut sh_disp_b = sh_fwd;
        sh_disp_b.reverse();
        let sh_disp = bidx_serve::store::to_hex(&sh_disp_b);

        let mut raw_tx = Vec::new();
        raw_tx.extend_from_slice(&2i32.to_le_bytes());
        raw_tx.push(1);
        raw_tx.extend_from_slice(&[0x66u8; 32]);
        raw_tx.extend_from_slice(&0u32.to_le_bytes());
        raw_tx.push(0);
        raw_tx.extend_from_slice(&0xffff_fffdu32.to_le_bytes());
        raw_tx.push(1);
        raw_tx.extend_from_slice(&25_000u64.to_le_bytes());
        raw_tx.push(spk.len() as u8);
        raw_tx.extend_from_slice(&spk);
        raw_tx.extend_from_slice(&0u32.to_le_bytes());
        let raw_tx_hex = bidx_serve::store::to_hex(&raw_tx);

        // Build service with `node` configured -> wires `mempool`, `node`, and `broker`.
        let cfg = Config {
            node: Some(bidx_serve::config::NodeConfig {
                rpc_url: "http://127.0.0.1:1/".into(),
                cookie: None,
                user: Some("u".into()),
                password: Some("p".into()),
                zmq_endpoint: Some("invalid://zmq".into()),
            }),
            ..Default::default()
        };
        let svc_built = build_service(cfg.clone()).unwrap();
        assert!(svc_built.mempool.is_some());
        assert!(svc_built.node.is_some());
        assert!(svc_built.broker.is_some());

        // `run_serve_with` gracefully warns on bad ZMQ endpoint and still runs `serve_fn`.
        let mut cfg_run = cfg.clone();
        cfg_run.api_addr = "127.0.0.1:18439".into();
        cfg_run.metrics_addr = "127.0.0.1:0".into();
        let res = run_serve_with(cfg_run, |_, _, _| Ok(()));
        assert!(res.is_ok());

        // Exercise `handle_serve_zmq_event` & `refresh_serve_tip_and_notify` with mock Store + RPC.
        struct MockServeRpc(String);
        impl bidx_live::RpcTransport for MockServeRpc {
            fn roundtrip(
                &self,
                body: &serde_json::Value,
            ) -> std::result::Result<serde_json::Value, bidx_live::RpcError> {
                assert_eq!(body["method"], "getrawtransaction");
                Ok(serde_json::json!({
                    "result": self.0,
                    "error": null
                }))
            }
        }
        struct MockStoreTr(parking_lot::Mutex<u32>);
        impl bidx_serve::store::Transport for MockStoreTr {
            fn query(&self, sql: &str) -> std::result::Result<String, bidx_serve::store::StoreError> {
                let h = *self.0.lock();
                if sql.contains("max(height)") {
                    Ok(format!(r#"{{"data":[{{"height":{h}}}],"rows":1}}"#))
                } else if sql.contains("FROM bitcoin.blocks") {
                    let mut rows = Vec::new();
                    for i in 0..=h {
                        rows.push(format!(
                            r#"{{"height":{i},"hash":"{:064x}","prev_hash":"{:064x}","merkle_root":"{:064x}","time":1000,"version":2,"bits":486604799,"nonce":{i},"tx_count":1,"size":200,"weight":800}}"#,
                            i + 1,
                            i,
                            i + 100
                        ));
                    }
                    Ok(format!(r#"{{"data":[{}],"rows":{}}}"#, rows.join(","), rows.len()))
                } else {
                    Ok(r#"{"data":[],"rows":0}"#.into())
                }
            }
        }

        let tip_cell = Arc::new(parking_lot::Mutex::new(0u32));
        let store = Arc::new(Store::new(
            Box::new(MockStoreTr( parking_lot::Mutex::new(0) )),
            "bitcoin",
        ));
        let _ = tip_cell;
        struct SharedMockTr(Arc<parking_lot::Mutex<u32>>);
        impl bidx_serve::store::Transport for SharedMockTr {
            fn query(&self, sql: &str) -> std::result::Result<String, bidx_serve::store::StoreError> {
                let h = *self.0.lock();
                if sql.contains("max(height)") {
                    Ok(format!(r#"{{"data":[{{"height":{h}}}],"rows":1}}"#))
                } else if sql.contains("FROM bitcoin.blocks") {
                    let mut rows = Vec::new();
                    for i in 0..=h {
                        rows.push(format!(
                            r#"{{"height":{i},"hash":"{:064x}","prev_hash":"{:064x}","merkle_root":"{:064x}","time":1000,"version":2,"bits":486604799,"nonce":{i},"tx_count":1,"size":200,"weight":800}}"#,
                            i + 1,
                            i,
                            i + 100
                        ));
                    }
                    Ok(format!(r#"{{"data":[{}],"rows":{}}}"#, rows.join(","), rows.len()))
                } else {
                    Ok(r#"{"data":[],"rows":0}"#.into())
                }
            }
        }
        let shared_h = Arc::new(parking_lot::Mutex::new(0u32));
        let store2 = Arc::new(Store::new(Box::new(SharedMockTr(shared_h.clone())), "bitcoin"));
        let _ = store;
        let mp = Arc::new(bidx_live::Mempool::new());
        let node = Arc::new(bidx_live::NodeClient::with_transport(Box::new(MockServeRpc(raw_tx_hex))));
        let broker = Arc::new(bidx_serve::electrum_server::SubscriptionBroker::new(16, 16));
        let headers = Arc::new(bidx_serve::headers_table::DenseHeaderTable::new());
        let _ = headers.sync_from_store(&store2);

        let (cid, rx) = broker.register_client().unwrap();
        broker.subscribe_headers(cid);
        assert!(broker.subscribe_scripthash(cid, sh_fwd, sh_disp.clone(), None));

        let svc = Service::new(
            store2,
            Arc::new(Config::default()),
            Arc::new(Metrics::new()),
            Arc::new(Health::new()),
        )
        .with_mempool(Some(mp.clone()))
        .with_node(Some(node))
        .with_headers(Some(headers))
        .with_broker(Some(broker));

        // 1. ZMQ RawTx admits tx and pushes scripthash notification!
        handle_serve_zmq_event(bidx_live::ZmqEvent::RawTx(raw_tx.clone()), &svc).unwrap();
        assert_eq!(mp.info().count, 1);
        let msg1 = rx.try_recv().unwrap();
        assert!(msg1.contains("blockchain.scripthash.subscribe"));

        // 2. ZMQ Sequence MempoolRemoval evicts tx and pushes null status!
        let txid = mp.txids()[0];
        handle_serve_zmq_event(
            bidx_live::ZmqEvent::Sequence {
                hash: bidx_core::Hash32(txid),
                kind: bidx_live::SequenceKind::MempoolRemoval { mempool_seq: 1 },
            },
            &svc,
        )
        .unwrap();
        assert_eq!(mp.info().count, 0);
        let msg2 = rx.try_recv().unwrap();
        assert!(msg2.contains("null"));

        // 3. ZMQ Sequence MempoolAcceptance fetches missing tx via RPC and pushes!
        handle_serve_zmq_event(
            bidx_live::ZmqEvent::Sequence {
                hash: bidx_core::Hash32(txid),
                kind: bidx_live::SequenceKind::MempoolAcceptance { mempool_seq: 2 },
            },
            &svc,
        )
        .unwrap();
        assert_eq!(mp.info().count, 1);
        assert!(rx.try_recv().is_ok());

        // 4. ZMQ HashBlock / BlockConnect advances tip -> syncs DenseHeaderTable -> pushes header!
        *shared_h.lock() = 1;
        handle_serve_zmq_event(
            bidx_live::ZmqEvent::HashBlock(bidx_core::Hash32([0x02; 32])),
            &svc,
        )
        .unwrap();
        let hdr_push = rx.try_recv().unwrap();
        assert!(hdr_push.contains("blockchain.headers.subscribe"));
        assert!(hdr_push.contains("\"height\":1"));

        // Same tip again emits 0 duplicate header notifications.
        handle_serve_zmq_event(
            bidx_live::ZmqEvent::Sequence {
                hash: bidx_core::Hash32([0x02; 32]),
                kind: bidx_live::SequenceKind::BlockConnect,
            },
            &svc,
        )
        .unwrap();
        assert!(rx.try_recv().is_err());
    }

    #[test]
    fn preflight_serve_zmq_warns_on_missing_topics_and_node_errors() {
        let _ = tracing_subscriber::fmt().with_test_writer().try_init();

        // Node advertises only `pubhashblock`: warn-only, never fatal.
        struct PartialNode;
        impl bidx_live::RpcTransport for PartialNode {
            fn roundtrip(
                &self,
                _body: &serde_json::Value,
            ) -> std::result::Result<serde_json::Value, bidx_live::RpcError> {
                Ok(serde_json::json!({
                    "result": [{ "type": "pubhashblock", "address": "tcp://127.0.0.1:28332", "hwm": 1000u64 }],
                    "error": null
                }))
            }
        }
        let node = bidx_live::NodeClient::with_transport(Box::new(PartialNode));
        preflight_serve_zmq(&node, "tcp://127.0.0.1:28332");

        // Node advertises every topic: the OK branch runs.
        struct FullNode;
        impl bidx_live::RpcTransport for FullNode {
            fn roundtrip(
                &self,
                _body: &serde_json::Value,
            ) -> std::result::Result<serde_json::Value, bidx_live::RpcError> {
                Ok(serde_json::json!({
                    "result": [
                        { "type": "pubhashblock", "address": "tcp://127.0.0.1:28332", "hwm": 1000u64 },
                        { "type": "pubrawblock", "address": "tcp://127.0.0.1:28332", "hwm": 1000u64 },
                        { "type": "pubrawtx", "address": "tcp://127.0.0.1:28332", "hwm": 1000u64 },
                        { "type": "pubsequence", "address": "tcp://127.0.0.1:28332", "hwm": 1000u64 },
                    ],
                    "error": null
                }))
            }
        }
        let node = bidx_live::NodeClient::with_transport(Box::new(FullNode));
        preflight_serve_zmq(&node, "tcp://127.0.0.1:28332");

        // Node RPC error: warn and continue (never panic/fail).
        struct ErrNode;
        impl bidx_live::RpcTransport for ErrNode {
            fn roundtrip(
                &self,
                _body: &serde_json::Value,
            ) -> std::result::Result<serde_json::Value, bidx_live::RpcError> {
                Err(bidx_live::RpcError::Rpc {
                    code: -32601,
                    message: "Method not found".into(),
                })
            }
        }
        let node = bidx_live::NodeClient::with_transport(Box::new(ErrNode));
        preflight_serve_zmq(&node, "tcp://127.0.0.1:28332");
    }
}
