//! HTTP/1.1 connection handling: a fixed worker pool fed by a bounded queue,
//! persistent connections, load shedding, and graceful shutdown.
//!
//! * The accept thread hands sockets to `workers` threads over a bounded
//!   channel. When the queue is full the connection gets an immediate
//!   `503 Retry-After: 1` instead of waiting — under overload it is better to
//!   fail fast and let the client (or the load balancer) retry elsewhere.
//! * Connections are kept alive (HTTP/1.1 default) up to
//!   `max_requests_per_conn`, then closed so L4 balancers rebalance.
//! * On [`Shutdown::trigger`] the accept loop stops, queued connections are
//!   still served, and workers close each connection after its current
//!   request. [`serve_until`] returns once workers finish or
//!   `shutdown_timeout` passes.

use crate::compression::{self, ContentCoding};
use crate::config::ServerConfig;
use crate::service::{HttpResponse, Request, Service};
use crate::shutdown::Shutdown;
use std::io::{BufRead, Cursor, Read, Write};
use std::net::{IpAddr, TcpListener};
use std::sync::Arc;
use std::time::Duration;
use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader as TokioBufReader};
use tokio::sync::Semaphore;

/// Maximum request body we will read (JSON-RPC batches are tiny).
const MAX_BODY: usize = 1 << 20;
/// Maximum length of the request line or of one header line.
const MAX_LINE: u64 = 8 * 1024;
const MAX_HEADERS: usize = 100;
/// Read/write timeout for the first request on a connection.
const IO_TIMEOUT: Duration = Duration::from_secs(30);
/// Write timeout for the 503 sent when shedding, so a slow client cannot
/// stall the accept thread.
const SHED_WRITE_TIMEOUT: Duration = Duration::from_millis(100);

/// Sizing and lifecycle knobs for one listener.
#[derive(Debug, Clone)]
pub struct ServerOptions {
    pub workers: usize,
    pub queue: usize,
    /// `None` disables keep-alive.
    pub keep_alive: Option<Duration>,
    pub max_requests_per_conn: u32,
    pub shutdown_timeout: Duration,
}

impl From<&ServerConfig> for ServerOptions {
    fn from(c: &ServerConfig) -> Self {
        ServerOptions {
            workers: c.workers.max(1),
            queue: c.queue.max(1),
            keep_alive: (c.keep_alive_secs > 0).then(|| Duration::from_secs(c.keep_alive_secs)),
            max_requests_per_conn: c.max_requests_per_conn.max(1),
            shutdown_timeout: Duration::from_secs(c.shutdown_timeout_secs),
        }
    }
}

impl ServerOptions {
    /// A small pool for the ops listener (metrics, health probes).
    pub fn ops() -> Self {
        ServerOptions {
            workers: 4,
            queue: 64,
            keep_alive: Some(Duration::from_secs(5)),
            max_requests_per_conn: 100,
            shutdown_timeout: Duration::from_secs(1),
        }
    }
}

fn invalid(msg: &'static str) -> std::io::Error {
    std::io::Error::new(std::io::ErrorKind::InvalidData, msg)
}

/// Read one line of at most `MAX_LINE` bytes. `Ok(None)` on clean EOF.
fn read_line<R: BufRead>(r: &mut R, line: &mut String) -> std::io::Result<Option<()>> {
    line.clear();
    let n = r.by_ref().take(MAX_LINE).read_line(line)?;
    if n == 0 {
        return Ok(None);
    }
    if !line.ends_with('\n') && n as u64 >= MAX_LINE {
        return Err(invalid("line too long"));
    }
    Ok(Some(()))
}

/// Parse one HTTP/1.x request. `Ok(None)` means the client closed (or went
/// idle past the read timeout) before sending anything — not an error.
pub fn read_request<R: BufRead>(
    r: &mut R,
    peer: Option<IpAddr>,
) -> std::io::Result<Option<Request>> {
    use std::io::ErrorKind::{TimedOut, WouldBlock};
    let mut line = String::new();
    match read_line(r, &mut line) {
        Ok(None) => return Ok(None),
        Ok(Some(())) => {}
        Err(e) if line.is_empty() && matches!(e.kind(), WouldBlock | TimedOut) => return Ok(None),
        Err(e) => return Err(e),
    }
    let mut parts = line.trim_end().split(' ');
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("/").to_string();
    let http11 = parts.next() == Some("HTTP/1.1");
    if method.is_empty() {
        return Err(invalid("empty request line"));
    }

    let mut headers = Vec::new();
    let mut content_length = 0usize;
    let mut connection: Option<String> = None;
    loop {
        if read_line(r, &mut line)?.is_none() || line == "\r\n" || line == "\n" {
            break;
        }
        if headers.len() >= MAX_HEADERS {
            return Err(invalid("too many headers"));
        }
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let k = k.trim().to_ascii_lowercase();
        let v = v.trim();
        match k.as_str() {
            "content-length" => {
                content_length = v.parse().map_err(|_| invalid("bad content-length"))?;
                if content_length > MAX_BODY {
                    return Err(invalid("body too large"));
                }
            }
            // Chunked bodies are not supported; rejecting them (rather than
            // guessing) keeps a persistent connection from desynchronizing.
            "transfer-encoding" => return Err(invalid("transfer-encoding not supported")),
            "connection" => connection = Some(v.to_ascii_lowercase()),
            _ => {}
        }
        headers.push((k, v.to_string()));
    }
    let mut body = vec![0u8; content_length];
    r.read_exact(&mut body)?;

    let has = |tok: &str| {
        connection
            .as_deref()
            .is_some_and(|c| c.split(',').any(|t| t.trim() == tok))
    };
    let mut req = Request::new(&method, &target, &String::from_utf8_lossy(&body));
    req.headers = headers;
    req.peer = peer;
    req.keep_alive = if http11 {
        !has("close")
    } else {
        has("keep-alive")
    };
    Ok(Some(req))
}

/// Serialize one response with no compression. Kept as the stable public
/// entry point for callers that do not negotiate content codings.
pub fn write_response<W: Write>(
    w: &mut W,
    resp: &HttpResponse,
    keep_alive: bool,
) -> std::io::Result<()> {
    write_response_encoded(w, resp, keep_alive, ContentCoding::Identity, false)
}

/// Serialize one response. Buffered: headers and body go out in one write.
pub fn write_response_encoded<W: Write>(
    w: &mut W,
    resp: &HttpResponse,
    keep_alive: bool,
    coding: ContentCoding,
    advertise_vary: bool,
) -> std::io::Result<()> {
    let (status, reason, ct, cc) = (
        resp.status,
        resp.reason(),
        resp.content_type,
        resp.cache_control,
    );
    write!(w, "HTTP/1.1 {status} {reason}\r\nContent-Type: {ct}\r\n")?;
    if coding != ContentCoding::Identity {
        write!(w, "Content-Encoding: {}\r\n", coding.as_str())?;
    }
    if advertise_vary {
        w.write_all(b"Vary: Accept-Encoding\r\n")?;
    }
    write!(
        w,
        "Content-Length: {}\r\nCache-Control: {cc}\r\n",
        resp.body.len()
    )?;
    if let Some(s) = resp.retry_after {
        write!(w, "Retry-After: {s}\r\n")?;
    }
    if resp.status == 401 {
        w.write_all(b"WWW-Authenticate: Bearer\r\n")?;
    }
    w.write_all(if keep_alive {
        b"Connection: keep-alive\r\n\r\n"
    } else {
        b"Connection: close\r\n\r\n"
    })?;
    w.write_all(resp.body.as_bytes())?;
    w.flush()
}

const SHED_PAYLOAD: &[u8] = b"HTTP/1.1 503 Service Unavailable\r\nRetry-After: 1\r\nContent-Type: application/json\r\nContent-Length: 27\r\nCache-Control: no-store\r\nConnection: close\r\n\r\n{\"error\":\"server overload\"}";

async fn read_line_async<R: tokio::io::AsyncBufRead + Unpin>(
    r: &mut R,
    line: &mut String,
) -> std::io::Result<Option<()>> {
    line.clear();
    let n = r.take(MAX_LINE).read_line(line).await?;
    if n == 0 {
        return Ok(None);
    }
    if !line.ends_with('\n') && n as u64 >= MAX_LINE {
        return Err(invalid("line too long"));
    }
    Ok(Some(()))
}

/// Async non-blocking HTTP/1.1 request parser over any `AsyncBufRead`.
pub async fn read_request_async<R: tokio::io::AsyncBufRead + Unpin>(
    r: &mut R,
    peer: Option<IpAddr>,
) -> std::io::Result<Option<Request>> {
    let mut line = String::new();
    match read_line_async(r, &mut line).await {
        Ok(None) => return Ok(None),
        Ok(Some(())) => {}
        Err(e) => return Err(e),
    }
    let mut parts = line.trim_end().split(' ');
    let method = parts.next().unwrap_or("").to_string();
    let target = parts.next().unwrap_or("/").to_string();
    let http11 = parts.next() == Some("HTTP/1.1");
    if method.is_empty() {
        return Err(invalid("empty request line"));
    }

    let mut headers = Vec::new();
    let mut content_length = 0usize;
    let mut connection: Option<String> = None;
    loop {
        if read_line_async(r, &mut line).await?.is_none() || line == "\r\n" || line == "\n" {
            break;
        }
        if headers.len() >= MAX_HEADERS {
            return Err(invalid("too many headers"));
        }
        let Some((k, v)) = line.split_once(':') else {
            continue;
        };
        let k = k.trim().to_ascii_lowercase();
        let v = v.trim();
        match k.as_str() {
            "content-length" => {
                content_length = v.parse().map_err(|_| invalid("bad content-length"))?;
                if content_length > MAX_BODY {
                    return Err(invalid("body too large"));
                }
            }
            "transfer-encoding" => return Err(invalid("transfer-encoding not supported")),
            "connection" => connection = Some(v.to_ascii_lowercase()),
            _ => {}
        }
        headers.push((k, v.to_string()));
    }
    let mut body = vec![0u8; content_length];
    r.read_exact(&mut body).await?;

    let has = |tok: &str| {
        connection
            .as_deref()
            .is_some_and(|c| c.split(',').any(|t| t.trim() == tok))
    };
    let mut req = Request::new(&method, &target, &String::from_utf8_lossy(&body));
    req.headers = headers;
    req.peer = peer;
    req.keep_alive = if http11 {
        !has("close")
    } else {
        has("keep-alive")
    };
    Ok(Some(req))
}

async fn write_response_async<W: tokio::io::AsyncWrite + Unpin>(
    w: &mut W,
    resp: &HttpResponse,
    keep_alive: bool,
    coding: ContentCoding,
    advertise_vary: bool,
) -> std::io::Result<()> {
    let mut head = Vec::with_capacity(256 + resp.body.len());
    write_response_encoded(&mut Cursor::new(&mut head), resp, keep_alive, coding, advertise_vary)?;
    tokio::time::timeout(IO_TIMEOUT, async {
        w.write_all(&head).await?;
        w.flush().await
    })
    .await
    .map_err(|_| std::io::Error::new(std::io::ErrorKind::TimedOut, "write timeout"))?
}

/// Negotiate and apply compression to a response using the server config.
fn encode_response(
    resp: &mut HttpResponse,
    cfg: &ServerConfig,
    accept_encoding: Option<&str>,
) -> ContentCoding {
    if !cfg.compression_enabled
        || resp.body.len() < cfg.compression_min_bytes
        || !compression::compressible_content_type(resp.content_type)
    {
        return ContentCoding::Identity;
    }
    let coding = compression::negotiate(accept_encoding);
    if coding == ContentCoding::Identity {
        return coding;
    }
    match compression::compress(coding, resp.body.as_bytes(), cfg.compression_zstd_level) {
        Ok(out) => {
            resp.body = out.body.into();
            out.coding
        }
        Err(_) => ContentCoding::Identity,
    }
}

async fn handle_connection_async(
    stream: tokio::net::TcpStream,
    svc: Arc<Service>,
    opts: Arc<ServerOptions>,
    stop: Arc<Shutdown>,
) {
    let peer = stream.peer_addr().ok().map(|a| a.ip());
    let _ = stream.set_nodelay(true);
    let (read_half, mut write_half) = stream.into_split();
    let mut reader = TokioBufReader::new(read_half);
    let mut served = 0u32;

    loop {
        let timeout = match (served, opts.keep_alive) {
            (0, _) | (_, None) => IO_TIMEOUT,
            (_, Some(ka)) if ka.is_zero() => return,
            (_, Some(ka)) => ka,
        };
        let req = match tokio::time::timeout(timeout, read_request_async(&mut reader, peer)).await {
            Ok(Ok(Some(req))) => req,
            Ok(Ok(None)) | Err(_) => return,
            Ok(Err(_)) => {
                let bad = HttpResponse::json(400, "{\"error\":\"bad request\"}".to_string());
                let _ = write_response_async(
                    &mut write_half,
                    &bad,
                    false,
                    ContentCoding::Identity,
                    false,
                )
                .await;
                return;
            }
        };
        served += 1;
        let accept_encoding = req.header("accept-encoding").map(str::to_owned);
        let svc_c = Arc::clone(&svc);
        let req_ka = req.keep_alive;
        let mut resp = match tokio::task::spawn_blocking(move || svc_c.handle(&req)).await {
            Ok(r) => r,
            Err(_) => return,
        };
        let cfg = &svc.cfg.server;
        let coding = encode_response(&mut resp, cfg, accept_encoding.as_deref());
        let advertise_vary = cfg.compression_enabled;
        let keep = req_ka
            && opts.keep_alive.is_some()
            && served < opts.max_requests_per_conn
            && !stop.is_stopping();
        if write_response_async(&mut write_half, &resp, keep, coding, advertise_vary)
            .await
            .is_err()
            || !keep
        {
            return;
        }
    }
}

async fn shed_async(mut stream: tokio::net::TcpStream) {
    let _ = tokio::time::timeout(SHED_WRITE_TIMEOUT, async {
        stream.write_all(SHED_PAYLOAD).await?;
        stream.flush().await
    })
    .await;
}

/// Async non-blocking epoll/kqueue HTTP/1.1 serve loop backed by `tokio` (Project 7).
/// Enforces exact `workers + queue` active connection bounds via `Semaphore::try_acquire_owned`,
/// shedding excess sockets immediately with `503 Retry-After: 1`.
pub async fn serve_until_async(
    std_listener: TcpListener,
    service: Arc<Service>,
    opts: ServerOptions,
    stop: Arc<Shutdown>,
) -> std::io::Result<()> {
    stop.register(std_listener.local_addr()?);
    std_listener.set_nonblocking(true)?;
    let listener = tokio::net::TcpListener::from_std(std_listener)?;
    let max_active = opts.workers.saturating_add(opts.queue).max(1);
    let sem = Arc::new(Semaphore::new(max_active));
    let opts = Arc::new(opts);
    let mut join_set = tokio::task::JoinSet::new();

    loop {
        if stop.is_stopping() {
            break;
        }
        tokio::select! {
            biased;
            _ = stop.stopped() => break,
            accepted = listener.accept() => {
                match accepted {
                    Ok((stream, _)) => {
                        if stop.is_stopping() {
                            break;
                        }
                        match Arc::clone(&sem).try_acquire_owned() {
                            Ok(permit) => {
                                let svc = Arc::clone(&service);
                                let o = Arc::clone(&opts);
                                let st = Arc::clone(&stop);
                                join_set.spawn(async move {
                                    handle_connection_async(stream, svc, o, st).await;
                                    drop(permit);
                                });
                            }
                            Err(_) => {
                                service.metrics.inc_shed();
                                tokio::spawn(shed_async(stream));
                            }
                        }
                    }
                    Err(e) => {
                        tracing::warn!(error = %e, "accept failed");
                        tokio::time::sleep(Duration::from_millis(10)).await;
                    }
                }
            }
            Some(_) = join_set.join_next(), if !join_set.is_empty() => {}
        }
    }

    let drain_all = async {
        while join_set.join_next().await.is_some() {}
    };
    if tokio::time::timeout(opts.shutdown_timeout, drain_all)
        .await
        .is_err()
    {
        tracing::warn!("shutdown timeout reached with requests still in flight");
        join_set.abort_all();
    }
    Ok(())
}

/// Serve `listener` until `stop` is triggered, running on a multi-threaded
/// non-blocking `tokio` epoll/kqueue reactor (Project 7).
pub fn serve_until(
    listener: TcpListener,
    service: Arc<Service>,
    opts: ServerOptions,
    stop: Arc<Shutdown>,
) -> std::io::Result<()> {
    let worker_threads = opts.workers.clamp(1, 16);
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(worker_threads)
        .max_blocking_threads(opts.workers.max(16))
        .enable_all()
        .thread_name("bidx-http")
        .build()?;
    rt.block_on(serve_until_async(listener, service, opts, stop))
}

/// Serve forever on an already-bound listener with the service's
/// `[server]` settings.
pub fn serve_listener(listener: TcpListener, service: Arc<Service>) -> std::io::Result<()> {
    let opts = ServerOptions::from(&service.cfg.server);
    serve_until(listener, service, opts, Arc::new(Shutdown::new()))
}

/// Bind `addr` and serve until `stop` triggers.
pub fn serve(addr: &str, service: Arc<Service>, stop: Arc<Shutdown>) -> std::io::Result<()> {
    let listener = TcpListener::bind(addr)?;
    tracing::info!("bidx serve listening on {addr}");
    let opts = ServerOptions::from(&service.cfg.server);
    serve_until(listener, service, opts, stop)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Config;
    use crate::health::Health;
    use crate::metrics::Metrics;
    use crate::testutil::store as mock_store;
    use std::io::{BufReader, Cursor};
    use std::net::TcpStream;

    fn service_with_cfg(routes: &[(&str, &str)], cfg: Config) -> Arc<Service> {
        let (s, _) = mock_store(routes, r#"{"data":[],"rows":0}"#);
        Arc::new(Service::new(
            Arc::new(s),
            Arc::new(cfg),
            Arc::new(Metrics::new()),
            Arc::new(Health::new()),
        ))
    }

    fn service() -> Arc<Service> {
        service_with_cfg(
            &[("max(height)", r#"{"data":[{"height":123}],"rows":1}"#)],
            Config::default(),
        )
    }

    fn parse(raw: &str) -> std::io::Result<Option<Request>> {
        read_request(&mut Cursor::new(raw.as_bytes().to_vec()), None)
    }

    fn opts(workers: usize, queue: usize) -> ServerOptions {
        ServerOptions {
            workers,
            queue,
            keep_alive: Some(Duration::from_secs(5)),
            max_requests_per_conn: 1000,
            shutdown_timeout: Duration::from_secs(5),
        }
    }

    /// Start a server on an ephemeral port; returns its address and stopper.
    fn start(
        svc: Arc<Service>,
        o: ServerOptions,
    ) -> (
        std::net::SocketAddr,
        Arc<Shutdown>,
        std::thread::JoinHandle<std::io::Result<()>>,
    ) {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let stop = Arc::new(Shutdown::new());
        let s2 = stop.clone();
        let h = std::thread::spawn(move || serve_until(listener, svc, o, s2));
        (addr, stop, h)
    }

    /// Read exactly one response (head + Content-Length body) off a stream.
    fn read_response(r: &mut BufReader<TcpStream>) -> (String, String) {
        let mut head = String::new();
        let mut len = 0usize;
        loop {
            let mut line = String::new();
            assert!(
                r.read_line(&mut line).unwrap() > 0,
                "connection closed mid-head"
            );
            if line == "\r\n" {
                break;
            }
            if let Some(v) = line.to_ascii_lowercase().strip_prefix("content-length:") {
                len = v.trim().parse().unwrap();
            }
            head.push_str(&line);
        }
        let mut body = vec![0u8; len];
        r.read_exact(&mut body).unwrap();
        (head, String::from_utf8(body).unwrap())
    }

    #[test]
    fn read_request_parses_method_target_headers_and_body() {
        let raw = "POST /tx/abc?limit=5 HTTP/1.1\r\nHost: h\r\nX-API-Key:  k1 \r\nno-colon-line\r\nContent-Length: 7\r\n\r\n{\"x\":1}";
        let req = parse(raw).unwrap().unwrap();
        assert_eq!(req.method, "POST");
        assert_eq!(req.path, "/tx/abc");
        assert_eq!(req.target, "/tx/abc?limit=5");
        assert_eq!(req.body, "{\"x\":1}");
        assert_eq!(req.query_param("limit"), Some("5"));
        assert_eq!(req.header("x-api-key"), Some("k1"));
        assert_eq!(req.header("host"), Some("h"));
        assert!(req.keep_alive, "HTTP/1.1 defaults to keep-alive");
        // Bare-LF line endings are tolerated.
        let req = parse("GET / HTTP/1.1\nHost: h\n\n").unwrap().unwrap();
        assert_eq!(req.header("host"), Some("h"));
    }

    #[test]
    fn read_request_keep_alive_rules_per_http_version() {
        let ka = |raw: &str| parse(raw).unwrap().unwrap().keep_alive;
        assert!(!ka("GET / HTTP/1.1\r\nConnection: close\r\n\r\n"));
        assert!(!ka("GET / HTTP/1.1\r\nConnection: Upgrade, Close\r\n\r\n"));
        assert!(!ka("GET / HTTP/1.0\r\n\r\n"));
        assert!(ka("GET / HTTP/1.0\r\nConnection: Keep-Alive\r\n\r\n"));
        // Missing version → treated as 1.0.
        assert!(!ka("GET /\r\n\r\n"));
    }

    #[test]
    fn read_request_eof_and_idle_are_not_errors() {
        assert!(parse("").unwrap().is_none());
        struct Idle;
        impl Read for Idle {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::new(std::io::ErrorKind::WouldBlock, "idle"))
            }
        }
        assert!(read_request(&mut BufReader::new(Idle), None)
            .unwrap()
            .is_none());
        struct Broken;
        impl Read for Broken {
            fn read(&mut self, _: &mut [u8]) -> std::io::Result<usize> {
                Err(std::io::Error::new(
                    std::io::ErrorKind::ConnectionReset,
                    "rst",
                ))
            }
        }
        assert!(read_request(&mut BufReader::new(Broken), None).is_err());
    }

    #[test]
    fn read_request_rejects_malformed_and_oversized_input() {
        let err = |raw: &str| parse(raw).unwrap_err().to_string();
        assert_eq!(err("\r\n\r\n"), "empty request line");
        assert_eq!(
            err("GET / HTTP/1.1\r\nContent-Length: nope\r\n\r\n"),
            "bad content-length"
        );
        assert_eq!(
            err(&format!(
                "POST / HTTP/1.1\r\nContent-Length: {}\r\n\r\n",
                MAX_BODY + 1
            )),
            "body too large"
        );
        assert_eq!(
            err("POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"),
            "transfer-encoding not supported"
        );
        let long = format!("GET /{} HTTP/1.1\r\n\r\n", "a".repeat(MAX_LINE as usize));
        assert_eq!(err(&long), "line too long");
        let many: String = (0..=MAX_HEADERS).map(|i| format!("X-{i}: v\r\n")).collect();
        assert_eq!(
            err(&format!("GET / HTTP/1.1\r\n{many}\r\n")),
            "too many headers"
        );
        // Declared body longer than what was sent.
        assert!(parse("POST / HTTP/1.1\r\nContent-Length: 100\r\n\r\nshort").is_err());
        // EOF in the middle of headers ends the header block.
        let req = parse("GET / HTTP/1.1\r\nHost: h\r\n").unwrap().unwrap();
        assert_eq!(req.header("host"), Some("h"));
    }

    #[test]
    fn write_response_emits_cache_retry_auth_and_connection_headers() {
        let mut out = Vec::new();
        let mut r = HttpResponse::json(429, "{}".into());
        r.retry_after = Some(3);
        write_response(&mut out, &r, false).unwrap();
        let s = String::from_utf8(out).unwrap();
        assert!(s.starts_with("HTTP/1.1 429 Too Many Requests\r\n"), "{s}");
        assert!(s.contains("Retry-After: 3\r\n"));
        assert!(s.contains("Cache-Control: no-store\r\n"));
        assert!(s.contains("Connection: close\r\n\r\n{}"));

        let mut out = Vec::new();
        let mut r = HttpResponse::json(401, "{}".into());
        r.cache_control = crate::service::CacheControl::Public(60);
        write_response(&mut out, &r, true).unwrap();
        let s = String::from_utf8(out).unwrap();
        assert!(s.contains("WWW-Authenticate: Bearer\r\n"));
        assert!(s.contains("Cache-Control: public, max-age=60\r\n"));
        assert!(s.contains("Connection: keep-alive\r\n"));
        assert!(!s.contains("Retry-After"));
    }

    #[test]
    fn write_response_encoded_emits_gzip_headers_and_roundtrips_body() {
        let payload = "{\"hello\":\"world\"}".repeat(64);
        let mut r = HttpResponse::json(200, payload.clone());
        let out = compression::maybe_compress(
            true,
            1,
            3,
            Some("gzip"),
            r.content_type,
            r.body.as_bytes(),
        )
        .unwrap();
        r.body = out.body.clone().into();
        let mut wire = Vec::new();
        write_response_encoded(&mut wire, &r, false, out.coding, true).unwrap();
        let text = String::from_utf8_lossy(&wire);
        assert!(text.contains("Content-Encoding: gzip\r\n"));
        assert!(text.contains("Vary: Accept-Encoding\r\n"));
        assert!(text.contains(&format!("Content-Length: {}\r\n", out.body.len())));
        let split = wire.windows(4).position(|w| w == b"\r\n\r\n").unwrap() + 4;
        use flate2::read::GzDecoder;
        use std::io::Read;
        let mut decoded = String::new();
        GzDecoder::new(&wire[split..])
            .read_to_string(&mut decoded)
            .unwrap();
        assert_eq!(decoded, payload);
    }

    #[test]
    fn encode_response_respects_config_threshold_and_negotiation() {
        let mut cfg = ServerConfig::default();
        let mut resp = HttpResponse::json(200, "x".repeat(2048));
        assert_eq!(
            encode_response(&mut resp, &cfg, Some("zstd")),
            ContentCoding::Zstd
        );
        assert!(resp.body.len() < 2048);

        let mut resp = HttpResponse::json(200, "small".into());
        assert_eq!(
            encode_response(&mut resp, &cfg, Some("gzip")),
            ContentCoding::Identity
        );

        cfg.compression_enabled = false;
        let mut resp = HttpResponse::json(200, "x".repeat(2048));
        assert_eq!(
            encode_response(&mut resp, &cfg, Some("gzip")),
            ContentCoding::Identity
        );
        assert_eq!(resp.body.len(), 2048);

        cfg.compression_enabled = true;
        let mut resp = HttpResponse::text(200, "y".repeat(2048));
        assert_eq!(
            encode_response(&mut resp, &cfg, None),
            ContentCoding::Identity
        );

        let mut resp = HttpResponse::binary(200, vec![7u8; 2048]);
        assert_eq!(
            encode_response(&mut resp, &cfg, Some("gzip")),
            ContentCoding::Gzip
        );
    }

    #[test]
    fn options_from_config_clamp_and_map_keep_alive() {
        let mut c = ServerConfig::default();
        let o = ServerOptions::from(&c);
        assert_eq!(
            (o.workers, o.queue, o.max_requests_per_conn),
            (256, 1024, 1000)
        );
        assert_eq!(o.keep_alive, Some(Duration::from_secs(5)));
        assert_eq!(o.shutdown_timeout, Duration::from_secs(25));
        c.keep_alive_secs = 0;
        c.workers = 0;
        c.queue = 0;
        c.max_requests_per_conn = 0;
        let o = ServerOptions::from(&c);
        assert_eq!(o.keep_alive, None);
        assert_eq!((o.workers, o.queue, o.max_requests_per_conn), (1, 1, 1));
        let ops = ServerOptions::ops();
        assert!(ops.workers < 16 && ops.keep_alive.is_some());
    }

    #[test]
    fn keep_alive_serves_many_requests_on_one_connection() {
        let (addr, stop, h) = start(service(), opts(2, 8));
        let c = TcpStream::connect(addr).unwrap();
        let mut w = c.try_clone().unwrap();
        let mut r = BufReader::new(c);
        for _ in 0..5 {
            w.write_all(b"GET /blocks/tip/height HTTP/1.1\r\nHost: x\r\n\r\n")
                .unwrap();
            let (head, body) = read_response(&mut r);
            assert!(head.starts_with("HTTP/1.1 200 OK"), "{head}");
            assert!(head.contains("Connection: keep-alive"), "{head}");
            assert!(head.contains("Cache-Control: public, max-age=1"), "{head}");
            assert_eq!(body, "123");
        }
        // Client asks to close: server answers then closes.
        w.write_all(b"GET /healthz HTTP/1.1\r\nConnection: close\r\n\r\n")
            .unwrap();
        let (head, body) = read_response(&mut r);
        assert!(head.contains("Connection: close") && body == "ok");
        let mut rest = Vec::new();
        assert_eq!(r.read_to_end(&mut rest).unwrap(), 0);
        stop.trigger();
        h.join().unwrap().unwrap();
    }

    #[test]
    fn max_requests_per_conn_closes_the_connection() {
        let mut o = opts(1, 8);
        o.max_requests_per_conn = 2;
        let (addr, stop, h) = start(service(), o);
        let c = TcpStream::connect(addr).unwrap();
        let mut w = c.try_clone().unwrap();
        let mut r = BufReader::new(c);
        w.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").unwrap();
        assert!(read_response(&mut r).0.contains("keep-alive"));
        w.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").unwrap();
        assert!(read_response(&mut r).0.contains("Connection: close"));
        stop.trigger();
        h.join().unwrap().unwrap();
    }

    #[test]
    fn keep_alive_disabled_closes_after_each_response() {
        let mut o = opts(1, 8);
        o.keep_alive = None;
        let (addr, stop, h) = start(service(), o);
        let mut c = TcpStream::connect(addr).unwrap();
        c.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").unwrap();
        let mut s = String::new();
        c.read_to_string(&mut s).unwrap();
        assert!(s.contains("Connection: close") && s.ends_with("ok"), "{s}");
        stop.trigger();
        h.join().unwrap().unwrap();
    }

    #[test]
    fn idle_keep_alive_connection_is_closed_after_the_timeout() {
        let mut o = opts(1, 8);
        o.keep_alive = Some(Duration::from_millis(20));
        let (addr, stop, h) = start(service(), o);
        let c = TcpStream::connect(addr).unwrap();
        let mut w = c.try_clone().unwrap();
        let mut r = BufReader::new(c);
        w.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").unwrap();
        read_response(&mut r);
        // No second request: the server hangs up silently (no 400).
        let mut rest = Vec::new();
        assert_eq!(r.read_to_end(&mut rest).unwrap(), 0);
        stop.trigger();
        h.join().unwrap().unwrap();
    }

    #[test]
    fn malformed_request_gets_400_and_close() {
        let (addr, stop, h) = start(service(), opts(1, 8));
        let mut c = TcpStream::connect(addr).unwrap();
        c.write_all(b"\r\n\r\n").unwrap();
        let mut s = String::new();
        let _ = c.read_to_string(&mut s);
        assert!(s.starts_with("HTTP/1.1 400"), "{s}");
        // A connection closed without sending anything is simply dropped.
        drop(TcpStream::connect(addr).unwrap());
        stop.trigger();
        h.join().unwrap().unwrap();
    }

    #[test]
    fn full_queue_sheds_with_503_and_counts_it() {
        // One worker, queue of one: hold the worker with a kept-alive connection
        // (proving the worker dequeued `busy`), fill the 1-slot queue, then the
        // next connection is deterministically shed.
        let svc = service();
        let mut o = opts(1, 1);
        o.shutdown_timeout = Duration::from_millis(20);
        let (addr, stop, h) = start(svc.clone(), o);
        let busy = TcpStream::connect(addr).unwrap();
        let mut busy_w = busy.try_clone().unwrap();
        let mut busy_r = BufReader::new(busy);
        busy_w.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").unwrap();
        assert!(read_response(&mut busy_r).0.contains("keep-alive"));
        // Worker 0 is now blocked inside `handle_connection` waiting for a 2nd
        // request on `busy`. Connect additional clients until one is shed with
        // 503 (the 1st fills the 1-slot channel once accepted by `dispatch`,
        // and the next is deterministically shed).
        let mut held = Vec::new();
        let mut shed_resp = String::new();
        for _ in 0..8 {
            let mut conn = TcpStream::connect(addr).unwrap();
            conn.set_read_timeout(Some(Duration::from_millis(50)))
                .unwrap();
            let mut buf = String::new();
            let _ = conn.read_to_string(&mut buf);
            if buf.starts_with("HTTP/1.1 503") {
                shed_resp = buf;
                break;
            }
            held.push(conn);
        }
        assert!(
            shed_resp.starts_with("HTTP/1.1 503 Service Unavailable\r\n"),
            "{shed_resp}"
        );
        assert!(shed_resp.contains("Retry-After: 1\r\n"));
        assert!(shed_resp.ends_with("{\"error\":\"server overload\"}"));
        assert!(svc.metrics.render().contains("bidx_shed_total 1\n"));
        stop.trigger();
        // The busy worker is still blocked reading `busy` (keep_alive timeout), so
        // the shutdown timeout path is taken and serve_until still returns.
        h.join().unwrap().unwrap();
        drop((busy_w, busy_r, held));
    }

    #[test]
    fn stop_closes_kept_alive_connections_after_the_current_request() {
        let (addr, stop, h) = start(service(), opts(2, 8));
        let c = TcpStream::connect(addr).unwrap();
        let mut w = c.try_clone().unwrap();
        let mut r = BufReader::new(c);
        w.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").unwrap();
        assert!(read_response(&mut r).0.contains("keep-alive"));
        stop.trigger();
        // Next request on the existing connection is answered, then closed.
        w.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").unwrap();
        let (head, _) = read_response(&mut r);
        assert!(head.contains("Connection: close"), "{head}");
        h.join().unwrap().unwrap();
        // Listener is gone (or no longer accepting into workers).
        let mut late = Vec::new();
        if let Ok(mut c) = TcpStream::connect(addr) {
            let _ = c.write_all(b"GET /healthz HTTP/1.1\r\n\r\n");
            let _ = c.read_to_end(&mut late);
        }
        assert!(late.is_empty());
    }

    #[test]
    fn serve_binds_serves_and_stops() {
        let probe = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = probe.local_addr().unwrap();
        drop(probe);
        let mut cfg = Config::default();
        cfg.server.workers = 2;
        cfg.server.shutdown_timeout_secs = 1;
        let svc = service_with_cfg(&[], cfg);
        let stop = Arc::new(Shutdown::new());
        let (s2, svc2) = (stop.clone(), svc.clone());
        let h = std::thread::spawn(move || serve(&addr.to_string(), svc2, s2));
        let mut last = String::new();
        for _ in 0..100 {
            if let Ok(mut c) = TcpStream::connect(addr) {
                c.write_all(b"GET /healthz HTTP/1.1\r\nConnection: close\r\n\r\n")
                    .unwrap();
                let _ = c.read_to_string(&mut last);
                if last.contains("200 OK") {
                    break;
                }
            }
            std::thread::sleep(Duration::from_millis(10));
        }
        assert!(last.contains("200 OK"), "got: {last}");
        stop.trigger();
        h.join().unwrap().unwrap();
        // Bind failure surfaces as an error.
        assert!(serve("not-an-addr:99999", svc, Arc::new(Shutdown::new())).is_err());
    }

    #[test]
    fn read_request_async_parses_and_rejects_invalid_headers() {
        let rt = tokio::runtime::Builder::new_current_thread()
            .enable_all()
            .build()
            .unwrap();
        rt.block_on(async {
            let raw = b"POST /tx?a=1 HTTP/1.1\r\nHost: h\r\nno-colon\r\nContent-Length: 2\r\n\r\n{}";
            let mut r = TokioBufReader::new(&raw[..]);
            let req = read_request_async(&mut r, None).await.unwrap().unwrap();
            assert_eq!(req.method, "POST");
            assert_eq!(req.body, "{}");
            assert!(req.keep_alive);

            // HTTP/1.0 Keep-Alive vs default close
            let r10 = b"GET / HTTP/1.0\r\nConnection: keep-alive\r\n\r\n";
            assert!(read_request_async(&mut TokioBufReader::new(&r10[..]), None)
                .await
                .unwrap()
                .unwrap()
                .keep_alive);
            let r10_close = b"GET / HTTP/1.0\r\n\r\n";
            assert!(!read_request_async(&mut TokioBufReader::new(&r10_close[..]), None)
                .await
                .unwrap()
                .unwrap()
                .keep_alive);

            // EOF + error cases
            assert!(read_request_async(&mut TokioBufReader::new(&b""[..]), None)
                .await
                .unwrap()
                .is_none());
            assert!(read_request_async(&mut TokioBufReader::new(&b"\r\n"[..]), None)
                .await
                .is_err());
            assert!(read_request_async(
                &mut TokioBufReader::new(&b"POST / HTTP/1.1\r\nTransfer-Encoding: chunked\r\n\r\n"[..]),
                None
            )
            .await
            .is_err());
            assert!(read_request_async(
                &mut TokioBufReader::new(&b"POST / HTTP/1.1\r\nContent-Length: 99999999\r\n\r\n"[..]),
                None
            )
            .await
            .is_err());
            let long_line = format!("GET /{} HTTP/1.1\r\n\r\n", "x".repeat(MAX_LINE as usize));
            assert!(read_request_async(&mut TokioBufReader::new(long_line.as_bytes()), None)
                .await
                .is_err());
            let many_hdrs: String = (0..=MAX_HEADERS).map(|i| format!("X-{i}: v\r\n")).collect();
            let raw_many = format!("GET / HTTP/1.1\r\n{many_hdrs}\r\n");
            assert!(read_request_async(&mut TokioBufReader::new(raw_many.as_bytes()), None)
                .await
                .is_err());
        });
    }

    #[test]
    fn a_zero_keep_alive_timeout_closes_after_the_first_response() {
        // set_read_timeout(Some(0)) is rejected by the OS layer; the worker
        // must close the connection instead of spinning.
        let mut o = opts(1, 8);
        o.keep_alive = Some(Duration::ZERO);
        let (addr, stop, h) = start(service(), o);
        let c = TcpStream::connect(addr).unwrap();
        let mut w = c.try_clone().unwrap();
        let mut r = BufReader::new(c);
        w.write_all(b"GET /healthz HTTP/1.1\r\n\r\n").unwrap();
        assert!(read_response(&mut r).0.contains("keep-alive"));
        let mut rest = Vec::new();
        assert_eq!(r.read_to_end(&mut rest).unwrap(), 0);
        stop.trigger();
        h.join().unwrap().unwrap();
    }

    #[test]
    fn serve_listener_uses_the_service_config() {
        let listener = TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        let svc = service();
        std::thread::spawn(move || serve_listener(listener, svc));
        let mut c = TcpStream::connect(addr).unwrap();
        c.write_all(b"GET /healthz HTTP/1.0\r\n\r\n").unwrap();
        let mut s = String::new();
        c.read_to_string(&mut s).unwrap();
        assert!(
            s.starts_with("HTTP/1.1 200 OK") && s.contains("Connection: close"),
            "{s}"
        );
    }

    #[test]
    fn peer_ip_reaches_the_rate_limiter() {
        let mut cfg = Config::default();
        cfg.rate_limit.per_ip_rps = 0.001;
        cfg.rate_limit.per_ip_burst = 1.0;
        let svc = service_with_cfg(
            &[("max(height)", r#"{"data":[{"height":1}],"rows":1}"#)],
            cfg,
        );
        let (addr, stop, h) = start(svc, opts(1, 8));
        let c = TcpStream::connect(addr).unwrap();
        let mut w = c.try_clone().unwrap();
        let mut r = BufReader::new(c);
        w.write_all(b"GET /blocks/tip/height HTTP/1.1\r\n\r\n")
            .unwrap();
        assert!(read_response(&mut r).0.starts_with("HTTP/1.1 200"));
        w.write_all(b"GET /blocks/tip/height HTTP/1.1\r\n\r\n")
            .unwrap();
        let (head, _) = read_response(&mut r);
        assert!(head.starts_with("HTTP/1.1 429"), "{head}");
        assert!(head.contains("Retry-After: "), "{head}");
        drop((w, r));
        stop.trigger();
        h.join().unwrap().unwrap();
    }
}
