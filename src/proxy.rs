//! The proxies: goblin listens where the app expects its dependency and forwards traffic.
//!
//! - `postgres` proxies understand message boundaries, so every statement becomes a step the
//!   scheduler can hold, reorder or fault.
//! - `http` proxies understand HTTP/1.1 requests, so faults can target routes: errors,
//!   timeouts, slow or dropped responses, duplicate delivery.
//! - `tcp` proxies forward bytes and can only add latency or reset connections.
//!
//! goblin always speaks plaintext: it refuses SSL/GSS encryption requests from the app (the
//! app must allow `sslmode=disable` or `prefer`) and connects to the upstream without TLS.

use crate::config::{ProxyCfg, ProxyKind};
use crate::pgwire::{self, Frame};
use crate::sched::{Action, ConnId, HttpDecision, Msg, Scheduler};
use crate::sql::{self, Effects};
use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use http_body_util::{BodyExt, Full};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU32, AtomicU64, Ordering};
use std::time::Duration;
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::tcp::{OwnedReadHalf, OwnedWriteHalf};
use tokio::net::{TcpListener, TcpStream};

/// All proxies plus the scheduler. Lives for as long as the process (or daemon) does.
pub struct Engine {
    pub sched: Scheduler,
    pub proxies: Vec<ProxyCfg>,
    pub stats: Arc<EngineStats>,
}

#[derive(Default)]
pub struct EngineStats {
    pub total_conns: AtomicU64,
    pub open_conns: AtomicU64,
}

impl Engine {
    /// Bind every proxy, then start serving. Binding all of them first means a port
    /// conflict leaves nothing half-started.
    pub async fn start(proxies: &[ProxyCfg]) -> Result<Self> {
        let mut listeners = Vec::with_capacity(proxies.len());
        for p in proxies {
            let l = TcpListener::bind(&p.listen).await.map_err(|e| {
                if e.kind() == std::io::ErrorKind::AddrInUse {
                    anyhow::anyhow!(
                        "proxy {:?}: {} is already in use. If another goblin owns it, it must be serving this project; otherwise stop whatever holds the port or change `listen` in goblin.toml",
                        p.name,
                        p.listen
                    )
                } else {
                    anyhow::anyhow!("proxy {:?}: cannot listen on {}: {e}", p.name, p.listen)
                }
            })?;
            listeners.push(l);
        }
        let sched = Scheduler::spawn();
        let stats = Arc::new(EngineStats::default());
        let next_conn = Arc::new(AtomicU64::new(1));
        for (listener, p) in listeners.into_iter().zip(proxies) {
            tokio::spawn(accept_loop(
                listener,
                p.clone(),
                sched.clone(),
                stats.clone(),
                next_conn.clone(),
            ));
        }
        Ok(Self {
            sched,
            proxies: proxies.to_vec(),
            stats,
        })
    }
}

async fn accept_loop(
    listener: TcpListener,
    p: ProxyCfg,
    sched: Scheduler,
    stats: Arc<EngineStats>,
    next_conn: Arc<AtomicU64>,
) {
    loop {
        let client = match listener.accept().await {
            Ok((c, _)) => c,
            Err(_) => {
                // Out of file descriptors and the like: back off instead of spinning.
                tokio::time::sleep(Duration::from_millis(50)).await;
                continue;
            }
        };
        let _ = client.set_nodelay(true);
        let conn = next_conn.fetch_add(1, Ordering::Relaxed);
        let (p, sched, stats) = (p.clone(), sched.clone(), stats.clone());
        tokio::spawn(async move {
            stats.total_conns.fetch_add(1, Ordering::Relaxed);
            stats.open_conns.fetch_add(1, Ordering::Relaxed);
            let res = match p.kind {
                ProxyKind::Postgres => pg_conn(client, &p, conn, &sched).await,
                ProxyKind::Tcp => tcp_conn(client, &p, conn, &sched).await,
                ProxyKind::Http => http_conn(client, &p, conn, &sched).await,
            };
            sched.send(Msg::Close { conn });
            stats.open_conns.fetch_sub(1, Ordering::Relaxed);
            if let Err(e) = res
                && std::env::var_os("GOBLIN_DEBUG").is_some()
            {
                eprintln!("goblin: {} conn {conn}: {e:#}", p.name);
            }
        });
    }
}

// ---------------------------------------------------------------------------
// Postgres
// ---------------------------------------------------------------------------

struct Shared {
    /// Set once the server sends its first ReadyForQuery: authentication is done and
    /// statements may be steered.
    ready: AtomicBool,
    /// Drop the reply to the current step and cut the client (lost commit ack).
    lose_ack: AtomicBool,
    /// Released steps that ended with Flush and have had no reply yet. They complete on
    /// the next server message instead of on ReadyForQuery.
    flushes: AtomicU32,
}

async fn pg_conn(
    mut client: TcpStream,
    p: &ProxyCfg,
    conn: ConnId,
    sched: &Scheduler,
) -> Result<()> {
    // Startup phase: answer encryption requests ourselves, then forward the startup message.
    let mut buf = BytesMut::with_capacity(8 * 1024);
    let startup: Frame = loop {
        let f = loop {
            if let Some(f) = pgwire::take_untyped(&mut buf)? {
                break f;
            }
            if client.read_buf(&mut buf).await? == 0 {
                return Ok(());
            }
        };
        match f.startup_code() {
            Some(pgwire::SSL_REQUEST) | Some(pgwire::GSSENC_REQUEST) => {
                client.write_all(pgwire::REFUSE_ENCRYPTION).await?;
            }
            _ => break f,
        }
    };
    let mut upstream = TcpStream::connect(&p.upstream)
        .await
        .with_context(|| format!("connecting to upstream {}", p.upstream))?;
    let _ = upstream.set_nodelay(true);
    upstream.write_all(&startup.raw).await?;
    if startup.startup_code() == Some(pgwire::CANCEL_REQUEST) {
        // A cancel request is a one-shot side channel; just relay.
        if !buf.is_empty() {
            upstream.write_all(&buf).await?;
        }
        tokio::io::copy_bidirectional(&mut client, &mut upstream).await?;
        return Ok(());
    }
    sched.send(Msg::Open {
        target: p.name.clone(),
        conn,
    });
    let shared = Arc::new(Shared {
        ready: AtomicBool::new(false),
        lose_ack: AtomicBool::new(false),
        flushes: AtomicU32::new(0),
    });
    let (cr, cw) = client.into_split();
    let (ur, uw) = upstream.into_split();
    tokio::select! {
        r = pg_client_to_server(cr, uw, buf, conn, sched, shared.clone()) => r,
        r = pg_server_to_client(ur, cw, conn, sched, shared) => r,
    }
}

async fn pg_client_to_server(
    mut cr: OwnedReadHalf,
    mut uw: OwnedWriteHalf,
    mut buf: BytesMut,
    conn: ConnId,
    sched: &Scheduler,
    shared: Arc<Shared>,
) -> Result<()> {
    // Prepared statements by name, so a Bind can be attributed to its SQL.
    let mut stmts: HashMap<String, String> = HashMap::new();
    // The step being assembled: frames to forward and the SQL they carry.
    let mut frames: Vec<Bytes> = Vec::new();
    let mut sqls: Vec<String> = Vec::new();
    let mut fx = Effects::default();
    loop {
        while let Some(f) = pgwire::take_typed(&mut buf)? {
            if !shared.ready.load(Ordering::Acquire) {
                // Authentication phase: forward as-is.
                uw.write_all(&f.raw).await?;
                continue;
            }
            // Does this message end a step, and how does the step complete?
            let mut ends_step: Option<Completion> = None;
            match f.tag.unwrap() {
                b'Q' => {
                    if let Some(sql) = pgwire::query_sql(&f) {
                        fx = fx.merge(Effects::of(&sql));
                        sqls.push(sql);
                    }
                    ends_step = Some(Completion::Ready);
                }
                b'P' => {
                    if let Some((name, sql)) = pgwire::parse_stmt(&f) {
                        stmts.insert(name, sql);
                    }
                }
                b'B' => {
                    if let Some((_, name)) = pgwire::bind_stmt(&f)
                        && let Some(sql) = stmts.get(&name)
                    {
                        fx = fx.merge(Effects::of(sql));
                        sqls.push(sql.clone());
                    }
                }
                // Sync and FunctionCall are answered with ReadyForQuery; Flush is not.
                b'S' | b'F' => ends_step = Some(Completion::Ready),
                b'H' => ends_step = Some(Completion::Reply),
                b'X' => {
                    frames.push(f.raw);
                    write_frames(&mut uw, &mut frames).await?;
                    return Ok(());
                }
                // COPY data belongs to a step already released: forward it immediately.
                b'd' | b'c' | b'f' => {
                    frames.push(f.raw);
                    write_frames(&mut uw, &mut frames).await?;
                    continue;
                }
                _ => {}
            }
            frames.push(f.raw);
            if let Some(completion) = ends_step {
                let sql = sql::compact(&sqls.join("; "), 160);
                let d = sched.step(conn, sql, std::mem::take(&mut fx)).await;
                sqls.clear();
                if d.delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(d.delay_ms)).await;
                }
                match d.action {
                    Action::Reset => {
                        reset(cr.as_ref(), uw.as_ref());
                        bail!("reset by fault");
                    }
                    Action::LoseAck => shared.lose_ack.store(true, Ordering::Release),
                    Action::Forward => {}
                }
                if completion == Completion::Reply {
                    shared.flushes.fetch_add(1, Ordering::AcqRel);
                }
                write_frames(&mut uw, &mut frames).await?;
            }
        }
        if cr.read_buf(&mut buf).await? == 0 {
            write_frames(&mut uw, &mut frames).await?;
            return Ok(());
        }
    }
}

async fn write_frames(w: &mut OwnedWriteHalf, frames: &mut Vec<Bytes>) -> Result<()> {
    if frames.len() == 1 {
        w.write_all(&frames[0]).await?;
    } else if !frames.is_empty() {
        let total: usize = frames.iter().map(|f| f.len()).sum();
        let mut out = BytesMut::with_capacity(total);
        for f in frames.iter() {
            out.extend_from_slice(f);
        }
        w.write_all(&out).await?;
    }
    frames.clear();
    Ok(())
}

async fn pg_server_to_client(
    mut ur: OwnedReadHalf,
    mut cw: OwnedWriteHalf,
    conn: ConnId,
    sched: &Scheduler,
    shared: Arc<Shared>,
) -> Result<()> {
    let mut buf = BytesMut::with_capacity(16 * 1024);
    let mut out = BytesMut::with_capacity(16 * 1024);
    loop {
        if ur.read_buf(&mut buf).await? == 0 {
            return Ok(());
        }
        while let Some(f) = pgwire::take_typed(&mut buf)? {
            let is_ready = f.tag == Some(b'Z');
            if shared.lose_ack.load(Ordering::Acquire) {
                // Swallow the reply; once the server is done, cut the client.
                if is_ready {
                    if !out.is_empty() {
                        cw.write_all(&out).await?;
                    }
                    let _ = cw.shutdown().await;
                    bail!("lost commit ack (fault)");
                }
                continue;
            }
            out.extend_from_slice(&f.raw);
            // A reply completes the oldest step that ended with Flush. ReadyForQuery
            // completes any that got no reply of their own.
            // Only this task decrements `flushes`, so load-then-subtract cannot underflow.
            let flushed = if is_ready {
                shared.flushes.swap(0, Ordering::AcqRel)
            } else if shared.flushes.load(Ordering::Acquire) > 0 {
                shared.flushes.fetch_sub(1, Ordering::AcqRel);
                1
            } else {
                0
            };
            if flushed > 0 {
                // Deliver what the client is waiting for before releasing anyone else.
                cw.write_all(&out).await?;
                out.clear();
                for _ in 0..flushed {
                    sched.send(Msg::Ready { conn, status: None });
                }
            }
            if is_ready {
                let status = pgwire::ready_status(&f).unwrap_or(b'I');
                // Mark the connection ready before the client can see this reply, or its
                // first statement could slip through unsteered.
                shared.ready.store(true, Ordering::Release);
                // Deliver the reply before telling the scheduler, so the client sees its
                // result no later than the next released statement starts.
                cw.write_all(&out).await?;
                out.clear();
                sched.send(Msg::Ready {
                    conn,
                    status: Some(status),
                });
            }
        }
        if !out.is_empty() {
            cw.write_all(&out).await?;
            out.clear();
        }
    }
}

/// Make both sockets close with a TCP RST (connection reset) rather than a clean FIN
/// when they are dropped, the way a crashed peer or a middlebox timeout looks.
fn reset(client: &TcpStream, upstream: &TcpStream) {
    let _ = client.set_zero_linger();
    let _ = upstream.set_zero_linger();
}

/// How the server signals that a step finished.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Completion {
    /// `ReadyForQuery` (after `Query`, `Sync` or `FunctionCall`).
    Ready,
    /// Any reply (after `Flush`, which the server answers without `ReadyForQuery`).
    Reply,
}

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

/// A concrete error type keeps hyper's service bounds simple (a boxed `dyn Error` trips
/// higher-ranked lifetime inference inside `tokio::spawn`).
type HttpError = std::io::Error;

/// Headers that describe one hop, not the message; never forwarded.
const HOP_BY_HOP: &[&str] = &[
    "connection",
    "keep-alive",
    "proxy-connection",
    "transfer-encoding",
    "te",
    "trailer",
    "upgrade",
    "content-length",
];

fn upstream_client() -> &'static reqwest::Client {
    static CLIENT: std::sync::OnceLock<reqwest::Client> = std::sync::OnceLock::new();
    CLIENT.get_or_init(|| {
        reqwest::Client::builder()
            .redirect(reqwest::redirect::Policy::none())
            .no_proxy()
            .build()
            .expect("http client")
    })
}

/// One buffered request, ready to send upstream (possibly twice).
struct Outbound {
    method: reqwest::Method,
    url: String,
    headers: reqwest::header::HeaderMap,
    body: Bytes,
}

impl Outbound {
    /// Send upstream; an unreachable upstream becomes a 502, as a real gateway would answer.
    async fn forward(&self) -> hyper::Response<Full<Bytes>> {
        match self.send().await {
            Ok(r) => r,
            Err(e) => plain(502, format!("goblin: upstream {} failed: {e}", self.url)),
        }
    }

    async fn send(&self) -> Result<hyper::Response<Full<Bytes>>, reqwest::Error> {
        let resp = upstream_client()
            .request(self.method.clone(), &self.url)
            .headers(self.headers.clone())
            .body(self.body.clone())
            .send()
            .await?;
        let mut out = hyper::Response::builder().status(resp.status().as_u16());
        for (k, v) in resp.headers() {
            if !HOP_BY_HOP.contains(&k.as_str()) {
                out = out.header(k.as_str(), v.as_bytes());
            }
        }
        let body = resp.bytes().await?;
        Ok(out.body(Full::new(body)).expect("valid response"))
    }
}

fn fault(msg: &str) -> HttpError {
    std::io::Error::other(msg.to_string())
}

fn plain(status: u16, text: String) -> hyper::Response<Full<Bytes>> {
    hyper::Response::builder()
        .status(status)
        .header("content-type", "text/plain")
        .body(Full::new(Bytes::from(text)))
        .expect("valid response")
}

async fn http_conn(client: TcpStream, p: &ProxyCfg, conn: ConnId, sched: &Scheduler) -> Result<()> {
    sched.send(Msg::Open {
        target: p.name.clone(),
        conn,
    });
    let (target, upstream, sched) = (p.name.clone(), p.upstream.clone(), sched.clone());
    let svc = hyper::service::service_fn(move |req: hyper::Request<hyper::body::Incoming>| {
        let (target, upstream, sched) = (target.clone(), upstream.clone(), sched.clone());
        async move { http_request(req, &target, &upstream, conn, &sched).await }
    });
    hyper::server::conn::http1::Builder::new()
        .serve_connection(hyper_util::rt::TokioIo::new(client), svc)
        .await
        .map_err(|e| anyhow::anyhow!("http: {e}"))
}

/// Handle one request: ask the scheduler what to do, then do it. Returning an error makes
/// hyper close the connection without a response.
async fn http_request(
    req: hyper::Request<hyper::body::Incoming>,
    target: &str,
    upstream: &str,
    conn: ConnId,
    sched: &Scheduler,
) -> Result<hyper::Response<Full<Bytes>>, HttpError> {
    let (parts, body) = req.into_parts();
    let path = parts
        .uri
        .path_and_query()
        .map_or("/", |pq| pq.as_str())
        .to_string();
    let mut headers = reqwest::header::HeaderMap::new();
    for (k, v) in &parts.headers {
        if !HOP_BY_HOP.contains(&k.as_str()) {
            headers.append(k.clone(), v.clone());
        }
    }
    let out = Outbound {
        method: parts.method.clone(),
        url: format!("http://{upstream}{path}"),
        headers,
        body: body
            .collect()
            .await
            .map_err(|e| fault(&format!("reading request: {e}")))?
            .to_bytes(),
    };
    let (latency, decision) = sched.http(target, conn, parts.method.as_str(), &path).await;
    if latency > 0 {
        tokio::time::sleep(Duration::from_millis(latency)).await;
    }
    Ok(match decision {
        HttpDecision::Forward => out.forward().await,
        HttpDecision::Reset => return Err(fault("reset by fault")),
        HttpDecision::Error(status) => plain(status, format!("goblin: injected {status}")),
        HttpDecision::Timeout(ms) => {
            tokio::time::sleep(Duration::from_millis(ms)).await;
            return Err(fault("timeout fault"));
        }
        HttpDecision::Delay(ms) => {
            let resp = out.forward().await;
            tokio::time::sleep(Duration::from_millis(ms)).await;
            resp
        }
        HttpDecision::DropResponse => {
            out.forward().await;
            return Err(fault("response dropped by fault"));
        }
        HttpDecision::Duplicate => {
            let first = out.forward().await;
            out.forward().await;
            first
        }
    })
}

// ---------------------------------------------------------------------------
// Generic TCP
// ---------------------------------------------------------------------------

async fn tcp_conn(client: TcpStream, p: &ProxyCfg, conn: ConnId, sched: &Scheduler) -> Result<()> {
    let upstream = TcpStream::connect(&p.upstream)
        .await
        .with_context(|| format!("connecting to upstream {}", p.upstream))?;
    let _ = upstream.set_nodelay(true);
    sched.send(Msg::Open {
        target: p.name.clone(),
        conn,
    });
    let (mut cr, mut cw) = client.into_split();
    let (mut ur, mut uw) = upstream.into_split();
    let name = p.name.clone();
    let c2u = async {
        let mut buf = vec![0u8; 32 * 1024];
        loop {
            let n = cr.read(&mut buf).await?;
            if n == 0 {
                let _ = uw.shutdown().await;
                return Ok::<_, anyhow::Error>(());
            }
            let d = sched.chunk(&name, conn).await;
            if d.delay_ms > 0 {
                tokio::time::sleep(Duration::from_millis(d.delay_ms)).await;
            }
            if d.action == Action::Reset {
                reset(cr.as_ref(), uw.as_ref());
                bail!("reset by fault");
            }
            uw.write_all(&buf[..n]).await?;
        }
    };
    let u2c = async {
        tokio::io::copy(&mut ur, &mut cw).await?;
        let _ = cw.shutdown().await;
        Ok::<_, anyhow::Error>(())
    };
    // Unlike postgres, generic protocols may half-close, so wait for both directions
    // unless one fails.
    tokio::try_join!(c2u, u2c)?;
    Ok(())
}

/// End-to-end proxy tests against a real Postgres. Set `GOBLIN_TEST_PG_URL`
/// (e.g. `postgres://shop:shop@127.0.0.1:54329/shop`) to run them; they are skipped otherwise.
#[cfg(test)]
mod pg_tests {
    use super::*;
    use crate::config::{Faults, Steer, Strategy};
    use crate::history::History;
    use crate::init::parse_pg_url;
    use crate::sched::RunPlan;

    fn upstream() -> Option<(String, String)> {
        let url = std::env::var("GOBLIN_TEST_PG_URL").ok()?;
        let p = parse_pg_url(&url)?;
        Some((url, format!("{}:{}", p.host, p.port)))
    }

    async fn engine(upstream: &str) -> (Engine, String) {
        // Pick a free port.
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let listen = l.local_addr().unwrap().to_string();
        drop(l);
        let cfg = ProxyCfg {
            name: "pg".into(),
            kind: ProxyKind::Postgres,
            listen: listen.clone(),
            upstream: upstream.into(),
        };
        (Engine::start(&[cfg]).await.unwrap(), listen)
    }

    fn via(url: &str, listen: &str) -> String {
        let p = parse_pg_url(url).unwrap();
        format!("{}{listen}{}", p.prefix, p.suffix)
    }

    async fn connect(url: &str) -> tokio_postgres::Client {
        let (c, conn) = tokio_postgres::connect(url, tokio_postgres::NoTls)
            .await
            .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        c
    }

    fn plan(strategy: Strategy, faults: Faults) -> RunPlan {
        RunPlan {
            seed: 1,
            steer: Steer {
                strategy,
                ..Default::default()
            },
            faults,
            steer_targets: vec!["pg".into()],
            fault_targets: vec!["pg".into()],
        }
    }

    #[tokio::test]
    async fn steered_queries_still_work() {
        let Some((url, up)) = upstream() else { return };
        let (engine, listen) = engine(&up).await;
        let proxied = via(&url, &listen);
        let a = connect(&proxied).await;
        let b = connect(&proxied).await;
        engine
            .sched
            .begin(plan(Strategy::Random, Faults::default()), History::new());
        engine.sched.inflight.store(2, Ordering::Relaxed);
        let work = |c: tokio_postgres::Client, n: i32| async move {
            for i in 0..10 {
                // Extended protocol with a prepared statement.
                let row = c
                    .query_one("select $1::int + $2::int", &[&n, &i])
                    .await
                    .unwrap();
                assert_eq!(row.get::<_, i32>(0), n + i);
                // Simple protocol, multi-statement transaction.
                c.batch_execute("begin; select 1; commit").await.unwrap();
            }
            c
        };
        let (a, b) = tokio::join!(work(a, 100), work(b, 200));
        let stats = engine.sched.end().await;
        assert!(stats.steered_steps >= 40, "{stats:?}");
        assert!(stats.contended > 0, "{stats:?}");
        // Pass-through after the run.
        assert_eq!(
            a.query_one("select 7", &[]).await.unwrap().get::<_, i32>(0),
            7
        );
        drop(b);
    }

    #[tokio::test]
    async fn pipelined_statements_on_one_connection() {
        // tokio-postgres pipelines concurrent queries on one connection: several Syncs can
        // arrive in one read, and only the oldest step of a connection may be released.
        let Some((url, up)) = upstream() else { return };
        let (engine, listen) = engine(&up).await;
        let a = connect(&via(&url, &listen)).await;
        let b = connect(&via(&url, &listen)).await;
        engine
            .sched
            .begin(plan(Strategy::Random, Faults::default()), History::new());
        engine.sched.inflight.store(2, Ordering::Relaxed);
        async fn q(c: &tokio_postgres::Client, n: i32) -> i32 {
            c.query_one("select $1::int", &[&n]).await.unwrap().get(0)
        }
        let (x, y, z, w) = tokio::join!(q(&a, 1), q(&a, 2), q(&b, 3), q(&a, 4));
        assert_eq!((x, y, z, w), (1, 2, 3, 4));
        let stats = engine.sched.end().await;
        assert!(stats.steered_steps >= 4, "{stats:?}");
    }

    #[tokio::test]
    async fn lost_commit_lands_but_client_errors() {
        let Some((url, up)) = upstream() else { return };
        let direct = connect(&url).await;
        direct
            .batch_execute("create table if not exists goblin_test_commits (k text)")
            .await
            .unwrap();
        let key = format!("k{}", std::process::id());
        let (engine, listen) = engine(&up).await;
        let c = connect(&via(&url, &listen)).await;
        let faults = Faults {
            lost_commit_probability: 1.0,
            ..Default::default()
        };
        engine
            .sched
            .begin(plan(Strategy::Off, faults), History::new());
        let res = c
            .batch_execute(&format!(
                "begin; insert into goblin_test_commits values ('{key}'); commit"
            ))
            .await;
        let stats = engine.sched.end().await;
        assert!(res.is_err(), "client should not see the commit succeed");
        assert_eq!(stats.faults, 1);
        let n: i64 = direct
            .query_one(
                "select count(*) from goblin_test_commits where k = $1",
                &[&key],
            )
            .await
            .unwrap()
            .get(0);
        assert_eq!(n, 1, "the commit must have landed");
    }

    #[tokio::test]
    async fn ssl_request_is_refused_and_plaintext_works() {
        let Some((url, up)) = upstream() else { return };
        let (_engine, listen) = engine(&up).await;
        // sslmode=prefer sends SSLRequest first; goblin answers N and the client continues.
        let mut proxied = via(&url, &listen);
        proxied.push_str(if proxied.contains('?') {
            "&sslmode=prefer"
        } else {
            "?sslmode=prefer"
        });
        let c = connect(&proxied).await;
        assert_eq!(
            c.query_one("select 1", &[]).await.unwrap().get::<_, i32>(0),
            1
        );
    }
}

/// The http proxy against a real in-process upstream that counts the requests it serves.
#[cfg(test)]
mod http_tests {
    use super::*;
    use crate::config::{Faults, HttpAction, HttpFault};
    use crate::history::History;
    use crate::sched::RunPlan;
    use std::sync::atomic::AtomicUsize;

    fn free_addr() -> String {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().to_string()
    }

    /// An upstream that answers `served N` and counts requests.
    async fn upstream() -> (String, Arc<AtomicUsize>) {
        let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
        let addr = listener.local_addr().unwrap().to_string();
        let served = Arc::new(AtomicUsize::new(0));
        let count = served.clone();
        tokio::spawn(async move {
            loop {
                let (sock, _) = listener.accept().await.unwrap();
                let count = count.clone();
                tokio::spawn(async move {
                    let svc = hyper::service::service_fn(move |_req| {
                        let n = count.fetch_add(1, Ordering::SeqCst) + 1;
                        async move { Ok::<_, HttpError>(plain(200, format!("served {n}"))) }
                    });
                    let _ = hyper::server::conn::http1::Builder::new()
                        .serve_connection(hyper_util::rt::TokioIo::new(sock), svc)
                        .await;
                });
            }
        });
        (addr, served)
    }

    async fn setup(action: Option<HttpAction>) -> (Engine, String, Arc<AtomicUsize>) {
        let (up, served) = upstream().await;
        let listen = free_addr();
        let cfg = ProxyCfg {
            name: "api".into(),
            kind: ProxyKind::Http,
            listen: listen.clone(),
            upstream: up,
        };
        let engine = Engine::start(&[cfg]).await.unwrap();
        if let Some(action) = action {
            let faults = Faults {
                http: vec![HttpFault {
                    matches: "POST /charge".into(),
                    action,
                    probability: 1.0,
                    status: 503,
                    latency_ms: [0, 0],
                    hang_ms: 50,
                    targets: None,
                }],
                ..Default::default()
            };
            engine.sched.begin(
                RunPlan {
                    seed: 1,
                    steer: Default::default(),
                    faults,
                    steer_targets: vec![],
                    fault_targets: vec!["api".into()],
                },
                History::new(),
            );
        }
        (engine, format!("http://{listen}"), served)
    }

    async fn post(base: &str, path: &str) -> Result<(u16, String), reqwest::Error> {
        let r = reqwest::Client::new()
            .post(format!("{base}{path}"))
            .body("{}")
            .send()
            .await?;
        Ok((r.status().as_u16(), r.text().await?))
    }

    #[tokio::test]
    async fn passes_through_without_a_run() {
        let (_e, base, served) = setup(None).await;
        assert_eq!(
            post(&base, "/charge").await.unwrap(),
            (200, "served 1".into())
        );
        assert_eq!(served.load(Ordering::SeqCst), 1);
    }

    #[tokio::test]
    async fn dropped_response_still_reaches_the_service() {
        let (_e, base, served) = setup(Some(HttpAction::DropResponse)).await;
        assert!(post(&base, "/charge").await.is_err());
        assert_eq!(served.load(Ordering::SeqCst), 1, "the work happened");
        // Other routes are untouched.
        assert_eq!(post(&base, "/other").await.unwrap().0, 200);
    }

    #[tokio::test]
    async fn duplicate_delivers_twice_and_answers_once() {
        let (_e, base, served) = setup(Some(HttpAction::Duplicate)).await;
        assert_eq!(
            post(&base, "/charge").await.unwrap(),
            (200, "served 1".into())
        );
        assert_eq!(served.load(Ordering::SeqCst), 2);
    }

    #[tokio::test]
    async fn error_and_timeout_never_reach_the_service() {
        let (_e, base, served) = setup(Some(HttpAction::Error)).await;
        assert_eq!(post(&base, "/charge").await.unwrap().0, 503);
        let (_e2, base2, served2) = setup(Some(HttpAction::Timeout)).await;
        assert!(post(&base2, "/charge").await.is_err());
        assert_eq!(
            served.load(Ordering::SeqCst) + served2.load(Ordering::SeqCst),
            0
        );
    }
}
