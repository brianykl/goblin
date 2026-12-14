//! The proxies: goblin listens where the app expects its dependency and forwards traffic.
//!
//! - `postgres` proxies understand message boundaries, so every statement becomes a step the
//!   scheduler can hold, reorder or fault.
//! - `tcp` proxies forward bytes and can only add latency or reset connections.
//!
//! goblin always speaks plaintext: it refuses SSL/GSS encryption requests from the app (the
//! app must allow `sslmode=disable` or `prefer`) and connects to the upstream without TLS.

use crate::config::{ProxyCfg, ProxyKind};
use crate::pgwire::{self, Frame};
use crate::sched::{Action, ConnId, Msg, Scheduler};
use anyhow::{Context, Result, bail};
use bytes::{Bytes, BytesMut};
use std::collections::HashMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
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
    pub async fn start(proxies: &[ProxyCfg]) -> Result<Self> {
        let sched = Scheduler::spawn();
        let next_conn = Arc::new(AtomicU64::new(1));
        let stats = Arc::new(EngineStats::default());
        for p in proxies {
            let listener = TcpListener::bind(&p.listen).await.map_err(|e| {
                if e.kind() == std::io::ErrorKind::AddrInUse {
                    anyhow::anyhow!(
                        "proxy {:?}: {} is already in use. If `goblin up` is running, goblin commands use it automatically; otherwise stop whatever holds the port or change `listen` in goblin.toml",
                        p.name,
                        p.listen
                    )
                } else {
                    anyhow::anyhow!("proxy {:?}: cannot listen on {}: {e}", p.name, p.listen)
                }
            })?;
            let p = p.clone();
            let sched = sched.clone();
            let next_conn = next_conn.clone();
            let stats = stats.clone();
            tokio::spawn(async move {
                loop {
                    let Ok((client, _)) = listener.accept().await else {
                        continue;
                    };
                    let _ = client.set_nodelay(true);
                    let conn = next_conn.fetch_add(1, Ordering::Relaxed);
                    let p = p.clone();
                    let sched = sched.clone();
                    let stats = stats.clone();
                    tokio::spawn(async move {
                        stats.total_conns.fetch_add(1, Ordering::Relaxed);
                        stats.open_conns.fetch_add(1, Ordering::Relaxed);
                        let res = match p.kind {
                            ProxyKind::Postgres => pg_conn(client, &p, conn, &sched).await,
                            ProxyKind::Tcp => tcp_conn(client, &p, conn, &sched).await,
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
            });
        }
        Ok(Self {
            sched,
            proxies: proxies.to_vec(),
            stats,
        })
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
    let mut stmts: HashMap<String, String> = HashMap::new();
    let mut frames: Vec<Bytes> = Vec::new();
    let mut sqls: Vec<String> = Vec::new();
    let mut commit = false;
    loop {
        while let Some(f) = pgwire::take_typed(&mut buf)? {
            let tag = f.tag.unwrap();
            if !shared.ready.load(Ordering::Acquire) {
                // Authentication phase: forward as-is.
                uw.write_all(&f.raw).await?;
                continue;
            }
            let mut boundary: Option<u32> = None;
            match tag {
                b'Q' => {
                    if let Some(sql) = pgwire::query_sql(&f) {
                        commit |= pgwire::is_commit(&sql);
                        sqls.push(sql);
                    }
                    boundary = Some(1);
                }
                b'P' => {
                    if let Some((name, sql)) = pgwire::parse_stmt(&f) {
                        stmts.insert(name, sql.clone());
                        commit |= pgwire::is_commit(&sql);
                        sqls.push(sql);
                    }
                }
                b'B' => {
                    if let Some((_, name)) = pgwire::bind_stmt(&f)
                        && let Some(sql) = stmts.get(&name)
                        && sqls.last() != Some(sql)
                    {
                        commit |= pgwire::is_commit(sql);
                        sqls.push(sql.clone());
                    }
                }
                b'S' | b'F' => boundary = Some(1),
                b'H' => boundary = Some(0),
                b'X' => {
                    frames.push(f.raw);
                    write_frames(&mut uw, &mut frames).await?;
                    return Ok(());
                }
                // COPY data flows without steering.
                b'd' | b'c' | b'f' => {
                    frames.push(f.raw);
                    write_frames(&mut uw, &mut frames).await?;
                    continue;
                }
                _ => {}
            }
            frames.push(f.raw);
            if let Some(expects) = boundary {
                let sql = pgwire::compact_sql(&sqls.join("; "), 160);
                let d = sched.step(conn, sql, commit, expects).await;
                sqls.clear();
                commit = false;
                if d.delay_ms > 0 {
                    tokio::time::sleep(Duration::from_millis(d.delay_ms)).await;
                }
                match d.action {
                    Action::Reset => bail!("reset by fault"),
                    Action::LoseAck => shared.lose_ack.store(true, Ordering::Release),
                    Action::Forward => {}
                }
                write_frames(&mut uw, &mut frames).await?;
            }
        }
        if cr.read_buf(&mut buf).await? == 0 {
            if !frames.is_empty() {
                write_frames(&mut uw, &mut frames).await?;
            }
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
            if is_ready {
                let status = pgwire::ready_status(&f).unwrap_or(b'I');
                // Deliver the reply before telling the scheduler, so the client sees its
                // result no later than the next released statement starts.
                cw.write_all(&out).await?;
                out.clear();
                shared.ready.store(true, Ordering::Release);
                sched.send(Msg::Ready { conn, status });
            }
        }
        if !out.is_empty() {
            cw.write_all(&out).await?;
            out.clear();
        }
    }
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
            expected_steps: 8,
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
