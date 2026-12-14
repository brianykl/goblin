//! Where operations execute: in this process, or in a long-running `goblin up` daemon.
//!
//! The app has to stay connected to goblin's proxy ports between runs, so the most
//! convenient setup is a daemon (`goblin up`) that keeps the proxies open and passes traffic
//! straight through when no run is active. Every other command first tries to bind the
//! proxy ports itself; if they are taken and a daemon answers on the control address, the
//! command is sent to the daemon instead.

use crate::config::ProjectCtx;
use crate::ops::{self, RunArgs};
use crate::proxy::Engine;
use crate::runner::Runner;
use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::PathBuf;
use std::sync::Arc;
use std::sync::atomic::Ordering;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::net::{TcpListener, TcpStream};
use tokio::sync::Mutex;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "op", rename_all = "snake_case")]
pub enum Request {
    Run(RunArgs),
    Replay { run_dir: PathBuf, times: u32 },
    Shrink { run_dir: PathBuf, tries: u32 },
    Status,
}

pub enum Backend {
    Local(Arc<Mutex<Runner>>),
    Remote(String),
}

pub type Progress = dyn Fn(&str) + Sync;

impl Backend {
    /// Bind the proxies locally, or fall back to a running daemon.
    pub async fn acquire(ctx: &ProjectCtx) -> Result<Self> {
        if ctx.project.proxies.is_empty() {
            let engine = Engine::start(&[]).await?;
            return Ok(Backend::Local(Arc::new(Mutex::new(Runner::new(
                ctx.clone(),
                Arc::new(engine),
            )))));
        }
        match Engine::start(&ctx.project.proxies).await {
            Ok(engine) => Ok(Backend::Local(Arc::new(Mutex::new(Runner::new(
                ctx.clone(),
                Arc::new(engine),
            ))))),
            Err(bind_err) => {
                let addr = ctx.project.control.listen.clone();
                match call_remote(&addr, &Request::Status).await {
                    Ok(_) => Ok(Backend::Remote(addr)),
                    Err(_) => Err(bind_err),
                }
            }
        }
    }

    /// Status of a running daemon, if one answers on the control address.
    pub async fn acquire_status(ctx: &ProjectCtx) -> Option<Value> {
        call_remote(&ctx.project.control.listen, &Request::Status)
            .await
            .ok()
    }

    pub fn is_remote(&self) -> bool {
        matches!(self, Backend::Remote(_))
    }

    pub async fn call(&self, req: &Request, progress: &Progress) -> Result<Value> {
        match self {
            Backend::Remote(addr) => call_remote(addr, &absolutize(req)).await,
            Backend::Local(runner) => {
                let runner = runner.lock().await;
                execute(&runner, req, progress).await
            }
        }
    }
}

fn absolutize(req: &Request) -> Request {
    let abs = |p: &PathBuf| std::fs::canonicalize(p).unwrap_or_else(|_| p.clone());
    match req {
        Request::Run(a) => Request::Run(RunArgs {
            scenario: abs(&a.scenario),
            ..a.clone()
        }),
        Request::Replay { run_dir, times } => Request::Replay {
            run_dir: abs(run_dir),
            times: *times,
        },
        Request::Shrink { run_dir, tries } => Request::Shrink {
            run_dir: abs(run_dir),
            tries: *tries,
        },
        Request::Status => Request::Status,
    }
}

pub async fn execute(runner: &Runner, req: &Request, progress: &Progress) -> Result<Value> {
    Ok(match req {
        Request::Run(args) => {
            let p = |r: &crate::runner::RunResult| {
                let mark = match r.status {
                    crate::runner::Status::Pass => "✓",
                    crate::runner::Status::InvariantViolated => "✗",
                    crate::runner::Status::Error => "!",
                };
                progress(&format!(
                    "seed {} {mark} ({} ms, {} contended)",
                    r.seed, r.duration_ms, r.stats.contended
                ));
            };
            serde_json::to_value(ops::run_campaign(runner, args, &p).await?)?
        }
        Request::Replay { run_dir, times } => {
            serde_json::to_value(ops::replay(runner, run_dir, *times).await?)?
        }
        Request::Shrink { run_dir, tries } => {
            serde_json::to_value(ops::shrink(runner, run_dir, *tries, progress).await?)?
        }
        Request::Status => {
            let s = &runner.engine.stats;
            json!({
                "root": runner.ctx.root.display().to_string(),
                "proxies": runner.engine.proxies,
                "connections_total": s.total_conns.load(Ordering::Relaxed),
                "connections_open": s.open_conns.load(Ordering::Relaxed),
            })
        }
    })
}

async fn call_remote(addr: &str, req: &Request) -> Result<Value> {
    let mut s = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        TcpStream::connect(addr),
    )
    .await
    .map_err(|_| anyhow!("daemon at {addr} did not answer"))??;
    let mut line = serde_json::to_string(req)?;
    line.push('\n');
    s.write_all(line.as_bytes()).await?;
    let mut reader = BufReader::new(s);
    let mut resp = String::new();
    reader.read_line(&mut resp).await?;
    if resp.is_empty() {
        bail!("daemon at {addr} closed the connection");
    }
    let v: Value = serde_json::from_str(&resp).context("bad daemon response")?;
    if v.get("ok").and_then(Value::as_bool) == Some(true) {
        Ok(v.get("result").cloned().unwrap_or(Value::Null))
    } else {
        bail!(
            "{}",
            v.get("error")
                .and_then(Value::as_str)
                .unwrap_or("daemon error")
        )
    }
}

/// `goblin up`: keep the proxies open and serve requests on the control address.
pub async fn serve(ctx: ProjectCtx) -> Result<()> {
    let engine = Arc::new(Engine::start(&ctx.project.proxies).await?);
    let listener = TcpListener::bind(&ctx.project.control.listen)
        .await
        .with_context(|| {
            format!(
                "control address {} (control.listen in goblin.toml)",
                ctx.project.control.listen
            )
        })?;
    for p in &ctx.project.proxies {
        eprintln!(
            "goblin: {} proxy {:?}: {} → {}",
            format!("{:?}", p.kind).to_lowercase(),
            p.name,
            p.listen,
            p.upstream
        );
    }
    eprintln!(
        "goblin: control on {}; passing traffic through until a run starts. Ctrl-C to stop.",
        ctx.project.control.listen
    );
    let runner = Arc::new(Mutex::new(Runner::new(ctx, engine)));
    loop {
        let (sock, _) = listener.accept().await?;
        let runner = runner.clone();
        tokio::spawn(async move {
            let (r, mut w) = sock.into_split();
            let mut reader = BufReader::new(r);
            let mut line = String::new();
            if reader.read_line(&mut line).await.is_err() {
                return;
            }
            let resp = match serde_json::from_str::<Request>(&line) {
                Err(e) => json!({"ok": false, "error": format!("bad request: {e}")}),
                Ok(req) => {
                    if !matches!(req, Request::Status) {
                        eprintln!(
                            "goblin: {}",
                            serde_json::to_string(&req).unwrap_or_default()
                        );
                    }
                    let runner = runner.lock().await;
                    let log = |m: &str| eprintln!("goblin:   {m}");
                    match execute(&runner, &req, &log).await {
                        Ok(v) => json!({"ok": true, "result": v}),
                        Err(e) => json!({"ok": false, "error": format!("{e:#}")}),
                    }
                }
            };
            let mut out = resp.to_string();
            out.push('\n');
            let _ = w.write_all(out.as_bytes()).await;
        });
    }
}
