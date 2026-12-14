//! Who owns the proxies, and how other goblin commands reach that owner.
//!
//! The app stays connected to goblin's proxy ports, so exactly one goblin process may own
//! them. Whichever process binds them first (`goblin up`, a CLI `run`, or the MCP server)
//! becomes the *host*: it runs the proxies and serves the control address. Every other
//! goblin command finds the host there and sends its request over a small line-delimited
//! JSON protocol. `goblin up` is just a host with nothing else to do.

use crate::config::{PROJECT_FILE, ProjectCtx};
use crate::ops::{self, RunArgs};
use crate::proxy::Engine;
use crate::runner::Runner;
use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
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

/// What the host reports about itself.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HostStatus {
    pub root: PathBuf,
    pub pid: u32,
    pub connections_total: u64,
    pub connections_open: u64,
}

pub type Progress = dyn Fn(&str) + Sync;

/// The process that owns the proxies.
#[derive(Clone)]
pub struct Host {
    runner: Arc<Mutex<Runner>>,
    engine: Arc<Engine>,
    root: PathBuf,
}

impl Host {
    /// Bind the proxies and serve the control address.
    pub async fn start(ctx: &ProjectCtx) -> Result<Self> {
        let engine = Arc::new(Engine::start(&ctx.project.proxies).await?);
        let host = Host {
            runner: Arc::new(Mutex::new(Runner::new(ctx.clone(), engine.clone()))),
            engine,
            root: canonical(&ctx.root),
        };
        let addr = &ctx.project.control.listen;
        match TcpListener::bind(addr).await {
            Ok(listener) => {
                tokio::spawn(host.clone().serve_control(listener));
            }
            // Not fatal: this process can still run its own requests.
            Err(e) => eprintln!(
                "goblin: control address {addr} unavailable ({e}); other goblin commands cannot use this process"
            ),
        }
        Ok(host)
    }

    fn status(&self) -> HostStatus {
        let s = &self.engine.stats;
        HostStatus {
            root: self.root.clone(),
            pid: std::process::id(),
            connections_total: s.total_conns.load(Ordering::Relaxed),
            connections_open: s.open_conns.load(Ordering::Relaxed),
        }
    }

    /// Run one request. Waits for any request already running.
    pub async fn execute(
        &self,
        req: &Request,
        progress: &Progress,
        cancel: &AtomicBool,
    ) -> Result<Value> {
        if let Request::Status = req {
            return Ok(serde_json::to_value(self.status())?);
        }
        let mut runner = self.runner.lock().await;
        // Pick up edits to goblin.toml. Proxies are bound once, so those cannot change.
        let fresh = ProjectCtx::load(&self.root.join(PROJECT_FILE))?;
        if serde_json::to_value(&fresh.project.proxies)?
            != serde_json::to_value(&self.engine.proxies)?
        {
            bail!(
                "the [[proxy]] settings in goblin.toml changed; restart the goblin that owns the proxies (pid {})",
                std::process::id()
            );
        }
        runner.ctx = fresh;
        let runner = &*runner;
        Ok(match req {
            Request::Run(args) => {
                let p = |r: &crate::runner::RunResult| {
                    progress(&format!(
                        "seed {} {} ({} ms, {} contended)",
                        r.seed,
                        r.status.mark(),
                        r.duration_ms,
                        r.stats.contended
                    ))
                };
                serde_json::to_value(ops::run_campaign(runner, args, &p, cancel).await?)?
            }
            Request::Replay { run_dir, times } => {
                serde_json::to_value(ops::replay(runner, run_dir, *times, cancel).await?)?
            }
            Request::Shrink { run_dir, tries } => {
                serde_json::to_value(ops::shrink(runner, run_dir, *tries, progress, cancel).await?)?
            }
            Request::Status => unreachable!(),
        })
    }

    /// Serve other goblin processes. Each connection carries one request; the reply is any
    /// number of `{"progress": "..."}` lines, then `{"ok": bool, "result" | "error": ...}`.
    /// If the client goes away, the request is cancelled at the next run boundary.
    async fn serve_control(self, listener: TcpListener) {
        loop {
            let Ok((sock, _)) = listener.accept().await else {
                tokio::time::sleep(std::time::Duration::from_millis(50)).await;
                continue;
            };
            let host = self.clone();
            tokio::spawn(async move {
                let (r, mut w) = sock.into_split();
                let mut reader = BufReader::new(r);
                let mut line = String::new();
                if reader.read_line(&mut line).await.is_err() {
                    return;
                }
                let req = match serde_json::from_str::<Request>(&line) {
                    Ok(req) => req,
                    Err(e) => {
                        let resp = json!({"ok": false, "error": format!("bad request: {e}")});
                        let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
                        return;
                    }
                };
                if !matches!(req, Request::Status) {
                    eprintln!(
                        "goblin: {}",
                        serde_json::to_string(&req).unwrap_or_default()
                    );
                }
                let cancel = AtomicBool::new(false);
                let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel::<String>();
                let work = {
                    let (host, cancel) = (&host, &cancel);
                    let req = &req;
                    // `tx` moves in and drops when the work ends, which ends the relay.
                    async move {
                        let progress = move |m: &str| {
                            eprintln!("goblin:   {m}");
                            let _ = tx.send(m.to_string());
                        };
                        host.execute(req, &progress, cancel).await
                    }
                };
                let relay = async {
                    while let Some(m) = rx.recv().await {
                        let _ = w
                            .write_all(format!("{}\n", json!({ "progress": m })).as_bytes())
                            .await;
                    }
                };
                let result = {
                    let done = async { tokio::join!(work, relay).0 };
                    tokio::pin!(done);
                    let mut rest = String::new();
                    tokio::select! {
                        r = &mut done => r,
                        // The client sends nothing more, so a read returning means it left.
                        _ = reader.read_line(&mut rest) => {
                            cancel.store(true, Ordering::Relaxed);
                            eprintln!("goblin:   client disconnected; stopping after the current run");
                            done.await
                        }
                    }
                };
                let resp = match result {
                    Ok(v) => json!({"ok": true, "result": v}),
                    Err(e) => json!({"ok": false, "error": format!("{e:#}")}),
                };
                let _ = w.write_all(format!("{resp}\n").as_bytes()).await;
            });
        }
    }
}

/// Where this command's requests execute.
pub enum Backend {
    /// This process owns the proxies.
    Local(Host),
    /// Another goblin process does; talk to it on its control address.
    Remote(String),
}

impl Backend {
    /// Become the host, or use the goblin that already is.
    pub async fn acquire(ctx: &ProjectCtx) -> Result<Self> {
        match Host::start(ctx).await {
            Ok(host) => Ok(Backend::Local(host)),
            Err(bind_err) => match remote_status(ctx).await {
                Some(Ok(_)) => Ok(Backend::Remote(ctx.project.control.listen.clone())),
                Some(Err(e)) => Err(e),
                None => Err(bind_err),
            },
        }
    }

    pub fn is_remote(&self) -> bool {
        matches!(self, Backend::Remote(_))
    }

    pub async fn call(&self, req: &Request, progress: &Progress) -> Result<Value> {
        match self {
            Backend::Remote(addr) => call_remote(addr, &absolutize(req), progress).await,
            Backend::Local(host) => host.execute(req, progress, &AtomicBool::new(false)).await,
        }
    }
}

/// The host serving this project's control address, if any. `Some(Err)` when a goblin
/// answers there but serves a different project.
pub async fn remote_status(ctx: &ProjectCtx) -> Option<Result<HostStatus>> {
    let addr = &ctx.project.control.listen;
    let v = call_remote(addr, &Request::Status, &|_| {}).await.ok()?;
    let status: HostStatus = match serde_json::from_value(v) {
        Ok(s) => s,
        Err(e) => return Some(Err(anyhow!("unexpected status from {addr}: {e}"))),
    };
    let ours = canonical(&ctx.root);
    if status.root != ours {
        return Some(Err(anyhow!(
            "the goblin on {addr} (pid {}) serves {}, not {}. Stop it, or give this project its own proxy ports and control.listen",
            status.pid,
            status.root.display(),
            ours.display()
        )));
    }
    Some(Ok(status))
}

/// `goblin up`: become the host and stay up.
pub async fn serve(ctx: ProjectCtx) -> Result<()> {
    if let Some(status) = remote_status(&ctx).await {
        let s = status?;
        bail!("goblin is already running for this project (pid {})", s.pid);
    }
    let _host = Host::start(&ctx).await?;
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
    std::future::pending::<()>().await;
    Ok(())
}

fn canonical(p: &Path) -> PathBuf {
    std::fs::canonicalize(p).unwrap_or_else(|_| p.to_path_buf())
}

/// Paths must mean the same thing to a host started in another directory.
fn absolutize(req: &Request) -> Request {
    let abs = |p: &PathBuf| canonical(p);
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

async fn call_remote(addr: &str, req: &Request, progress: &Progress) -> Result<Value> {
    let s = tokio::time::timeout(
        std::time::Duration::from_millis(500),
        TcpStream::connect(addr),
    )
    .await
    .map_err(|_| anyhow!("no goblin answered on {addr}"))??;
    let (r, mut w) = s.into_split();
    w.write_all(format!("{}\n", serde_json::to_string(req)?).as_bytes())
        .await?;
    let mut lines = BufReader::new(r).lines();
    let v: Value = loop {
        let Some(line) = lines.next_line().await? else {
            bail!("the goblin on {addr} closed the connection");
        };
        let v: Value = serde_json::from_str(&line).context("bad response from goblin host")?;
        match v.get("progress").and_then(Value::as_str) {
            Some(m) => progress(m),
            None => break v,
        }
    };
    // Keep `w` alive until here: closing it tells the host we left.
    drop(w);
    if v.get("ok").and_then(Value::as_bool) == Some(true) {
        Ok(v.get("result").cloned().unwrap_or(Value::Null))
    } else {
        bail!(
            "{}",
            v.get("error")
                .and_then(Value::as_str)
                .unwrap_or("goblin host error")
        )
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::Project;

    fn ctx(root: &Path, control: &str) -> ProjectCtx {
        let mut project = Project::default();
        project.control.listen = control.into();
        ProjectCtx {
            project,
            root: root.to_path_buf(),
            found: true,
        }
    }

    fn free_port() -> String {
        let l = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        l.local_addr().unwrap().to_string()
    }

    #[tokio::test]
    async fn clients_find_the_host_and_other_projects_are_refused() {
        let control = free_port();
        let here = std::env::temp_dir();
        let _host = Host::start(&ctx(&here, &control)).await.unwrap();
        let status = remote_status(&ctx(&here, &control)).await.unwrap().unwrap();
        assert_eq!(status.pid, std::process::id());

        let elsewhere = std::env::current_dir().unwrap();
        let err = remote_status(&ctx(&elsewhere, &control))
            .await
            .unwrap()
            .unwrap_err();
        assert!(err.to_string().contains("serves"), "{err}");
    }

    #[tokio::test]
    async fn no_host_means_none() {
        let control = free_port();
        assert!(
            remote_status(&ctx(Path::new("."), &control))
                .await
                .is_none()
        );
    }
}
