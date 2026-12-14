//! The workload: concurrent actors issuing HTTP requests or shell commands.

use crate::config::{HttpReq, Retry, Scenario, Step};
use crate::history::{Event, History};
use crate::sched::stream;
use crate::template::{self, Vars};
use anyhow::{Context, Result, anyhow};
use rand::Rng;
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Outcome {
    pub actor: String,
    pub inst: u32,
    pub step: usize,
    pub label: String,
    pub attempts: u32,
    /// HTTP status or exec exit code of the final attempt.
    pub status: Option<i64>,
    pub error: Option<String>,
    /// HTTP 2xx or 3xx, or exec exit code 0.
    pub ok: bool,
    pub is_http: bool,
}

pub struct Ctx {
    pub http: reqwest::Client,
    pub base_url: Option<String>,
    pub headers: BTreeMap<String, String>,
    pub history: History,
    pub inflight: Arc<AtomicI64>,
    pub request_timeout_ms: u64,
}

pub fn http_client() -> reqwest::Client {
    reqwest::Client::builder()
        .connect_timeout(Duration::from_secs(5))
        .pool_max_idle_per_host(64)
        // A test tool reports redirects; it does not follow them.
        .redirect(reqwest::redirect::Policy::none())
        .build()
        .expect("building http client")
}

/// Raw result of one attempt.
pub struct Attempt {
    pub status: Option<i64>,
    pub error: Option<ErrKind>,
    pub body: String,
    pub vars: Vars,
}

#[derive(Debug, Clone)]
pub enum ErrKind {
    Timeout,
    Connect,
    Other(String),
}

impl ErrKind {
    fn describe(&self) -> String {
        match self {
            ErrKind::Timeout => "timeout".into(),
            ErrKind::Connect => "connect error".into(),
            ErrKind::Other(s) => s.clone(),
        }
    }
}

pub async fn http_once(
    ctx: &Ctx,
    req: &HttpReq,
    capture: &BTreeMap<String, String>,
    vars: &Vars,
    timeout_ms: u64,
) -> Result<Attempt> {
    let path = template::render(&req.path, vars)?;
    let url = if path.starts_with("http://") || path.starts_with("https://") {
        path
    } else {
        let base = ctx
            .base_url
            .as_deref()
            .ok_or_else(|| anyhow!("no base_url for relative path {path:?}"))?;
        format!(
            "{}/{}",
            base.trim_end_matches('/'),
            path.trim_start_matches('/')
        )
    };
    let method = reqwest::Method::from_bytes(req.method.to_uppercase().as_bytes())
        .context("invalid HTTP method")?;
    let mut rb = ctx
        .http
        .request(method, &url)
        .timeout(Duration::from_millis(timeout_ms));
    for (k, v) in ctx.headers.iter().chain(req.headers.iter()) {
        rb = rb.header(k, template::render(v, vars)?);
    }
    if let Some(j) = &req.json {
        rb = rb.json(&template::render_json(j, vars)?);
    } else if let Some(b) = &req.body {
        rb = rb.body(template::render(b, vars)?);
    }
    let resp = match rb.send().await {
        Ok(r) => r,
        Err(e) => {
            let kind = if e.is_timeout() {
                ErrKind::Timeout
            } else if e.is_connect() {
                ErrKind::Connect
            } else {
                ErrKind::Other(e.to_string())
            };
            return Ok(Attempt {
                status: None,
                error: Some(kind),
                body: String::new(),
                vars: Vars::new(),
            });
        }
    };
    let status = resp.status().as_u16() as i64;
    let body = match resp.text().await {
        Ok(b) => b,
        Err(e) => {
            let kind = if e.is_timeout() {
                ErrKind::Timeout
            } else {
                ErrKind::Other(e.to_string())
            };
            return Ok(Attempt {
                status: Some(status),
                error: Some(kind),
                body: String::new(),
                vars: Vars::new(),
            });
        }
    };
    let mut out = Vars::new();
    if !capture.is_empty() && (200..300).contains(&status) {
        let json: serde_json::Value =
            serde_json::from_str(&body).unwrap_or(serde_json::Value::Null);
        for (name, ptr) in capture {
            let ptr = if ptr.starts_with('/') {
                ptr.clone()
            } else {
                format!("/{ptr}")
            };
            if let Some(v) = json.pointer(&ptr) {
                out.insert(name.clone(), template::value_to_var(v));
            }
        }
    }
    Ok(Attempt {
        status: Some(status),
        error: None,
        body,
        vars: out,
    })
}

pub async fn exec_once(cmd: &str, vars: &Vars, timeout_ms: u64) -> Result<Attempt> {
    let cmd = template::render(cmd, vars)?;
    let mut c = tokio::process::Command::new("sh");
    c.arg("-c")
        .arg(&cmd)
        .kill_on_drop(true)
        .stdin(std::process::Stdio::null());
    for (k, v) in vars {
        if k.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_') {
            c.env(format!("GOBLIN_{}", k.to_uppercase()), v);
        }
    }
    let out = match tokio::time::timeout(Duration::from_millis(timeout_ms), c.output()).await {
        Err(_) => {
            return Ok(Attempt {
                status: None,
                error: Some(ErrKind::Timeout),
                body: String::new(),
                vars: Vars::new(),
            });
        }
        Ok(r) => r.with_context(|| format!("running {cmd:?}"))?,
    };
    let stdout = String::from_utf8_lossy(&out.stdout).to_string();
    let stderr = String::from_utf8_lossy(&out.stderr).to_string();
    let mut captured = Vars::new();
    for line in stdout.lines() {
        if let Some((k, v)) = line.split_once('=')
            && !k.is_empty()
            && k.chars().all(|ch| ch.is_ascii_alphanumeric() || ch == '_')
        {
            captured.insert(k.to_string(), v.to_string());
        }
    }
    let body = if stdout.trim().is_empty() {
        stderr
    } else {
        stdout
    };
    Ok(Attempt {
        status: Some(out.status.code().unwrap_or(-1) as i64),
        error: None,
        body,
        vars: captured,
    })
}

fn should_retry(r: &Retry, a: &Attempt) -> bool {
    r.on.iter().any(|cond| match cond.as_str() {
        "timeout" => matches!(a.error, Some(ErrKind::Timeout)),
        "connect" => matches!(a.error, Some(ErrKind::Connect)),
        "error" => a.error.is_some(),
        "5xx" => a.status.is_some_and(|s| (500..600).contains(&s)),
        "4xx" => a.status.is_some_and(|s| (400..500).contains(&s)),
        code => code
            .parse::<i64>()
            .ok()
            .is_some_and(|c| a.status == Some(c)),
    })
}

fn truncate(s: &str, n: usize) -> String {
    let s = s.trim();
    if s.chars().count() > n {
        format!("{}…", s.chars().take(n).collect::<String>())
    } else {
        s.to_string()
    }
}

async fn run_step(
    ctx: &Ctx,
    actor: &str,
    inst: u32,
    idx: usize,
    step: &Step,
    vars: &mut Vars,
) -> Outcome {
    let label = step.label(idx);
    let timeout_ms = step.timeout_ms.unwrap_or(ctx.request_timeout_ms);
    let max_attempts = 1 + step.retry.as_ref().map_or(0, |r| r.max);
    let mut attempt = 0;
    loop {
        attempt += 1;
        ctx.history.push(Event::ReqStart {
            actor: actor.into(),
            inst,
            step: idx,
            label: label.clone(),
            attempt,
        });
        let started = Instant::now();
        let res = if let Some(h) = &step.http {
            http_once(ctx, h, &step.capture, vars, timeout_ms).await
        } else {
            exec_once(step.exec.as_deref().unwrap_or("true"), vars, timeout_ms).await
        };
        let ms = started.elapsed().as_millis() as u64;
        let a = match res {
            Ok(a) => a,
            Err(e) => Attempt {
                status: None,
                error: Some(ErrKind::Other(format!("{e:#}"))),
                body: String::new(),
                vars: Vars::new(),
            },
        };
        ctx.history.push(Event::ReqEnd {
            actor: actor.into(),
            inst,
            step: idx,
            attempt,
            status: a.status,
            error: a.error.as_ref().map(ErrKind::describe),
            body: truncate(&a.body, 200),
            ms,
        });
        let retry =
            step.retry.as_ref().is_some_and(|r| should_retry(r, &a)) && attempt < max_attempts;
        if retry {
            let backoff = step.retry.as_ref().map_or(0, |r| r.backoff_ms);
            if backoff > 0 {
                tokio::time::sleep(Duration::from_millis(backoff)).await;
            }
            continue;
        }
        vars.extend(a.vars);
        let is_http = step.http.is_some();
        let ok = a.error.is_none()
            && match a.status {
                Some(s) if is_http => (200..400).contains(&s),
                Some(s) => s == 0,
                None => false,
            };
        return Outcome {
            actor: actor.into(),
            inst,
            step: idx,
            label,
            attempts: attempt,
            status: a.status,
            error: a.error.as_ref().map(ErrKind::describe),
            ok,
            is_http,
        };
    }
}

/// Run every actor instance concurrently. Returns all step outcomes.
///
/// Start offsets come from the seed, so a replay keeps the same timing plan. `token` and
/// `uuid` come from `nonce` (fresh every run): a replay must not reuse identities the app
/// has already seen, or idempotency checks would hide the bug.
pub async fn run_actors(
    ctx: Arc<Ctx>,
    scn: &Scenario,
    base: &Vars,
    seed: u64,
    nonce: u64,
) -> Result<Vec<Outcome>> {
    let mut rng = stream(seed, "workload");
    let mut ids = stream(seed ^ nonce, "identity");
    let [lo, hi] = scn.schedule.start_jitter_ms;
    let mut set = tokio::task::JoinSet::new();
    let mut global = 0u32;
    for actor in &scn.actors {
        for inst in 0..actor.count {
            let offset = if hi > 0 { rng.gen_range(lo..=hi) } else { 0 };
            let token: u64 = ids.r#gen();
            let mut vars = base.clone();
            vars.insert("actor".into(), actor.name.clone());
            vars.insert("i".into(), inst.to_string());
            vars.insert("n".into(), global.to_string());
            vars.insert("token".into(), format!("{token:016x}"));
            vars.insert("uuid".into(), uuid_from(token, ids.r#gen()));
            global += 1;
            let ctx = ctx.clone();
            let steps = actor.steps.clone();
            let name = actor.name.clone();
            // Count instances that are alive (including ones still waiting out their start
            // jitter): the scheduler holds a lone statement briefly while another instance
            // could still produce a competing one.
            ctx.inflight.fetch_add(1, Ordering::Relaxed);
            set.spawn(async move {
                struct Done(Arc<AtomicI64>);
                impl Drop for Done {
                    fn drop(&mut self) {
                        self.0.fetch_sub(1, Ordering::Relaxed);
                    }
                }
                let _done = Done(ctx.inflight.clone());
                if offset > 0 {
                    tokio::time::sleep(Duration::from_millis(offset)).await;
                }
                let mut out = vec![];
                for (i, st) in steps.iter().enumerate() {
                    out.push(run_step(&ctx, &name, inst, i, st, &mut vars).await);
                }
                out
            });
        }
    }
    let deadline = Duration::from_millis(scn.schedule.timeout_ms);
    let mut outcomes = vec![];
    let collect = async {
        while let Some(r) = set.join_next().await {
            if let Ok(v) = r {
                outcomes.extend(v);
            }
        }
    };
    if tokio::time::timeout(deadline, collect).await.is_err() {
        ctx.history.push(Event::Warning {
            message: format!(
                "workload exceeded schedule.timeout_ms ({} ms); remaining actors cancelled",
                scn.schedule.timeout_ms
            ),
        });
        set.abort_all();
    }
    outcomes.sort_by(|a, b| (&a.actor, a.inst, a.step).cmp(&(&b.actor, b.inst, b.step)));
    Ok(outcomes)
}

fn uuid_from(a: u64, b: u64) -> String {
    let b = (b & 0x3fff_ffff_ffff_ffff) | 0x8000_0000_0000_0000;
    let a = (a & 0xffff_ffff_ffff_0fff) | 0x0000_0000_0000_4000;
    format!(
        "{:08x}-{:04x}-{:04x}-{:04x}-{:012x}",
        a >> 32,
        (a >> 16) & 0xffff,
        a & 0xffff,
        b >> 48,
        b & 0xffff_ffff_ffff
    )
}

#[cfg(test)]
mod tests {
    #[test]
    fn uuid_shape() {
        let u = super::uuid_from(0x0123456789abcdef, 0xfedcba9876543210);
        assert_eq!(u.len(), 36);
        assert_eq!(&u[14..15], "4");
    }
}
