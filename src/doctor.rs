//! `goblin doctor`: is everything wired up?

use crate::config::ProjectCtx;
use crate::db::{Db, redact};
use serde::Serialize;
use std::time::Duration;
use tokio::net::TcpStream;

#[derive(Debug, Serialize)]
pub struct Check {
    pub name: String,
    pub ok: bool,
    pub detail: String,
}

#[derive(Debug, Serialize)]
pub struct DoctorReport {
    pub ok: bool,
    pub checks: Vec<Check>,
    #[serde(skip_serializing_if = "Vec::is_empty")]
    pub hints: Vec<String>,
}

async fn tcp_ok(addr: &str) -> Result<(), String> {
    match tokio::time::timeout(Duration::from_secs(2), TcpStream::connect(addr)).await {
        Ok(Ok(_)) => Ok(()),
        Ok(Err(e)) => Err(e.to_string()),
        Err(_) => Err("timed out".into()),
    }
}

pub async fn run(ctx: &ProjectCtx) -> DoctorReport {
    let mut checks = vec![];
    let mut hints = vec![];
    let mut push = |name: &str, ok: bool, detail: String| {
        checks.push(Check {
            name: name.into(),
            ok,
            detail,
        })
    };

    if ctx.found {
        push(
            "project",
            true,
            format!("{}", ctx.root.join(crate::config::PROJECT_FILE).display()),
        );
    } else {
        push(
            "project",
            false,
            "no goblin.toml found here or in any parent directory".into(),
        );
        hints.push("run `goblin init` to create one".into());
    }

    match &ctx.project.db.url {
        Some(url) => match Db::connect(url).await {
            Ok(db) => {
                let v = db
                    .query("select current_database() as db, version() as version")
                    .await
                    .ok()
                    .and_then(|r| r.into_iter().next());
                let detail = v
                    .map(|r| {
                        format!(
                            "{} ({})",
                            r.get("db").cloned().unwrap_or_default(),
                            r.get("version")
                                .map(|v| v.split(" on ").next().unwrap_or(v).to_string())
                                .unwrap_or_default()
                        )
                    })
                    .unwrap_or_default();
                push("database", true, format!("{} → {detail}", redact(url)));
            }
            Err(e) => push("database", false, format!("{e:#}")),
        },
        None => {
            push(
                "database",
                false,
                "no [db] url: SQL setup and invariants are unavailable".into(),
            );
        }
    }

    let daemon = crate::service::Backend::acquire_status(ctx).await;
    for p in &ctx.project.proxies {
        match tcp_ok(&p.upstream).await {
            Ok(()) => push(
                &format!("proxy {} upstream", p.name),
                true,
                format!("{} reachable", p.upstream),
            ),
            Err(e) => push(
                &format!("proxy {} upstream", p.name),
                false,
                format!("{}: {e}", p.upstream),
            ),
        }
        let held = tcp_ok(&p.listen).await.is_ok();
        match (&daemon, held) {
            (Some(_), true) => push(
                &format!("proxy {} listen", p.name),
                true,
                format!("{} served by `goblin up`", p.listen),
            ),
            (None, true) => {
                push(
                    &format!("proxy {} listen", p.name),
                    false,
                    format!("{} is held by another process", p.listen),
                );
                hints.push(format!(
                    "free {} or change proxy {:?} listen in goblin.toml",
                    p.listen, p.name
                ));
            }
            (_, false) => push(
                &format!("proxy {} listen", p.name),
                true,
                format!("{} free (goblin binds it during runs)", p.listen),
            ),
        }
    }
    if let Some(status) = &daemon {
        let total = status
            .get("connections_total")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        let open = status
            .get("connections_open")
            .and_then(|v| v.as_u64())
            .unwrap_or(0);
        push(
            "app traffic",
            total > 0,
            format!("`goblin up` has seen {total} connections ({open} open)"),
        );
        if total == 0 {
            hints.push("no connections have reached goblin yet: point the app's database host/port at the proxy listen address and restart it".into());
        }
    } else if !ctx.project.proxies.is_empty() {
        hints.push(
            "start `goblin up` in another terminal and point the app at the proxy so it stays connected between runs; `goblin doctor` then confirms traffic flows".into(),
        );
    }

    if let Some(base) = &ctx.project.app.base_url {
        let client = reqwest::Client::builder()
            .timeout(Duration::from_secs(3))
            .build()
            .unwrap();
        match client.get(base).send().await {
            Ok(r) => push(
                "app",
                true,
                format!("{base} answered {}", r.status().as_u16()),
            ),
            Err(e) => {
                let detail = if e.is_connect() {
                    "connection refused".to_string()
                } else {
                    e.to_string()
                };
                push("app", false, format!("{base}: {detail}"));
            }
        }
    }
    let all_ok = checks.iter().all(|c| c.ok);
    for p in &ctx.project.proxies {
        if !all_ok
            && p.kind == crate::config::ProxyKind::Postgres
            && p.listen.starts_with("127.0.0.1")
        {
            hints.push(format!(
                "if the app runs in Docker, it cannot reach {}: listen on 0.0.0.0:{} and use host.docker.internal:{} as the app's database host",
                p.listen,
                p.listen.rsplit(':').next().unwrap_or(""),
                p.listen.rsplit(':').next().unwrap_or("")
            ));
            break;
        }
    }
    let ok = checks.iter().all(|c| c.ok);
    DoctorReport { ok, checks, hints }
}

pub fn render_human(r: &DoctorReport) -> String {
    let mut s = String::new();
    for c in &r.checks {
        s.push_str(&format!(
            "{} {:<24} {}\n",
            if c.ok { "✓" } else { "✗" },
            c.name,
            c.detail
        ));
    }
    for h in &r.hints {
        s.push_str(&format!("→ {h}\n"));
    }
    s
}
