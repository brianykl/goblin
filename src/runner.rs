//! One run: setup, workload under steering and faults, invariants, teardown, report.

use crate::config::{Hook, Invariant, ProjectCtx, ProxyKind, Scenario, Strategy};
use crate::db::Db;
use crate::history::{Event, History, Stamped};
use crate::proxy::Engine;
use crate::sched::{RunPlan, RunStats};
use crate::template::{self, Vars};
use crate::workload::{self, Ctx, Outcome};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::Ordering;
use std::time::Duration;

/// Everything needed to repeat a run exactly (modulo timing).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Plan {
    pub seed: u64,
    pub scenario: Scenario,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Violation {
    pub invariant: String,
    pub detail: String,
    /// Up to 5 violating rows (SQL invariants).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub rows: Vec<BTreeMap<String, String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Status {
    Pass,
    InvariantViolated,
    Error,
}

impl Status {
    pub fn mark(self) -> &'static str {
        match self {
            Status::Pass => "✓",
            Status::InvariantViolated => "✗",
            Status::Error => "!",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunResult {
    pub status: Status,
    pub seed: u64,
    pub violations: Vec<Violation>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    pub outcomes: Vec<Outcome>,
    pub stats: RunStats,
    pub warnings: Vec<String>,
    pub duration_ms: u64,
    #[serde(skip)]
    pub history: Vec<Stamped>,
}

pub struct Runner {
    pub ctx: ProjectCtx,
    pub engine: Arc<Engine>,
    http: reqwest::Client,
}

impl Runner {
    pub fn new(ctx: ProjectCtx, engine: Arc<Engine>) -> Self {
        Self {
            ctx,
            engine,
            http: workload::http_client(),
        }
    }

    /// Default run plan targets.
    fn targets(&self, scn: &Scenario) -> (Vec<String>, Vec<String>) {
        let all = &self.engine.proxies;
        let steer = scn.steer.targets.clone().unwrap_or_else(|| {
            all.iter()
                .filter(|p| p.kind == ProxyKind::Postgres)
                .map(|p| p.name.clone())
                .collect()
        });
        let faults = scn
            .faults
            .targets
            .clone()
            .unwrap_or_else(|| all.iter().map(|p| p.name.clone()).collect());
        (steer, faults)
    }

    async fn db(&self) -> Result<Option<Db>> {
        match &self.ctx.project.db.url {
            Some(u) => Ok(Some(Db::connect(u).await?)),
            None => Ok(None),
        }
    }

    async fn hook(
        &self,
        wctx: &Ctx,
        db: Option<&Db>,
        h: &Hook,
        vars: &Vars,
        what: &str,
    ) -> Result<Vars> {
        let mut out = Vars::new();
        if let Some(sql) = &h.sql {
            let db = db.context("SQL hook needs [db] url")?;
            let sql = template::render_sql(sql, vars)?;
            let rows = db
                .query(&sql)
                .await
                .with_context(|| format!("{what} SQL failed:\n{sql}"))?;
            if let Some(first) = rows.into_iter().next() {
                out.extend(first);
            }
        } else if let Some(req) = &h.http {
            let a =
                workload::http_once(wctx, req, &h.capture, vars, wctx.request_timeout_ms).await?;
            match (a.status, a.error) {
                (Some(s), None) if (200..300).contains(&s) => out.extend(a.vars),
                (s, e) => bail!(
                    "{what} HTTP {} {} failed: status {s:?} error {e:?} body {}",
                    req.method,
                    req.path,
                    a.body.chars().take(300).collect::<String>()
                ),
            }
            for k in h.capture.keys() {
                if !out.contains_key(k) {
                    bail!("{what} HTTP: capture {k:?} not found in response");
                }
            }
        } else if let Some(cmd) = &h.exec {
            let a = workload::exec_once(cmd, vars, 120_000).await?;
            if a.status != Some(0) {
                bail!(
                    "{what} exec {cmd:?} failed (exit {:?}): {}",
                    a.status,
                    a.body.chars().take(500).collect::<String>()
                );
            }
            out.extend(a.vars);
        }
        Ok(out)
    }

    pub async fn run(&self, plan: &Plan) -> Result<RunResult> {
        let scn = &plan.scenario;
        let history = History::new();
        history.push(Event::RunStart {
            seed: plan.seed,
            scenario: scn.name.clone(),
        });
        let started = std::time::Instant::now();
        let mut warnings = vec![];
        let base_url = scn
            .base_url
            .clone()
            .or_else(|| self.ctx.project.app.base_url.clone());
        let wctx = Arc::new(Ctx {
            http: self.http.clone(),
            base_url,
            headers: self.ctx.project.app.headers.clone(),
            history: history.clone(),
            inflight: self.engine.sched.inflight.clone(),
            request_timeout_ms: scn.schedule.request_timeout_ms,
        });
        let needs_db = scn
            .setup
            .iter()
            .chain(scn.teardown.iter())
            .any(|h| h.sql.is_some())
            || scn.invariants.iter().any(|i| i.sql.is_some());
        let db = if needs_db { self.db().await? } else { None };

        // Setup (not steered: the scheduler run has not begun).
        let mut vars: Vars = scn.vars.clone();
        vars.insert("seed".into(), plan.seed.to_string());
        // Unique per run, also across replays of the same seed: for keys and names.
        let nonce = run_nonce();
        vars.insert("run".into(), format!("{}-{nonce}", plan.seed));
        for (i, h) in scn.setup.iter().enumerate() {
            match self
                .hook(&wctx, db.as_ref(), h, &vars, &format!("setup[{i}]"))
                .await
            {
                Ok(v) => vars.extend(v),
                Err(e) => {
                    return Ok(self.error_result(plan, e, &history, started));
                }
            }
        }
        history.push(Event::Setup { vars: vars.clone() });

        // Workload under steering.
        let (steer_targets, fault_targets) = self.targets(scn);
        self.engine.sched.inflight.store(0, Ordering::Relaxed);
        self.engine.sched.begin(
            RunPlan {
                seed: plan.seed,
                steer: scn.steer.clone(),
                faults: scn.faults.clone(),
                steer_targets,
                fault_targets,
            },
            history.clone(),
        );
        let outcomes = workload::run_actors(wctx.clone(), scn, &vars, plan.seed, nonce).await;
        let stats = self.engine.sched.end().await;
        let outcomes = match outcomes {
            Ok(o) => o,
            Err(e) => return Ok(self.error_result(plan, e, &history, started)),
        };
        if scn.schedule.settle_ms > 0 {
            tokio::time::sleep(Duration::from_millis(scn.schedule.settle_ms)).await;
        }

        // Did the app's database traffic actually go through goblin?
        let pg_proxies: Vec<&str> = self
            .engine
            .proxies
            .iter()
            .filter(|p| p.kind == ProxyKind::Postgres)
            .map(|p| p.name.as_str())
            .collect();
        if scn.steer.strategy != Strategy::Off
            && !pg_proxies.is_empty()
            && stats.steps == 0
            && stats.http_requests == 0
        {
            let open = self.engine.stats.open_conns.load(Ordering::Relaxed);
            let listen = self
                .engine
                .proxies
                .iter()
                .filter(|p| p.kind == ProxyKind::Postgres)
                .map(|p| p.listen.as_str())
                .collect::<Vec<_>>()
                .join(", ");
            warnings.push(if open > 0 {
                format!("the app is connected to goblin ({open} open connections) but these requests sent no SQL during the workload (cached responses? work done by another service?), so there was nothing to steer")
            } else {
                format!("no database statements passed through goblin and no app connections are open: point the app's database host/port at {listen} ({})", pg_proxies.join(", "))
            });
        } else if scn.steer.strategy != Strategy::Off
            && stats.steered_steps > 0
            && stats.contended == 0
            && scn.total_actors() > 1
        {
            warnings.push("statements were never contended: requests did not overlap at the database. Try more actors, less start jitter, or a larger steer.gather_ms".into());
        }
        if outcomes.iter().all(|o| !o.ok) && !outcomes.is_empty() {
            let sample = outcomes
                .iter()
                .find_map(|o| o.error.clone().or(o.status.map(|s| format!("status {s}"))))
                .unwrap_or_default();
            warnings.push(format!("every request failed (e.g. {sample}); check the app is up and the scenario's requests are valid"));
        }

        // Invariants.
        let mut violations = vec![];
        for inv in &scn.invariants {
            let v = check_invariant(inv, db.as_ref(), &vars, &outcomes).await;
            match v {
                Ok(None) => history.push(Event::Invariant {
                    name: inv.name.clone(),
                    ok: true,
                    detail: None,
                }),
                Ok(Some(v)) => {
                    history.push(Event::Invariant {
                        name: inv.name.clone(),
                        ok: false,
                        detail: Some(v.detail.clone()),
                    });
                    violations.push(v);
                }
                Err(e) => {
                    let e = e.context(format!("invariant {:?}", inv.name));
                    return Ok(self.error_result(plan, e, &history, started));
                }
            }
        }

        // Teardown.
        for (i, h) in scn.teardown.iter().enumerate() {
            if let Err(e) = self
                .hook(&wctx, db.as_ref(), h, &vars, &format!("teardown[{i}]"))
                .await
            {
                warnings.push(format!("{e:#}"));
            }
        }
        for w in &warnings {
            history.push(Event::Warning { message: w.clone() });
        }
        let status = if violations.is_empty() {
            Status::Pass
        } else {
            Status::InvariantViolated
        };
        Ok(RunResult {
            status,
            seed: plan.seed,
            violations,
            error: None,
            outcomes,
            stats,
            warnings,
            duration_ms: started.elapsed().as_millis() as u64,
            history: history.snapshot(),
        })
    }

    fn error_result(
        &self,
        plan: &Plan,
        e: anyhow::Error,
        history: &History,
        started: std::time::Instant,
    ) -> RunResult {
        RunResult {
            status: Status::Error,
            seed: plan.seed,
            violations: vec![],
            error: Some(format!("{e:#}")),
            outcomes: vec![],
            stats: RunStats::default(),
            warnings: vec![],
            duration_ms: started.elapsed().as_millis() as u64,
            history: history.snapshot(),
        }
    }
}

/// Check one invariant after a run. `Ok(Some)` is a violation; `Err` means it could not be
/// evaluated (bad SQL, missing variable, no database).
pub async fn check_invariant(
    inv: &Invariant,
    db: Option<&Db>,
    vars: &Vars,
    outcomes: &[Outcome],
) -> Result<Option<Violation>> {
    if let Some(sql) = &inv.sql {
        let db = db.context("SQL invariant needs [db] url")?;
        let sql = template::render_sql(sql, vars)?;
        let rows = db
            .query(&sql)
            .await
            .with_context(|| format!("SQL:\n{sql}"))?;
        if rows.is_empty() {
            return Ok(None);
        }
        let first = rows[0]
            .iter()
            .map(|(k, v)| format!("{k}={v}"))
            .collect::<Vec<_>>()
            .join(" ");
        let detail = if rows.len() == 1 {
            first
        } else {
            format!("{} rows; first: {first}", rows.len())
        };
        return Ok(Some(Violation {
            invariant: inv.name.clone(),
            detail,
            rows: rows.into_iter().take(5).collect(),
        }));
    }
    if let Some(r) = &inv.responses {
        let matching = outcomes
            .iter()
            .filter(|o| o.actor == r.actor && r.step.is_none_or(|s| s == o.step))
            .filter(|o| status_matches(&r.status, o))
            .count() as u64;
        let too_many = r.max.is_some_and(|m| matching > m);
        let too_few = r.min.is_some_and(|m| matching < m);
        if too_many || too_few {
            let bound = match (r.min, r.max) {
                (Some(a), Some(b)) => format!("between {a} and {b}"),
                (None, Some(b)) => format!("at most {b}"),
                (Some(a), None) => format!("at least {a}"),
                _ => String::new(),
            };
            return Ok(Some(Violation {
                invariant: inv.name.clone(),
                detail: format!(
                    "{matching} {} responses for actor {:?}, expected {bound}",
                    r.status, r.actor
                ),
                rows: vec![],
            }));
        }
        return Ok(None);
    }
    Ok(None)
}

fn status_matches(class: &str, o: &Outcome) -> bool {
    match class {
        "ok" => o.ok,
        "error" => !o.ok,
        "2xx" | "3xx" | "4xx" | "5xx" => {
            let lo = class[..1].parse::<i64>().unwrap() * 100;
            o.status.is_some_and(|s| (lo..lo + 100).contains(&s)) && o.is_http
        }
        "timeout" => o.error.as_deref() == Some("timeout"),
        code => code
            .parse::<i64>()
            .ok()
            .is_some_and(|c| o.status == Some(c)),
    }
}

// ---------------------------------------------------------------------------
// Run output on disk
// ---------------------------------------------------------------------------

fn run_nonce() -> u64 {
    static NEXT: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
    let t = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default()
        .as_micros() as u64;
    (t % 1_000_000_000).wrapping_add(NEXT.fetch_add(1, Ordering::Relaxed))
}

pub fn timestamp() -> String {
    // Seconds since epoch rendered as UTC YYYYMMDD-HHMMSS without a date crate.
    let secs = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_secs() as i64;
    let days = secs.div_euclid(86_400);
    let rem = secs.rem_euclid(86_400);
    let (h, m, s) = (rem / 3600, (rem % 3600) / 60, rem % 60);
    // Civil-from-days (Howard Hinnant).
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let y = yoe + era * 400;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let mo = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = if mo <= 2 { y + 1 } else { y };
    format!("{y:04}{mo:02}{d:02}-{h:02}{m:02}{s:02}")
}

/// Write plan.json, history.jsonl and result.json for a run. Returns the directory.
pub fn save_run(dir: &Path, plan: &Plan, result: &RunResult) -> Result<PathBuf> {
    std::fs::create_dir_all(dir).with_context(|| format!("creating {}", dir.display()))?;
    std::fs::write(dir.join("plan.json"), serde_json::to_string_pretty(plan)?)?;
    let mut jsonl = String::new();
    for e in &result.history {
        jsonl.push_str(&serde_json::to_string(e)?);
        jsonl.push('\n');
    }
    std::fs::write(dir.join("history.jsonl"), jsonl)?;
    std::fs::write(
        dir.join("result.json"),
        serde_json::to_string_pretty(result)?,
    )?;
    Ok(dir.to_path_buf())
}

pub fn load_plan(dir: &Path) -> Result<Plan> {
    let p = if dir.is_file() {
        dir.to_path_buf()
    } else {
        dir.join("plan.json")
    };
    let text = std::fs::read_to_string(&p).with_context(|| format!("reading {}", p.display()))?;
    serde_json::from_str(&text).with_context(|| format!("parsing {}", p.display()))
}

pub fn load_history(dir: &Path) -> Result<Vec<Stamped>> {
    let p = dir.join("history.jsonl");
    let text = std::fs::read_to_string(&p).with_context(|| format!("reading {}", p.display()))?;
    text.lines()
        .filter(|l| !l.trim().is_empty())
        .map(|l| serde_json::from_str(l).map_err(Into::into))
        .collect()
}

#[cfg(test)]
mod tests {
    #[test]
    fn timestamp_shape() {
        let t = super::timestamp();
        assert_eq!(t.len(), 15);
        assert!(t.starts_with("20"));
    }
}
