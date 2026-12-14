//! The user-facing operations shared by the CLI, the daemon and the MCP server:
//! run (many seeds), replay, shrink, check, explain.

use crate::config::{ProjectCtx, Scenario, Strategy};
use crate::db::Db;
use crate::history::Event;
use crate::report::{self, Report};
use crate::runner::{self, Plan, RunResult, Runner, Status};
use crate::template::{self, Vars};
use anyhow::{Context, Result, bail};
use serde::{Deserialize, Serialize};
use std::collections::BTreeSet;
use std::path::{Path, PathBuf};

pub const DEFAULT_EXPECTED_STEPS: u64 = 8;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunArgs {
    /// Scenario file path.
    pub scenario: PathBuf,
    #[serde(default)]
    pub seed: Option<u64>,
    #[serde(default = "one")]
    pub runs: u32,
    /// Keep going after the first failure.
    #[serde(default)]
    pub keep_going: bool,
}

fn one() -> u32 {
    1
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CampaignReport {
    pub status: String,
    pub scenario: String,
    pub runs: u32,
    pub failures: u32,
    pub errors: u32,
    /// Seeds that failed.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub failing_seeds: Vec<u64>,
    /// The first failing (or erroring, or last) run in detail.
    pub report: Report,
    pub duration_ms: u64,
}

fn seed_from_clock() -> u64 {
    let n = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap()
        .as_nanos() as u64;
    // Keep seeds short so humans can type them.
    (n ^ (n >> 29)) % 100_000
}

/// Paths in reports are relative to the project root (where goblin.toml lives).
fn rel(ctx: &ProjectCtx, p: &Path) -> String {
    let root = std::fs::canonicalize(&ctx.root).unwrap_or_else(|_| ctx.root.clone());
    let abs = if p.is_absolute() {
        p.to_path_buf()
    } else {
        std::env::current_dir().unwrap_or_default().join(p)
    };
    let abs = std::fs::canonicalize(&abs).unwrap_or(abs);
    abs.strip_prefix(&root)
        .map(Path::to_path_buf)
        .unwrap_or(abs)
        .display()
        .to_string()
}

/// Resolve a run directory given relative to the cwd or to the project root.
pub fn resolve_run_dir(ctx: &ProjectCtx, p: &Path) -> PathBuf {
    if p.is_absolute() || p.exists() {
        p.to_path_buf()
    } else {
        ctx.root.join(p)
    }
}

pub async fn run_campaign(
    runner: &Runner,
    args: &RunArgs,
    progress: &(dyn Fn(&RunResult) + Sync),
) -> Result<CampaignReport> {
    let scn = Scenario::load(&args.scenario, &runner.ctx)?;
    let start_seed = args.seed.unwrap_or_else(seed_from_clock);
    let started = std::time::Instant::now();
    let mut expected = DEFAULT_EXPECTED_STEPS;
    let mut learned = false;
    let mut failures = 0;
    let mut errors = 0;
    let mut failing_seeds = vec![];
    let mut first_bad: Option<Report> = None;
    let mut last: Option<Report> = None;
    let mut done = 0;
    let batch = runner::timestamp();
    let focus = report::focus_tables(&scn);
    for i in 0..args.runs.max(1) {
        let seed = start_seed.wrapping_add(i as u64);
        let plan = Plan {
            seed,
            scenario: scn.clone(),
            expected_steps: expected,
        };
        let res = runner.run(&plan).await?;
        done += 1;
        progress(&res);
        if res.stats.contended > 0 {
            // PCT works best when k matches reality; learn it from the runs so far.
            expected = if learned {
                expected.max(res.stats.contended).min(10_000)
            } else {
                res.stats.contended
            };
            learned = true;
        }
        let bad = res.status != Status::Pass;
        let dir = runner
            .ctx
            .runs_dir()
            .join(format!("{batch}-{}", scn.name))
            .join(seed.to_string());
        let keep = bad || i + 1 == args.runs.max(1);
        let rep = if keep {
            runner::save_run(&dir, &plan, &res)?;
            report::build(&scn.name, &res, &rel(&runner.ctx, &dir), &focus)
        } else {
            report::build(&scn.name, &res, "", &focus)
        };
        match res.status {
            Status::InvariantViolated => {
                failures += 1;
                failing_seeds.push(seed);
                first_bad.get_or_insert(rep.clone());
            }
            Status::Error => {
                errors += 1;
                first_bad.get_or_insert(rep.clone());
            }
            Status::Pass => {}
        }
        last = Some(rep);
        if res.status == Status::Error {
            break; // configuration problems repeat; don't spin
        }
        if res.status == Status::InvariantViolated && !args.keep_going {
            break;
        }
    }
    let status = if failures > 0 {
        "fail"
    } else if errors > 0 {
        "error"
    } else {
        "pass"
    };
    Ok(CampaignReport {
        status: status.into(),
        scenario: scn.name.clone(),
        runs: done,
        failures,
        errors,
        failing_seeds,
        report: first_bad.or(last).unwrap(),
        duration_ms: started.elapsed().as_millis() as u64,
    })
}

// ---------------------------------------------------------------------------
// Replay
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ReplayReport {
    pub run_dir: String,
    pub seed: u64,
    pub times: u32,
    pub reproduced: u32,
    /// e.g. "7/10"
    pub rate: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub violations_seen: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub errors: Vec<String>,
}

async fn reproduce(
    runner: &Runner,
    plan: &Plan,
    times: u32,
) -> Result<(u32, BTreeSet<String>, Vec<String>)> {
    let mut hits = 0;
    let mut seen = BTreeSet::new();
    let mut errors = vec![];
    for _ in 0..times {
        let r = runner.run(plan).await?;
        match r.status {
            Status::InvariantViolated => {
                hits += 1;
                seen.extend(r.violations.iter().map(|v| v.invariant.clone()));
            }
            Status::Error => errors.push(r.error.unwrap_or_default()),
            Status::Pass => {}
        }
    }
    Ok((hits, seen, errors))
}

pub async fn replay(runner: &Runner, dir: &Path, times: u32) -> Result<ReplayReport> {
    let plan = runner::load_plan(dir)?;
    let times = times.max(1);
    let (hits, seen, mut errors) = reproduce(runner, &plan, times).await?;
    errors.dedup();
    Ok(ReplayReport {
        run_dir: rel(&runner.ctx, dir),
        seed: plan.seed,
        times,
        reproduced: hits,
        rate: format!("{hits}/{times}"),
        violations_seen: seen.into_iter().collect(),
        errors,
    })
}

// ---------------------------------------------------------------------------
// Shrink
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ShrinkReport {
    pub status: String,
    pub original: String,
    pub minimal: String,
    /// Human-readable list of what was removed.
    pub steps: Vec<String>,
    pub seed: u64,
    pub reproduction: String,
    pub runs_used: u32,
    pub run_dir: String,
    pub next: String,
}

/// One-line description of a plan's size.
pub fn describe(s: &Scenario) -> String {
    let actors: Vec<String> = s
        .actors
        .iter()
        .map(|a| {
            format!(
                "{}×{} ({} step{})",
                a.name,
                a.count,
                a.steps.len(),
                if a.steps.len() == 1 { "" } else { "s" }
            )
        })
        .collect();
    let mut parts = vec![actors.join(", ")];
    let f = &s.faults;
    if f.latency_ms[1] > 0 {
        parts.push(format!("latency {}-{}ms", f.latency_ms[0], f.latency_ms[1]));
    }
    if f.reset_probability > 0.0 {
        parts.push(format!("reset p={}", f.reset_probability));
    }
    if f.lost_commit_probability > 0.0 {
        parts.push(format!("lost-commit p={}", f.lost_commit_probability));
    }
    if s.schedule.start_jitter_ms[1] > 0 {
        parts.push(format!(
            "jitter {}-{}ms",
            s.schedule.start_jitter_ms[0], s.schedule.start_jitter_ms[1]
        ));
    }
    parts.push(match s.steer.strategy {
        Strategy::Auto => format!(
            "auto steering (defer-writes/random/pct depth {})",
            s.steer.depth
        ),
        Strategy::DeferWrites => "defer-writes steering".into(),
        Strategy::Pct => format!("pct depth {}", s.steer.depth),
        Strategy::Random => "random steering".into(),
        Strategy::Off => "no steering".into(),
    });
    parts.join(" + ")
}

fn candidates(s: &Scenario) -> Vec<(String, Scenario)> {
    let mut out = vec![];
    let referenced: BTreeSet<&str> = s
        .invariants
        .iter()
        .filter_map(|i| i.responses.as_ref().map(|r| r.actor.as_str()))
        .collect();
    // Remove whole actors.
    if s.actors.len() > 1 {
        for (i, a) in s.actors.iter().enumerate() {
            if referenced.contains(a.name.as_str()) {
                continue;
            }
            let mut c = s.clone();
            c.actors.remove(i);
            out.push((format!("removed actor {}", a.name), c));
        }
    }
    // Fewer instances.
    for (i, a) in s.actors.iter().enumerate() {
        let mut tries: Vec<u32> = vec![1, 2, a.count / 2, a.count.saturating_sub(1)];
        tries.sort_unstable();
        tries.dedup();
        for n in tries {
            if n >= 1 && n < a.count {
                let mut c = s.clone();
                c.actors[i].count = n;
                out.push((format!("{} {}→{}", a.name, a.count, n), c));
            }
        }
    }
    // Fewer steps.
    for (i, a) in s.actors.iter().enumerate() {
        if a.steps.len() > 1 {
            for j in 0..a.steps.len() {
                let mut c = s.clone();
                let label = c.actors[i].steps.remove(j).label(j);
                // Responses invariants that pin a step index may now point elsewhere.
                if c.invariants.iter().any(|inv| {
                    inv.responses
                        .as_ref()
                        .is_some_and(|r| r.actor == a.name && r.step.is_some())
                }) {
                    continue;
                }
                out.push((format!("removed {} step {label:?}", a.name), c));
            }
        }
    }
    // Faults.
    let f = &s.faults;
    if f.reset_probability > 0.0 {
        let mut c = s.clone();
        c.faults.reset_probability = 0.0;
        out.push(("removed reset fault".into(), c));
    }
    if f.lost_commit_probability > 0.0 {
        let mut c = s.clone();
        c.faults.lost_commit_probability = 0.0;
        out.push(("removed lost-commit fault".into(), c));
    }
    if f.latency_ms[1] > 0 {
        let mut c = s.clone();
        c.faults.latency_ms = [0, 0];
        c.faults.latency_probability = None;
        out.push(("removed latency fault".into(), c));
        let [lo, hi] = f.latency_ms;
        if hi - lo > 10 {
            let mid = lo + (hi - lo) / 2;
            let mut a = s.clone();
            a.faults.latency_ms = [lo, mid];
            out.push((format!("latency {lo}-{hi}→{lo}-{mid}ms"), a));
            let mut b = s.clone();
            b.faults.latency_ms = [mid, hi];
            out.push((format!("latency {lo}-{hi}→{mid}-{hi}ms"), b));
        }
    }
    if s.schedule.start_jitter_ms[1] > 0 {
        let mut c = s.clone();
        c.schedule.start_jitter_ms = [0, 0];
        out.push(("removed start jitter".into(), c));
    }
    // Simpler steering.
    if matches!(s.steer.strategy, Strategy::Pct | Strategy::Auto) && s.steer.depth > 1 {
        let mut c = s.clone();
        c.steer.depth -= 1;
        out.push((
            format!("pct depth {}→{}", s.steer.depth, s.steer.depth - 1),
            c,
        ));
    }
    out
}

pub async fn shrink(
    runner: &Runner,
    dir: &Path,
    tries: u32,
    progress: &(dyn Fn(&str) + Sync),
) -> Result<ShrinkReport> {
    let original = runner::load_plan(dir)?;
    let result_path = dir.join("result.json");
    let original_result: Option<RunResult> = std::fs::read_to_string(&result_path)
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok());
    let target: BTreeSet<String> = original_result
        .as_ref()
        .map(|r| r.violations.iter().map(|v| v.invariant.clone()).collect())
        .unwrap_or_default();
    let tries = tries.max(1);
    let mut runs_used = 0u32;

    // Does `plan` still fail with one of the original invariants? Try a few seeds.
    async fn fails(
        runner: &Runner,
        plan: &Plan,
        tries: u32,
        target: &BTreeSet<String>,
        runs_used: &mut u32,
    ) -> Result<Option<(u64, RunResult)>> {
        for k in 0..tries {
            let p = Plan {
                seed: plan.seed.wrapping_add(k as u64),
                ..plan.clone()
            };
            let r = runner.run(&p).await?;
            *runs_used += 1;
            if r.status == Status::InvariantViolated
                && (target.is_empty() || r.violations.iter().any(|v| target.contains(&v.invariant)))
            {
                return Ok(Some((p.seed, r)));
            }
        }
        Ok(None)
    }

    let Some((seed0, mut best_result)) =
        fails(runner, &original, tries, &target, &mut runs_used).await?
    else {
        bail!(
            "the original failure did not reproduce in {tries} tries, so there is nothing to shrink. Try `goblin replay {} --times 20` to measure its reproduction rate, or shrink with more --tries",
            dir.display()
        );
    };
    let mut best = Plan {
        seed: seed0,
        ..original.clone()
    };
    let mut log = vec![];
    progress(&format!("start: {}", describe(&best.scenario)));
    let mut improved = true;
    while improved {
        improved = false;
        for (what, cand) in candidates(&best.scenario) {
            if cand.validate(&runner.ctx).is_err() {
                continue;
            }
            let plan = Plan {
                seed: best.seed,
                scenario: cand,
                expected_steps: best.expected_steps,
            };
            if let Some((seed, r)) = fails(runner, &plan, tries, &target, &mut runs_used).await? {
                progress(&format!("✓ {what}"));
                log.push(what);
                best = Plan { seed, ..plan };
                if r.stats.contended > 0 {
                    best.expected_steps = r.stats.contended;
                }
                best_result = r;
                improved = true;
                break;
            } else {
                progress(&format!("✗ {what} (no longer fails)"));
            }
        }
    }
    // Measure how reliably the minimal plan reproduces with its seed.
    let measure = (tries * 2).max(5);
    let (hits, _, _) = reproduce(runner, &best, measure).await?;
    runs_used += measure;
    let out_dir = dir
        .parent()
        .unwrap_or(dir)
        .join(format!("{}-min", best.seed));
    runner::save_run(&out_dir, &best, &best_result)?;
    let shown = rel(&runner.ctx, &out_dir);
    Ok(ShrinkReport {
        status: "shrunk".into(),
        original: describe(&original.scenario),
        minimal: describe(&best.scenario),
        steps: log,
        seed: best.seed,
        reproduction: format!("{hits}/{measure}"),
        runs_used,
        next: format!("goblin explain {shown}"),
        run_dir: shown,
    })
}

// ---------------------------------------------------------------------------
// Check and explain
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckReport {
    pub status: String,
    pub results: Vec<CheckResult>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct CheckResult {
    pub invariant: String,
    pub ok: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub detail: Option<String>,
}

/// Run a scenario's SQL invariants against the database as it is right now.
pub async fn check(ctx: &ProjectCtx, scenario: &Path, vars: &Vars) -> Result<CheckReport> {
    let scn = Scenario::load(scenario, ctx)?;
    let url = ctx
        .project
        .db
        .url
        .as_deref()
        .context("goblin.toml has no [db] url")?;
    let db = Db::connect(url).await?;
    let mut vars = vars.clone();
    for (k, v) in &scn.vars {
        vars.entry(k.clone()).or_insert_with(|| v.clone());
    }
    let mut results = vec![];
    for inv in scn.invariants.iter() {
        let Some(sql) = &inv.sql else { continue };
        let sql = match template::render_sql(sql, &vars) {
            Ok(s) => s,
            Err(e) => {
                results.push(CheckResult {
                    invariant: inv.name.clone(),
                    ok: false,
                    detail: Some(format!("skipped: {e} (pass --var name=value)")),
                });
                continue;
            }
        };
        let rows = db
            .query(&sql)
            .await
            .with_context(|| format!("invariant {:?}", inv.name))?;
        results.push(CheckResult {
            invariant: inv.name.clone(),
            ok: rows.is_empty(),
            detail: rows.first().map(|r| {
                r.iter()
                    .map(|(k, v)| format!("{k}={v}"))
                    .collect::<Vec<_>>()
                    .join(" ")
            }),
        });
    }
    let ok = results.iter().all(|r| r.ok);
    Ok(CheckReport {
        status: if ok { "pass".into() } else { "fail".into() },
        results,
    })
}

/// A readable timeline of a run: requests, the statements goblin released, faults, verdicts.
pub fn explain(dir: &Path, max_lines: usize) -> Result<String> {
    let plan = runner::load_plan(dir)?;
    let history = runner::load_history(dir)?;
    let result: Option<RunResult> = std::fs::read_to_string(dir.join("result.json"))
        .ok()
        .and_then(|t| serde_json::from_str(&t).ok());
    let mut out = String::new();
    out.push_str(&format!(
        "scenario {} seed {}: {}\n",
        plan.scenario.name,
        plan.seed,
        describe(&plan.scenario)
    ));
    if let Some(r) = &result {
        for v in &r.violations {
            out.push_str(&format!("VIOLATION {}: {}\n", v.invariant, v.detail));
        }
    }
    out.push_str("\ntimeline (ms since start):\n");
    let mut lines = vec![];
    for e in &history {
        let line = match &e.event {
            Event::ReqStart {
                actor,
                inst,
                label,
                attempt,
                ..
            } => {
                let retry = if *attempt > 1 {
                    format!(" (retry {})", attempt - 1)
                } else {
                    String::new()
                };
                format!("{:>6}  {actor}#{inst} → {label}{retry}", e.t)
            }
            Event::ReqEnd {
                actor,
                inst,
                status,
                error,
                body,
                ms,
                ..
            } => {
                let st = error
                    .clone()
                    .unwrap_or_else(|| status.map(|s| s.to_string()).unwrap_or_default());
                let body = if body.is_empty() {
                    String::new()
                } else {
                    format!(" {}", crate::pgwire::compact_sql(body, 60))
                };
                format!("{:>6}  {actor}#{inst} ← {st} in {ms}ms{body}", e.t)
            }
            Event::Step {
                conn,
                sql,
                held_ms,
                contenders,
                fault,
                target,
                ..
            } => {
                if sql.is_empty() && fault.is_none() {
                    continue;
                }
                let mut l = format!(
                    "{:>6}    db c{conn}: {}",
                    e.t,
                    crate::pgwire::compact_sql(sql, 80)
                );
                if sql.is_empty() {
                    l = format!("{:>6}    {target} c{conn}", e.t);
                }
                if !contenders.is_empty() {
                    let o: Vec<String> = contenders.iter().map(|c| format!("c{c}")).collect();
                    l.push_str(&format!(
                        "   [held {held_ms}ms; chosen over {}]",
                        o.join(",")
                    ));
                }
                if let Some(f) = fault {
                    l.push_str(&format!("   [FAULT {f}]"));
                }
                l
            }
            Event::PriorityChange { conn, .. } => {
                format!("{:>6}    (pct: c{conn} drops to lowest priority)", e.t)
            }
            Event::Invariant { name, ok, detail } => {
                format!(
                    "{:>6}  invariant {name}: {}{}",
                    e.t,
                    if *ok { "ok" } else { "VIOLATED" },
                    detail
                        .as_ref()
                        .map(|d| format!(" ({d})"))
                        .unwrap_or_default()
                )
            }
            Event::Warning { message } => format!("{:>6}  warning: {message}", e.t),
            _ => continue,
        };
        lines.push(line);
    }
    let n = lines.len();
    if n > max_lines {
        // Keep the head and the tail; the tail has the verdicts.
        let head = max_lines * 2 / 3;
        let tail = max_lines - head;
        for l in &lines[..head] {
            out.push_str(l);
            out.push('\n');
        }
        out.push_str(&format!(
            "   … {} lines omitted (full history: {}/history.jsonl)\n",
            n - max_lines,
            dir.display()
        ));
        for l in &lines[n - tail..] {
            out.push_str(l);
            out.push('\n');
        }
    } else {
        for l in &lines {
            out.push_str(l);
            out.push('\n');
        }
    }
    out.push_str(
        "\nreading this: `db cN` lines are statements in the order the database received them. \
\"chosen over\" marks where goblin picked one connection while others waited; a check-then-act race shows up as \
two connections reading before either writes.\n",
    );
    Ok(out)
}

pub fn list_scenarios(ctx: &ProjectCtx) -> Vec<serde_json::Value> {
    let mut out = vec![];
    let dir = ctx.scenarios_dir();
    let Ok(rd) = std::fs::read_dir(&dir) else {
        return out;
    };
    let mut paths: Vec<PathBuf> = rd
        .filter_map(|e| e.ok().map(|e| e.path()))
        .filter(|p| p.extension().is_some_and(|x| x == "toml"))
        .collect();
    paths.sort();
    for p in paths {
        let shown = rel(ctx, &p);
        match Scenario::load(&p, ctx) {
            Ok(s) => out.push(serde_json::json!({"path": shown, "name": s.name, "description": s.description, "plan": describe(&s)})),
            Err(e) => out.push(serde_json::json!({"path": shown, "error": format!("{e:#}")})),
        }
    }
    out
}
