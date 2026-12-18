//! Compact reports for agents (JSON) and the same data rendered for humans.

use crate::history::{Event, Stamped};
use crate::runner::{RunResult, Status, Violation};
use crate::sql::{compact as compact_sql, is_noise, is_tx_control, is_tx_end};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Report {
    pub status: Status,
    pub scenario: String,
    pub seed: u64,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub violations: Vec<ViolationSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub error: Option<String>,
    /// `"actor label" -> {status -> count}`
    pub requests: BTreeMap<String, BTreeMap<String, u64>>,
    pub db: DbSummary,
    /// The database-level interleaving goblin chose (most relevant statements, in order).
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub interleaving: Vec<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub warnings: Vec<String>,
    pub run_dir: String,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub next: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ViolationSummary {
    pub invariant: String,
    pub detail: String,
}

#[derive(Debug, Clone, Serialize, Deserialize, Default)]
pub struct DbSummary {
    pub connections: u64,
    pub statements: u64,
    /// Scheduling decisions where several connections were waiting.
    pub contended: u64,
    pub faults: u64,
    /// Requests through http proxies.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub http_requests: u64,
    /// Steering strategy the run used.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub strategy: Option<crate::config::Strategy>,
}

impl From<&Violation> for ViolationSummary {
    fn from(v: &Violation) -> Self {
        Self {
            invariant: v.invariant.clone(),
            detail: v.detail.clone(),
        }
    }
}

fn is_zero(n: &u64) -> bool {
    *n == 0
}

/// Table names an invariant's SQL reads (after FROM / JOIN), lowercased, without schema.
pub fn focus_tables(scn: &crate::config::Scenario) -> Vec<String> {
    let mut out: Vec<String> = vec![];
    for inv in &scn.invariants {
        let Some(sql) = &inv.sql else { continue };
        let lower = sql.to_ascii_lowercase();
        let words: Vec<&str> = lower
            .split(|c: char| c.is_whitespace() || c == '(' || c == ')' || c == ',')
            .filter(|w| !w.is_empty())
            .collect();
        for w in words.windows(2) {
            if matches!(w[0], "from" | "join" | "into" | "update") {
                let name = w[1]
                    .trim_matches('"')
                    .rsplit('.')
                    .next()
                    .unwrap_or("")
                    .trim_matches('"')
                    .to_string();
                if name.len() > 1
                    && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
                    && !out.contains(&name)
                    && name != "select"
                {
                    out.push(name);
                }
            }
        }
    }
    out
}

pub fn build(scenario: &str, r: &RunResult, run_dir: &str, focus: &[String]) -> Report {
    let mut requests: BTreeMap<String, BTreeMap<String, u64>> = BTreeMap::new();
    for o in &r.outcomes {
        let key = format!("{} {}", o.actor, o.label);
        let status = match (&o.status, &o.error) {
            (_, Some(e)) => e.clone(),
            (Some(s), None) if o.is_http => s.to_string(),
            (Some(s), None) => format!("exit {s}"),
            (None, None) => "unknown".into(),
        };
        let status = if o.attempts > 1 {
            format!("{status} after {} attempts", o.attempts)
        } else {
            status
        };
        *requests.entry(key).or_default().entry(status).or_default() += 1;
    }
    let mut next = BTreeMap::new();
    if r.status == Status::InvariantViolated {
        next.insert("replay".into(), format!("goblin replay {run_dir}"));
        next.insert("shrink".into(), format!("goblin shrink {run_dir}"));
        next.insert("explain".into(), format!("goblin explain {run_dir}"));
    }
    Report {
        status: r.status,
        scenario: scenario.into(),
        seed: r.seed,
        violations: r.violations.iter().map(Into::into).collect(),
        error: r.error.clone(),
        requests,
        db: DbSummary {
            connections: r.stats.conns.values().sum(),
            statements: r.stats.steps,
            contended: r.stats.contended,
            faults: r.stats.faults,
            http_requests: r.stats.http_requests,
            strategy: r.stats.strategy,
        },
        interleaving: interleaving(&r.history, 14, focus),
        warnings: r.warnings.clone(),
        run_dir: run_dir.into(),
        next,
    }
}

/// Does this statement mention one of the focus tables (as a whole word)?
fn mentions(sql: &str, tables: &[String]) -> bool {
    let s = sql.to_ascii_lowercase();
    tables.iter().any(|t| {
        s.match_indices(t.as_str()).any(|(i, _)| {
            let before = s[..i].chars().next_back();
            let after = s[i + t.len()..].chars().next();
            let ident = |c: Option<char>| c.is_some_and(|c| c.is_ascii_alphanumeric() || c == '_');
            !ident(before) && !ident(after)
        })
    })
}

/// The steered statements, in the order the database received them, with the moments
/// goblin made a real choice marked. When `focus` names tables (from the invariants) and some
/// statements touch them, only those statements are shown: that is where the race is.
pub fn interleaving(history: &[Stamped], max: usize, focus: &[String]) -> Vec<String> {
    let use_focus = !focus.is_empty()
        && history
            .iter()
            .any(|e| matches!(&e.event, Event::Step { sql, .. } if mentions(sql, focus)));
    // In focus mode, keep a connection's transaction boundaries (BEGIN/COMMIT/ROLLBACK) from
    // its first focus statement through the first COMMIT/ROLLBACK after its last one: whether
    // a write was committed before another connection read is often the whole story.
    let mut keep_tx: std::collections::HashSet<usize> = std::collections::HashSet::new();
    if use_focus {
        let steps: Vec<(usize, u64, &str)> = history
            .iter()
            .enumerate()
            .filter_map(|(i, e)| match &e.event {
                Event::Step { conn, sql, .. } => Some((i, *conn, sql.as_str())),
                _ => None,
            })
            .collect();
        let conns: std::collections::BTreeSet<u64> = steps
            .iter()
            .filter(|s| mentions(s.2, focus))
            .map(|s| s.1)
            .collect();
        for c in conns {
            let mine: Vec<&(usize, u64, &str)> = steps.iter().filter(|s| s.1 == c).collect();
            let first = mine.iter().position(|s| mentions(s.2, focus)).unwrap();
            let last = mine.iter().rposition(|s| mentions(s.2, focus)).unwrap();
            // The BEGIN just before the first focus statement.
            if let Some(b) = mine[..first].iter().rposition(|s| is_tx_control(s.2)) {
                keep_tx.insert(mine[b].0);
            }
            for s in &mine[first..=last] {
                if is_tx_control(s.2) {
                    keep_tx.insert(s.0);
                }
            }
            if let Some(s) = mine[last + 1..].iter().find(|s| is_tx_end(s.2)) {
                keep_tx.insert(s.0);
            }
        }
    }
    let mut lines = vec![];
    let mut first_contended: Option<usize> = None;
    for (idx, e) in history.iter().enumerate() {
        if let Event::Step {
            conn,
            sql,
            contenders,
            fault,
            ..
        } = &e.event
        {
            if sql.is_empty() && fault.is_none() {
                continue;
            }
            if is_noise(sql) && fault.is_none() {
                continue;
            }
            if use_focus && !mentions(sql, focus) && fault.is_none() && !keep_tx.contains(&idx) {
                continue;
            }
            let mut line = format!("c{conn}: {}", compact_sql(sql, 72));
            if !contenders.is_empty() {
                first_contended.get_or_insert(lines.len());
                let others: Vec<String> = contenders.iter().map(|c| format!("c{c}")).collect();
                line.push_str(&format!("  [chosen over {}]", others.join(",")));
            }
            if let Some(f) = fault {
                line.push_str(&format!("  [fault: {f}]"));
            }
            lines.push(line);
        } else if let Event::Http {
            target,
            request,
            fault,
            ..
        } = &e.event
        {
            // Outbound calls are few and usually central to the story: always shown.
            let mut line = format!("{target}: {request}");
            if let Some(f) = fault {
                line.push_str(&format!("  [fault: {f}]"));
            }
            lines.push(line);
        }
    }
    if lines.len() <= max {
        return lines;
    }
    // Keep a window starting a little before the first real choice.
    let start = first_contended
        .unwrap_or(0)
        .saturating_sub(2)
        .min(lines.len() - max);
    let mut out: Vec<String> = vec![];
    if start > 0 {
        out.push(format!("… {start} earlier"));
    }
    out.extend(lines[start..start + max].iter().cloned());
    let rest = lines.len() - start - max;
    if rest > 0 {
        out.push(format!("… {rest} more"));
    }
    out
}

/// Human rendering of a multi-seed campaign: a summary line, then its key run.
pub fn render_campaign(c: &crate::ops::CampaignReport) -> String {
    let mut s = String::new();
    if c.runs > 1 {
        s.push_str(&format!(
            "{} runs, {} failed, {} errors ({} ms)\n",
            c.runs, c.failures, c.errors, c.duration_ms
        ));
    }
    s.push_str(&render_human(&c.report));
    s
}

/// Human rendering of a single run report.
pub fn render_human(r: &Report) -> String {
    let mut s = String::new();
    let mark = match r.status {
        Status::Pass => "✓ pass",
        Status::InvariantViolated => "✗ invariant violated",
        Status::Error => "! error",
    };
    s.push_str(&format!("{mark}  {}  seed {}\n", r.scenario, r.seed));
    for v in &r.violations {
        s.push_str(&format!("  ✗ {}: {}\n", v.invariant, v.detail));
    }
    if let Some(e) = &r.error {
        s.push_str(&format!("  error: {e}\n"));
    }
    for (k, m) in &r.requests {
        let parts: Vec<String> = m.iter().map(|(st, n)| format!("{n}× {st}")).collect();
        s.push_str(&format!("  {k}: {}\n", parts.join(", ")));
    }
    let http = if r.db.http_requests > 0 {
        format!(", {} http requests", r.db.http_requests)
    } else {
        String::new()
    };
    let strat =
        r.db.strategy
            .map(|s| format!(", {} steering", s.name()))
            .unwrap_or_default();
    s.push_str(&format!(
        "  db: {} conns, {} statements, {} contended choices, {} faults{strat}{http}\n",
        r.db.connections, r.db.statements, r.db.contended, r.db.faults
    ));
    if r.status == Status::InvariantViolated && !r.interleaving.is_empty() {
        s.push_str("  interleaving:\n");
        for l in &r.interleaving {
            s.push_str(&format!("    {l}\n"));
        }
    }
    for w in &r.warnings {
        s.push_str(&format!("  ⚠ {w}\n"));
    }
    s.push_str(&format!("  files: {}\n", r.run_dir));
    for (k, v) in &r.next {
        s.push_str(&format!("  {k}: {v}\n"));
    }
    s
}

/// A readable timeline of a run: requests, the statements goblin released, faults, verdicts.
pub fn timeline(
    plan: &crate::runner::Plan,
    history: &[Stamped],
    result: Option<&RunResult>,
    history_path: &str,
    max_lines: usize,
) -> String {
    let mut out = String::new();
    out.push_str(&format!(
        "scenario {} seed {}: {}\n",
        plan.scenario.name,
        plan.seed,
        crate::ops::describe(&plan.scenario)
    ));
    if let Some(r) = result {
        for v in &r.violations {
            out.push_str(&format!("VIOLATION {}: {}\n", v.invariant, v.detail));
        }
    }
    out.push_str("\ntimeline (ms since start):\n");
    let mut lines = vec![];
    for e in history {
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
                    format!(" {}", compact_sql(body, 60))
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
                let mut l = format!("{:>6}    db c{conn}: {}", e.t, compact_sql(sql, 80));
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
            Event::Http {
                target,
                conn,
                request,
                fault,
                ..
            } => {
                let mut l = format!("{:>6}    {target} c{conn}: {request}", e.t);
                if let Some(f) = fault {
                    l.push_str(&format!("   [FAULT {f}]"));
                }
                l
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
            "   … {} lines omitted (full history: {history_path})\n",
            n - max_lines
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
        "\nreading this: `db cN` lines are statements in the order the database received them; \
lines naming an http proxy are calls the app made through it. \
\"chosen over\" marks where goblin picked one connection while others waited; a check-then-act race shows up as \
two connections reading before either writes.\n",
    );
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn focus_from_invariants() {
        let ctx = crate::config::ProjectCtx {
            project: {
                let mut p = crate::config::Project::default();
                p.db.url = Some("postgres://x".into());
                p
            },
            root: ".".into(),
            found: true,
        };
        let s = crate::config::Scenario::parse(
            "name='x'\n[[actor]]\nname='a'\n[[actor.step]]\nexec='true'\n[[invariant]]\nname='i'\nsql='select * from shop.links u join link_visits v on true where (select 1 from \"Orders\")'\n",
            &ctx,
        )
        .unwrap();
        let f = focus_tables(&s);
        assert!(f.contains(&"links".to_string()));
        assert!(f.contains(&"link_visits".to_string()));
        assert!(mentions("UPDATE shop.links SET views = 3", &f));
        assert!(!mentions(
            "select * from links_archive",
            &["links".to_string()]
        ));
    }
}
