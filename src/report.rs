//! Compact reports for agents (JSON) and the same data rendered for humans.

use crate::history::{Event, Stamped};
use crate::pgwire::compact_sql;
use crate::runner::{RunResult, Status, Violation};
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

pub fn build(scenario: &str, r: &RunResult, run_dir: &str) -> Report {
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
            strategy: r.stats.strategy,
        },
        interleaving: interleaving(&r.history, 14),
        warnings: r.warnings.clone(),
        run_dir: run_dir.into(),
        next,
    }
}

fn is_noise(sql: &str) -> bool {
    let s = sql.trim().to_ascii_lowercase();
    s.is_empty()
        || s == "select 1"
        || s.starts_with("set ")
        || s.starts_with("show ")
        || s.starts_with("discard")
        || s.starts_with("reset ")
        || s.starts_with("deallocate")
        || s.contains("pg_catalog")
        || s.contains("information_schema")
}

/// The steered statements, in the order the database received them, with the moments
/// goblin made a real choice marked.
pub fn interleaving(history: &[Stamped], max: usize) -> Vec<String> {
    let mut lines = vec![];
    let mut first_contended: Option<usize> = None;
    for e in history {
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
        let parts: Vec<String> = m.iter().map(|(st, n)| format!("{st}×{n}")).collect();
        s.push_str(&format!("  {k}: {}\n", parts.join(" ")));
    }
    let strat =
        r.db.strategy
            .map(|s| format!(", {} steering", s.name()))
            .unwrap_or_default();
    s.push_str(&format!(
        "  db: {} conns, {} statements, {} contended choices, {} faults{strat}\n",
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
