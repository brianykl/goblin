//! Configuration files.
//!
//! - `goblin.toml` (the project): where the app is, where the database is, which
//!   dependencies goblin proxies. Written once per app.
//! - `scenarios/*.toml` (a scenario): who does what concurrently, how to steer and
//!   fault the traffic, and which invariants must hold. Meant to be written by an agent.
//!
//! Both support `${VAR}` and `${VAR:-default}` expansion from the environment (and from
//! the project's `env_file`, if set).

use anyhow::{Context, Result, anyhow, bail};
use serde::{Deserialize, Serialize};
use std::collections::BTreeMap;
use std::path::{Path, PathBuf};

pub const PROJECT_FILE: &str = "goblin.toml";

// ---------------------------------------------------------------------------
// Project
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Project {
    /// Optional dotenv-style file (relative to goblin.toml) loaded for `${VAR}` expansion.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub env_file: Option<String>,
    #[serde(default)]
    pub app: AppCfg,
    #[serde(default)]
    pub db: DbCfg,
    #[serde(default, rename = "proxy")]
    pub proxies: Vec<ProxyCfg>,
    #[serde(default)]
    pub control: ControlCfg,
    /// Where run output goes (relative to goblin.toml). Default `runs`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub runs_dir: Option<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct AppCfg {
    /// Base URL for HTTP steps, e.g. `http://127.0.0.1:8000`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// Headers sent with every HTTP step (auth tokens and the like).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct DbCfg {
    /// Direct connection (not through the proxy) used for setup SQL and invariants.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ProxyKind {
    /// Understands the Postgres protocol: can steer statement interleavings and fault commits.
    Postgres,
    /// HTTP/1.1 (internal services, third-party API mocks): per-route faults such as
    /// errors, timeouts, slow or lost responses and duplicate delivery.
    Http,
    /// Any other TCP protocol (Redis, queues): latency and resets only.
    Tcp,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ProxyCfg {
    pub name: String,
    pub kind: ProxyKind,
    /// Address goblin listens on. Point the app here.
    pub listen: String,
    /// The real dependency.
    pub upstream: String,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ControlCfg {
    /// Control address of a long-running `goblin up` daemon.
    #[serde(default = "default_control")]
    pub listen: String,
}

impl Default for ControlCfg {
    fn default() -> Self {
        Self {
            listen: default_control(),
        }
    }
}

fn default_control() -> String {
    "127.0.0.1:15400".into()
}

/// A loaded project: the parsed file plus where it lives.
#[derive(Debug, Clone)]
pub struct ProjectCtx {
    pub project: Project,
    /// Directory containing goblin.toml (or the cwd if there is none).
    pub root: PathBuf,
    pub found: bool,
}

impl ProjectCtx {
    pub fn runs_dir(&self) -> PathBuf {
        self.root
            .join(self.project.runs_dir.as_deref().unwrap_or("runs"))
    }

    pub fn scenarios_dir(&self) -> PathBuf {
        self.root.join("scenarios")
    }

    /// A scenario given as a path, or as a name in scenarios/ (`buy_race`).
    pub fn resolve_scenario(&self, given: &Path) -> Result<PathBuf> {
        if given.exists() {
            return Ok(given.to_path_buf());
        }
        let by_name = self.scenarios_dir().join(given).with_extension("toml");
        if by_name.exists() {
            return Ok(by_name);
        }
        bail!(
            "no scenario {} (looked for that path and {})",
            given.display(),
            by_name.display()
        )
    }

    /// Find goblin.toml by walking up from `start`.
    pub fn discover(start: &Path) -> Result<Self> {
        let start = if start.is_file() {
            start.parent().map(Path::to_path_buf).unwrap_or_default()
        } else {
            start.to_path_buf()
        };
        let start = if start.as_os_str().is_empty() {
            PathBuf::from(".")
        } else {
            start
        };
        let abs = std::fs::canonicalize(&start).unwrap_or(start);
        let mut dir = Some(abs.as_path());
        while let Some(d) = dir {
            let candidate = d.join(PROJECT_FILE);
            if candidate.is_file() {
                return Self::load(&candidate);
            }
            dir = d.parent();
        }
        Ok(Self {
            project: Project::default(),
            root: abs,
            found: false,
        })
    }

    pub fn load(path: &Path) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        let root = path
            .parent()
            .map(Path::to_path_buf)
            .unwrap_or_else(|| PathBuf::from("."));
        // First pass: find env_file without expanding anything.
        let raw: toml::Value =
            toml::from_str(&text).with_context(|| format!("parsing {}", path.display()))?;
        let mut extra = BTreeMap::new();
        if let Some(f) = raw.get("env_file").and_then(|v| v.as_str()) {
            let p = root.join(f);
            extra =
                load_env_file(&p).with_context(|| format!("loading env_file {}", p.display()))?;
        }
        let expanded = expand_value(raw, &extra)
            .with_context(|| format!("expanding ${{VAR}} in {}", path.display()))?;
        let project: Project = expanded
            .try_into()
            .with_context(|| format!("parsing {}", path.display()))?;
        let mut names = std::collections::HashSet::new();
        for p in &project.proxies {
            if !names.insert(p.name.clone()) {
                bail!("{}: duplicate proxy name {:?}", path.display(), p.name);
            }
        }
        Ok(Self {
            project,
            root,
            found: true,
        })
    }

    /// Extra env vars from env_file (for scenario expansion too).
    pub fn env_extra(&self) -> BTreeMap<String, String> {
        self.project
            .env_file
            .as_ref()
            .and_then(|f| load_env_file(&self.root.join(f)).ok())
            .unwrap_or_default()
    }
}

// ---------------------------------------------------------------------------
// Scenario
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Scenario {
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// Overrides the project's app.base_url.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub base_url: Option<String>,
    /// Constant template variables.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub vars: BTreeMap<String, String>,
    /// Runs before the actors, in order. SQL hooks capture the columns of the first row
    /// returned as variables; HTTP hooks capture JSON pointers.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub setup: Vec<Hook>,
    #[serde(default, rename = "actor")]
    pub actors: Vec<Actor>,
    #[serde(default)]
    pub schedule: Schedule,
    #[serde(default)]
    pub steer: Steer,
    #[serde(default)]
    pub faults: Faults,
    #[serde(default, rename = "invariant")]
    pub invariants: Vec<Invariant>,
    /// Runs after invariants are checked, even when they fail.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub teardown: Vec<Hook>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Hook {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpReq>,
    /// Shell command (run with `sh -c`). Stdout lines of the form `KEY=VALUE` are captured.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exec: Option<String>,
    /// For HTTP: variable name -> JSON pointer into the response body (e.g. `/id`).
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub capture: BTreeMap<String, String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct HttpReq {
    #[serde(default = "default_method")]
    pub method: String,
    /// Path relative to the base URL, or an absolute URL.
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub json: Option<serde_json::Value>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub body: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub headers: BTreeMap<String, String>,
}

fn default_method() -> String {
    "GET".into()
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Actor {
    pub name: String,
    /// How many concurrent instances of this actor run.
    #[serde(default = "one")]
    pub count: u32,
    #[serde(default, rename = "step")]
    pub steps: Vec<Step>,
}

fn one() -> u32 {
    1
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Step {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub name: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub http: Option<HttpReq>,
    /// Shell command (run with `sh -c`); exit code 0 counts as success.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub exec: Option<String>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub capture: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub retry: Option<Retry>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub timeout_ms: Option<u64>,
}

impl Step {
    pub fn label(&self, index: usize) -> String {
        if let Some(n) = &self.name {
            return n.clone();
        }
        if let Some(h) = &self.http {
            return format!("{} {}", h.method.to_uppercase(), h.path);
        }
        if let Some(e) = &self.exec {
            return format!("exec {}", crate::sql::compact(e, 40));
        }
        format!("step {index}")
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Retry {
    /// Conditions: `timeout`, `connect`, `5xx`, `4xx`, or a status code like `409`.
    #[serde(default = "default_retry_on")]
    pub on: Vec<String>,
    #[serde(default = "one")]
    pub max: u32,
    #[serde(default)]
    pub backoff_ms: u64,
}

fn default_retry_on() -> Vec<String> {
    vec!["timeout".into(), "connect".into(), "5xx".into()]
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Schedule {
    /// Seeded start offset range per actor instance, in ms.
    #[serde(default)]
    pub start_jitter_ms: [u64; 2],
    /// Default per-request timeout.
    #[serde(default = "default_request_timeout")]
    pub request_timeout_ms: u64,
    /// Whole-run timeout for the workload.
    #[serde(default = "default_run_timeout")]
    pub timeout_ms: u64,
    /// Wait this long after the workload before checking invariants (for async workers).
    #[serde(default)]
    pub settle_ms: u64,
}

impl Default for Schedule {
    fn default() -> Self {
        Self {
            start_jitter_ms: [0, 0],
            request_timeout_ms: default_request_timeout(),
            timeout_ms: default_run_timeout(),
            settle_ms: 0,
        }
    }
}

fn default_request_timeout() -> u64 {
    10_000
}
fn default_run_timeout() -> u64 {
    60_000
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum Strategy {
    /// Each run picks a strategy from the seed: `defer_writes` three times in four,
    /// otherwise `random`.
    Auto,
    /// When reads and writes are both waiting, let the reads go first (random among them).
    /// Holding writes back as long as possible lets every transaction read the old state:
    /// the interleaving behind oversells, lost updates and write skew.
    DeferWrites,
    /// Pick a random waiting connection at every step.
    Random,
    /// Plain pass-through; no steering.
    Off,
}

impl Strategy {
    pub fn name(self) -> &'static str {
        match self {
            Strategy::Auto => "auto",
            Strategy::DeferWrites => "defer_writes",
            Strategy::Random => "random",
            Strategy::Off => "off",
        }
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Steer {
    #[serde(default = "default_strategy")]
    pub strategy: Strategy,
    /// How long a statement may be held while waiting for a competing connection.
    #[serde(default = "default_gather")]
    pub gather_ms: u64,
    /// A released statement that has not finished after this long is presumed blocked
    /// (for example on a row lock) and stops holding up the others.
    #[serde(default = "default_stuck")]
    pub stuck_ms: u64,
    /// A lone statement is also held while another connection is inside a transaction, or
    /// (if this is > 0) was active this recently. Useful when competing statements come from
    /// background workers rather than the scenario's actors.
    #[serde(default = "default_active")]
    pub active_window_ms: u64,
    /// Proxy names to steer. Default: every postgres proxy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub targets: Option<Vec<String>>,
}

impl Default for Steer {
    fn default() -> Self {
        Self {
            strategy: default_strategy(),
            gather_ms: default_gather(),
            stuck_ms: default_stuck(),
            active_window_ms: default_active(),
            targets: None,
        }
    }
}

fn default_strategy() -> Strategy {
    Strategy::Auto
}
fn default_gather() -> u64 {
    25
}
fn default_stuck() -> u64 {
    150
}
fn default_active() -> u64 {
    0
}

#[derive(Debug, Clone, Default, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct Faults {
    /// Seeded latency added before forwarding a statement (postgres) or chunk (tcp).
    #[serde(default, skip_serializing_if = "is_zero_range")]
    pub latency_ms: [u64; 2],
    /// Chance that latency applies to a given statement/chunk. Default 1 when latency is set.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latency_probability: Option<f64>,
    /// Chance of resetting the connection instead of forwarding a statement/chunk.
    #[serde(default, skip_serializing_if = "is_zero")]
    pub reset_probability: f64,
    /// Postgres only: chance that a COMMIT (or a write outside a transaction) reaches the
    /// database but its acknowledgement is dropped and the client connection is cut
    /// ("ambiguous commit").
    #[serde(default, skip_serializing_if = "is_zero")]
    pub lost_commit_probability: f64,
    /// Proxy names to fault. Default: all.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub targets: Option<Vec<String>>,
    /// Per-route rules for `http` proxies, tried in order; the first that fires wins.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub http: Vec<HttpFault>,
}

/// One fault rule for requests through an `http` proxy.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
#[serde(deny_unknown_fields)]
pub struct HttpFault {
    /// Which requests: `"POST /charge"`, `"/charges/*"` (any method, path prefix) or `"*"`.
    #[serde(rename = "match", default = "match_all")]
    pub matches: String,
    pub action: HttpAction,
    /// Chance the rule fires for a matching request.
    #[serde(default = "always")]
    pub probability: f64,
    /// `error`: the status to answer with.
    #[serde(default = "default_error_status")]
    pub status: u16,
    /// `delay`: how long to hold the response back.
    #[serde(default, skip_serializing_if = "is_zero_range")]
    pub latency_ms: [u64; 2],
    /// `timeout`: how long to hang before closing the connection.
    #[serde(default = "default_hang")]
    pub hang_ms: u64,
    /// Proxy names the rule applies to. Default: every http proxy.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub targets: Option<Vec<String>>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum HttpAction {
    /// Answer with `status` without forwarding.
    Error,
    /// Hang without forwarding, then close the connection.
    Timeout,
    /// Forward, then hold the response for `latency_ms`. The request has already done its
    /// work by the time a client gives up waiting.
    Delay,
    /// Forward, then close the connection instead of replying: the service did the work but
    /// the caller never hears back (the HTTP form of a lost commit acknowledgement).
    DropResponse,
    /// Deliver the request twice (at-least-once delivery); the caller sees one response.
    Duplicate,
}

impl HttpAction {
    pub fn name(self) -> &'static str {
        match self {
            HttpAction::Error => "error",
            HttpAction::Timeout => "timeout",
            HttpAction::Delay => "delay",
            HttpAction::DropResponse => "drop_response",
            HttpAction::Duplicate => "duplicate",
        }
    }
}

impl HttpFault {
    /// Does this rule cover `method path`? A query string is ignored.
    pub fn covers(&self, method: &str, path: &str) -> bool {
        let pat = self.matches.trim();
        let (m, p) = match pat.split_once(char::is_whitespace) {
            Some((m, p)) => (Some(m), p.trim()),
            None => (None, pat),
        };
        if m.is_some_and(|m| !m.eq_ignore_ascii_case(method)) {
            return false;
        }
        let path = path.split('?').next().unwrap_or(path);
        match p.strip_suffix('*') {
            Some(prefix) => path.starts_with(prefix),
            None => path == p,
        }
    }
}

fn match_all() -> String {
    "*".into()
}
fn always() -> f64 {
    1.0
}
fn default_error_status() -> u16 {
    503
}
fn default_hang() -> u64 {
    30_000
}

fn is_zero(v: &f64) -> bool {
    *v == 0.0
}
fn is_zero_range(v: &[u64; 2]) -> bool {
    v[1] == 0
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Invariant {
    pub name: String,
    #[serde(default, skip_serializing_if = "String::is_empty")]
    pub description: String,
    /// SQL run directly against the database after the workload. Any returned row is a violation.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sql: Option<String>,
    /// A check on what clients observed, no database needed.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub responses: Option<ResponseCheck>,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct ResponseCheck {
    pub actor: String,
    /// Step index within the actor (default: all steps).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub step: Option<usize>,
    /// `2xx`, `3xx`, `4xx`, `5xx`, `ok` (2xx/3xx or exec exit 0), `error`, or an exact code like `201`.
    #[serde(default = "default_status_class")]
    pub status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min: Option<u64>,
}

fn default_status_class() -> String {
    "2xx".into()
}

impl Scenario {
    pub fn load(path: &Path, ctx: &ProjectCtx) -> Result<Self> {
        let text =
            std::fs::read_to_string(path).with_context(|| format!("reading {}", path.display()))?;
        Self::parse(&text, ctx).with_context(|| format!("in scenario {}", path.display()))
    }

    pub fn parse(text: &str, ctx: &ProjectCtx) -> Result<Self> {
        let raw: toml::Value = toml::from_str(text)?;
        let s: Scenario = expand_value(raw, &ctx.env_extra())?.try_into()?;
        s.validate(ctx)?;
        Ok(s)
    }

    pub fn validate(&self, ctx: &ProjectCtx) -> Result<()> {
        if self.actors.is_empty() {
            bail!("scenario {:?} has no [[actor]]", self.name);
        }
        let mut names = std::collections::HashSet::new();
        for a in &self.actors {
            if !names.insert(&a.name) {
                bail!("duplicate actor name {:?}", a.name);
            }
            if a.steps.is_empty() {
                bail!("actor {:?} has no [[actor.step]]", a.name);
            }
            for (i, st) in a.steps.iter().enumerate() {
                match (&st.http, &st.exec) {
                    (Some(_), Some(_)) => {
                        bail!("actor {:?} step {i}: set only one of http / exec", a.name)
                    }
                    (None, None) => bail!(
                        "actor {:?} step {i}: needs http = {{...}} or exec = \"...\"",
                        a.name
                    ),
                    (Some(_), None)
                        if self.base_url.is_none() && ctx.project.app.base_url.is_none() =>
                    {
                        let h = st.http.as_ref().unwrap();
                        if !h.path.starts_with("http://") && !h.path.starts_with("https://") {
                            bail!(
                                "actor {:?} step {i}: relative path {:?} but no base_url (set app.base_url in goblin.toml or base_url in the scenario)",
                                a.name,
                                h.path
                            );
                        }
                    }
                    _ => {}
                }
            }
        }
        for (i, h) in self.setup.iter().chain(self.teardown.iter()).enumerate() {
            let n = h.sql.is_some() as u8 + h.http.is_some() as u8 + h.exec.is_some() as u8;
            if n != 1 {
                bail!("setup/teardown hook {i}: set exactly one of sql / http / exec");
            }
        }
        let needs_db = self
            .setup
            .iter()
            .chain(self.teardown.iter())
            .any(|h| h.sql.is_some())
            || self.invariants.iter().any(|i| i.sql.is_some());
        if needs_db && ctx.project.db.url.is_none() {
            bail!("scenario uses SQL but goblin.toml has no [db] url");
        }
        for inv in &self.invariants {
            match (&inv.sql, &inv.responses) {
                (Some(_), Some(_)) | (None, None) => {
                    bail!(
                        "invariant {:?}: set exactly one of sql / responses",
                        inv.name
                    )
                }
                (None, Some(r)) => {
                    if !self.actors.iter().any(|a| a.name == r.actor) {
                        bail!("invariant {:?}: unknown actor {:?}", inv.name, r.actor);
                    }
                    if r.max.is_none() && r.min.is_none() {
                        bail!(
                            "invariant {:?}: responses check needs max and/or min",
                            inv.name
                        );
                    }
                }
                _ => {}
            }
        }
        if self.invariants.is_empty() {
            bail!(
                "scenario {:?} has no [[invariant]]: without one goblin cannot tell a bug from a pass",
                self.name
            );
        }
        if self.schedule.start_jitter_ms[0] > self.schedule.start_jitter_ms[1] {
            bail!("schedule.start_jitter_ms must be [low, high]");
        }
        if self.faults.latency_ms[0] > self.faults.latency_ms[1] {
            bail!("faults.latency_ms must be [low, high]");
        }
        for p in [
            self.faults.reset_probability,
            self.faults.lost_commit_probability,
            self.faults.latency_probability.unwrap_or(0.0),
        ] {
            if !(0.0..=1.0).contains(&p) {
                bail!("fault probabilities must be between 0 and 1");
            }
        }
        let http_proxies: Vec<&str> = ctx
            .project
            .proxies
            .iter()
            .filter(|p| p.kind == ProxyKind::Http)
            .map(|p| p.name.as_str())
            .collect();
        for (i, r) in self.faults.http.iter().enumerate() {
            let what = format!("faults.http[{i}] ({:?})", r.matches);
            if http_proxies.is_empty() {
                bail!("{what}: goblin.toml has no `kind = \"http\"` proxy to apply it to");
            }
            if !(0.0..=1.0).contains(&r.probability) {
                bail!("{what}: probability must be between 0 and 1");
            }
            if !(100..=599).contains(&r.status) {
                bail!("{what}: status must be an HTTP status code");
            }
            if r.latency_ms[0] > r.latency_ms[1] {
                bail!("{what}: latency_ms must be [low, high]");
            }
            if r.action == HttpAction::Delay && r.latency_ms[1] == 0 {
                bail!("{what}: action \"delay\" needs latency_ms = [low, high]");
            }
            for t in r.targets.iter().flatten() {
                if !http_proxies.contains(&t.as_str()) {
                    bail!("{what}: {t:?} is not an http proxy (http proxies: {http_proxies:?})");
                }
            }
        }
        let known: Vec<&str> = ctx
            .project
            .proxies
            .iter()
            .map(|p| p.name.as_str())
            .collect();
        for t in self
            .steer
            .targets
            .iter()
            .flatten()
            .chain(self.faults.targets.iter().flatten())
        {
            if !known.contains(&t.as_str()) {
                bail!("unknown proxy target {t:?} (goblin.toml defines: {known:?})");
            }
        }
        Ok(())
    }

    pub fn total_actors(&self) -> u32 {
        self.actors.iter().map(|a| a.count).sum()
    }
}

// ---------------------------------------------------------------------------
// Environment expansion
// ---------------------------------------------------------------------------

/// Expand `${VAR}` in every string value of a parsed TOML document (never in comments or keys).
pub fn expand_value(v: toml::Value, extra: &BTreeMap<String, String>) -> Result<toml::Value> {
    Ok(match v {
        toml::Value::String(s) => toml::Value::String(expand_env(&s, extra)?),
        toml::Value::Array(a) => toml::Value::Array(
            a.into_iter()
                .map(|x| expand_value(x, extra))
                .collect::<Result<_>>()?,
        ),
        toml::Value::Table(t) => {
            let mut out = toml::map::Map::new();
            for (k, x) in t {
                out.insert(k, expand_value(x, extra)?);
            }
            toml::Value::Table(out)
        }
        other => other,
    })
}

/// Expand `${VAR}` and `${VAR:-default}`. `$${` is a literal `${`; any other `$` (SQL
/// placeholders like `$1`, dollar quoting like `$$`) is left alone.
pub fn expand_env(text: &str, extra: &BTreeMap<String, String>) -> Result<String> {
    let mut out = String::with_capacity(text.len());
    let mut rest = text;
    while let Some(i) = rest.find('$') {
        out.push_str(&rest[..i]);
        let after = &rest[i + 1..];
        if let Some(stripped) = after.strip_prefix("${") {
            out.push_str("${");
            rest = stripped;
        } else if let Some(inner_start) = after.strip_prefix('{') {
            let end = inner_start
                .find('}')
                .ok_or_else(|| anyhow!("unterminated ${{ in config"))?;
            let inner = &inner_start[..end];
            let (name, default) = match inner.find(":-") {
                Some(j) => (&inner[..j], Some(&inner[j + 2..])),
                None => (inner, None),
            };
            let val = std::env::var(name)
                .ok()
                .or_else(|| extra.get(name).cloned());
            match (val, default) {
                (Some(v), _) => out.push_str(&v),
                (None, Some(d)) => out.push_str(d),
                (None, None) => bail!(
                    "environment variable {name} is not set (use ${{{name}:-default}} for a fallback)"
                ),
            }
            rest = &inner_start[end + 1..];
        } else {
            out.push('$');
            rest = after;
        }
    }
    out.push_str(rest);
    Ok(out)
}

/// Minimal dotenv parser: `KEY=VALUE`, optional `export `, `#` comments, optional quotes.
pub fn load_env_file(path: &Path) -> Result<BTreeMap<String, String>> {
    let text = std::fs::read_to_string(path)?;
    Ok(parse_env(&text))
}

pub fn parse_env(text: &str) -> BTreeMap<String, String> {
    let mut map = BTreeMap::new();
    for line in text.lines() {
        let line = line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        let line = line.strip_prefix("export ").unwrap_or(line);
        if let Some((k, v)) = line.split_once('=') {
            let k = k.trim();
            let mut v = v.trim();
            if (v.starts_with('"') && v.ends_with('"') && v.len() >= 2)
                || (v.starts_with('\'') && v.ends_with('\'') && v.len() >= 2)
            {
                v = &v[1..v.len() - 1];
            }
            if !k.is_empty() && k.chars().all(|c| c.is_ascii_alphanumeric() || c == '_') {
                map.insert(k.to_string(), v.to_string());
            }
        }
    }
    map
}

#[cfg(test)]
mod tests {
    use super::*;

    fn ctx_with_db() -> ProjectCtx {
        let mut p = Project::default();
        p.db.url = Some("postgres://x".into());
        p.app.base_url = Some("http://localhost:1".into());
        p.proxies.push(ProxyCfg {
            name: "postgres".into(),
            kind: ProxyKind::Postgres,
            listen: "a".into(),
            upstream: "b".into(),
        });
        ProjectCtx {
            project: p,
            root: PathBuf::from("."),
            found: true,
        }
    }

    #[test]
    fn env_expansion() {
        let mut extra = BTreeMap::new();
        extra.insert("FROM_FILE".to_string(), "f".to_string());
        assert_eq!(
            expand_env("a ${GOBLIN_TEST_UNSET:-d} b", &extra).unwrap(),
            "a d b"
        );
        assert_eq!(expand_env("${FROM_FILE}", &extra).unwrap(), "f");
        assert_eq!(
            expand_env("$${X} $$ body $$ $1", &extra).unwrap(),
            "${X} $$ body $$ $1"
        );
        assert!(expand_env("${GOBLIN_TEST_UNSET}", &extra).is_err());
    }

    #[test]
    fn comments_are_not_expanded() {
        let v: toml::Value =
            toml::from_str("# uses ${NOPE_GOBLIN}\na = \"${GOBLIN_UNSET_X:-ok}\"\n").unwrap();
        let e = expand_value(v, &BTreeMap::new()).unwrap();
        assert_eq!(e["a"].as_str(), Some("ok"));
    }

    #[test]
    fn dotenv() {
        let m = parse_env("# c\nexport A=1\nB=\"two words\"\n bad line\nC='3'\n");
        assert_eq!(m["A"], "1");
        assert_eq!(m["B"], "two words");
        assert_eq!(m["C"], "3");
    }

    #[test]
    fn scenario_round_trip_and_validation() {
        let text = r#"
name = "buy_race"
[[setup]]
sql = "select 1 as item_id"
[[actor]]
name = "buyer"
count = 3
[[actor.step]]
http = { method = "POST", path = "/buy", json = { item = "{{item_id|int}}" } }
[[invariant]]
name = "no_oversell"
sql = "select 1 where false"
[[invariant]]
name = "one_winner"
responses = { actor = "buyer", status = "2xx", max = 1 }
"#;
        let s = Scenario::parse(text, &ctx_with_db()).unwrap();
        assert_eq!(s.total_actors(), 3);
        assert_eq!(s.steer.strategy, Strategy::Auto);
        let back = toml::to_string(&s).unwrap();
        let again = Scenario::parse(&back, &ctx_with_db()).unwrap();
        assert_eq!(again.actors[0].count, 3);
    }

    #[test]
    fn http_rule_matching() {
        let rule = |m: &str| HttpFault {
            matches: m.into(),
            action: HttpAction::Error,
            probability: 1.0,
            status: 503,
            latency_ms: [0, 0],
            hang_ms: 0,
            targets: None,
        };
        assert!(rule("POST /charge").covers("post", "/charge?x=1"));
        assert!(!rule("POST /charge").covers("GET", "/charge"));
        assert!(!rule("POST /charge").covers("POST", "/charges"));
        assert!(rule("/charges/*").covers("DELETE", "/charges/42"));
        assert!(rule("*").covers("GET", "/anything"));
    }

    #[test]
    fn rejects_missing_invariant_and_unknown_target() {
        let base = "name='x'\n[[actor]]\nname='a'\n[[actor.step]]\nexec='true'\n";
        assert!(Scenario::parse(base, &ctx_with_db()).is_err());
        let with_inv = format!(
            "{base}[[invariant]]\nname='i'\nresponses={{actor='a',max=1}}\n[faults]\ntargets=['redis']\n"
        );
        let err = Scenario::parse(&with_inv, &ctx_with_db())
            .unwrap_err()
            .to_string();
        assert!(err.contains("unknown proxy target"), "{err}");
    }
}
