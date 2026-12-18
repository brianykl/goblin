//! The steering scheduler: decides when each database statement may proceed.
//!
//! Every statement an app sends through a postgres proxy becomes a *step*. While a run is
//! active, the proxy holds each step until the scheduler releases it. The scheduler:
//!
//! 1. **Serializes** released steps: it waits until the previously released step has
//!    finished (the server sent `ReadyForQuery`) or looks blocked (`stuck_ms`, e.g. on a row
//!    lock), so the database sees statements in exactly the order goblin chose.
//! 2. **Gathers** contenders: a lone waiting step is held up to `gather_ms` when another
//!    workload request is in flight or another connection was recently active, because a
//!    competing statement is probably about to arrive.
//! 3. **Chooses** among waiting connections by strategy. `defer_writes` releases reads
//!    before writes (every transaction reads the old state, the interleaving behind
//!    oversells, lost updates and write skew); `random` picks any waiting connection.
//!
//! Steering is best effort, not a model checker: which statements are waiting at a given
//! moment still depends on timing, so a seed fixes goblin's choices but not the app's.
//! Reports state reproduction rates for that reason.
//!
//! Fault decisions (latency, reset, lost commit acknowledgement) are made here too, from a
//! separate seeded stream so that adding a fault does not reshuffle the schedule.
//!
//! The scheduling logic lives in [`Core`], which is synchronous and takes `now` explicitly
//! so it can be tested without real time. [`Scheduler`] wraps it in a tokio task.

use crate::config::{Faults, HttpAction, Steer, Strategy};
use crate::history::{Event, History};
use crate::sql::Effects;
use rand::{Rng, SeedableRng};
use rand_chacha::ChaCha8Rng;
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::{Duration, Instant};
use tokio::sync::{mpsc, oneshot};

pub type ConnId = u64;

/// What the proxy should do with a step.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Action {
    Forward,
    /// Close both sides instead of forwarding.
    Reset,
    /// Forward, then cut the client connection when the reply arrives (the commit lands
    /// but the client never learns it did).
    LoseAck,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct Decision {
    pub delay_ms: u64,
    pub action: Action,
}

impl Decision {
    pub const FORWARD: Decision = Decision {
        delay_ms: 0,
        action: Action::Forward,
    };

    fn describe(&self) -> Option<String> {
        let mut parts = vec![];
        if self.delay_ms > 0 {
            parts.push(format!("latency {}ms", self.delay_ms));
        }
        match self.action {
            Action::Forward => {}
            Action::Reset => parts.push("reset".into()),
            Action::LoseAck => parts.push("lost commit ack".into()),
        }
        if parts.is_empty() {
            None
        } else {
            Some(parts.join(" + "))
        }
    }
}

/// What an `http` proxy should do with one request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HttpDecision {
    Forward,
    /// Close the connection without forwarding.
    Reset,
    /// Answer with this status without forwarding.
    Error(u16),
    /// Hang this long without forwarding, then close.
    Timeout(u64),
    /// Forward, then hold the response this long.
    Delay(u64),
    /// Forward, then close instead of replying.
    DropResponse,
    /// Forward twice; reply with the first response.
    Duplicate,
}

impl HttpDecision {
    fn describe(&self) -> Option<String> {
        Some(match self {
            HttpDecision::Forward => return None,
            HttpDecision::Reset => "reset".into(),
            HttpDecision::Error(s) => format!("error {s}"),
            HttpDecision::Timeout(ms) => format!("timeout (hang {ms}ms)"),
            HttpDecision::Delay(ms) => format!("response delayed {ms}ms"),
            HttpDecision::DropResponse => "response dropped".into(),
            HttpDecision::Duplicate => "delivered twice".into(),
        })
    }
}

/// Everything the scheduler needs to know about one run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunPlan {
    pub seed: u64,
    pub steer: Steer,
    pub faults: Faults,
    /// Proxy names whose statements are steered.
    pub steer_targets: Vec<String>,
    /// Proxy names that receive faults.
    pub fault_targets: Vec<String>,
}

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct RunStats {
    /// Connections that sent at least one step during the run, per target.
    pub conns: HashMap<String, u64>,
    pub steps: u64,
    pub steered_steps: u64,
    /// Requests through http proxies.
    pub http_requests: u64,
    /// Decisions where more than one connection was waiting: real interleaving choices.
    pub contended: u64,
    pub max_held_ms: u64,
    pub faults: u64,
    /// The strategy this run actually used (`auto` resolves to a concrete one per seed).
    pub strategy: Option<Strategy>,
}

struct Pending {
    conn: ConnId,
    sql: String,
    fx: Effects,
    arrived: Instant,
    reply: oneshot::Sender<Decision>,
}

#[derive(Default)]
struct ConnState {
    target: String,
    steered: bool,
    /// Released steps whose completion (ReadyForQuery, or any reply after a Flush) is
    /// still due.
    outstanding: u32,
    released_at: Option<Instant>,
    last_activity: Option<Instant>,
    in_tx: bool,
    /// The current transaction has written something (so its COMMIT publishes writes).
    dirty: bool,
}

struct ActiveRun {
    plan: RunPlan,
    strategy: Strategy,
    history: History,
    sched_rng: ChaCha8Rng,
    fault_rng: ChaCha8Rng,
    steer_targets: HashSet<String>,
    fault_targets: HashSet<String>,
    seq: u64,
    stats: RunStats,
    seen: HashSet<ConnId>,
}

/// Synchronous scheduling core.
pub struct Core {
    conns: HashMap<ConnId, ConnState>,
    pending: Vec<Pending>,
    run: Option<ActiveRun>,
    /// Workload requests currently in flight (maintained by the runner).
    inflight: Arc<AtomicI64>,
}

/// Derive an independent RNG stream from a seed and a label.
pub fn stream(seed: u64, label: &str) -> ChaCha8Rng {
    // FNV-1a over the label, mixed with the seed.
    let mut h: u64 = 0xcbf29ce484222325;
    for b in label.bytes() {
        h ^= b as u64;
        h = h.wrapping_mul(0x100000001b3);
    }
    ChaCha8Rng::seed_from_u64(seed ^ h.rotate_left(17))
}

impl Core {
    pub fn new(inflight: Arc<AtomicI64>) -> Self {
        Self {
            conns: HashMap::new(),
            pending: Vec::new(),
            run: None,
            inflight,
        }
    }

    pub fn begin(&mut self, plan: RunPlan, history: History) {
        self.flush_all();
        let mut sched_rng = stream(plan.seed, "sched");
        let fault_rng = stream(plan.seed, "faults");
        let strategy = match plan.steer.strategy {
            // Mostly the strategy that finds check-then-act races; sometimes any order, to
            // reach interleavings where a write has to land between two reads.
            Strategy::Auto => {
                if sched_rng.gen_bool(0.75) {
                    Strategy::DeferWrites
                } else {
                    Strategy::Random
                }
            }
            s => s,
        };
        let stats = RunStats {
            strategy: Some(strategy),
            ..Default::default()
        };
        self.run = Some(ActiveRun {
            strategy,
            steer_targets: plan.steer_targets.iter().cloned().collect(),
            fault_targets: plan.fault_targets.iter().cloned().collect(),
            plan,
            history,
            sched_rng,
            fault_rng,
            seq: 0,
            stats,
            seen: HashSet::new(),
        });
    }

    pub fn end(&mut self) -> RunStats {
        self.flush_all();
        self.run.take().map(|r| r.stats).unwrap_or_default()
    }

    /// Release everything immediately (run ending).
    fn flush_all(&mut self) {
        for p in self.pending.drain(..) {
            let _ = p.reply.send(Decision::FORWARD);
        }
    }

    pub fn open(&mut self, target: &str, conn: ConnId) {
        self.conns.insert(
            conn,
            ConnState {
                target: target.to_string(),
                ..Default::default()
            },
        );
        if let Some(r) = &self.run {
            r.history.push(Event::ConnOpen {
                target: target.to_string(),
                conn,
            });
        }
    }

    pub fn close(&mut self, conn: ConnId) {
        if let Some(c) = self.conns.remove(&conn)
            && let Some(r) = &self.run
            && r.seen.contains(&conn)
        {
            r.history.push(Event::ConnClose {
                target: c.target,
                conn,
            });
        }
        self.pending.retain(|p| p.conn != conn);
    }

    /// A released step completed. `status` is the transaction status from ReadyForQuery
    /// (`None` when a step that ended with Flush got its reply).
    pub fn ready(&mut self, conn: ConnId, status: Option<u8>, now: Instant) {
        if let Some(c) = self.conns.get_mut(&conn) {
            c.outstanding = c.outstanding.saturating_sub(1);
            if let Some(status) = status {
                c.in_tx = status != b'I';
                if !c.in_tx {
                    c.dirty = false;
                }
            }
            c.last_activity = Some(now);
        }
    }

    /// Fault decision for a tcp chunk (no steering).
    pub fn chunk(&mut self, target: &str, conn: ConnId) -> Decision {
        let Some(run) = self.run.as_mut() else {
            return Decision::FORWARD;
        };
        if !run.fault_targets.contains(target) {
            return Decision::FORWARD;
        }
        let d = decide_fault(&run.plan.faults, &mut run.fault_rng, false);
        if d != Decision::FORWARD {
            run.stats.faults += 1;
            run.seq += 1;
            run.history.push(Event::Step {
                target: target.to_string(),
                conn,
                seq: run.seq,
                sql: String::new(),
                held_ms: 0,
                contenders: vec![],
                fault: d.describe(),
            });
        }
        d
    }

    /// Fault decision for one request through an http proxy (never steered). The first
    /// `[[faults.http]]` rule that fires decides the action; `[faults]` latency is added
    /// before forwarding and its resets apply when no rule fired.
    pub fn http(
        &mut self,
        target: &str,
        conn: ConnId,
        method: &str,
        path: &str,
        now: Instant,
    ) -> (u64, HttpDecision) {
        let Some(run) = self.run.as_mut() else {
            return (0, HttpDecision::Forward);
        };
        if let Some(c) = self.conns.get_mut(&conn) {
            c.last_activity = Some(now);
        }
        *run.stats.conns.entry(target.to_string()).or_default() += u64::from(run.seen.insert(conn));
        run.stats.http_requests += 1;
        let mut d = HttpDecision::Forward;
        let mut latency = 0;
        if run.fault_targets.contains(target) {
            // Every rule draws the same amount of randomness, fired or not, so one
            // decision never shifts the next.
            for rule in &run.plan.faults.http {
                let (coin, lat): (f64, u64) = (
                    run.fault_rng.r#gen(),
                    run.fault_rng
                        .gen_range(rule.latency_ms[0]..=rule.latency_ms[1]),
                );
                let applies = rule
                    .targets
                    .as_ref()
                    .is_none_or(|t| t.iter().any(|x| x == target))
                    && rule.covers(method, path);
                if d == HttpDecision::Forward && applies && coin < rule.probability {
                    d = match rule.action {
                        HttpAction::Error => HttpDecision::Error(rule.status),
                        HttpAction::Timeout => HttpDecision::Timeout(rule.hang_ms),
                        HttpAction::Delay => HttpDecision::Delay(lat),
                        HttpAction::DropResponse => HttpDecision::DropResponse,
                        HttpAction::Duplicate => HttpDecision::Duplicate,
                    };
                }
            }
            let generic = decide_fault(&run.plan.faults, &mut run.fault_rng, false);
            latency = generic.delay_ms;
            if d == HttpDecision::Forward && generic.action == Action::Reset {
                d = HttpDecision::Reset;
            }
        }
        if d != HttpDecision::Forward || latency > 0 {
            run.stats.faults += 1;
        }
        let fault = match (latency, d.describe()) {
            (0, f) => f,
            (ms, None) => Some(format!("latency {ms}ms")),
            (ms, Some(f)) => Some(format!("latency {ms}ms + {f}")),
        };
        run.seq += 1;
        run.history.push(Event::Http {
            target: target.to_string(),
            conn,
            seq: run.seq,
            request: format!("{method} {path}"),
            fault,
        });
        (latency, d)
    }

    /// A step arrived. Either answer it immediately or queue it.
    pub fn step(
        &mut self,
        conn: ConnId,
        sql: String,
        fx: Effects,
        now: Instant,
        reply: oneshot::Sender<Decision>,
    ) {
        let Some(run) = self.run.as_mut() else {
            let _ = reply.send(Decision::FORWARD);
            return;
        };
        let Some(c) = self.conns.get_mut(&conn) else {
            let _ = reply.send(Decision::FORWARD);
            return;
        };
        c.steered =
            run.plan.steer.strategy != Strategy::Off && run.steer_targets.contains(&c.target);
        *run.stats.conns.entry(c.target.clone()).or_default() += u64::from(run.seen.insert(conn));
        if !c.steered {
            c.outstanding += 1;
            c.released_at = Some(now);
            c.last_activity = Some(now);
            let target = c.target.clone();
            let d = if run.fault_targets.contains(&target) {
                decide_fault(&run.plan.faults, &mut run.fault_rng, c.commits(fx))
            } else {
                Decision::FORWARD
            };
            run.seq += 1;
            run.stats.steps += 1;
            if d != Decision::FORWARD {
                run.stats.faults += 1;
            }
            run.history.push(Event::Step {
                target,
                conn,
                seq: run.seq,
                sql,
                held_ms: 0,
                contenders: vec![],
                fault: d.describe(),
            });
            let _ = reply.send(d);
            return;
        }
        self.pending.push(Pending {
            conn,
            sql,
            fx,
            arrived: now,
            reply,
        });
    }

    /// Release whatever can be released now. Returns the next instant at which the
    /// scheduler must look again, if it is waiting on a timer.
    pub fn pump(&mut self, now: Instant) -> Option<Instant> {
        loop {
            if self.pending.is_empty() || self.run.is_none() {
                return None;
            }
            let steer = self.run.as_ref().unwrap().plan.steer.clone();
            let stuck = Duration::from_millis(steer.stuck_ms);

            // 1. Serialize: wait for the last released steered step to finish.
            let mut busy_until: Option<Instant> = None;
            for c in self.conns.values() {
                if c.steered
                    && c.outstanding > 0
                    && let Some(at) = c.released_at
                {
                    let until = at + stuck;
                    if until > now {
                        busy_until = Some(busy_until.map_or(until, |b: Instant| b.min(until)));
                    }
                }
            }
            if busy_until.is_some() {
                return busy_until;
            }

            // Only the oldest pending step of each connection is eligible (pipelining).
            let mut eligible: Vec<usize> = Vec::new();
            let mut seen = HashSet::new();
            for (i, p) in self.pending.iter().enumerate() {
                if seen.insert(p.conn) {
                    eligible.push(i);
                }
            }

            // 2. Gather: hold a lone step briefly if a competitor is likely.
            if eligible.len() == 1 {
                let p = &self.pending[eligible[0]];
                let wait_until = p.arrived + Duration::from_millis(steer.gather_ms);
                if now < wait_until {
                    let window = Duration::from_millis(steer.active_window_ms);
                    let others_active = self.conns.iter().any(|(id, c)| {
                        *id != p.conn
                            && c.steered
                            && (c.in_tx
                                || (steer.active_window_ms > 0
                                    && c.last_activity
                                        .is_some_and(|t| now.duration_since(t) < window)))
                    });
                    let others_inflight = self.inflight.load(Ordering::Relaxed) > 1;
                    if others_active || others_inflight {
                        return Some(wait_until);
                    }
                }
            }

            // 3. Choose.
            let run = self.run.as_mut().unwrap();
            let pick = match run.strategy {
                // `begin` resolved Auto to a concrete strategy.
                Strategy::Random | Strategy::Auto => {
                    eligible[run.sched_rng.gen_range(0..eligible.len())]
                }
                Strategy::DeferWrites => {
                    let conns = &self.conns;
                    let pending = &self.pending;
                    // Would releasing this make writes visible or take locks? A COMMIT
                    // only counts when its transaction wrote something.
                    let writes = |i: usize| {
                        let p = &pending[i];
                        let dirty = conns.get(&p.conn).is_some_and(|c| c.dirty);
                        p.fx.writes || (p.fx.commits && dirty)
                    };
                    let reads: Vec<usize> =
                        eligible.iter().copied().filter(|&i| !writes(i)).collect();
                    let pool = if reads.is_empty() { &eligible } else { &reads };
                    pool[run.sched_rng.gen_range(0..pool.len())]
                }
                Strategy::Off => eligible[0],
            };
            let contenders: Vec<ConnId> = eligible
                .iter()
                .filter(|&&i| i != pick)
                .map(|&i| self.pending[i].conn)
                .collect();
            let p = self.pending.remove(pick);
            self.release(p, contenders, now);
        }
    }

    fn release(&mut self, p: Pending, contenders: Vec<ConnId>, now: Instant) {
        let run = self.run.as_mut().unwrap();
        let c = self.conns.get_mut(&p.conn).unwrap();
        run.seq += 1;
        run.stats.steps += 1;
        run.stats.steered_steps += 1;
        if !contenders.is_empty() {
            run.stats.contended += 1;
        }
        let held = now.duration_since(p.arrived).as_millis() as u64;
        run.stats.max_held_ms = run.stats.max_held_ms.max(held);
        let d = if run.fault_targets.contains(&c.target) {
            decide_fault(&run.plan.faults, &mut run.fault_rng, c.commits(p.fx))
        } else {
            Decision::FORWARD
        };
        if d != Decision::FORWARD {
            run.stats.faults += 1;
        }
        run.history.push(Event::Step {
            target: c.target.clone(),
            conn: p.conn,
            seq: run.seq,
            sql: p.sql,
            held_ms: held,
            contenders,
            fault: d.describe(),
        });
        c.outstanding += 1;
        c.released_at = Some(now);
        c.last_activity = Some(now);
        // A step that commits leaves the connection idle; `ready` clears `dirty` then.
        c.dirty |= p.fx.writes;
        let _ = p.reply.send(d);
    }

    #[cfg(test)]
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }
}

impl ConnState {
    /// Does this step make a transaction durable? An explicit COMMIT, or a write outside
    /// a transaction (autocommit). Either way, losing the reply leaves the client unsure.
    fn commits(&self, fx: Effects) -> bool {
        fx.commits || (fx.writes && !self.in_tx)
    }
}

/// Every call draws the same number of values, so one decision never shifts the next.
fn decide_fault(f: &Faults, rng: &mut ChaCha8Rng, commits: bool) -> Decision {
    let (lat, lat_ms, reset, lose): (f64, u64, f64, f64) = (
        rng.r#gen(),
        rng.gen_range(f.latency_ms[0]..=f.latency_ms[1]),
        rng.r#gen(),
        rng.r#gen(),
    );
    let mut d = Decision::FORWARD;
    if f.latency_ms[1] > 0 && lat < f.latency_probability.unwrap_or(1.0) {
        d.delay_ms = lat_ms;
    }
    if reset < f.reset_probability {
        d.action = Action::Reset;
    } else if commits && lose < f.lost_commit_probability {
        d.action = Action::LoseAck;
    }
    d
}

// ---------------------------------------------------------------------------
// Async wrapper
// ---------------------------------------------------------------------------

pub enum Msg {
    Begin(RunPlan, History),
    End(oneshot::Sender<RunStats>),
    Open {
        target: String,
        conn: ConnId,
    },
    Close {
        conn: ConnId,
    },
    Step {
        conn: ConnId,
        sql: String,
        fx: Effects,
        reply: oneshot::Sender<Decision>,
    },
    Ready {
        conn: ConnId,
        status: Option<u8>,
    },
    Chunk {
        target: String,
        conn: ConnId,
        reply: oneshot::Sender<Decision>,
    },
    Http {
        target: String,
        conn: ConnId,
        method: String,
        path: String,
        reply: oneshot::Sender<(u64, HttpDecision)>,
    },
}

/// Handle to the scheduler task. Cheap to clone.
#[derive(Clone)]
pub struct Scheduler {
    tx: mpsc::UnboundedSender<Msg>,
    pub inflight: Arc<AtomicI64>,
}

impl Scheduler {
    pub fn spawn() -> Self {
        let (tx, mut rx) = mpsc::unbounded_channel::<Msg>();
        let inflight = Arc::new(AtomicI64::new(0));
        let mut core = Core::new(inflight.clone());
        tokio::spawn(async move {
            let mut deadline: Option<Instant> = None;
            loop {
                let msg = match deadline {
                    Some(d) => tokio::select! {
                        m = rx.recv() => m,
                        _ = tokio::time::sleep_until(d.into()) => { deadline = core.pump(Instant::now()); continue; }
                    },
                    None => rx.recv().await,
                };
                let Some(msg) = msg else { break };
                let now = Instant::now();
                match msg {
                    Msg::Begin(plan, h) => core.begin(plan, h),
                    Msg::End(reply) => {
                        let _ = reply.send(core.end());
                    }
                    Msg::Open { target, conn } => core.open(&target, conn),
                    Msg::Close { conn } => core.close(conn),
                    Msg::Step {
                        conn,
                        sql,
                        fx,
                        reply,
                    } => core.step(conn, sql, fx, now, reply),
                    Msg::Ready { conn, status } => core.ready(conn, status, now),
                    Msg::Chunk {
                        target,
                        conn,
                        reply,
                    } => {
                        let _ = reply.send(core.chunk(&target, conn));
                    }
                    Msg::Http {
                        target,
                        conn,
                        method,
                        path,
                        reply,
                    } => {
                        let _ = reply.send(core.http(&target, conn, &method, &path, now));
                    }
                }
                deadline = core.pump(Instant::now());
            }
        });
        Self { tx, inflight }
    }

    pub fn send(&self, m: Msg) {
        let _ = self.tx.send(m);
    }

    pub async fn step(&self, conn: ConnId, sql: String, fx: Effects) -> Decision {
        let (reply, rx) = oneshot::channel();
        self.send(Msg::Step {
            conn,
            sql,
            fx,
            reply,
        });
        rx.await.unwrap_or(Decision::FORWARD)
    }

    pub async fn chunk(&self, target: &str, conn: ConnId) -> Decision {
        let (reply, rx) = oneshot::channel();
        self.send(Msg::Chunk {
            target: target.to_string(),
            conn,
            reply,
        });
        rx.await.unwrap_or(Decision::FORWARD)
    }

    /// Returns (latency before forwarding in ms, what to do).
    pub async fn http(
        &self,
        target: &str,
        conn: ConnId,
        method: &str,
        path: &str,
    ) -> (u64, HttpDecision) {
        let (reply, rx) = oneshot::channel();
        self.send(Msg::Http {
            target: target.to_string(),
            conn,
            method: method.to_string(),
            path: path.to_string(),
            reply,
        });
        rx.await.unwrap_or((0, HttpDecision::Forward))
    }

    pub fn begin(&self, plan: RunPlan, history: History) {
        self.send(Msg::Begin(plan, history));
    }

    pub async fn end(&self) -> RunStats {
        let (reply, rx) = oneshot::channel();
        self.send(Msg::End(reply));
        rx.await.unwrap_or_default()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn plan(strategy: Strategy, seed: u64) -> RunPlan {
        RunPlan {
            seed,
            steer: Steer {
                strategy,
                ..Default::default()
            },
            faults: Faults::default(),
            steer_targets: vec!["pg".into()],
            fault_targets: vec![],
        }
    }

    struct Sim {
        core: Core,
        now: Instant,
        replies: Vec<(ConnId, String, oneshot::Receiver<Decision>)>,
        order: Vec<(ConnId, String)>,
    }

    impl Sim {
        fn new(p: RunPlan, conns: &[ConnId]) -> Self {
            let mut core = Core::new(Arc::new(AtomicI64::new(conns.len() as i64)));
            core.begin(p, History::new());
            for &c in conns {
                core.open("pg", c);
            }
            Self {
                core,
                now: Instant::now(),
                replies: vec![],
                order: vec![],
            }
        }
        fn arrive(&mut self, conn: ConnId, sql: &str) {
            let (tx, rx) = oneshot::channel();
            self.core
                .step(conn, sql.into(), Effects::of(sql), self.now, tx);
            self.replies.push((conn, sql.into(), rx));
        }
        /// Advance time and collect released steps (and complete them instantly).
        fn tick(&mut self, ms: u64) {
            self.now += Duration::from_millis(ms);
            self.core.pump(self.now);
            let mut still = vec![];
            for (c, s, mut rx) in self.replies.drain(..) {
                match rx.try_recv() {
                    Ok(_) => {
                        self.order.push((c, s));
                        self.core.ready(c, Some(b'I'), self.now);
                    }
                    Err(_) => still.push((c, s, rx)),
                }
            }
            self.replies = still;
            self.core.pump(self.now);
        }
    }

    /// Two buyers each do SELECT then UPDATE. Returns whether both SELECTs ran before
    /// either UPDATE (the oversell interleaving).
    fn oversell_run(strategy: Strategy, seed: u64) -> bool {
        let mut sim = Sim::new(plan(strategy, seed), &[1, 2]);
        sim.arrive(1, "select");
        sim.arrive(2, "select");
        for _ in 0..200 {
            sim.tick(2);
            // Each connection sends UPDATE right after its SELECT returns.
            for c in [1, 2] {
                let selected = sim.order.iter().any(|(x, s)| *x == c && s == "select");
                let asked = sim.replies.iter().any(|(x, s, _)| *x == c && s == "update")
                    || sim.order.iter().any(|(x, s)| *x == c && s == "update");
                if selected && !asked {
                    sim.arrive(c, "update");
                }
            }
        }
        assert_eq!(sim.order.len(), 4, "all steps released: {:?}", sim.order);
        let first_update = sim.order.iter().position(|(_, s)| s == "update").unwrap();
        sim.order[..first_update]
            .iter()
            .filter(|(_, s)| s == "select")
            .count()
            == 2
    }

    #[test]
    fn defer_writes_always_finds_the_oversell_interleaving() {
        let hits = (0..50)
            .filter(|&s| oversell_run(Strategy::DeferWrites, s))
            .count();
        assert_eq!(hits, 50);
    }

    #[test]
    fn random_finds_it_sometimes() {
        let hits = (0..200)
            .filter(|&s| oversell_run(Strategy::Random, s))
            .count();
        assert!(hits > 20 && hits < 180, "random hit {hits}/200");
    }

    #[test]
    fn same_seed_same_schedule() {
        for s in 0..20 {
            assert_eq!(
                oversell_run(Strategy::Random, s),
                oversell_run(Strategy::Random, s)
            );
        }
    }

    #[test]
    fn serializes_released_steps() {
        let mut sim = Sim::new(plan(Strategy::Random, 1), &[1, 2]);
        sim.arrive(1, "a");
        sim.arrive(2, "b");
        sim.core.pump(sim.now);
        // Exactly one released; the other waits for ReadyForQuery.
        assert_eq!(sim.core.pending_len(), 1);
    }

    #[test]
    fn stuck_step_stops_blocking_after_timeout() {
        let mut sim = Sim::new(plan(Strategy::Random, 1), &[1, 2]);
        sim.arrive(1, "a");
        sim.arrive(2, "b");
        sim.core.pump(sim.now);
        assert_eq!(sim.core.pending_len(), 1);
        // Nobody sends ReadyForQuery (a lock wait). After stuck_ms the other goes.
        sim.now += Duration::from_millis(Steer::default().stuck_ms + 1);
        sim.core.pump(sim.now);
        assert_eq!(sim.core.pending_len(), 0);
    }

    #[test]
    fn off_strategy_never_holds() {
        let mut sim = Sim::new(plan(Strategy::Off, 1), &[1, 2]);
        sim.arrive(1, "a");
        sim.arrive(2, "b");
        assert_eq!(sim.core.pending_len(), 0);
    }

    #[test]
    fn no_run_means_passthrough() {
        let mut core = Core::new(Arc::new(AtomicI64::new(0)));
        core.open("pg", 1);
        let (tx, mut rx) = oneshot::channel();
        core.step(1, "x".into(), Effects::default(), Instant::now(), tx);
        assert_eq!(rx.try_recv().unwrap(), Decision::FORWARD);
    }

    #[test]
    fn clean_commit_does_not_count_as_a_write() {
        // conn 1 read in its transaction; conn 2 wants to write. defer_writes must treat
        // conn 1's COMMIT as a read and let it go first.
        let mut sim = Sim::new(plan(Strategy::DeferWrites, 5), &[1, 2]);
        sim.arrive(1, "commit");
        sim.arrive(2, "update t set x = 1");
        sim.tick(1);
        assert_eq!(sim.order[0].1, "commit");
    }

    #[test]
    fn defer_writes_lets_reads_overtake() {
        let mut sim = Sim::new(plan(Strategy::DeferWrites, 3), &[1, 2]);
        sim.arrive(1, "update t set x = 1");
        sim.arrive(2, "select x from t");
        sim.tick(1);
        assert_eq!(sim.order[0].1, "select x from t");
    }

    #[test]
    fn faults_are_seeded() {
        let f = Faults {
            reset_probability: 0.5,
            latency_ms: [1, 100],
            ..Default::default()
        };
        let a: Vec<_> = {
            let mut r = stream(7, "faults");
            (0..50).map(|_| decide_fault(&f, &mut r, false)).collect()
        };
        let b: Vec<_> = {
            let mut r = stream(7, "faults");
            (0..50).map(|_| decide_fault(&f, &mut r, false)).collect()
        };
        assert_eq!(a, b);
        assert!(a.iter().any(|d| d.action == Action::Reset));
        assert!(a.iter().any(|d| d.action == Action::Forward));
    }
}
