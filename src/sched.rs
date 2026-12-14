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
//! 3. **Chooses** among waiting connections by strategy. With PCT each connection gets a
//!    random priority, the highest-priority waiting connection always goes next, and at
//!    `depth - 1` random step numbers the running connection's priority drops to the bottom.
//!    A bug that needs `d` ordering constraints is found with probability at least
//!    `1 / (n * k^(d-1))` per run (n connections, k steps), independent of timing luck.
//!
//! Fault decisions (latency, reset, lost commit acknowledgement) are made here too, from a
//! separate seeded stream so that adding a fault does not reshuffle the schedule.
//!
//! The scheduling logic lives in [`Core`], which is synchronous and takes `now` explicitly
//! so it can be tested without real time. [`Scheduler`] wraps it in a tokio task.

use crate::config::{Faults, Steer, Strategy};
use crate::history::{Event, History};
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

/// Everything the scheduler needs to know about one run.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RunPlan {
    pub seed: u64,
    pub steer: Steer,
    pub faults: Faults,
    /// Estimated number of contended decisions in a run (PCT's `k`), used to place change points.
    pub expected_steps: u64,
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
    /// Decisions where more than one connection was waiting: real interleaving choices.
    pub contended: u64,
    pub max_held_ms: u64,
    pub faults: u64,
    pub change_points: Vec<u64>,
    /// The strategy this run actually used (`auto` resolves to `pct` or `random`).
    pub strategy: Option<Strategy>,
}

struct Pending {
    conn: ConnId,
    sql: String,
    is_commit: bool,
    expects_ready: u32,
    arrived: Instant,
    reply: oneshot::Sender<Decision>,
}

#[derive(Default)]
struct ConnState {
    target: String,
    steered: bool,
    priority: Option<i64>,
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
    change_points: Vec<u64>,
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
        let k = plan.expected_steps.max(1);
        let strategy = match plan.steer.strategy {
            Strategy::Auto => match sched_rng.gen_range(0..4) {
                0 | 1 => Strategy::DeferWrites,
                2 => Strategy::Random,
                _ => Strategy::Pct,
            },
            s => s,
        };
        let mut change_points: Vec<u64> = Vec::new();
        if strategy == Strategy::Pct {
            let want = (plan.steer.depth.saturating_sub(1) as u64).min(k);
            while (change_points.len() as u64) < want {
                let c = sched_rng.gen_range(1..=k);
                if !change_points.contains(&c) {
                    change_points.push(c);
                }
            }
            change_points.sort_unstable();
        }
        // Priorities are per run; forget old ones but keep connection bookkeeping.
        for c in self.conns.values_mut() {
            c.priority = None;
        }
        let stats = RunStats {
            change_points: change_points.clone(),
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
            change_points,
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

    pub fn ready(&mut self, conn: ConnId, status: u8, now: Instant) {
        if let Some(c) = self.conns.get_mut(&conn) {
            c.outstanding = c.outstanding.saturating_sub(1);
            c.in_tx = status != b'I';
            if !c.in_tx {
                c.dirty = false;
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

    /// A step arrived. Either answer it immediately or queue it.
    pub fn step(
        &mut self,
        conn: ConnId,
        sql: String,
        is_commit: bool,
        expects_ready: u32,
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
            c.outstanding += expects_ready;
            c.released_at = Some(now);
            c.last_activity = Some(now);
            let target = c.target.clone();
            let d = if run.fault_targets.contains(&target) {
                decide_fault(&run.plan.faults, &mut run.fault_rng, is_commit)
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
        if c.priority.is_none() {
            // Distinct-ish high priorities; change points use values below `depth`.
            let base = run.plan.steer.depth as i64 + 1;
            c.priority = Some(base + run.sched_rng.gen_range(0..1_000_000));
        }
        self.pending.push(Pending {
            conn,
            sql,
            is_commit,
            expects_ready,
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
                Strategy::Pct | Strategy::Auto => *eligible
                    .iter()
                    .max_by_key(|&&i| {
                        self.conns
                            .get(&self.pending[i].conn)
                            .and_then(|c| c.priority)
                            .unwrap_or(0)
                    })
                    .unwrap(),
                Strategy::Random => eligible[run.sched_rng.gen_range(0..eligible.len())],
                Strategy::DeferWrites => {
                    let conns = &self.conns;
                    let pending = &self.pending;
                    let writes = |i: usize| {
                        let p = &pending[i];
                        let dirty = conns.get(&p.conn).is_some_and(|c| c.dirty);
                        publishes_writes(&p.sql, dirty)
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
            decide_fault(&run.plan.faults, &mut run.fault_rng, p.is_commit)
        } else {
            Decision::FORWARD
        };
        if d != Decision::FORWARD {
            run.stats.faults += 1;
        }
        let contended_now = !contenders.is_empty();
        let writes = is_write(&p.sql) && !is_tx_end(&p.sql);
        run.history.push(Event::Step {
            target: c.target.clone(),
            conn: p.conn,
            seq: run.seq,
            sql: p.sql,
            held_ms: held,
            contenders,
            fault: d.describe(),
        });
        c.outstanding += p.expects_ready;
        c.released_at = Some(now);
        c.last_activity = Some(now);
        if writes {
            c.dirty = true;
        }
        // PCT priority change point: the connection that just ran drops to the bottom.
        // Change points are counted over contended decisions (where another connection was
        // waiting), so `k` is the number of real choices rather than every statement.
        if contended_now
            && let Some(idx) = run
                .change_points
                .iter()
                .position(|&cp| cp == run.stats.contended)
        {
            c.priority = Some(idx as i64 + 1);
            run.history.push(Event::PriorityChange {
                conn: p.conn,
                seq: run.seq,
            });
        }
        let _ = p.reply.send(d);
    }

    #[cfg(test)]
    pub fn pending_len(&self) -> usize {
        self.pending.len()
    }
}

fn first_word(sql: &str) -> String {
    sql.trim_start()
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect::<String>()
        .to_ascii_lowercase()
}

fn is_tx_end(sql: &str) -> bool {
    matches!(
        first_word(sql).as_str(),
        "commit" | "end" | "rollback" | "abort"
    )
}

/// Would releasing this statement make writes visible or take locks? A COMMIT only counts
/// when its transaction wrote something; a ROLLBACK never does.
fn publishes_writes(sql: &str, dirty: bool) -> bool {
    match first_word(sql).as_str() {
        "commit" | "end" => dirty,
        "rollback" | "abort" => false,
        _ => is_write(sql),
    }
}

/// Does this statement change data or take locks? Used by `defer_writes`.
pub fn is_write(sql: &str) -> bool {
    let s = sql.to_ascii_lowercase();
    let first: String = s
        .trim_start()
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect();
    match first.as_str() {
        "" | "begin" | "start" | "show" | "set" | "explain" | "values" | "rollback" | "abort"
        | "savepoint" | "release" => false,
        "select" | "with" | "table" => [
            " for update",
            " for no key update",
            " for share",
            " for key share",
            "insert ",
            "update ",
            "delete ",
            "nextval(",
        ]
        .iter()
        .any(|k| s.contains(k)),
        _ => true,
    }
}

fn decide_fault(f: &Faults, rng: &mut ChaCha8Rng, is_commit: bool) -> Decision {
    let mut d = Decision::FORWARD;
    if f.latency_ms[1] > 0 {
        let p = f.latency_probability.unwrap_or(1.0);
        if rng.gen_bool(p.clamp(0.0, 1.0)) {
            d.delay_ms = rng.gen_range(f.latency_ms[0]..=f.latency_ms[1]);
        }
    }
    if f.reset_probability > 0.0 && rng.gen_bool(f.reset_probability.clamp(0.0, 1.0)) {
        d.action = Action::Reset;
    } else if is_commit
        && f.lost_commit_probability > 0.0
        && rng.gen_bool(f.lost_commit_probability.clamp(0.0, 1.0))
    {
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
        is_commit: bool,
        expects_ready: u32,
        reply: oneshot::Sender<Decision>,
    },
    Ready {
        conn: ConnId,
        status: u8,
    },
    Chunk {
        target: String,
        conn: ConnId,
        reply: oneshot::Sender<Decision>,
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
                        is_commit,
                        expects_ready,
                        reply,
                    } => core.step(conn, sql, is_commit, expects_ready, now, reply),
                    Msg::Ready { conn, status } => core.ready(conn, status, now),
                    Msg::Chunk {
                        target,
                        conn,
                        reply,
                    } => {
                        let _ = reply.send(core.chunk(&target, conn));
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

    pub async fn step(
        &self,
        conn: ConnId,
        sql: String,
        is_commit: bool,
        expects_ready: u32,
    ) -> Decision {
        let (reply, rx) = oneshot::channel();
        self.send(Msg::Step {
            conn,
            sql,
            is_commit,
            expects_ready,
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

    fn plan(strategy: Strategy, depth: u32, seed: u64) -> RunPlan {
        RunPlan {
            seed,
            steer: Steer {
                strategy,
                depth,
                ..Default::default()
            },
            faults: Faults::default(),
            expected_steps: 6,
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
            self.core.step(conn, sql.into(), false, 1, self.now, tx);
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
                        self.core.ready(c, b'I', self.now);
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
        let mut sim = Sim::new(plan(strategy, 2, seed), &[1, 2]);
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
    fn pct_finds_the_oversell_interleaving_often() {
        let hits = (0..200).filter(|&s| oversell_run(Strategy::Pct, s)).count();
        // Depth-2 bug, k=6 steps: PCT guarantees >= 1/(2*6) per run; in practice much higher.
        assert!(hits >= 200 / 12, "pct hit {hits}/200");
        assert!(hits < 200, "pct should not hit every time, hit {hits}/200");
    }

    #[test]
    fn same_seed_same_schedule() {
        for s in 0..20 {
            assert_eq!(
                oversell_run(Strategy::Pct, s),
                oversell_run(Strategy::Pct, s)
            );
        }
    }

    #[test]
    fn serializes_released_steps() {
        let mut sim = Sim::new(plan(Strategy::Random, 2, 1), &[1, 2]);
        sim.arrive(1, "a");
        sim.arrive(2, "b");
        sim.core.pump(sim.now);
        // Exactly one released; the other waits for ReadyForQuery.
        assert_eq!(sim.core.pending_len(), 1);
    }

    #[test]
    fn stuck_step_stops_blocking_after_timeout() {
        let mut sim = Sim::new(plan(Strategy::Random, 2, 1), &[1, 2]);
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
        let mut sim = Sim::new(plan(Strategy::Off, 2, 1), &[1, 2]);
        sim.arrive(1, "a");
        sim.arrive(2, "b");
        assert_eq!(sim.core.pending_len(), 0);
    }

    #[test]
    fn no_run_means_passthrough() {
        let mut core = Core::new(Arc::new(AtomicI64::new(0)));
        core.open("pg", 1);
        let (tx, mut rx) = oneshot::channel();
        core.step(1, "x".into(), false, 1, Instant::now(), tx);
        assert_eq!(rx.try_recv().unwrap(), Decision::FORWARD);
    }

    #[test]
    fn write_classification() {
        assert!(!is_write("select stock from items where id = $1"));
        assert!(!is_write(""));
        assert!(!is_write("BEGIN"));
        assert!(is_write("select * from items where id = 1 for update"));
        assert!(is_write("update items set stock = stock - 1"));
        assert!(is_write("insert into orders values (1)"));
        assert!(is_write("COMMIT"));
        assert!(is_write(
            "with x as (delete from t returning *) select * from x"
        ));
    }

    #[test]
    fn clean_commit_is_not_a_write() {
        assert!(!publishes_writes("COMMIT", false));
        assert!(publishes_writes("COMMIT", true));
        assert!(!publishes_writes("ROLLBACK", true));
        assert!(publishes_writes("insert into t values (1)", false));
    }

    #[test]
    fn defer_writes_lets_reads_overtake() {
        let mut sim = Sim::new(plan(Strategy::DeferWrites, 2, 3), &[1, 2]);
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
