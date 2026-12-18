//! The run history: an append-only list of everything that happened, written as JSONL.

use serde::{Deserialize, Serialize};
use std::sync::{Arc, Mutex};
use std::time::Instant;

#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum Event {
    RunStart {
        seed: u64,
        scenario: String,
    },
    Setup {
        vars: std::collections::BTreeMap<String, String>,
    },
    ConnOpen {
        target: String,
        conn: u64,
    },
    ConnClose {
        target: String,
        conn: u64,
    },
    /// A statement (postgres) or chunk (tcp) forwarded to the dependency.
    Step {
        target: String,
        conn: u64,
        /// Global release order across all steered connections in this run.
        seq: u64,
        /// SQL text (compacted). Empty for tcp proxies.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        sql: String,
        /// How long goblin held it before forwarding, in ms.
        held_ms: u64,
        /// Connections that were also waiting when this one was chosen.
        #[serde(default, skip_serializing_if = "Vec::is_empty")]
        contenders: Vec<u64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fault: Option<String>,
    },
    /// A request through an `http` proxy (an outbound call the app made).
    Http {
        target: String,
        conn: u64,
        seq: u64,
        /// `METHOD /path`.
        request: String,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        fault: Option<String>,
    },
    ReqStart {
        actor: String,
        inst: u32,
        step: usize,
        label: String,
        attempt: u32,
    },
    ReqEnd {
        actor: String,
        inst: u32,
        step: usize,
        attempt: u32,
        /// HTTP status, or exec exit code.
        #[serde(default, skip_serializing_if = "Option::is_none")]
        status: Option<i64>,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        error: Option<String>,
        /// First bytes of the response body.
        #[serde(default, skip_serializing_if = "String::is_empty")]
        body: String,
        ms: u64,
    },
    Invariant {
        name: String,
        ok: bool,
        #[serde(default, skip_serializing_if = "Option::is_none")]
        detail: Option<String>,
    },
    Warning {
        message: String,
    },
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Stamped {
    /// Milliseconds since the run started.
    pub t: u64,
    #[serde(flatten)]
    pub event: Event,
}

/// Shared, thread-safe event log for one run.
#[derive(Clone)]
pub struct History {
    inner: Arc<Mutex<Vec<Stamped>>>,
    start: Instant,
}

impl History {
    pub fn new() -> Self {
        Self {
            inner: Arc::new(Mutex::new(Vec::new())),
            start: Instant::now(),
        }
    }

    pub fn push(&self, event: Event) {
        let t = self.start.elapsed().as_millis() as u64;
        self.inner.lock().unwrap().push(Stamped { t, event });
    }

    pub fn snapshot(&self) -> Vec<Stamped> {
        let mut v = self.inner.lock().unwrap().clone();
        v.sort_by_key(|e| e.t);
        v
    }
}

impl Default for History {
    fn default() -> Self {
        Self::new()
    }
}
