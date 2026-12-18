//! MCP server over stdio (JSON-RPC 2.0, one message per line), so an agent can drive goblin.

use crate::config::{ProjectCtx, Scenario};
use crate::ops;
use crate::service::{Backend, Request};
use crate::template::Vars;
use anyhow::{Context, Result, anyhow, bail};
use serde_json::{Value, json};
use std::path::{Path, PathBuf};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

const PROTOCOL: &str = "2025-06-18";

const GUIDE: &str = "goblin finds race conditions in a running app by steering the order in which concurrent requests' \
database statements reach Postgres (reads before writes, or random order), injecting seeded faults, and checking invariants against the real database. \
Workflow: list_scenarios → (write_scenario if needed) → run_scenario with runs=20..100 → on failure, shrink → explain → fix the code → \
run_scenario again with many runs to confirm. The app's database connection must point at goblin's postgres proxy (see doctor). \
Scenario TOML: name; [[setup]] sql=... (columns of the first row become {{vars}}); [[actor]] name, count, [[actor.step]] http={method,path,json} \
(\"{{var|int}}\" for typed JSON); [[invariant]] name + sql (rows returned = violation) or responses={actor,status=\"2xx\",max=1}; \
optional [steer] strategy=auto|defer_writes|random|off (default auto); [faults] latency_ms=[lo,hi], reset_probability, lost_commit_probability; [[faults.http]] match=\"POST /charge\", action=error|timeout|delay|drop_response|duplicate, probability (for kind=\"http\" proxies). \
Use {{run}} (unique per run) for names and keys created in setup; replays re-use the seed.";

fn tools() -> Value {
    json!([
        {
            "name": "list_scenarios",
            "description": "List scenario files in the project's scenarios/ directory with a one-line summary of each.",
            "inputSchema": {"type": "object", "properties": {}}
        },
        {
            "name": "write_scenario",
            "description": "Validate a scenario TOML and save it as scenarios/<name>.toml. Returns validation errors instead of saving if it is invalid.",
            "inputSchema": {"type": "object", "properties": {
                "name": {"type": "string", "description": "File name without extension"},
                "toml": {"type": "string", "description": "Full scenario TOML"},
                "overwrite": {"type": "boolean", "default": false}
            }, "required": ["name", "toml"]}
        },
        {
            "name": "run_scenario",
            "description": "Run a scenario for up to `runs` seeds, stopping at the first invariant violation. Returns a compact report with the violating seed, request outcomes, the database interleaving goblin chose and the run directory for replay/shrink/explain.",
            "inputSchema": {"type": "object", "properties": {
                "scenario": {"type": "string", "description": "Scenario name in scenarios/ (e.g. buy_race) or path to its TOML"},
                "runs": {"type": "integer", "default": 20},
                "seed": {"type": "integer"},
                "keep_going": {"type": "boolean", "default": false}
            }, "required": ["scenario"]}
        },
        {
            "name": "replay",
            "description": "Re-run a saved failing run (same plan and seed) several times and report the reproduction rate, e.g. 8/10. goblin controls statement order and fault decisions, not CPU timing, so rates below 100% are normal.",
            "inputSchema": {"type": "object", "properties": {
                "run_dir": {"type": "string"},
                "times": {"type": "integer", "default": 10}
            }, "required": ["run_dir"]}
        },
        {
            "name": "shrink",
            "description": "Minimize a failing run: remove actors, instances, steps and faults while the same invariant still fails. Returns the minimal plan, its reproduction rate and a new run directory.",
            "inputSchema": {"type": "object", "properties": {
                "run_dir": {"type": "string"},
                "tries": {"type": "integer", "default": 5, "description": "Runs per candidate before deciding it no longer fails"}
            }, "required": ["run_dir"]}
        },
        {
            "name": "explain",
            "description": "Readable timeline of a run: requests and responses, the statements in the order the database received them, where goblin chose between waiting connections, faults, and invariant verdicts.",
            "inputSchema": {"type": "object", "properties": {
                "run_dir": {"type": "string"},
                "max_lines": {"type": "integer", "default": 80}
            }, "required": ["run_dir"]}
        },
        {
            "name": "check_invariants",
            "description": "Run a scenario's SQL invariants against the database as it is now (no workload).",
            "inputSchema": {"type": "object", "properties": {
                "scenario": {"type": "string"},
                "vars": {"type": "object", "additionalProperties": {"type": "string"}}
            }, "required": ["scenario"]}
        },
        {
            "name": "doctor",
            "description": "Check the setup: goblin.toml, database, upstreams, app URL, and whether the app's traffic is reaching goblin's proxies.",
            "inputSchema": {"type": "object", "properties": {}}
        }
    ])
}

struct Server {
    ctx: ProjectCtx,
    backend: Option<Backend>,
}

impl Server {
    fn path(&self, p: &str) -> PathBuf {
        let p = PathBuf::from(p);
        if p.is_absolute() {
            p
        } else {
            self.ctx.root.join(p)
        }
    }

    /// Once this server owns the proxies it keeps them (and serves other goblin commands);
    /// a goblin owned by another process is looked up again on every call, since it may
    /// have stopped.
    async fn backend(&mut self) -> Result<&Backend> {
        if !matches!(self.backend, Some(Backend::Local(_))) {
            self.backend = Some(Backend::acquire(&self.ctx).await?);
        }
        Ok(self.backend.as_ref().unwrap())
    }

    fn scenario(&self, args: &Value) -> Result<PathBuf> {
        let given = args
            .get("scenario")
            .and_then(Value::as_str)
            .context("scenario is required")?;
        self.ctx
            .resolve_scenario(&self.path(given))
            .or_else(|_| self.ctx.resolve_scenario(Path::new(given)))
    }

    async fn call(&mut self, name: &str, args: &Value) -> Result<String> {
        let s = |k: &str| args.get(k).and_then(Value::as_str).map(str::to_string);
        let n = |k: &str, d: u64| args.get(k).and_then(Value::as_u64).unwrap_or(d);
        let quiet = |_: &str| {};
        let out: Value = match name {
            "list_scenarios" => json!(ops::list_scenarios(&self.ctx)),
            "write_scenario" => {
                let name = s("name").context("name is required")?;
                if name.contains('/') || name.contains("..") {
                    bail!("name must be a plain file name");
                }
                let toml = s("toml").context("toml is required")?;
                Scenario::parse(&toml, &self.ctx)
                    .map_err(|e| anyhow!("invalid scenario: {e:#}"))?;
                let dir = self.ctx.scenarios_dir();
                std::fs::create_dir_all(&dir)?;
                let path = dir.join(format!("{name}.toml"));
                if path.exists()
                    && !args
                        .get("overwrite")
                        .and_then(Value::as_bool)
                        .unwrap_or(false)
                {
                    bail!(
                        "{} exists; pass overwrite=true to replace it",
                        path.display()
                    );
                }
                std::fs::write(&path, toml)?;
                json!({"saved": path.display().to_string()})
            }
            "run_scenario" => {
                let req = Request::Run(ops::RunArgs {
                    scenario: self.scenario(args)?,
                    seed: args.get("seed").and_then(Value::as_u64),
                    runs: n("runs", 20) as u32,
                    keep_going: args
                        .get("keep_going")
                        .and_then(Value::as_bool)
                        .unwrap_or(false),
                });
                self.backend().await?.call(&req, &quiet).await?
            }
            "replay" => {
                let req = Request::Replay {
                    run_dir: self.path(&s("run_dir").context("run_dir is required")?),
                    times: n("times", 10) as u32,
                };
                self.backend().await?.call(&req, &quiet).await?
            }
            "shrink" => {
                let req = Request::Shrink {
                    run_dir: self.path(&s("run_dir").context("run_dir is required")?),
                    tries: n("tries", 5) as u32,
                };
                self.backend().await?.call(&req, &quiet).await?
            }
            "explain" => {
                let dir = self.path(&s("run_dir").context("run_dir is required")?);
                return ops::explain(&dir, n("max_lines", 80) as usize);
            }
            "check_invariants" => {
                let mut vars = Vars::new();
                if let Some(o) = args.get("vars").and_then(Value::as_object) {
                    for (k, v) in o {
                        vars.insert(k.clone(), crate::template::value_to_var(v));
                    }
                }
                serde_json::to_value(ops::check(&self.ctx, &self.scenario(args)?, &vars).await?)?
            }
            "doctor" => serde_json::to_value(crate::doctor::run(&self.ctx).await)?,
            other => bail!("unknown tool {other}"),
        };
        Ok(serde_json::to_string_pretty(&out)?)
    }
}

pub async fn serve(ctx: ProjectCtx) -> Result<()> {
    let mut server = Server { ctx, backend: None };
    let mut lines = BufReader::new(tokio::io::stdin()).lines();
    let mut stdout = tokio::io::stdout();
    while let Some(line) = lines.next_line().await? {
        if line.trim().is_empty() {
            continue;
        }
        let msg: Value = match serde_json::from_str(&line) {
            Ok(v) => v,
            Err(e) => {
                let resp = json!({"jsonrpc": "2.0", "id": null, "error": {"code": -32700, "message": format!("parse error: {e}")}});
                write(&mut stdout, &resp).await?;
                continue;
            }
        };
        let id = msg.get("id").cloned();
        let method = msg.get("method").and_then(Value::as_str).unwrap_or("");
        let Some(id) = id else { continue }; // notification
        let result: std::result::Result<Value, (i64, String)> = match method {
            "initialize" => {
                let requested = msg
                    .pointer("/params/protocolVersion")
                    .and_then(Value::as_str)
                    .unwrap_or(PROTOCOL);
                Ok(json!({
                    "protocolVersion": requested,
                    "capabilities": {"tools": {}},
                    "serverInfo": {"name": "goblin", "version": env!("CARGO_PKG_VERSION")},
                    "instructions": GUIDE,
                }))
            }
            "ping" => Ok(json!({})),
            "tools/list" => Ok(json!({"tools": tools()})),
            "tools/call" => {
                let name = msg
                    .pointer("/params/name")
                    .and_then(Value::as_str)
                    .unwrap_or("")
                    .to_string();
                let args = msg
                    .pointer("/params/arguments")
                    .cloned()
                    .unwrap_or(json!({}));
                match server.call(&name, &args).await {
                    Ok(text) => {
                        Ok(json!({"content": [{"type": "text", "text": text}], "isError": false}))
                    }
                    Err(e) => Ok(
                        json!({"content": [{"type": "text", "text": format!("{e:#}")}], "isError": true}),
                    ),
                }
            }
            other => Err((-32601, format!("method not found: {other}"))),
        };
        let resp = match result {
            Ok(r) => json!({"jsonrpc": "2.0", "id": id, "result": r}),
            Err((code, message)) => {
                json!({"jsonrpc": "2.0", "id": id, "error": {"code": code, "message": message}})
            }
        };
        write(&mut stdout, &resp).await?;
    }
    Ok(())
}

async fn write(out: &mut tokio::io::Stdout, v: &Value) -> Result<()> {
    let mut s = serde_json::to_string(v)?;
    s.push('\n');
    out.write_all(s.as_bytes()).await?;
    out.flush().await?;
    Ok(())
}
