//! goblin: finds race conditions in application stacks by steering the order in which
//! concurrent requests' database statements execute.

mod config;
mod db;
mod doctor;
mod history;
mod init;
mod mcp;
mod ops;
mod pgwire;
mod proxy;
mod report;
mod runner;
mod sched;
mod service;
mod sql;
mod template;
mod workload;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use config::ProjectCtx;
use runner::Status;
use service::{Backend, Request};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

#[derive(Parser)]
#[command(name = "goblin", version, about = "Find race conditions by steering database statement interleavings", long_about = None)]
struct Cli {
    /// Project directory containing goblin.toml (default: discovered from the scenario/run path or the current directory).
    #[arg(long, short = 'C', global = true)]
    project: Option<PathBuf>,
    /// Print machine-readable JSON instead of text.
    #[arg(long, global = true)]
    json: bool,
    #[command(subcommand)]
    cmd: Cmd,
}

#[derive(Subcommand)]
enum Cmd {
    /// Create goblin.toml and an example scenario.
    Init {
        /// Database URL the app uses today (default: found in $DATABASE_URL or .env files).
        #[arg(long)]
        db: Option<String>,
        /// App base URL.
        #[arg(long)]
        app: Option<String>,
        /// Port goblin's postgres proxy listens on.
        #[arg(long, default_value_t = 15432)]
        port: u16,
        #[arg(long)]
        force: bool,
    },
    /// Check database, upstreams, app and whether app traffic reaches goblin.
    Doctor,
    /// Keep the proxies open (pass-through between runs) and serve other goblin commands.
    Up,
    /// Run a scenario for one or more seeds; stops at the first invariant violation.
    Run {
        /// Scenario file, or a name in scenarios/ (`buy_race` for scenarios/buy_race.toml).
        scenario: PathBuf,
        #[arg(long)]
        seed: Option<u64>,
        #[arg(long, default_value_t = 1)]
        runs: u32,
        /// Keep running seeds after a failure.
        #[arg(long)]
        keep_going: bool,
    },
    /// Re-run a saved run and report how often it reproduces.
    Replay {
        run_dir: PathBuf,
        #[arg(long, default_value_t = 10)]
        times: u32,
    },
    /// Minimize a failing run.
    Shrink {
        run_dir: PathBuf,
        /// Runs per candidate before deciding it no longer fails.
        #[arg(long, default_value_t = 5)]
        tries: u32,
    },
    /// Readable timeline of a run.
    Explain {
        run_dir: PathBuf,
        #[arg(long, default_value_t = 80)]
        lines: usize,
    },
    /// Run a scenario's SQL invariants against the current database state.
    Check {
        scenario: PathBuf,
        /// Template variables, e.g. --var item_id=42
        #[arg(long = "var", value_parser = parse_kv)]
        vars: Vec<(String, String)>,
    },
    /// List and validate the scenarios in scenarios/.
    Scenarios,
    /// Start the MCP server on stdio (for Claude and other agents).
    Mcp,
}

fn parse_kv(s: &str) -> Result<(String, String), String> {
    s.split_once('=')
        .map(|(k, v)| (k.to_string(), v.to_string()))
        .ok_or_else(|| format!("expected name=value, got {s:?}"))
}

fn project_for(cli_project: &Option<PathBuf>, hint: Option<&Path>) -> Result<ProjectCtx> {
    if let Some(p) = cli_project {
        let file = if p.is_dir() {
            p.join(config::PROJECT_FILE)
        } else {
            p.clone()
        };
        return ProjectCtx::load(&file);
    }
    let start = hint
        .filter(|h| h.exists())
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    ProjectCtx::discover(&start)
}

/// 0 pass, 1 invariant violated, 2 error.
fn exit_code(s: Status) -> ExitCode {
    match s {
        Status::Pass => ExitCode::SUCCESS,
        Status::InvariantViolated => ExitCode::from(1),
        Status::Error => ExitCode::from(2),
    }
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    let json = cli.json;
    match real_main(cli).await {
        Ok(code) => code,
        Err(e) => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({"status": "error", "error": format!("{e:#}")})
                );
            } else {
                eprintln!("goblin: {e:#}");
            }
            ExitCode::from(2)
        }
    }
}

/// Print a result as JSON or as text.
struct Out {
    json: bool,
}

impl Out {
    fn emit<T: serde::Serialize>(&self, v: &T, human: impl FnOnce(&T) -> String) {
        if self.json {
            println!("{}", serde_json::to_string_pretty(v).unwrap());
        } else {
            print!("{}", human(v));
        }
    }

    /// Progress lines go to stderr, and only for humans.
    fn progress(&self) -> impl Fn(&str) + Sync + use<> {
        let quiet = self.json;
        move |m: &str| {
            if !quiet {
                eprintln!("  {m}");
            }
        }
    }
}

async fn backend(ctx: &ProjectCtx, out: &Out) -> Result<Backend> {
    let b = Backend::acquire(ctx).await?;
    if b.is_remote() && !out.json {
        eprintln!("goblin: using the goblin that owns the proxies");
    }
    Ok(b)
}

async fn real_main(cli: Cli) -> Result<ExitCode> {
    let out = Out { json: cli.json };
    match &cli.cmd {
        Cmd::Init {
            db,
            app,
            port,
            force,
        } => {
            let dir = cli.project.clone().unwrap_or_else(|| PathBuf::from("."));
            let r = init::init(&dir, db.clone(), app.clone(), *port, *force)?;
            out.emit(&r, |r| {
                let mut s = String::new();
                for w in &r.wrote {
                    s += &format!("wrote {w}\n");
                }
                for n in &r.notes {
                    s += &format!("note: {n}\n");
                }
                s += "\nnext:\n";
                s += &match &r.app_db_url {
                    Some(u) => format!("  1. point your app's database at goblin: {u}\n"),
                    None => "  1. edit goblin.toml, then point your app's database host/port at the proxy listen address\n".into(),
                };
                s += "  2. goblin up              # owns the proxy; leave it running\n";
                s += "  3. goblin doctor          # confirms the app's traffic reaches goblin\n";
                s += "  4. edit scenarios/example.toml, then: goblin run example --runs 50\n";
                s
            });
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Doctor => {
            let ctx = project_for(&cli.project, None)?;
            let r = doctor::run(&ctx).await;
            out.emit(&r, doctor::render_human);
            Ok(if r.ok {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            })
        }
        Cmd::Up => {
            let ctx = project_for(&cli.project, None)?;
            if !ctx.found {
                bail!("no goblin.toml found; run `goblin init` first");
            }
            service::serve(ctx).await?;
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Run {
            scenario,
            seed,
            runs,
            keep_going,
        } => {
            let ctx = project_for(&cli.project, Some(scenario))?;
            let scenario = ctx.resolve_scenario(scenario)?;
            // Validate before binding ports, for a clean error.
            config::Scenario::load(&scenario, &ctx)?;
            let req = Request::Run(ops::RunArgs {
                scenario,
                seed: *seed,
                runs: *runs,
                keep_going: *keep_going,
            });
            let v = backend(&ctx, &out)
                .await?
                .call(&req, &out.progress())
                .await?;
            let rep: ops::CampaignReport = serde_json::from_value(v)?;
            out.emit(&rep, report::render_campaign);
            Ok(exit_code(rep.status))
        }
        Cmd::Replay { run_dir, times } => {
            let ctx = project_for(&cli.project, Some(run_dir))?;
            let run_dir = ops::resolve_run_dir(&ctx, run_dir);
            let req = Request::Replay {
                run_dir,
                times: *times,
            };
            let v = backend(&ctx, &out)
                .await?
                .call(&req, &out.progress())
                .await?;
            let rep: ops::ReplayReport = serde_json::from_value(v)?;
            out.emit(&rep, |r| {
                let mut s = format!(
                    "reproduced {} (seed {}) {}\n",
                    r.rate,
                    r.seed,
                    r.violations_seen.join(", ")
                );
                for e in &r.errors {
                    s += &format!("  error: {e}\n");
                }
                s
            });
            Ok(if rep.reproduced > 0 {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            })
        }
        Cmd::Shrink { run_dir, tries } => {
            let ctx = project_for(&cli.project, Some(run_dir))?;
            let run_dir = ops::resolve_run_dir(&ctx, run_dir);
            let req = Request::Shrink {
                run_dir,
                tries: *tries,
            };
            let v = backend(&ctx, &out)
                .await?
                .call(&req, &out.progress())
                .await?;
            let rep: ops::ShrinkReport = serde_json::from_value(v)?;
            out.emit(&rep, |r| {
                format!(
                    "original: {}\nminimal:  {}  (seed {}, reproduces {})\nruns used: {}\nsaved: {}\nnext: {}\n",
                    r.original, r.minimal, r.seed, r.reproduction, r.runs_used, r.run_dir, r.next
                )
            });
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Explain { run_dir, lines } => {
            let ctx = project_for(&cli.project, Some(run_dir))?;
            let dir = ops::resolve_run_dir(&ctx, run_dir);
            if out.json {
                // The machine-readable timeline is the history itself.
                let h = runner::load_history(&dir)?;
                println!("{}", serde_json::to_string_pretty(&h)?);
            } else {
                print!("{}", ops::explain(&dir, *lines)?);
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Check { scenario, vars } => {
            let ctx = project_for(&cli.project, Some(scenario))?;
            let scenario = ctx.resolve_scenario(scenario)?;
            let vars = vars.iter().cloned().collect();
            let r = ops::check(&ctx, &scenario, &vars).await?;
            out.emit(&r, |r| {
                r.results
                    .iter()
                    .map(|c| {
                        format!(
                            "{} {} {}\n",
                            if c.ok { "✓" } else { "✗" },
                            c.invariant,
                            c.detail.clone().unwrap_or_default()
                        )
                    })
                    .collect()
            });
            Ok(exit_code(r.status))
        }
        Cmd::Scenarios => {
            let ctx = project_for(&cli.project, None)?;
            let list = ops::list_scenarios(&ctx);
            out.emit(&list, |list| {
                if list.is_empty() {
                    return format!("no scenarios in {}\n", ctx.scenarios_dir().display());
                }
                list.iter()
                    .map(|s| match &s.error {
                        Some(e) => format!("✗ {}: {e}\n", s.path),
                        None => format!("  {}: {}\n", s.path, s.plan.as_deref().unwrap_or("")),
                    })
                    .collect()
            });
            let bad = list.iter().any(|s| s.error.is_some());
            Ok(if bad {
                ExitCode::from(2)
            } else {
                ExitCode::SUCCESS
            })
        }
        Cmd::Mcp => {
            let ctx = project_for(&cli.project, None).context("loading project for MCP")?;
            mcp::serve(ctx).await?;
            Ok(ExitCode::SUCCESS)
        }
    }
}
