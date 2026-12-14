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
mod template;
mod workload;

use anyhow::{Context, Result, bail};
use clap::{Parser, Subcommand};
use config::ProjectCtx;
use serde_json::Value;
use service::{Backend, Request};
use std::path::{Path, PathBuf};
use std::process::ExitCode;

#[derive(Parser)]
#[command(name = "goblin", version, about = "Find race conditions by steering database statement interleavings", long_about = None)]
struct Cli {
    /// Project directory containing goblin.toml (default: discovered from the scenario/run path or the current directory).
    #[arg(long, short = 'C', global = true)]
    project: Option<PathBuf>,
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
    Doctor {
        #[arg(long)]
        json: bool,
    },
    /// Keep the proxies open (pass-through between runs) and serve other goblin commands.
    Up,
    /// Run a scenario for one or more seeds; stops at the first invariant violation.
    Run {
        scenario: PathBuf,
        #[arg(long)]
        seed: Option<u64>,
        #[arg(long, default_value_t = 1)]
        runs: u32,
        /// Keep running seeds after a failure.
        #[arg(long)]
        keep_going: bool,
        #[arg(long)]
        json: bool,
    },
    /// Re-run a saved run and report how often it reproduces.
    Replay {
        run_dir: PathBuf,
        #[arg(long, default_value_t = 10)]
        times: u32,
        #[arg(long)]
        json: bool,
    },
    /// Minimize a failing run.
    Shrink {
        run_dir: PathBuf,
        /// Runs per candidate before deciding it no longer fails.
        #[arg(long, default_value_t = 5)]
        tries: u32,
        #[arg(long)]
        json: bool,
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
        #[arg(long)]
        json: bool,
    },
    /// Validate a scenario file without running it.
    Validate { scenario: PathBuf },
    /// List scenarios in scenarios/.
    Scenarios {
        #[arg(long)]
        json: bool,
    },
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
        .map(Path::to_path_buf)
        .unwrap_or_else(|| PathBuf::from("."));
    ProjectCtx::discover(&start)
}

fn print_json(v: &impl serde::Serialize) {
    println!("{}", serde_json::to_string_pretty(v).unwrap());
}

#[tokio::main]
async fn main() -> ExitCode {
    let cli = Cli::parse();
    match real_main(cli).await {
        Ok(code) => code,
        Err(e) => {
            eprintln!("goblin: {e:#}");
            ExitCode::from(2)
        }
    }
}

async fn real_main(cli: Cli) -> Result<ExitCode> {
    match &cli.cmd {
        Cmd::Init {
            db,
            app,
            port,
            force,
        } => {
            let dir = cli.project.clone().unwrap_or_else(|| PathBuf::from("."));
            let r = init::init(&dir, db.clone(), app.clone(), *port, *force)?;
            for w in &r.wrote {
                println!("wrote {w}");
            }
            for n in &r.notes {
                println!("note: {n}");
            }
            println!("\nnext:");
            match &r.app_db_url {
                Some(u) => println!("  1. point your app's database at goblin: {u}"),
                None => println!(
                    "  1. edit goblin.toml, then point your app's database host/port at the proxy listen address"
                ),
            }
            println!("  2. goblin up            # keeps the proxy open; leave it running");
            println!("  3. goblin doctor        # confirms the app's traffic reaches goblin");
            println!(
                "  4. edit scenarios/example.toml, then: goblin run scenarios/example.toml --runs 50"
            );
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Doctor { json } => {
            let ctx = project_for(&cli.project, None)?;
            let r = doctor::run(&ctx).await;
            if *json {
                print_json(&r)
            } else {
                print!("{}", doctor::render_human(&r))
            }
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
            json,
        } => {
            let ctx = project_for(&cli.project, Some(scenario))?;
            // Validate early for a clean error before binding ports.
            config::Scenario::load(scenario, &ctx)?;
            let backend = Backend::acquire(&ctx).await?;
            if backend.is_remote() && !json {
                eprintln!("goblin: using the running `goblin up` daemon");
            }
            let quiet = *json;
            let progress = move |m: &str| {
                if !quiet {
                    eprintln!("  {m}");
                }
            };
            let req = Request::Run(ops::RunArgs {
                scenario: scenario.clone(),
                seed: *seed,
                runs: *runs,
                keep_going: *keep_going,
            });
            let v = backend.call(&req, &progress).await?;
            let rep: ops::CampaignReport = serde_json::from_value(v)?;
            if *json {
                print_json(&rep);
            } else {
                if rep.runs > 1 {
                    println!(
                        "{} runs, {} failed, {} errors ({} ms)",
                        rep.runs, rep.failures, rep.errors, rep.duration_ms
                    );
                }
                print!("{}", report::render_human(&rep.report));
            }
            Ok(match rep.status.as_str() {
                "pass" => ExitCode::SUCCESS,
                "fail" => ExitCode::from(1),
                _ => ExitCode::from(2),
            })
        }
        Cmd::Replay {
            run_dir,
            times,
            json,
        } => {
            let ctx = project_for(&cli.project, Some(run_dir))?;
            let run_dir = &ops::resolve_run_dir(&ctx, run_dir);
            let backend = Backend::acquire(&ctx).await?;
            let v = backend
                .call(
                    &Request::Replay {
                        run_dir: run_dir.clone(),
                        times: *times,
                    },
                    &|_| {},
                )
                .await?;
            let rep: ops::ReplayReport = serde_json::from_value(v)?;
            if *json {
                print_json(&rep);
            } else {
                println!(
                    "reproduced {} (seed {}) {}",
                    rep.rate,
                    rep.seed,
                    rep.violations_seen.join(", ")
                );
                for e in &rep.errors {
                    println!("  error: {e}");
                }
            }
            Ok(if rep.reproduced > 0 {
                ExitCode::from(1)
            } else {
                ExitCode::SUCCESS
            })
        }
        Cmd::Shrink {
            run_dir,
            tries,
            json,
        } => {
            let ctx = project_for(&cli.project, Some(run_dir))?;
            let run_dir = &ops::resolve_run_dir(&ctx, run_dir);
            let backend = Backend::acquire(&ctx).await?;
            let quiet = *json;
            let progress = move |m: &str| {
                if !quiet {
                    eprintln!("  {m}");
                }
            };
            let v = backend
                .call(
                    &Request::Shrink {
                        run_dir: run_dir.clone(),
                        tries: *tries,
                    },
                    &progress,
                )
                .await?;
            let rep: ops::ShrinkReport = serde_json::from_value(v)?;
            if *json {
                print_json(&rep);
            } else {
                println!("original: {}", rep.original);
                println!(
                    "minimal:  {}  (seed {}, reproduces {})",
                    rep.minimal, rep.seed, rep.reproduction
                );
                println!("runs used: {}", rep.runs_used);
                println!("saved: {}", rep.run_dir);
                println!("next: {}", rep.next);
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Explain { run_dir, lines } => {
            let ctx = project_for(&cli.project, Some(run_dir))?;
            print!(
                "{}",
                ops::explain(&ops::resolve_run_dir(&ctx, run_dir), *lines)?
            );
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Check {
            scenario,
            vars,
            json,
        } => {
            let ctx = project_for(&cli.project, Some(scenario))?;
            let vars = vars.iter().cloned().collect();
            let r = ops::check(&ctx, scenario, &vars).await?;
            if *json {
                print_json(&r);
            } else {
                for c in &r.results {
                    println!(
                        "{} {} {}",
                        if c.ok { "✓" } else { "✗" },
                        c.invariant,
                        c.detail.clone().unwrap_or_default()
                    );
                }
            }
            Ok(if r.status == "pass" {
                ExitCode::SUCCESS
            } else {
                ExitCode::from(1)
            })
        }
        Cmd::Validate { scenario } => {
            let ctx = project_for(&cli.project, Some(scenario))?;
            let s = config::Scenario::load(scenario, &ctx)?;
            println!("ok: {} — {}", s.name, ops::describe(&s));
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Scenarios { json } => {
            let ctx = project_for(&cli.project, None)?;
            let list = ops::list_scenarios(&ctx);
            if *json {
                print_json(&list);
            } else if list.is_empty() {
                println!("no scenarios in {}", ctx.scenarios_dir().display());
            } else {
                for s in &list {
                    let path = s.get("path").and_then(Value::as_str).unwrap_or("");
                    match s.get("error").and_then(Value::as_str) {
                        Some(e) => println!("✗ {path}: {e}"),
                        None => println!(
                            "  {path}: {}",
                            s.get("plan").and_then(Value::as_str).unwrap_or("")
                        ),
                    }
                }
            }
            Ok(ExitCode::SUCCESS)
        }
        Cmd::Mcp => {
            let ctx = project_for(&cli.project, None).context("loading project for MCP")?;
            mcp::serve(ctx).await?;
            Ok(ExitCode::SUCCESS)
        }
    }
}
