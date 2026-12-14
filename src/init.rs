//! `goblin init`: write a goblin.toml and an example scenario, guessing what we can.

use crate::config::{PROJECT_FILE, parse_env};
use anyhow::{Result, bail};
use std::path::Path;

pub struct Guess {
    pub db_url: Option<String>,
    pub source: String,
}

/// Parsed `postgres://user:pass@host:port/db?params`.
pub struct PgUrl {
    pub prefix: String,
    pub host: String,
    pub port: u16,
    pub suffix: String,
}

pub fn parse_pg_url(url: &str) -> Option<PgUrl> {
    let (scheme, rest) = url.split_once("://")?;
    if !scheme.starts_with("postgres") {
        return None;
    }
    let (creds, after) = match rest.rsplit_once('@') {
        Some((c, a)) => (format!("{c}@"), a),
        None => (String::new(), rest),
    };
    let (hostport, path) = match after.find('/') {
        Some(i) => (&after[..i], &after[i..]),
        None => (after, ""),
    };
    let (host, port) = match hostport.rsplit_once(':') {
        Some((h, p)) => (h.to_string(), p.parse().ok()?),
        None => (hostport.to_string(), 5432),
    };
    Some(PgUrl {
        prefix: format!("{scheme}://{creds}"),
        host,
        port,
        suffix: path.to_string(),
    })
}

/// Look for a database URL in the environment and common dotenv files.
pub fn guess_db(dir: &Path) -> Guess {
    const KEYS: [&str; 4] = ["DATABASE_URL", "POSTGRES_URL", "DB_URL", "PG_URL"];
    for k in KEYS {
        if let Ok(v) = std::env::var(k)
            && parse_pg_url(&v).is_some()
        {
            return Guess {
                db_url: Some(v),
                source: format!("${k}"),
            };
        }
    }
    for f in [".env", ".env.local", ".env.development", "env/.env"] {
        if let Ok(text) = std::fs::read_to_string(dir.join(f)) {
            let m = parse_env(&text);
            for k in KEYS {
                if let Some(v) = m.get(k)
                    && parse_pg_url(v).is_some()
                {
                    return Guess {
                        db_url: Some(v.clone()),
                        source: format!("{k} in {f}"),
                    };
                }
            }
        }
    }
    Guess {
        db_url: None,
        source: String::new(),
    }
}

pub struct InitResult {
    pub wrote: Vec<String>,
    pub app_db_url: Option<String>,
    pub notes: Vec<String>,
}

pub fn init(
    dir: &Path,
    db: Option<String>,
    app: Option<String>,
    listen_port: u16,
    force: bool,
) -> Result<InitResult> {
    let path = dir.join(PROJECT_FILE);
    if path.exists() && !force {
        bail!(
            "{} already exists (use --force to overwrite)",
            path.display()
        );
    }
    let guess = if db.is_some() {
        Guess {
            db_url: db,
            source: "--db".into(),
        }
    } else {
        guess_db(dir)
    };
    let mut notes = vec![];
    let (db_line, upstream, app_db_url) = match guess
        .db_url
        .as_deref()
        .and_then(|u| parse_pg_url(u).map(|p| (u, p)))
    {
        Some((url, p)) => {
            notes.push(format!("database from {}", guess.source));
            let upstream = format!(
                "{}:{}",
                if p.host == "localhost" {
                    "127.0.0.1"
                } else {
                    &p.host
                },
                p.port
            );
            let proxied = format!("{}127.0.0.1:{listen_port}{}", p.prefix, p.suffix);
            (format!("url = \"{url}\""), upstream, Some(proxied))
        }
        None => {
            notes.push("no database URL found; edit [db] url and [[proxy]] upstream".into());
            (
                "url = \"postgres://postgres:postgres@127.0.0.1:5432/postgres\"".to_string(),
                "127.0.0.1:5432".to_string(),
                None,
            )
        }
    };
    let app = app.unwrap_or_else(|| "http://127.0.0.1:8000".into());
    let toml = format!(
        r#"# goblin project config. Docs: https://github.com/brianykl/goblin
#
# goblin sits between your app and Postgres. Point the app's database host/port at the
# proxy `listen` address; goblin forwards to `upstream` and steers statement order during runs.
# Values may use ${{VAR}} or ${{VAR:-default}} from the environment (or env_file below).

# env_file = ".env"

[app]
base_url = "{app}"
# headers = {{ Authorization = "Bearer ${{GOBLIN_TOKEN:-dev}}" }}

[db]
# Direct connection (not through goblin) for setup SQL and invariants.
{db_line}

[[proxy]]
name = "postgres"
kind = "postgres"
listen = "127.0.0.1:{listen_port}"   # use 0.0.0.0:{listen_port} if the app runs in Docker
upstream = "{upstream}"

# Any other TCP dependency can be proxied for latency/reset faults:
# [[proxy]]
# name = "redis"
# kind = "tcp"
# listen = "127.0.0.1:16379"
# upstream = "127.0.0.1:6379"
"#
    );
    std::fs::write(&path, toml)?;
    let mut wrote = vec![path.display().to_string()];
    let scen_dir = dir.join("scenarios");
    std::fs::create_dir_all(&scen_dir)?;
    let example = scen_dir.join("example.toml");
    if !example.exists() {
        std::fs::write(&example, EXAMPLE_SCENARIO)?;
        wrote.push(example.display().to_string());
    }
    Ok(InitResult {
        wrote,
        app_db_url,
        notes,
    })
}

const EXAMPLE_SCENARIO: &str = r#"# A check-then-act race: several clients try to take the last unit of something.
# Edit the SQL and requests for your app, then: goblin run scenarios/example.toml --runs 50

name = "example_race"
description = "N clients buy the last unit of one item at the same time"

# Fresh fixtures per run. Columns of the first row returned become {{variables}}.
[[setup]]
sql = """
insert into items (name, stock) values ('goblin-' || {{seed}}, 1)
returning id as item_id
"""

[[actor]]
name = "buyer"
count = 4

[[actor.step]]
http = { method = "POST", path = "/buy", json = { item_id = "{{item_id|int}}", buyer = "{{actor}}-{{i}}" } }

# Any row returned is a violation.
[[invariant]]
name = "no_oversell"
sql = """
select i.id, i.stock, count(o.*) as orders
from items i left join orders o on o.item_id = i.id
where i.id = {{item_id|int}}
group by i.id, i.stock
having count(o.*) > 1 or i.stock < 0
"""

# Or check what clients saw, no database needed:
[[invariant]]
name = "one_winner"
responses = { actor = "buyer", status = "2xx", max = 1 }

[steer]
strategy = "auto"  # auto | defer_writes | random | pct | off
depth = 2          # pct: ordering constraints the bug needs; 2 covers most check-then-act races

# [faults]
# latency_ms = [0, 50]
# lost_commit_probability = 0.1
"#;

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pg_urls() {
        let p = parse_pg_url("postgresql://u:p@db.local:6543/shop?sslmode=disable").unwrap();
        assert_eq!(p.host, "db.local");
        assert_eq!(p.port, 6543);
        assert_eq!(
            format!("{}127.0.0.1:15432{}", p.prefix, p.suffix),
            "postgresql://u:p@127.0.0.1:15432/shop?sslmode=disable"
        );
        let q = parse_pg_url("postgres://localhost/x").unwrap();
        assert_eq!(q.port, 5432);
        assert!(parse_pg_url("mysql://x").is_none());
    }
}
