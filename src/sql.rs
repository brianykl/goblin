//! Everything goblin knows about SQL text: a few keyword checks, kept in one place.
//!
//! goblin never parses SQL. Steering and reports only need coarse answers ("could this
//! change data or take a lock?", "does this end a transaction?"), and a wrong answer only
//! makes a schedule less interesting; it never breaks the app. Splitting on `;` is a
//! heuristic too: a semicolon inside a string literal can split a statement in two.

/// What a step (one or more statements the app waits on together) does to shared state.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct Effects {
    /// Changes data or takes row locks (`INSERT`, `UPDATE`, `SELECT … FOR UPDATE`, DDL…).
    pub writes: bool,
    /// Commits a transaction (`COMMIT` / `END`).
    pub commits: bool,
}

impl Effects {
    pub fn of(sql: &str) -> Self {
        let mut fx = Effects::default();
        for stmt in sql.split(';') {
            match first_word(stmt).as_str() {
                "" => {}
                "commit" | "end" => fx.commits = true,
                _ => fx.writes |= writes(stmt),
            }
        }
        fx
    }

    pub fn merge(self, other: Effects) -> Effects {
        Effects {
            writes: self.writes || other.writes,
            commits: self.commits || other.commits,
        }
    }
}

/// The leading keyword, lowercased (`"  (SELECT 1"` → `"select"`).
pub fn first_word(stmt: &str) -> String {
    stmt.trim_start_matches(|c: char| c.is_whitespace() || c == '(')
        .chars()
        .take_while(|c| c.is_ascii_alphabetic())
        .collect::<String>()
        .to_ascii_lowercase()
}

/// Does this single statement change data or take locks?
fn writes(stmt: &str) -> bool {
    match first_word(stmt).as_str() {
        "begin" | "start" | "show" | "set" | "reset" | "explain" | "values" | "rollback"
        | "abort" | "savepoint" | "release" | "prepare" | "deallocate" | "discard" | "fetch"
        | "close" | "listen" | "unlisten" => false,
        "select" | "with" | "table" => {
            let s = stmt.to_ascii_lowercase();
            [
                " for update",
                " for no key update",
                " for share",
                " for key share",
                "insert ",
                "update ",
                "delete ",
                "nextval(",
                "pg_advisory",
            ]
            .iter()
            .any(|k| s.contains(k))
        }
        _ => true,
    }
}

pub fn is_tx_control(stmt: &str) -> bool {
    matches!(
        first_word(stmt).as_str(),
        "begin" | "start" | "commit" | "end" | "rollback" | "abort"
    )
}

pub fn is_tx_end(stmt: &str) -> bool {
    matches!(
        first_word(stmt).as_str(),
        "commit" | "end" | "rollback" | "abort"
    )
}

/// Driver and pool chatter that never matters to a race (type lookups, health checks).
pub fn is_noise(stmt: &str) -> bool {
    let s = stmt.trim().to_ascii_lowercase();
    s.is_empty()
        || s == "select 1"
        || matches!(
            first_word(&s).as_str(),
            "set" | "show" | "discard" | "reset" | "deallocate"
        )
        || s.contains("pg_catalog")
        || s.contains("information_schema")
        || s.contains("from pg_type")
        || s.contains("typname")
}

/// Collapse whitespace and truncate to `max` characters, for reports.
pub fn compact(sql: &str, max: usize) -> String {
    let words: Vec<&str> = sql.split_whitespace().collect();
    let out = words.join(" ");
    if out.chars().count() > max {
        let cut: String = out.chars().take(max).collect();
        format!("{cut}…")
    } else {
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn fx(sql: &str) -> (bool, bool) {
        let e = Effects::of(sql);
        (e.writes, e.commits)
    }

    #[test]
    fn reads_and_writes() {
        assert_eq!(fx("select stock from items where id = $1"), (false, false));
        assert_eq!(fx(""), (false, false));
        assert_eq!(fx("BEGIN"), (false, false));
        assert_eq!(
            fx("select * from items where id = 1 for update"),
            (true, false)
        );
        assert_eq!(fx("update items set stock = stock - 1"), (true, false));
        assert_eq!(fx("insert into orders values (1)"), (true, false));
        assert_eq!(
            fx("with x as (delete from t returning *) select * from x"),
            (true, false)
        );
    }

    #[test]
    fn commits_are_not_writes_by_themselves() {
        assert_eq!(fx("COMMIT"), (false, true));
        assert_eq!(fx("  commit;"), (false, true));
        assert_eq!(fx("END"), (false, true));
        assert_eq!(fx("ROLLBACK"), (false, false));
        assert_eq!(fx("select committed_at from t"), (false, false));
    }

    #[test]
    fn every_statement_of_a_batch_counts() {
        // A batch is classified by all of its statements, not its first word.
        assert_eq!(fx("begin; insert into t values (1); commit"), (true, true));
        assert_eq!(fx("begin; select 1"), (false, false));
    }

    #[test]
    fn long_locking_selects_are_writes() {
        let long = format!(
            "select {} from t where id = 1 for update",
            "x, ".repeat(100)
        );
        assert_eq!(fx(&long), (true, false));
    }

    #[test]
    fn transaction_control_and_noise() {
        assert!(is_tx_control("begin"));
        assert!(is_tx_end("rollback"));
        assert!(!is_tx_end("begin"));
        assert!(is_noise("SET search_path TO x"));
        assert!(is_noise("select typname from pg_type"));
        assert!(!is_noise("select * from items"));
    }

    #[test]
    fn compacting() {
        assert_eq!(compact("select  *\n  from t", 100), "select * from t");
        assert_eq!(compact("abcdef", 3), "abc…");
    }
}
