//! Direct database access for setup hooks and invariants (never through the proxy).

use anyhow::{Context, Result};
use std::collections::BTreeMap;
use std::time::Duration;
use tokio_postgres::{NoTls, SimpleQueryMessage};

pub type Row = BTreeMap<String, String>;

pub struct Db {
    client: tokio_postgres::Client,
}

impl Db {
    pub async fn connect(url: &str) -> Result<Self> {
        let fut = tokio_postgres::connect(url, NoTls);
        let (client, connection) = tokio::time::timeout(Duration::from_secs(10), fut)
            .await
            .context("timed out connecting to the database (db.url)")?
            .with_context(|| format!("connecting to the database at {}", redact(url)))?;
        tokio::spawn(async move {
            let _ = connection.await;
        });
        Ok(Self { client })
    }

    /// Run one or more statements (simple protocol). Returns the rows of the last statement
    /// that produced rows, as text.
    pub async fn query(&self, sql: &str) -> Result<Vec<Row>> {
        let msgs = self.client.simple_query(sql).await?;
        let mut sets: Vec<Vec<Row>> = vec![];
        let mut cur: Vec<Row> = vec![];
        let mut in_set = false;
        for m in msgs {
            match m {
                SimpleQueryMessage::RowDescription(_) => {
                    in_set = true;
                    cur = vec![];
                }
                SimpleQueryMessage::Row(r) => {
                    in_set = true;
                    let mut row = Row::new();
                    for (i, c) in r.columns().iter().enumerate() {
                        row.insert(c.name().to_string(), r.get(i).unwrap_or("").to_string());
                    }
                    cur.push(row);
                }
                SimpleQueryMessage::CommandComplete(_) if in_set => {
                    sets.push(std::mem::take(&mut cur));
                    in_set = false;
                }
                _ => {}
            }
        }
        if in_set {
            sets.push(cur);
        }
        Ok(sets.pop().unwrap_or_default())
    }
}

/// Hide the password in a connection URL for messages.
pub fn redact(url: &str) -> String {
    if let Some((scheme, rest)) = url.split_once("://")
        && let Some((creds, host)) = rest.split_once('@')
    {
        let user = creds.split(':').next().unwrap_or("");
        return format!("{scheme}://{user}:***@{host}");
    }
    url.to_string()
}

#[cfg(test)]
mod tests {
    #[test]
    fn redacts() {
        assert_eq!(
            super::redact("postgres://u:secret@h:5432/db"),
            "postgres://u:***@h:5432/db"
        );
        assert_eq!(super::redact("host=x"), "host=x");
    }
}
