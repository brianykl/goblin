//! `{{var}}` templating for scenario strings and JSON bodies.
//!
//! Variables are strings. In a JSON body, a string that is exactly one placeholder may use a
//! filter to produce a typed value: `"{{qty|int}}"`, `|float`, `|bool`, `|json`.

use anyhow::{Result, anyhow, bail};
use serde_json::Value;
use std::collections::BTreeMap;

pub type Vars = BTreeMap<String, String>;

/// (start, end, variable name, filter) for each `{{...}}` in a string.
type Placeholder = (usize, usize, String, Option<String>);

fn placeholders(s: &str) -> Result<Vec<Placeholder>> {
    let mut out = vec![];
    let mut at = 0;
    while let Some(i) = s[at..].find("{{") {
        let start = at + i;
        let end = s[start..]
            .find("}}")
            .ok_or_else(|| anyhow!("unterminated {{{{ in {s:?}"))?
            + start;
        let inner = s[start + 2..end].trim();
        let (name, filter) = match inner.split_once('|') {
            Some((n, f)) => (n.trim().to_string(), Some(f.trim().to_string())),
            None => (inner.to_string(), None),
        };
        out.push((start, end + 2, name, filter));
        at = end + 2;
    }
    Ok(out)
}

fn lookup<'a>(vars: &'a Vars, name: &str) -> Result<&'a str> {
    vars.get(name).map(String::as_str).ok_or_else(|| {
        let known: Vec<&String> = vars.keys().collect();
        anyhow!("unknown template variable {{{{{name}}}}} (known: {known:?})")
    })
}

/// Render placeholders as plain text (filters are ignored).
pub fn render(s: &str, vars: &Vars) -> Result<String> {
    let ph = placeholders(s)?;
    if ph.is_empty() {
        return Ok(s.to_string());
    }
    let mut out = String::with_capacity(s.len());
    let mut last = 0;
    for (start, end, name, _) in ph {
        out.push_str(&s[last..start]);
        out.push_str(lookup(vars, &name)?);
        last = end;
    }
    out.push_str(&s[last..]);
    Ok(out)
}

/// Render placeholders for use inside SQL: values are quoted as SQL string literals unless
/// the placeholder uses `|raw` or `|int`.
pub fn render_sql(s: &str, vars: &Vars) -> Result<String> {
    let ph = placeholders(s)?;
    let mut out = String::with_capacity(s.len());
    let mut last = 0;
    for (start, end, name, filter) in ph {
        out.push_str(&s[last..start]);
        let v = lookup(vars, &name)?;
        match filter.as_deref() {
            Some("raw") => out.push_str(v),
            Some("int") => {
                let n: i64 = v
                    .trim()
                    .parse()
                    .map_err(|_| anyhow!("{{{{{name}|int}}}}: {v:?} is not an integer"))?;
                out.push_str(&n.to_string());
            }
            None | Some("str") => {
                out.push('\'');
                out.push_str(&v.replace('\'', "''"));
                out.push('\'');
            }
            Some(f) => {
                bail!("unknown SQL filter |{f} (use |raw, |int or none for a quoted string)")
            }
        }
        last = end;
    }
    out.push_str(&s[last..]);
    Ok(out)
}

/// Render a JSON value recursively.
pub fn render_json(v: &Value, vars: &Vars) -> Result<Value> {
    Ok(match v {
        Value::String(s) => {
            let ph = placeholders(s)?;
            if ph.len() == 1 && ph[0].0 == 0 && ph[0].1 == s.len() {
                let (_, _, name, filter) = &ph[0];
                let raw = lookup(vars, name)?;
                match filter.as_deref() {
                    None | Some("str") => Value::String(raw.to_string()),
                    Some("int") => {
                        Value::from(raw.trim().parse::<i64>().map_err(|_| {
                            anyhow!("{{{{{name}|int}}}}: {raw:?} is not an integer")
                        })?)
                    }
                    Some("float") => {
                        Value::from(raw.trim().parse::<f64>().map_err(|_| {
                            anyhow!("{{{{{name}|float}}}}: {raw:?} is not a number")
                        })?)
                    }
                    Some("bool") => Value::Bool(matches!(raw.trim(), "true" | "t" | "1" | "yes")),
                    Some("json") => serde_json::from_str(raw)
                        .map_err(|e| anyhow!("{{{{{name}|json}}}}: {e}"))?,
                    Some(f) => bail!("unknown filter |{f} (use int, float, bool, json, str)"),
                }
            } else {
                Value::String(render(s, vars)?)
            }
        }
        Value::Array(a) => Value::Array(
            a.iter()
                .map(|x| render_json(x, vars))
                .collect::<Result<_>>()?,
        ),
        Value::Object(o) => {
            let mut m = serde_json::Map::new();
            for (k, x) in o {
                m.insert(render(k, vars)?, render_json(x, vars)?);
            }
            Value::Object(m)
        }
        other => other.clone(),
    })
}

/// Turn a JSON value into a variable string (strings unquoted, everything else as JSON).
pub fn value_to_var(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => String::new(),
        other => other.to_string(),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn vars() -> Vars {
        let mut v = Vars::new();
        v.insert("id".into(), "42".into());
        v.insert("name".into(), "o'brien".into());
        v
    }

    #[test]
    fn text() {
        assert_eq!(
            render("/items/{{id}}/buy", &vars()).unwrap(),
            "/items/42/buy"
        );
        assert!(render("{{nope}}", &vars()).is_err());
    }

    #[test]
    fn sql_quoting() {
        assert_eq!(
            render_sql("where n = {{name}} and id = {{id|int}}", &vars()).unwrap(),
            "where n = 'o''brien' and id = 42"
        );
        assert!(render_sql("{{name|int}}", &vars()).is_err());
    }

    #[test]
    fn json_typed() {
        let v = json!({"item": "{{id|int}}", "label": "item-{{id}}", "who": "{{name}}", "n": 3});
        let r = render_json(&v, &vars()).unwrap();
        assert_eq!(
            r,
            json!({"item": 42, "label": "item-42", "who": "o'brien", "n": 3})
        );
    }
}
