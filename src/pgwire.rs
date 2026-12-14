//! Just enough of the Postgres wire protocol to find statement boundaries.
//!
//! goblin never interprets query results. It only needs to know:
//! - where each frontend message starts and ends,
//! - which messages end a "step" (a unit the app waits on: `Query`, `Sync`, `Flush`),
//! - the SQL text of a step (from `Query` / `Parse`, or a `Bind` of a named statement),
//! - when the server finished a step (`ReadyForQuery`) and the transaction status it reports.
//!
//! Reference: <https://www.postgresql.org/docs/current/protocol-message-formats.html>

use anyhow::{Result, bail};
use bytes::{Bytes, BytesMut};

/// Protocol codes carried by untyped startup-phase messages.
pub const SSL_REQUEST: u32 = 80877103;
pub const GSSENC_REQUEST: u32 = 80877104;
pub const CANCEL_REQUEST: u32 = 80877102;

const MAX_FRAME: usize = 1 << 30;

/// One complete protocol message, with its header, exactly as it arrived.
#[derive(Debug, Clone)]
pub struct Frame {
    /// Message type byte. `None` for untyped startup-phase messages.
    pub tag: Option<u8>,
    pub raw: Bytes,
}

impl Frame {
    /// The message body after the header.
    pub fn body(&self) -> &[u8] {
        match self.tag {
            Some(_) => &self.raw[5..],
            None => &self.raw[4..],
        }
    }

    /// For untyped messages: the 4-byte protocol/request code.
    pub fn startup_code(&self) -> Option<u32> {
        if self.tag.is_none() && self.raw.len() >= 8 {
            Some(u32::from_be_bytes(self.raw[4..8].try_into().unwrap()))
        } else {
            None
        }
    }
}

/// Parse one typed message (`tag`, `len`, body) from the front of `buf`.
pub fn take_typed(buf: &mut BytesMut) -> Result<Option<Frame>> {
    if buf.len() < 5 {
        return Ok(None);
    }
    let len = u32::from_be_bytes(buf[1..5].try_into().unwrap()) as usize;
    if !(4..=MAX_FRAME).contains(&len) {
        bail!(
            "invalid postgres message length {len} for tag {:?}",
            buf[0] as char
        );
    }
    let total = len + 1;
    if buf.len() < total {
        return Ok(None);
    }
    let tag = buf[0];
    let raw = buf.split_to(total).freeze();
    Ok(Some(Frame {
        tag: Some(tag),
        raw,
    }))
}

/// Parse one untyped startup-phase message (`len`, body) from the front of `buf`.
pub fn take_untyped(buf: &mut BytesMut) -> Result<Option<Frame>> {
    if buf.len() < 4 {
        return Ok(None);
    }
    let len = u32::from_be_bytes(buf[0..4].try_into().unwrap()) as usize;
    if !(8..=MAX_FRAME).contains(&len) {
        bail!("invalid postgres startup message length {len}");
    }
    if buf.len() < len {
        return Ok(None);
    }
    let raw = buf.split_to(len).freeze();
    Ok(Some(Frame { tag: None, raw }))
}

/// Read a NUL-terminated string starting at `at`. Returns the string and the offset after the NUL.
fn cstr(body: &[u8], at: usize) -> Option<(String, usize)> {
    let rest = body.get(at..)?;
    let end = rest.iter().position(|&b| b == 0)?;
    Some((
        String::from_utf8_lossy(&rest[..end]).into_owned(),
        at + end + 1,
    ))
}

/// `Query` ('Q'): the SQL string.
pub fn query_sql(f: &Frame) -> Option<String> {
    cstr(f.body(), 0).map(|(s, _)| s)
}

/// `Parse` ('P'): (statement name, SQL).
pub fn parse_stmt(f: &Frame) -> Option<(String, String)> {
    let (name, at) = cstr(f.body(), 0)?;
    let (sql, _) = cstr(f.body(), at)?;
    Some((name, sql))
}

/// `Bind` ('B'): (portal name, statement name).
pub fn bind_stmt(f: &Frame) -> Option<(String, String)> {
    let (portal, at) = cstr(f.body(), 0)?;
    let (stmt, _) = cstr(f.body(), at)?;
    Some((portal, stmt))
}

/// `ReadyForQuery` ('Z'): transaction status byte: `I` idle, `T` in transaction, `E` failed transaction.
pub fn ready_status(f: &Frame) -> Option<u8> {
    f.body().first().copied()
}

/// The single-byte answer a server gives to an `SSLRequest` or `GSSENCRequest` it refuses.
pub const REFUSE_ENCRYPTION: &[u8] = b"N";

/// Does this query commit a transaction? Checks every `;`-separated statement, since a
/// simple query may carry several (`begin; ...; commit`). Used for the lost-commit fault.
pub fn is_commit(sql: &str) -> bool {
    sql.split(';').any(|stmt| {
        let s = stmt.trim_start().trim_start_matches('(');
        let word: String = s.chars().take_while(|c| c.is_ascii_alphabetic()).collect();
        word.eq_ignore_ascii_case("commit") || word.eq_ignore_ascii_case("end")
    })
}

/// Collapse whitespace and truncate, for reports.
pub fn compact_sql(sql: &str, max: usize) -> String {
    let mut out = String::with_capacity(sql.len().min(max + 3));
    let mut last_space = true;
    for c in sql.chars() {
        if c.is_whitespace() {
            if !last_space {
                out.push(' ');
                last_space = true;
            }
        } else {
            out.push(c);
            last_space = false;
        }
    }
    let out = out.trim_end().to_string();
    if out.chars().count() > max {
        let cut: String = out.chars().take(max).collect();
        format!("{cut}…")
    } else {
        out
    }
}

/// Build a typed message (tests).
#[cfg(test)]
pub fn build_typed(tag: u8, body: &[u8]) -> Bytes {
    let mut out = BytesMut::with_capacity(body.len() + 5);
    out.extend_from_slice(&[tag]);
    out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
    out.extend_from_slice(body);
    out.freeze()
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cstrs(parts: &[&str]) -> Vec<u8> {
        let mut v = Vec::new();
        for p in parts {
            v.extend_from_slice(p.as_bytes());
            v.push(0);
        }
        v
    }

    #[test]
    fn typed_frames_split_across_reads() {
        let q = build_typed(b'Q', &cstrs(&["select 1"]));
        let s = build_typed(b'S', &[]);
        let mut all = BytesMut::new();
        all.extend_from_slice(&q);
        all.extend_from_slice(&s);
        // Feed one byte at a time.
        let mut buf = BytesMut::new();
        let mut frames = vec![];
        for b in all.iter() {
            buf.extend_from_slice(&[*b]);
            while let Some(f) = take_typed(&mut buf).unwrap() {
                frames.push(f);
            }
        }
        assert_eq!(frames.len(), 2);
        assert_eq!(query_sql(&frames[0]).unwrap(), "select 1");
        assert_eq!(frames[1].tag, Some(b'S'));
        assert!(buf.is_empty());
    }

    fn frame(b: Bytes) -> Frame {
        take_typed(&mut BytesMut::from(&b[..])).unwrap().unwrap()
    }

    #[test]
    fn parse_and_bind_names() {
        let p = frame(build_typed(
            b'P',
            &[cstrs(&["s1", "select $1"]), vec![0, 0]].concat(),
        ));
        assert_eq!(parse_stmt(&p).unwrap(), ("s1".into(), "select $1".into()));
        let b = frame(build_typed(
            b'B',
            &[cstrs(&["", "s1"]), vec![0, 0, 0, 0, 0, 0]].concat(),
        ));
        assert_eq!(bind_stmt(&b).unwrap(), ("".into(), "s1".into()));
    }

    #[test]
    fn startup_codes() {
        let mut buf = BytesMut::new();
        buf.extend_from_slice(&8u32.to_be_bytes());
        buf.extend_from_slice(&SSL_REQUEST.to_be_bytes());
        let f = take_untyped(&mut buf).unwrap().unwrap();
        assert_eq!(f.startup_code(), Some(SSL_REQUEST));
    }

    #[test]
    fn rejects_garbage_length() {
        let mut buf = BytesMut::from(&[b'Q', 0, 0, 0, 1][..]);
        assert!(take_typed(&mut buf).is_err());
    }

    #[test]
    fn commit_detection() {
        assert!(is_commit("COMMIT"));
        assert!(is_commit("  commit;"));
        assert!(is_commit("END"));
        assert!(!is_commit("committed_at = now()"));
        assert!(!is_commit("select 1"));
        assert!(is_commit("begin; insert into t values (1); commit"));
    }

    #[test]
    fn compacting() {
        assert_eq!(compact_sql("select  *\n  from t", 100), "select * from t");
        assert_eq!(compact_sql("abcdef", 3), "abc…");
    }
}
