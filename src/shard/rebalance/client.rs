//! Peer SQL admin client for the shard rebalancer.
//!
//! Connects to peer shard primaries either:
//! - Over their local Unix admin socket (`crate::admin::client::AdminClient`, authenticated
//!   by OS peer credentials as `BOOTSTRAP_SUPERUSER`), when `sql_addr` names a socket path
//!   or `unix:...`, OR
//! - Over PostgreSQL wire with TLS + password (`Listener::Tls`), when `sql_addr` names a
//!   `tls://role:password@host:port` or `host:port` endpoint.

use std::io::{Read, Write};
use std::net::TcpStream;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use crate::admin::client::{AdminClient, AdminRows};
use crate::admin::socket::default_socket_path;
use crate::admin::BOOTSTRAP_SUPERUSER;
use crate::protocol::tls_provider::{load_ca_certs, pq_capable_provider};
use crate::replication::physical_tls::endpoint_host;
use crate::storage::StorageEngine;
use crate::{Error, Result};

const REBALANCE_SQL_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_WIRE_MESSAGE: usize = 16 * 1024 * 1024;

/// Run a single admin SQL query against a peer primary named by `sql_addr`.
pub fn query_peer_sql(engine: &StorageEngine, sql_addr: &str, sql: &str) -> Result<AdminRows> {
    let trimmed = sql_addr.trim();
    if trimmed.is_empty() {
        return Err(Error::config("peer sql_addr is empty"));
    }

    if let Some(sock_path) = resolve_unix_socket_addr(trimmed) {
        #[cfg(unix)]
        {
            let mut client = AdminClient::connect_with_timeout(&sock_path, BOOTSTRAP_SUPERUSER, REBALANCE_SQL_TIMEOUT)
                .map_err(|e| Error::io(format!("peer admin socket {}: {e}", sock_path.display())))?;
            client
                .set_read_timeout(Some(REBALANCE_SQL_TIMEOUT))
                .map_err(|e| Error::io(format!("peer admin timeout {}: {e}", sock_path.display())))?;
            return client
                .simple_query(sql)
                .map_err(|e| Error::query_execution(format!("peer {} SQL error: {e}", sock_path.display())));
        }
        #[cfg(not(unix))]
        {
            let _ = sock_path;
            return Err(Error::config("Unix admin socket peers require a Unix platform"));
        }
    }

    query_remote_tls_pg(engine, trimmed, sql)
}

fn resolve_unix_socket_addr(addr: &str) -> Option<PathBuf> {
    if let Some(("unix", rest)) = addr.split_once(':') {
        let p = Path::new(rest.trim());
        if p.is_dir() {
            return Some(default_socket_path(p));
        }
        return Some(p.to_path_buf());
    }
    let has_sock_ext = Path::new(addr)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("sock"));
    if addr.starts_with('/') || addr.starts_with("./") || addr.starts_with("../") || has_sock_ext {
        let p = Path::new(addr);
        if p.is_dir() {
            return Some(default_socket_path(p));
        }
        return Some(p.to_path_buf());
    }
    None
}

struct ParsedRemotePg {
    role: String,
    password: Option<String>,
    host_port: String,
}

fn parse_remote_pg(raw: &str) -> ParsedRemotePg {
    let rest = raw
        .strip_prefix("tls://")
        .or_else(|| raw.strip_prefix("postgresql://"))
        .or_else(|| raw.strip_prefix("postgres://"))
        .unwrap_or(raw);
    if let Some((creds, hp)) = rest.rsplit_once('@') {
        let (role, pass) = match creds.split_once(':') {
            Some((u, p)) => (u.to_string(), Some(p.to_string())),
            None => (creds.to_string(), None),
        };
        ParsedRemotePg {
            role: if role.is_empty() {
                BOOTSTRAP_SUPERUSER.to_string()
            } else {
                role
            },
            password: pass,
            host_port: hp.to_string(),
        }
    } else {
        ParsedRemotePg {
            role: BOOTSTRAP_SUPERUSER.to_string(),
            password: None,
            host_port: rest.to_string(),
        }
    }
}

fn query_remote_tls_pg(engine: &StorageEngine, raw_addr: &str, sql: &str) -> Result<AdminRows> {
    let parsed = parse_remote_pg(raw_addr);
    let mut tcp = TcpStream::connect(&parsed.host_port)
        .map_err(|e| Error::io(format!("failed to connect to peer SQL {}: {e}", parsed.host_port)))?;
    let _ = tcp.set_nodelay(true);
    tcp.set_read_timeout(Some(REBALANCE_SQL_TIMEOUT))
        .map_err(|e| Error::io(e.to_string()))?;
    tcp.set_write_timeout(Some(REBALANCE_SQL_TIMEOUT))
        .map_err(|e| Error::io(e.to_string()))?;

    // PostgreSQL SSLRequest: length=8, code=80877103 (`0x04d2162f`)
    let mut ssl_req = Vec::with_capacity(8);
    ssl_req.extend_from_slice(&8_i32.to_be_bytes());
    ssl_req.extend_from_slice(&80_877_103_i32.to_be_bytes());
    tcp.write_all(&ssl_req).map_err(|e| Error::io(e.to_string()))?;
    let mut ssl_reply = [0u8; 1];
    tcp.read_exact(&mut ssl_reply)
        .map_err(|e| Error::io(format!("SSLRequest reply failed: {e}")))?;

    if ssl_reply == *b"S" {
        let ca_opt = engine.shard_state().move_tls_ca_path.read().clone();
        let mut roots = rustls::RootCertStore::empty();
        if let Some(ref ca_path) = ca_opt {
            for cert in load_ca_certs(ca_path, "rebalancer TLS")? {
                roots
                    .add(cert)
                    .map_err(|e| Error::config(format!("rebalancer TLS CA error: {e}")))?;
            }
        }
        let provider = pq_capable_provider(true);
        let client_cfg = rustls::ClientConfig::builder_with_provider(provider)
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::config(format!("rebalancer TLS versions: {e}")))?
            .with_root_certificates(roots)
            .with_no_client_auth();
        let server_name = rustls::pki_types::ServerName::try_from(endpoint_host(&parsed.host_port).to_string())
            .map_err(|_| Error::config(format!("invalid TLS server name in {}", parsed.host_port)))?;
        let conn = rustls::ClientConnection::new(Arc::new(client_cfg), server_name)
            .map_err(|e| Error::io(format!("TLS client init failed: {e}")))?;
        let mut tls_stream = rustls::StreamOwned::new(conn, tcp);
        run_pg_simple_session(&mut tls_stream, &parsed.role, parsed.password.as_deref(), sql)
    } else {
        run_pg_simple_session(&mut tcp, &parsed.role, parsed.password.as_deref(), sql)
    }
}

fn run_pg_simple_session<S: Read + Write>(
    stream: &mut S,
    role: &str,
    password: Option<&str>,
    sql: &str,
) -> Result<AdminRows> {
    let mut startup = Vec::new();
    startup.extend_from_slice(&196_608_i32.to_be_bytes());
    for (k, v) in [
        ("user", role),
        ("database", "postgres"),
        ("application_name", "helios-rebalancer"),
    ] {
        startup.extend_from_slice(k.as_bytes());
        startup.push(0);
        startup.extend_from_slice(v.as_bytes());
        startup.push(0);
    }
    startup.push(0);
    let startup_len = (startup.len() as i32) + 4;
    let mut frame = startup_len.to_be_bytes().to_vec();
    frame.extend_from_slice(&startup);
    stream.write_all(&frame).map_err(|e| Error::io(e.to_string()))?;

    loop {
        let (kind, body) = read_pg_msg(stream)?;
        let mut slice = body.as_slice();
        match kind {
            b'R' => match take_i32(&mut slice) {
                Some(0) => {}
                Some(3) => {
                    let Some(pw) = password else {
                        return Err(Error::config("peer requested cleartext password, none configured"));
                    };
                    let mut pmsg = vec![b'p'];
                    let plen = (pw.len() as i32) + 5;
                    pmsg.extend_from_slice(&plen.to_be_bytes());
                    pmsg.extend_from_slice(pw.as_bytes());
                    pmsg.push(0);
                    stream.write_all(&pmsg).map_err(|e| Error::io(e.to_string()))?;
                }
                Some(code) => {
                    return Err(Error::config(format!(
                        "unsupported authentication method {code} on peer SQL connection"
                    )));
                }
                None => return Err(Error::io("malformed Authentication message")),
            },
            b'E' => return Err(decode_pg_error(slice)),
            b'Z' => break,
            _ => {}
        }
    }

    let qlen = (sql.len() as i32) + 5;
    let mut qmsg = vec![b'Q'];
    qmsg.extend_from_slice(&qlen.to_be_bytes());
    qmsg.extend_from_slice(sql.as_bytes());
    qmsg.push(0);
    stream.write_all(&qmsg).map_err(|e| Error::io(e.to_string()))?;

    let mut rows = AdminRows::default();
    let mut err_seen: Option<Error> = None;
    loop {
        let (kind, body) = read_pg_msg(stream)?;
        let mut slice = body.as_slice();
        match kind {
            b'T' => {
                let count = take_i16(&mut slice).ok_or_else(|| Error::io("malformed RowDescription"))?;
                for _ in 0..count {
                    let name = take_cstring(&mut slice).ok_or_else(|| Error::io("malformed column name"))?;
                    take_bytes(&mut slice, 6).ok_or_else(|| Error::io("malformed RowDescription"))?;
                    let oid = take_i32(&mut slice).ok_or_else(|| Error::io("malformed type oid"))?;
                    take_bytes(&mut slice, 8).ok_or_else(|| Error::io("malformed RowDescription"))?;
                    rows.columns.push(name);
                    rows.types.push(u32::from_ne_bytes(oid.to_ne_bytes()));
                }
            }
            b'D' => {
                let count = take_i16(&mut slice).ok_or_else(|| Error::io("malformed DataRow"))?;
                let mut r = Vec::new();
                for _ in 0..count {
                    let flen = take_i32(&mut slice).ok_or_else(|| Error::io("malformed field len"))?;
                    if let Ok(n) = usize::try_from(flen) {
                        let data = take_bytes(&mut slice, n).ok_or_else(|| Error::io("truncated field"))?;
                        r.push(Some(String::from_utf8_lossy(data).into_owned()));
                    } else {
                        r.push(None);
                    }
                }
                rows.rows.push(r);
            }
            b'C' => rows.tag = take_cstring(&mut slice),
            b'E' => err_seen = Some(decode_pg_error(slice)),
            b'Z' => {
                let _ = stream.write_all(&[b'X', 0, 0, 0, 4]);
                return match err_seen {
                    Some(e) => Err(e),
                    None => Ok(rows),
                };
            }
            _ => {}
        }
    }
}

fn read_pg_msg<S: Read>(stream: &mut S) -> Result<(u8, Vec<u8>)> {
    let mut hdr = [0u8; 5];
    stream
        .read_exact(&mut hdr)
        .map_err(|e| Error::io(format!("peer wire read failed: {e}")))?;
    let [kind, a, b, c, d] = hdr;
    let len = usize::try_from(i32::from_be_bytes([a, b, c, d]))
        .ok()
        .and_then(|n| n.checked_sub(4))
        .filter(|&n| n <= MAX_WIRE_MESSAGE)
        .ok_or_else(|| Error::io("invalid PostgreSQL frame length from peer"))?;
    let mut body = vec![0u8; len];
    stream
        .read_exact(&mut body)
        .map_err(|e| Error::io(format!("peer wire payload read failed: {e}")))?;
    Ok((kind, body))
}

fn take_bytes<'a>(buf: &mut &'a [u8], count: usize) -> Option<&'a [u8]> {
    let all = *buf;
    let head = all.get(..count)?;
    *buf = all.get(count..)?;
    Some(head)
}

fn take_i16(buf: &mut &[u8]) -> Option<i16> {
    take_bytes(buf, 2)
        .and_then(|b| <[u8; 2]>::try_from(b).ok())
        .map(i16::from_be_bytes)
}

fn take_i32(buf: &mut &[u8]) -> Option<i32> {
    take_bytes(buf, 4)
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(i32::from_be_bytes)
}

fn take_cstring(buf: &mut &[u8]) -> Option<String> {
    let all = *buf;
    let pos = all.iter().position(|&b| b == 0)?;
    let s = String::from_utf8_lossy(all.get(..pos)?).into_owned();
    *buf = all.get(pos + 1..)?;
    Some(s)
}

fn decode_pg_error(mut slice: &[u8]) -> Error {
    let mut code = String::from("55000");
    let mut msg = String::from("remote peer error");
    while let Some((&tag, rest)) = slice.split_first() {
        if tag == 0 {
            break;
        }
        slice = rest;
        let Some(val) = take_cstring(&mut slice) else {
            break;
        };
        match tag {
            b'C' => code = val,
            b'M' => msg = val,
            _ => {}
        }
    }
    Error::sql_state(code, msg)
}
