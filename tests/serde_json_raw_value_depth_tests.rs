//! Regression tests for RUSTSEC-2026-0650 (`serde_json` `RawValue` nesting depth bypass)
//! and non-`RawValue` JSON nesting limits at depths 127, 128, and 129.
#![allow(clippy::unwrap_used, clippy::expect_used)]

use std::io::{Read, Write};
use std::net::{TcpListener, TcpStream};
use std::process::{Child, Command, Stdio};
use std::time::{Duration, Instant};

use heliosdb_nano::EmbeddedDatabase;

fn nested_raw_value_payload(layers: usize) -> String {
    let mut nested = "1".to_string();
    for _ in 0..layers {
        let text = format!("{}{nested}{}", "[".repeat(120), "]".repeat(120))
            .replace('\\', "\\u005c")
            .replace('"', "\\u0022");
        nested = format!(r#"{{"$serde_json::private::RawValue":"{text}"}}"#);
    }
    nested
}

fn nested_array(depth: usize) -> String {
    format!("{}1{}", "[".repeat(depth), "]".repeat(depth))
}

fn nested_object(depth: usize) -> String {
    format!("{}1{}", "{\"a\":".repeat(depth), "}".repeat(depth))
}

fn free_port() -> u16 {
    TcpListener::bind("127.0.0.1:0")
        .expect("bind ephemeral port")
        .local_addr()
        .expect("local addr")
        .port()
}

struct ServerGuard {
    child: Child,
}

impl Drop for ServerGuard {
    fn drop(&mut self) {
        let _ = self.child.kill();
        let _ = self.child.wait();
    }
}

fn read_exact_buf(stream: &mut TcpStream, len: usize) -> std::io::Result<Vec<u8>> {
    let mut buf = vec![0u8; len];
    stream.read_exact(&mut buf)?;
    Ok(buf)
}

fn pg_connect(port: u16) -> std::io::Result<TcpStream> {
    let mut s = TcpStream::connect(("127.0.0.1", port))?;
    s.set_read_timeout(Some(Duration::from_secs(15)))?;
    s.set_write_timeout(Some(Duration::from_secs(15)))?;
    let params = b"user\0postgres\0database\0heliosdb\0\0";
    let mut msg = Vec::with_capacity(8 + params.len());
    msg.extend_from_slice(&((8 + params.len()) as u32).to_be_bytes());
    msg.extend_from_slice(&196608u32.to_be_bytes());
    msg.extend_from_slice(params);
    s.write_all(&msg)?;
    loop {
        let tag = read_exact_buf(&mut s, 1)?[0];
        let len = u32::from_be_bytes(read_exact_buf(&mut s, 4)?.try_into().unwrap()) as usize;
        let _body = read_exact_buf(&mut s, len - 4)?;
        if tag == b'E' {
            return Err(std::io::Error::other("pg connect error"));
        }
        if tag == b'Z' {
            return Ok(s);
        }
    }
}

fn pg_simple(s: &mut TcpStream, sql: &str) -> std::io::Result<Result<usize, String>> {
    let mut msg = Vec::with_capacity(6 + sql.len());
    msg.push(b'Q');
    msg.extend_from_slice(&((sql.len() + 5) as u32).to_be_bytes());
    msg.extend_from_slice(sql.as_bytes());
    msg.push(0);
    s.write_all(&msg)?;
    let mut rows = 0usize;
    let mut err: Option<String> = None;
    loop {
        let tag = read_exact_buf(s, 1)?[0];
        let len = u32::from_be_bytes(read_exact_buf(s, 4)?.try_into().unwrap()) as usize;
        let body = read_exact_buf(s, len - 4)?;
        if tag == b'D' {
            rows += 1;
        } else if tag == b'E' {
            err = Some(String::from_utf8_lossy(&body).into_owned());
        } else if tag == b'Z' {
            return Ok(match err {
                Some(e) => Err(e),
                None => Ok(rows),
            });
        }
    }
}

fn pg_extended_param(s: &mut TcpStream, sql: &str, param: &[u8]) -> std::io::Result<Result<(), String>> {
    // Parse
    let mut p = Vec::new();
    p.push(0); // unnamed stmt
    p.extend_from_slice(sql.as_bytes());
    p.push(0);
    p.extend_from_slice(&1u16.to_be_bytes());
    p.extend_from_slice(&0u32.to_be_bytes()); // unspecified OID
    s.write_all(&[b'P'])?;
    s.write_all(&((p.len() + 4) as u32).to_be_bytes())?;
    s.write_all(&p)?;

    // Bind
    let mut b = Vec::new();
    b.extend_from_slice(&[0, 0]); // unnamed portal, unnamed stmt
    b.extend_from_slice(&0u16.to_be_bytes()); // param format codes
    b.extend_from_slice(&1u16.to_be_bytes()); // 1 param
    b.extend_from_slice(&(param.len() as i32).to_be_bytes());
    b.extend_from_slice(param);
    b.extend_from_slice(&0u16.to_be_bytes()); // result format codes
    s.write_all(&[b'B'])?;
    s.write_all(&((b.len() + 4) as u32).to_be_bytes())?;
    s.write_all(&b)?;

    // Execute (portal="" + max_rows=0)
    s.write_all(&[b'E'])?;
    s.write_all(&9u32.to_be_bytes())?;
    s.write_all(&[0])?;
    s.write_all(&0u32.to_be_bytes())?;

    // Sync
    s.write_all(&[b'S'])?;
    s.write_all(&4u32.to_be_bytes())?;

    let mut err: Option<String> = None;
    loop {
        let tag = read_exact_buf(s, 1)?[0];
        let len = u32::from_be_bytes(read_exact_buf(s, 4)?.try_into().unwrap()) as usize;
        let body = read_exact_buf(s, len - 4)?;
        if tag == b'E' {
            err = Some(String::from_utf8_lossy(&body).into_owned());
        } else if tag == b'Z' {
            return Ok(match err {
                Some(e) => Err(e),
                None => Ok(()),
            });
        }
    }
}

fn pg_copy_in(s: &mut TcpStream, sql: &str, data: &[u8]) -> std::io::Result<Result<(), String>> {
    let mut msg = Vec::with_capacity(6 + sql.len());
    msg.push(b'Q');
    msg.extend_from_slice(&((sql.len() + 5) as u32).to_be_bytes());
    msg.extend_from_slice(sql.as_bytes());
    msg.push(0);
    s.write_all(&msg)?;
    loop {
        let tag = read_exact_buf(s, 1)?[0];
        let len = u32::from_be_bytes(read_exact_buf(s, 4)?.try_into().unwrap()) as usize;
        let body = read_exact_buf(s, len - 4)?;
        if tag == b'G' {
            break;
        }
        if tag == b'E' {
            return Ok(Err(String::from_utf8_lossy(&body).into_owned()));
        }
    }
    for chunk in data.chunks(65536) {
        s.write_all(&[b'd'])?;
        s.write_all(&((chunk.len() + 4) as u32).to_be_bytes())?;
        s.write_all(chunk)?;
    }
    s.write_all(&[b'c'])?;
    s.write_all(&4u32.to_be_bytes())?;
    let mut err: Option<String> = None;
    loop {
        let tag = read_exact_buf(s, 1)?[0];
        let len = u32::from_be_bytes(read_exact_buf(s, 4)?.try_into().unwrap()) as usize;
        let body = read_exact_buf(s, len - 4)?;
        if tag == b'E' {
            err = Some(String::from_utf8_lossy(&body).into_owned());
        } else if tag == b'Z' {
            return Ok(match err {
                Some(e) => Err(e),
                None => Ok(()),
            });
        }
    }
}

fn mysql_recv(s: &mut TcpStream) -> std::io::Result<(u8, Vec<u8>)> {
    let hdr = read_exact_buf(s, 4)?;
    let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
    Ok((hdr[3], read_exact_buf(s, len)?))
}

fn mysql_send(s: &mut TcpStream, seq: u8, payload: &[u8]) -> std::io::Result<()> {
    let len = payload.len();
    s.write_all(&[
        (len & 0xff) as u8,
        ((len >> 8) & 0xff) as u8,
        ((len >> 16) & 0xff) as u8,
        seq,
    ])?;
    s.write_all(payload)
}

fn mysql_connect(port: u16) -> std::io::Result<TcpStream> {
    let mut s = TcpStream::connect(("127.0.0.1", port))?;
    s.set_read_timeout(Some(Duration::from_secs(15)))?;
    s.set_write_timeout(Some(Duration::from_secs(15)))?;
    let (seq, _) = mysql_recv(&mut s)?;
    let caps: u32 = 0x0000_0200 | 0x0000_2000 | 0x0000_8000 | 0x0000_0008;
    let mut pkt = Vec::new();
    pkt.extend_from_slice(&caps.to_le_bytes());
    pkt.extend_from_slice(&16_777_216u32.to_le_bytes());
    pkt.push(45);
    pkt.extend_from_slice(&[0u8; 23]);
    pkt.extend_from_slice(b"root\0\0heliosdb\0");
    mysql_send(&mut s, seq.wrapping_add(1), &pkt)?;
    let (_, resp) = mysql_recv(&mut s)?;
    if resp.first() == Some(&0xff) {
        return Err(std::io::Error::other("mysql auth failed"));
    }
    Ok(s)
}

fn mysql_query(s: &mut TcpStream, sql: &str) -> std::io::Result<Result<Option<String>, String>> {
    let mut p = Vec::with_capacity(1 + sql.len());
    p.push(0x03);
    p.extend_from_slice(sql.as_bytes());
    mysql_send(s, 0, &p)?;
    let (_, pkt) = mysql_recv(s)?;
    match pkt.first().copied() {
        Some(0x00) => Ok(Ok(None)),
        Some(0xff) => Ok(Err(String::from_utf8_lossy(&pkt[3..]).into_owned())),
        Some(ncols) => {
            for _ in 0..ncols {
                let _ = mysql_recv(s)?;
            }
            let _ = mysql_recv(s)?; // EOF
            let mut first_val = None;
            loop {
                let (_, row) = mysql_recv(s)?;
                if row.first() == Some(&0xfe) && row.len() < 9 {
                    return Ok(Ok(first_val));
                }
                if row.first() == Some(&0xff) {
                    return Ok(Err(String::from_utf8_lossy(&row[3..]).into_owned()));
                }
                if first_val.is_none() && row.len() >= 2 && row[0] < 0xfb {
                    let n = row[0] as usize;
                    if row.len() >= 1 + n {
                        first_val = Some(String::from_utf8_lossy(&row[1..1 + n]).into_owned());
                    }
                }
            }
        }
        None => Err(std::io::Error::other("empty mysql packet")),
    }
}

fn http_post_raw(port: u16, path: &str, body: &str) -> std::io::Result<u16> {
    let mut s = TcpStream::connect(("127.0.0.1", port))?;
    s.set_read_timeout(Some(Duration::from_secs(15)))?;
    let req = format!(
        "POST {path} HTTP/1.1\r\nHost: 127.0.0.1:{port}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
        body.len()
    );
    s.write_all(req.as_bytes())?;
    let mut resp = String::new();
    s.read_to_string(&mut resp)?;
    let status = resp
        .lines()
        .next()
        .and_then(|l| l.split_whitespace().nth(1))
        .and_then(|c| c.parse::<u16>().ok())
        .unwrap_or(0);
    Ok(status)
}

#[test]
fn deeply_nested_raw_value_json_is_rejected_without_stack_overflow() {
    let payload = nested_raw_value_payload(150);
    assert!(serde_json::from_str::<serde_json::Value>(&payload).is_err());

    let db = EmbeddedDatabase::new_in_memory().expect("open in-memory db");
    let json_sql = format!("SELECT '{payload}'::json");
    assert!(
        db.query(&json_sql, &[]).is_err(),
        "json cast should return error, not abort"
    );

    let jsonb_sql = format!("SELECT '{payload}'::jsonb");
    assert!(
        db.query(&jsonb_sql, &[]).is_err(),
        "jsonb cast should return error, not abort"
    );

    // Non-RawValue nesting parity around the 128-level limit (matches v5.6.0).
    for (label, s_127, s_128, s_129) in [
        ("array", nested_array(127), nested_array(128), nested_array(129)),
        ("object", nested_object(127), nested_object(128), nested_object(129)),
    ] {
        for ty in ["json", "jsonb"] {
            assert!(
                db.query(&format!("SELECT '{s_127}'::{ty}"), &[]).is_ok(),
                "{label} depth 127 as {ty} must succeed"
            );
            assert!(
                db.query(&format!("SELECT '{s_128}'::{ty}"), &[]).is_err(),
                "{label} depth 128 as {ty} must return error"
            );
            assert!(
                db.query(&format!("SELECT '{s_129}'::{ty}"), &[]).is_err(),
                "{label} depth 129 as {ty} must return error"
            );
        }
    }
}

#[test]
fn wire_protocols_reject_raw_value_depth_bypass_and_keep_server_alive() {
    let payload = nested_raw_value_payload(150);
    let tmp = tempfile::tempdir().expect("tempdir");
    let pg_port = free_port();
    let http_port = free_port();
    let mysql_port = free_port();
    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let child = Command::new(bin)
        .args([
            "start",
            "--data-dir",
            tmp.path().to_str().unwrap(),
            "--listen",
            "127.0.0.1",
            "--port",
            &pg_port.to_string(),
            "--http-port",
            &http_port.to_string(),
            "--mysql",
            "--mysql-listen",
            &format!("127.0.0.1:{mysql_port}"),
            "--auth",
            "trust",
        ])
        .stdout(Stdio::null())
        .stderr(Stdio::null())
        .spawn()
        .expect("spawn heliosdb-nano");
    let _guard = ServerGuard { child };

    let deadline = Instant::now() + Duration::from_secs(30);
    let mut pg = loop {
        match pg_connect(pg_port) {
            Ok(s) => break s,
            Err(_) if Instant::now() < deadline => std::thread::sleep(Duration::from_millis(50)),
            Err(e) => panic!("server did not start on PG port {pg_port}: {e}"),
        }
    };
    let mut keepalive = pg_connect(pg_port).expect("second PG session");
    let mut check_alive = |stage: &str| {
        let res = pg_simple(&mut keepalive, "SELECT 1").unwrap_or_else(|e| panic!("server died during {stage}: {e}"));
        assert!(res.is_ok(), "SELECT 1 failed after {stage}: {res:?}");
    };

    assert!(
        pg_simple(&mut pg, "CREATE TABLE jt_json (id INT PRIMARY KEY, doc JSON)")
            .unwrap()
            .is_ok()
    );
    assert!(
        pg_simple(&mut pg, "CREATE TABLE jt_jsonb (id INT PRIMARY KEY, doc JSONB)")
            .unwrap()
            .is_ok()
    );

    // PG simple cast + insert
    for (stage, sql) in [
        ("pg_simple_json", format!("SELECT '{payload}'::json")),
        ("pg_simple_jsonb", format!("SELECT '{payload}'::jsonb")),
        ("pg_insert_json", format!("INSERT INTO jt_json VALUES (1, '{payload}')")),
        (
            "pg_insert_jsonb",
            format!("INSERT INTO jt_jsonb VALUES (1, '{payload}')"),
        ),
    ] {
        let r = pg_simple(&mut pg, &sql).unwrap_or_else(|e| panic!("{stage} dropped connection: {e}"));
        assert!(r.is_err(), "{stage} must return SQL error");
        check_alive(stage);
    }

    // PG extended prepared parameter
    for (stage, sql) in [
        ("pg_ext_json", "SELECT $1::json"),
        ("pg_ext_jsonb", "SELECT $1::jsonb"),
        ("pg_ext_insert_json", "INSERT INTO jt_json VALUES (2, $1)"),
        ("pg_ext_insert_jsonb", "INSERT INTO jt_jsonb VALUES (2, $1)"),
    ] {
        let r = pg_extended_param(&mut pg, sql, payload.as_bytes())
            .unwrap_or_else(|e| panic!("{stage} dropped connection: {e}"));
        assert!(r.is_err(), "{stage} must return SQL error");
        check_alive(stage);
    }

    // PG COPY FROM STDIN
    let csv = format!("3,\"{}\"\n", payload.replace('"', "\"\""));
    for (stage, sql) in [
        ("pg_copy_json", "COPY jt_json (id, doc) FROM STDIN WITH (FORMAT csv)"),
        ("pg_copy_jsonb", "COPY jt_jsonb (id, doc) FROM STDIN WITH (FORMAT csv)"),
    ] {
        let r = pg_copy_in(&mut pg, sql, csv.as_bytes()).unwrap_or_else(|e| panic!("{stage} dropped connection: {e}"));
        assert!(r.is_err(), "{stage} must return SQL error");
        check_alive(stage);
    }

    // HTTP REST POST
    let http_status =
        http_post_raw(http_port, "/rest/v1/jt_jsonb", &payload).expect("HTTP request must get a response");
    assert!(
        (400..500).contains(&http_status),
        "expected HTTP 4xx rejection, got {http_status}"
    );
    check_alive("http_rest_post");

    // MySQL wire
    let mut my = mysql_connect(mysql_port).expect("mysql connect");
    for (stage, sql, expect_zero_ok) in [
        (
            "mysql_insert",
            format!("INSERT INTO jt_json VALUES (4, '{payload}')"),
            false,
        ),
        ("mysql_cast", format!("SELECT CAST('{payload}' AS JSON)"), false),
        ("mysql_valid", format!("SELECT JSON_VALID('{payload}')"), true),
    ] {
        let r = mysql_query(&mut my, &sql).unwrap_or_else(|e| panic!("{stage} dropped connection: {e}"));
        if expect_zero_ok {
            let ok_zero = matches!(r.as_ref().map(|o| o.as_deref()), Err(_) | Ok(Some("0" | "false")));
            assert!(ok_zero, "{stage} must return error or 0, got {r:?}");
        } else {
            assert!(r.is_err(), "{stage} must return error, got {r:?}");
        }
        check_alive(stage);
    }
}
