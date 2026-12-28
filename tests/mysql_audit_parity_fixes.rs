//! Wire-level regression tests for M5-L3 MySQL protocol fixes & T4 parity:
//! - #1 `http-2`: Multi-packet reassembly (`>= 0xFFFFFF`), sequence check,
//!   outbound splitting, and `MAX_ALLOWED_PACKET` -> `ERR 1153` + close.
//! - #2 `http-9`: Schema-backed & all-row widened `ColumnType` metadata and
//!   aligned binary result-set encoding.
//! - #3 `http-10`: Raw binary wire bytes, `\0`, `\Z`, `X'...'`, `0x...`,
//!   `_binary'...'`, charset 63 (`BINARY`), and raw byte result rows.
//! - #4 `http-11`: `LAST_INSERT_ID()` first-generated-ID latch, multi-row
//!   `INSERT`, explicit PK, failed `INSERT`, `UPDATE`, and `LAST_INSERT_ID(expr)`.
//! - #5 `http-12`: `ALTER TABLE ... ADD [PRIMARY KEY | UNIQUE | KEY | FULLTEXT]`
//!   preserving sibling clauses + `SHOW INDEX`.
//! - #6 `http-14`: `--1` arithmetic vs `-- comment` with whitespace/control.
//! - #7 `5/2` (`__mysql_div`, `div_precision_increment = 4`) & `DIV` (`__mysql_int_div`).
//! - #8 `REPLACE INTO` (PK/unique conflicts, column reset, `deleted + inserted`,
//!   `SET`, `SELECT`, multi-row, prepared).
//! - #9 T4 corpus gaps & protocol ops: `SQL_CALC_FOUND_ROWS`/`FOUND_ROWS()`,
//!   `ONLY_FULL_GROUP_BY`, `CLIENT_FOUND_ROWS` on `UPDATE`, `SELECT *` declared
//!   casing, `USE <db>` / `SHOW TABLES`, `DISTINCT ... ORDER BY`, `LIKE` -> `ILIKE`
//!   vs `LIKE BINARY`, `COM_STMT_SEND_LONG_DATA`, `COM_STMT_RESET`,
//!   `COM_SET_OPTION`, and parameterized `CALL` `OUT` params (`SERVER_PS_OUT_PARAMS`).

#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

mod mysql_wire_client;

use mysql_wire_client::{
    decode_err, decode_ok, read_lenenc_str, read_lenenc_u64, test_db, trust_session, Answer, Client, CAPS,
    CAPS_MULTI, COM_QUERY, SERVER_MORE_RESULTS_EXISTS,
};
use tokio::io::{AsyncReadExt, AsyncWriteExt, DuplexStream};

const CLIENT_FOUND_ROWS: u32 = 0x0000_0002;
const SERVER_PS_OUT_PARAMS: u16 = 0x1000;
const MAX_PACKET_PAYLOAD: usize = 0x00FF_FFFF;

const COM_STMT_PREPARE: u8 = 0x16;
const COM_STMT_EXECUTE: u8 = 0x17;
const COM_STMT_SEND_LONG_DATA: u8 = 0x18;
const COM_STMT_RESET: u8 = 0x1a;
const COM_SET_OPTION: u8 = 0x1b;

const TYPE_LONG: u8 = 0x03;
const TYPE_DOUBLE: u8 = 0x05;
const TYPE_TIMESTAMP: u8 = 0x07;
const TYPE_LONGLONG: u8 = 0x08;
const TYPE_DATE: u8 = 0x0a;
const TYPE_NEWDECIMAL: u8 = 0xf6;
const TYPE_BLOB: u8 = 0xfc;
const TYPE_VAR_STRING: u8 = 0xfd;

#[derive(Debug, Clone)]
struct ColMeta {
    name: String,
    charset: u16,
    col_type: u8,
    flags: u16,
}

fn parse_col_meta(def: &[u8]) -> ColMeta {
    let mut pos = 0usize;
    for _ in 0..4 {
        let _ = read_lenenc_str(def, &mut pos);
    }
    let name = read_lenenc_str(def, &mut pos);
    let _physical = read_lenenc_str(def, &mut pos);
    let fixed_len = read_lenenc_u64(def, &mut pos);
    assert_eq!(fixed_len, 0x0c);
    let charset = u16::from_le_bytes([def[pos], def[pos + 1]]);
    let _col_len = u32::from_le_bytes([def[pos + 2], def[pos + 3], def[pos + 4], def[pos + 5]]);
    let col_type = def[pos + 6];
    let flags = u16::from_le_bytes([def[pos + 7], def[pos + 8]]);
    ColMeta {
        name,
        charset,
        col_type,
        flags,
    }
}

fn read_lenenc_raw_bytes(buf: &[u8], pos: &mut usize) -> Vec<u8> {
    let len = usize::try_from(read_lenenc_u64(buf, pos)).unwrap();
    let out = buf[*pos..*pos + len].to_vec();
    *pos += len;
    out
}

async fn write_logical_packet(stream: &mut DuplexStream, start_seq: u8, payload: &[u8]) -> u8 {
    let mut seq = start_seq;
    let mut offset = 0usize;
    loop {
        let chunk_len = (payload.len() - offset).min(MAX_PACKET_PAYLOAD);
        let len_bytes = u32::try_from(chunk_len).unwrap().to_le_bytes();
        let hdr = [len_bytes[0], len_bytes[1], len_bytes[2], seq];
        stream.write_all(&hdr).await.unwrap();
        if chunk_len > 0 {
            stream.write_all(&payload[offset..offset + chunk_len]).await.unwrap();
        }
        seq = seq.wrapping_add(1);
        offset += chunk_len;
        if chunk_len < MAX_PACKET_PAYLOAD {
            break;
        }
    }
    stream.flush().await.unwrap();
    seq
}

async fn read_logical_packet(client: &mut Client<DuplexStream>) -> (u8, Vec<u8>) {
    let mut full = Vec::new();
    let mut last_seq;
    loop {
        let mut hdr = [0u8; 4];
        client.stream.read_exact(&mut hdr).await.unwrap();
        let len = (hdr[0] as usize) | ((hdr[1] as usize) << 8) | ((hdr[2] as usize) << 16);
        last_seq = hdr[3];
        let mut chunk = vec![0u8; len];
        client.stream.read_exact(&mut chunk).await.unwrap();
        full.extend_from_slice(&chunk);
        if len < MAX_PACKET_PAYLOAD {
            break;
        }
    }
    client.last_seq = last_seq;
    (last_seq, full)
}

async fn send_com_query_bytes(client: &mut Client<DuplexStream>, sql_bytes: &[u8]) {
    let mut pkt = Vec::with_capacity(1 + sql_bytes.len());
    pkt.push(COM_QUERY);
    pkt.extend_from_slice(sql_bytes);
    write_logical_packet(&mut client.stream, 0, &pkt).await;
}

async fn read_text_result_with_meta(client: &mut Client<DuplexStream>) -> (Vec<ColMeta>, Vec<Vec<Option<Vec<u8>>>>) {
    let (_, first) = read_logical_packet(client).await;
    assert_ne!(first[0], 0xFF, "unexpected ERR: {:?}", decode_err(&first));
    assert!(first[0] != 0x00 && first[0] != 0xFE, "expected result set, got {first:?}");
    let mut pos = 0usize;
    let ncols = usize::try_from(read_lenenc_u64(&first, &mut pos)).unwrap();
    let mut cols = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let (_, def) = read_logical_packet(client).await;
        cols.push(parse_col_meta(&def));
    }
    let (_, eof) = read_logical_packet(client).await;
    assert_eq!(eof[0], 0xFE);

    let mut rows = Vec::new();
    loop {
        let (_, pkt) = read_logical_packet(client).await;
        if pkt[0] == 0xFE && pkt.len() < 9 {
            break;
        }
        let mut rp = 0usize;
        let mut row = Vec::with_capacity(ncols);
        for _ in 0..ncols {
            if pkt[rp] == 0xFB {
                rp += 1;
                row.push(None);
            } else {
                row.push(Some(read_lenenc_raw_bytes(&pkt, &mut rp)));
            }
        }
        rows.push(row);
    }
    (cols, rows)
}

async fn stmt_prepare(client: &mut Client<DuplexStream>, sql: &str) -> (u32, u16) {
    let mut p = Vec::with_capacity(1 + sql.len());
    p.push(COM_STMT_PREPARE);
    p.extend_from_slice(sql.as_bytes());
    client.write_packet(0, &p).await;
    let resp = client.read_packet().await;
    assert_eq!(resp[0], 0x00, "PREPARE failed: {:?}", decode_err(&resp));
    let stmt_id = u32::from_le_bytes([resp[1], resp[2], resp[3], resp[4]]);
    let num_cols = u16::from_le_bytes([resp[5], resp[6]]);
    let num_params = u16::from_le_bytes([resp[7], resp[8]]);
    for _ in 0..num_cols {
        let _ = client.read_packet().await;
    }
    if num_cols > 0 {
        let eof = client.read_packet().await;
        assert_eq!(eof[0], 0xFE);
    }
    for _ in 0..num_params {
        let _ = client.read_packet().await;
    }
    if num_params > 0 {
        let eof = client.read_packet().await;
        assert_eq!(eof[0], 0xFE);
    }
    (stmt_id, num_params)
}

fn write_lenenc_bytes(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = bytes.len();
    if let Ok(small) = u8::try_from(len) {
        if small < 251 {
            out.push(small);
        } else {
            out.push(0xFC);
            out.extend_from_slice(&u16::from(small).to_le_bytes());
        }
    } else if let Ok(med) = u16::try_from(len) {
        out.push(0xFC);
        out.extend_from_slice(&med.to_le_bytes());
    } else if len < 16_777_216 {
        let len_bytes = u32::try_from(len).unwrap().to_le_bytes();
        out.push(0xFD);
        out.push(len_bytes[0]);
        out.push(len_bytes[1]);
        out.push(len_bytes[2]);
    } else {
        out.push(0xFE);
        out.extend_from_slice(&(len as u64).to_le_bytes());
    }
    out.extend_from_slice(bytes);
}

#[allow(dead_code)]
#[derive(Clone)]
enum PsVal {
    Null,
    I32(i32),
    I64(i64),
    Bytes(u8, Vec<u8>),
    Str(String),
    LongDataOmitted(u8),
}

fn build_execute_payload(stmt_id: u32, params: &[PsVal]) -> Vec<u8> {
    let mut p = Vec::new();
    p.push(COM_STMT_EXECUTE);
    p.extend_from_slice(&stmt_id.to_le_bytes());
    p.push(0); // flags
    p.extend_from_slice(&1u32.to_le_bytes()); // iteration_count
    if !params.is_empty() {
        let bitmap_len = params.len().div_ceil(8);
        let start = p.len();
        p.resize(start + bitmap_len, 0);
        for (i, val) in params.iter().enumerate() {
            if matches!(val, PsVal::Null) {
                p[start + i / 8] |= 1 << (i % 8);
            }
        }
        p.push(1); // new-params-bound
        for val in params {
            let ty = match val {
                PsVal::Null | PsVal::Str(_) => TYPE_VAR_STRING,
                PsVal::I32(_) => TYPE_LONG,
                PsVal::I64(_) => TYPE_LONGLONG,
                PsVal::Bytes(ty, _) | PsVal::LongDataOmitted(ty) => *ty,
            };
            p.push(ty);
            p.push(0);
        }
        for val in params {
            match val {
                PsVal::Null | PsVal::LongDataOmitted(_) => {}
                PsVal::I32(v) => p.extend_from_slice(&v.to_le_bytes()),
                PsVal::I64(v) => p.extend_from_slice(&v.to_le_bytes()),
                PsVal::Bytes(_, b) => write_lenenc_bytes(&mut p, b),
                PsVal::Str(s) => write_lenenc_bytes(&mut p, s.as_bytes()),
            }
        }
    }
    p
}

#[allow(dead_code)]
#[derive(Debug)]
enum BinField {
    Null,
    I32(i32),
    I64(i64),
    F64(f64),
    Bytes(Vec<u8>),
    Date(u16, u8, u8),
    DateTime(u16, u8, u8, u8, u8, u8),
}

fn decode_bin_field(col_type: u8, buf: &[u8], pos: &mut usize) -> BinField {
    match col_type {
        TYPE_LONG => {
            let v = i32::from_le_bytes([buf[*pos], buf[*pos + 1], buf[*pos + 2], buf[*pos + 3]]);
            *pos += 4;
            BinField::I32(v)
        }
        TYPE_LONGLONG => {
            let mut b = [0u8; 8];
            b.copy_from_slice(&buf[*pos..*pos + 8]);
            *pos += 8;
            BinField::I64(i64::from_le_bytes(b))
        }
        TYPE_DOUBLE => {
            let mut b = [0u8; 8];
            b.copy_from_slice(&buf[*pos..*pos + 8]);
            *pos += 8;
            BinField::F64(f64::from_le_bytes(b))
        }
        TYPE_DATE => {
            let len = buf[*pos];
            *pos += 1;
            assert_eq!(len, 4);
            let y = u16::from_le_bytes([buf[*pos], buf[*pos + 1]]);
            let m = buf[*pos + 2];
            let d = buf[*pos + 3];
            *pos += 4;
            BinField::Date(y, m, d)
        }
        TYPE_TIMESTAMP | 0x0c => {
            let len = buf[*pos];
            *pos += 1;
            if len == 0 {
                return BinField::DateTime(0, 0, 0, 0, 0, 0);
            }
            let year = u16::from_le_bytes([buf[*pos], buf[*pos + 1]]);
            let month = buf[*pos + 2];
            let day = buf[*pos + 3];
            let hour = if len >= 7 { buf[*pos + 4] } else { 0 };
            let minute = if len >= 7 { buf[*pos + 5] } else { 0 };
            let second = if len >= 7 { buf[*pos + 6] } else { 0 };
            *pos += len as usize;
            BinField::DateTime(year, month, day, hour, minute, second)
        }
        _ => BinField::Bytes(read_lenenc_raw_bytes(buf, pos)),
    }
}

async fn read_binary_result_set(client: &mut Client<DuplexStream>) -> (Vec<ColMeta>, Vec<Vec<BinField>>, u16) {
    let first = client.read_packet().await;
    assert!(first[0] != 0xFF, "unexpected ERR: {:?}", decode_err(&first));
    let mut pos = 0usize;
    let ncols = usize::try_from(read_lenenc_u64(&first, &mut pos)).unwrap();
    let mut cols = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let def = client.read_packet().await;
        cols.push(parse_col_meta(&def));
    }
    let eof = client.read_packet().await;
    assert_eq!(eof[0], 0xFE);

    let mut rows = Vec::new();
    let status;
    loop {
        let pkt = client.read_packet().await;
        if pkt[0] == 0xFE && pkt.len() < 9 {
            status = u16::from_le_bytes([pkt[3], pkt[4]]);
            break;
        }
        assert_eq!(pkt[0], 0x00, "binary row header");
        let bitmap_len = (ncols + 7 + 2) / 8;
        let bitmap = &pkt[1..=bitmap_len];
        let mut rp = 1 + bitmap_len;
        let mut row = Vec::with_capacity(ncols);
        for (i, col) in cols.iter().enumerate() {
            let bit_pos = i + 2;
            if (bitmap[bit_pos / 8] & (1 << (bit_pos % 8))) != 0 {
                row.push(BinField::Null);
            } else {
                row.push(decode_bin_field(col.col_type, &pkt, &mut rp));
            }
        }
        rows.push(row);
    }
    (cols, rows, status)
}

// ===========================================================================
// #1 http-2: Large multi-packet (> 16 MiB) & MAX_ALLOWED_PACKET enforcement
// ===========================================================================

#[tokio::test]
async fn http2_multi_packet_query_and_large_result_and_overflow() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;

    // 1. Send a > 16 MiB SELECT string across 2 physical packets and receive > 16 MiB back.
    let payload_text = "A".repeat(MAX_PACKET_PAYLOAD + 128);
    let sql = format!("SELECT '{payload_text}' AS big_val");
    send_com_query_bytes(&mut c, sql.as_bytes()).await;
    let (cols, rows) = read_text_result_with_meta(&mut c).await;
    assert_eq!(cols.len(), 1);
    assert_eq!(cols[0].name, "big_val");
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0][0].as_ref().unwrap().len(), payload_text.len());

    // 2. Exceed MAX_ALLOWED_PACKET (67_108_864): server responds with ERR 1153 and closes.
    let mut hdr;
    let too_big = 67_108_865usize;
    // Send 5 full 16MiB claims? Simpler: send 4 * 0xFFFFFF (~67,108,860) then 10 bytes!
    let mut seq = 0u8;
    let mut sent = 0usize;
    let zero_buf = vec![b' '; 65536];
    while sent + MAX_PACKET_PAYLOAD <= 67_108_860 {
        hdr = [0xFF, 0xFF, 0xFF, seq];
        c.stream.write_all(&hdr).await.unwrap();
        let mut rem = MAX_PACKET_PAYLOAD;
        while rem > 0 {
            let n = rem.min(zero_buf.len());
            c.stream.write_all(&zero_buf[..n]).await.unwrap();
            rem -= n;
        }
        seq = seq.wrapping_add(1);
        sent += MAX_PACKET_PAYLOAD;
    }
    let overflow_chunk = too_big - sent;
    let ovf_bytes = u32::try_from(overflow_chunk).unwrap().to_le_bytes();
    hdr = [ovf_bytes[0], ovf_bytes[1], ovf_bytes[2], seq];
    c.stream.write_all(&hdr).await.unwrap();
    c.stream.flush().await.unwrap();

    let err_pkt = c.read_packet().await;
    let ans = decode_err(&err_pkt);
    assert_eq!(ans.err_code(), Some(1153), "expected ERR 1153, got {ans:?}");
    assert!(c.try_read_packet().await.is_none(), "connection must close after 1153");
}

// ===========================================================================
// #2 http-9: All-row widened ColumnType + Schema fallback on binary/text
// ===========================================================================

#[tokio::test]
async fn http9_schema_fallback_and_row_widening_in_binary_protocol() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE t_types (id BIGINT PRIMARY KEY, amt DECIMAL(10, 2), raw BLOB, d DATE)")
        .await;

    // Empty result set still reports real schema ColumnTypes (not VarString)
    let (stmt_empty, _) = stmt_prepare(&mut c, "SELECT id, amt, raw, d FROM t_types WHERE id = ?").await;
    c.write_packet(0, &build_execute_payload(stmt_empty, &[PsVal::I64(999)]))
        .await;
    let (cols, rows, _) = read_binary_result_set(&mut c).await;
    assert!(rows.is_empty());
    assert_eq!(cols[0].col_type, TYPE_LONGLONG);
    assert_eq!(cols[1].col_type, TYPE_NEWDECIMAL);
    assert_eq!(cols[2].col_type, TYPE_BLOB);
    assert_eq!(cols[3].col_type, TYPE_DATE);

    // Heterogeneous rows: DATE + TIMESTAMP widens to TIMESTAMP, Int + Decimal widens to NewDecimal
    let (stmt_mix, _) = stmt_prepare(
        &mut c,
        "SELECT CAST('2025-01-02' AS DATE) AS ts UNION ALL SELECT CAST('2025-01-02 03:04:05' AS TIMESTAMP)",
    )
    .await;
    c.write_packet(0, &build_execute_payload(stmt_mix, &[])).await;
    let (cols, rows, _) = read_binary_result_set(&mut c).await;
    assert_eq!(cols[0].col_type, TYPE_TIMESTAMP);
    assert_eq!(rows.len(), 2);
    match &rows[0][0] {
        BinField::DateTime(2025, 1, 2, 0, 0, 0) => {}
        other => panic!("expected promoted DateTime(2025,1,2,0,0,0), got {other:?}"),
    }
    match &rows[1][0] {
        BinField::DateTime(2025, 1, 2, 3, 4, 5) => {}
        other => panic!("expected DateTime(2025,1,2,3,4,5), got {other:?}"),
    }
}

// ===========================================================================
// #3 http-10: Raw binary bytes, \0, \Z, X'...', 0x..., _binary'...'
// ===========================================================================

#[tokio::test]
async fn http10_raw_binary_bytes_and_hex_literals_round_trip() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE t_bin (id INT PRIMARY KEY, payload BLOB)").await;

    // 1. Raw COM_QUERY bytes with invalid UTF-8 (0xFF, 0xFE), NUL, and \Z inside single quotes
    let mut raw_sql = b"INSERT INTO t_bin VALUES (1, '".to_vec();
    raw_sql.extend_from_slice(&[0xFF, 0x00, 0x1A, 0xFE]);
    raw_sql.extend_from_slice(b"')");
    send_com_query_bytes(&mut c, &raw_sql).await;
    let (_, ok1) = read_logical_packet(&mut c).await;
    assert_eq!(ok1[0], 0x00, "raw binary INSERT failed: {:?}", decode_err(&ok1));

    // 2. X'...', 0x..., and _binary'...'
    c.ok("INSERT INTO t_bin VALUES (2, X'deadbeef'), (3, 0xcafe), (4, _binary'0x1234')")
        .await;

    send_com_query_bytes(&mut c, b"SELECT id, payload FROM t_bin ORDER BY id").await;
    let (cols, rows) = read_text_result_with_meta(&mut c).await;
    assert_eq!(cols[1].col_type, TYPE_BLOB);
    assert_eq!(cols[1].charset, 63, "BLOB column must advertise binary charset 63");
    assert_ne!(cols[1].flags & 0x0080, 0, "BLOB column must carry BINARY_FLAG");

    assert_eq!(rows[0][1].as_deref(), Some([0xFF, 0x00, 0x1A, 0xFE].as_slice()));
    assert_eq!(rows[1][1].as_deref(), Some([0xde, 0xad, 0xbe, 0xef].as_slice()));
    assert_eq!(rows[2][1].as_deref(), Some([0xca, 0xfe].as_slice()));
    assert_eq!(rows[3][1].as_deref(), Some(b"0x1234".as_slice()));
}

// ===========================================================================
// #4 http-11: LAST_INSERT_ID semantics
// ===========================================================================

#[tokio::test]
async fn http11_last_insert_id_semantics() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE t_auto (id BIGINT NOT NULL AUTO_INCREMENT PRIMARY KEY, v TEXT)")
        .await;

    // Multi-row INSERT must return the FIRST generated ID (1), NOT the last (3)
    let ans = c.query("INSERT INTO t_auto (v) VALUES ('a'), ('b'), ('c')").await;
    match ans {
        Answer::Ok {
            affected,
            last_insert_id,
            ..
        } => {
            assert_eq!(affected, 3);
            assert_eq!(last_insert_id, 1);
        }
        other => panic!("expected Ok, got {other:?}"),
    }
    assert_eq!(c.scalar("SELECT LAST_INSERT_ID()").await, "1");

    // Next single-row INSERT generates 4
    let ans2 = c.query("INSERT INTO t_auto (v) VALUES ('d')").await;
    assert!(matches!(ans2, Answer::Ok { last_insert_id: 4, .. }));

    // Explicit PK INSERT does not generate an ID -> OK insert_id=0 and session last_insert_id preserved (4)
    let ans_exp = c.query("INSERT INTO t_auto (id, v) VALUES (100, 'explicit')").await;
    assert!(matches!(ans_exp, Answer::Ok { last_insert_id: 0, .. }));
    assert_eq!(c.scalar("SELECT LAST_INSERT_ID()").await, "4");

    // Failed INSERT preserves previous last_insert_id (4)
    let (code, _) = c.err("INSERT INTO t_auto (id, v) VALUES (100, 'dup')").await;
    assert_eq!(code, 1062);
    assert_eq!(c.scalar("SELECT LAST_INSERT_ID()").await, "4");

    // UPDATE preserves last_insert_id
    c.ok("UPDATE t_auto SET v = 'updated' WHERE id = 1").await;
    assert_eq!(c.scalar("SELECT LAST_INSERT_ID()").await, "4");

    // LAST_INSERT_ID(expr) updates and returns expr
    assert_eq!(c.scalar("SELECT LAST_INSERT_ID(40 + 2) AS lid").await, "42");
    assert_eq!(c.scalar("SELECT LAST_INSERT_ID()").await, "42");
}

// ===========================================================================
// #5 http-12: ALTER TABLE ADD KEY/UNIQUE/PRIMARY KEY + SHOW INDEX
// ===========================================================================

#[tokio::test]
async fn http12_alter_table_keys_preserve_sibling_clauses_and_show_index() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE t_alt (id INT NOT NULL, slug VARCHAR(64), status VARCHAR(16), title TEXT)")
        .await;

    c.ok(
        "ALTER TABLE t_alt ADD COLUMN extra INT NOT NULL DEFAULT 7, \
         ADD UNIQUE KEY idx_slug (slug), \
         ADD KEY idx_status (status), \
         ADD FULLTEXT KEY idx_ft (title)",
    )
    .await;

    // Sibling ADD COLUMN must actually exist!
    c.ok("INSERT INTO t_alt (id, slug, status, title) VALUES (1, 'hello', 'open', 'world')")
        .await;
    assert_eq!(c.scalar("SELECT extra FROM t_alt WHERE id = 1").await, "7");

    // UNIQUE constraint from ADD UNIQUE KEY must be enforced!
    let (code, _) = c
        .err("INSERT INTO t_alt (id, slug, status, title) VALUES (2, 'hello', 'open', 'dup')")
        .await;
    assert_eq!(code, 1062);

    // SHOW INDEX must report idx_slug, idx_status, idx_ft
    let idx_rows = c.rows("SHOW INDEX FROM t_alt").await;
    let key_names: Vec<&str> = idx_rows.iter().map(|r| r[2].as_str()).collect();
    assert!(key_names.contains(&"idx_slug"), "{idx_rows:?}");
    assert!(key_names.contains(&"idx_status"), "{idx_rows:?}");
    assert!(key_names.contains(&"idx_ft"), "{idx_rows:?}");
}

// ===========================================================================
// #6 http-14: `--1` vs `-- comment`
// ===========================================================================

#[tokio::test]
async fn http14_double_minus_without_whitespace_evaluates_as_subtraction() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS_MULTI).await;
    assert_eq!(c.scalar("SELECT 1--1").await, "2");
    assert_eq!(c.scalar("SELECT 5--2").await, "7");

    let answers = c.query_all("SELECT 1--1; SELECT 2 -- trailing comment\n + 3").await;
    assert_eq!(answers.len(), 2);
    assert_eq!(answers[0].rows(), [["2"]]);
    assert_eq!(answers[1].rows(), [["5"]]);
}

// ===========================================================================
// #7 5/2 decimal division & DIV integer division
// ===========================================================================

#[tokio::test]
async fn mysql_division_and_div_operator_parity() {
    let db = test_db();
    // PG embedded engine keeps PG integer division 5/2 = 2
    let pg_rows = db.query("SELECT 5 / 2", &[]).unwrap();
    assert_eq!(pg_rows[0].values[0], heliosdb_nano::Value::Int4(2));

    // MySQL wire evaluates 5/2 as DECIMAL with div_precision_increment=4
    let mut c = trust_session(&db, CAPS).await;
    assert_eq!(c.scalar("SELECT 5 / 2").await, "2.5000");
    assert_eq!(c.scalar("SELECT 6 / 2").await, "3.0000");
    assert_eq!(c.scalar("SELECT 7 DIV 2").await, "3");
    assert_eq!(c.scalar("SELECT -7 DIV 2").await, "-3");
}

// ===========================================================================
// #8 REPLACE INTO parity
// ===========================================================================

#[tokio::test]
async fn replace_into_conflicts_resets_defaults_and_reports_deleted_plus_inserted() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE t_rep (id INT PRIMARY KEY, email VARCHAR(64) UNIQUE, note TEXT DEFAULT 'def')")
        .await;
    c.ok("INSERT INTO t_rep VALUES (1, 'a@x', 'keep1'), (2, 'b@x', 'keep2')")
        .await;

    // 1. Conflicting on BOTH PK (id=1) and UNIQUE (email='b@x' on row 2): deletes 2 + inserts 1 = 3!
    // Also omits `note` -> resets to 'def'.
    let aff = c
        .affected("REPLACE INTO t_rep (id, email) VALUES (1, 'b@x')")
        .await;
    assert_eq!(aff, 3);
    assert_eq!(c.rows("SELECT id, email, note FROM t_rep ORDER BY id").await, [["1", "b@x", "def"]]);

    // 2. REPLACE ... SET syntax
    let aff2 = c
        .affected("REPLACE LOW_PRIORITY t_rep SET id = 1, email = 'c@x', note = 'set_val'")
        .await;
    assert_eq!(aff2, 2);
    assert_eq!(
        c.rows("SELECT id, email, note FROM t_rep ORDER BY id").await,
        [["1", "c@x", "set_val"]]
    );

    // 3. REPLACE ... SELECT syntax
    c.ok("CREATE TABLE t_rep_src (id INT, email VARCHAR(64), note TEXT)")
        .await;
    c.ok("INSERT INTO t_rep_src VALUES (1, 'c@x', 'from_sel'), (5, 'e@x', 'new_sel')")
        .await;
    let aff3 = c.affected("REPLACE INTO t_rep SELECT id, email, note FROM t_rep_src").await;
    assert_eq!(aff3, 3); // 1 deleted + 2 inserted
    assert_eq!(
        c.rows("SELECT id, email, note FROM t_rep ORDER BY id").await,
        [["1", "c@x", "from_sel"], ["5", "e@x", "new_sel"]]
    );
}

// ===========================================================================
// #9 T4 WordPress corpus gaps & protocol commands
// ===========================================================================

#[tokio::test]
async fn t4_calc_found_rows_group_by_distinct_order_like_and_use_db() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE items (id INT PRIMARY KEY, grp TEXT, sort_k INT, name TEXT)")
        .await;
    c.ok(
        "INSERT INTO items VALUES \
         (1, 'a', 30, 'Alpha'), \
         (2, 'a', 10, 'alpha_two'), \
         (3, 'b', 20, 'Beta'), \
         (4, 'c', 40, 'Gamma')",
    )
    .await;

    // 1. SQL_CALC_FOUND_ROWS + FOUND_ROWS() across separate COM_QUERY packets
    let page = c
        .rows("SELECT SQL_CALC_FOUND_ROWS id FROM items ORDER BY id LIMIT 2 OFFSET 1")
        .await;
    assert_eq!(page, [["2"], ["3"]]);
    assert_eq!(c.scalar("SELECT FOUND_ROWS()").await, "4");

    // 2. ONLY_FULL_GROUP_BY: default ON -> 1055; unknown col -> 1054; unset -> succeeds with hidden __hdb_ob stripped
    let (err_code, _) = c
        .err("SELECT grp, name FROM items GROUP BY grp ORDER BY sort_k")
        .await;
    assert_eq!(err_code, 1055);
    let (unk_code, _) = c
        .err("SELECT grp, no_such_col FROM items GROUP BY grp")
        .await;
    assert_eq!(unk_code, 1054);

    c.ok("SET SESSION sql_mode = ''").await;
    let gb_ans = c
        .query("SELECT grp, name FROM items GROUP BY grp ORDER BY MAX(sort_k)")
        .await;
    assert_eq!(gb_ans.columns(), ["grp", "name"]);
    assert_eq!(gb_ans.rows().len(), 3);

    // 3. DISTINCT ... ORDER BY non-selected column
    let d_ans = c
        .query("SELECT DISTINCT grp FROM items ORDER BY sort_k ASC LIMIT 2 OFFSET 1")
        .await;
    assert_eq!(d_ans.columns(), ["grp"]);
    assert_eq!(d_ans.rows(), [["b"], ["c"]]);

    // 4. LIKE case-insensitive vs LIKE BINARY case-sensitive
    assert_eq!(
        c.rows("SELECT id FROM items WHERE name LIKE 'alpha%' ORDER BY id").await,
        [["1"], ["2"]]
    );
    assert_eq!(
        c.rows("SELECT id FROM items WHERE name LIKE BINARY 'alpha%' ORDER BY id")
            .await,
        [["2"]]
    );

    // 5. USE <db> isolation + SHOW TABLES
    c.ok("CREATE DATABASE wp_sub").await;
    c.ok("USE wp_sub").await;
    c.ok("CREATE TABLE sub_tbl (k INT PRIMARY KEY)").await;
    let sub_show = c.query("SHOW TABLES").await;
    assert_eq!(sub_show.columns(), ["Tables_in_wp_sub"]);
    assert_eq!(sub_show.rows(), [["sub_tbl"]]);
    c.ok("USE public").await;
    let pub_show = c.query("SHOW TABLES").await;
    assert!(!pub_show.rows().iter().any(|r| r == &vec!["sub_tbl".to_string()]));
}

#[tokio::test]
async fn t4_client_found_rows_on_update() {
    let db = test_db();
    // Connection WITHOUT CLIENT_FOUND_ROWS: unchanged UPDATE reports 0
    let mut c_changed = trust_session(&db, CAPS).await;
    c_changed.ok("CREATE TABLE u_tbl (id INT PRIMARY KEY, v INT)").await;
    c_changed.ok("INSERT INTO u_tbl VALUES (1, 10), (2, 20)").await;
    assert_eq!(c_changed.affected("UPDATE u_tbl SET v = 10 WHERE id = 1").await, 0);
    assert_eq!(c_changed.affected("UPDATE u_tbl SET v = 99 WHERE id = 1").await, 1);

    // Connection WITH CLIENT_FOUND_ROWS: unchanged UPDATE reports 1
    let mut c_found = trust_session(&db, CAPS | CLIENT_FOUND_ROWS).await;
    assert_eq!(c_found.affected("UPDATE u_tbl SET v = 99 WHERE id = 1").await, 1);
}

#[tokio::test]
async fn t4_stmt_send_long_data_reset_set_option_and_call_out_params() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE ps_long (id INT PRIMARY KEY, data BLOB)").await;

    // 1. COM_STMT_SEND_LONG_DATA (chunked) + COM_STMT_RESET + EXECUTE
    let (stmt_id, _) = stmt_prepare(&mut c, "INSERT INTO ps_long VALUES (?, ?)").await;

    let mut ld1 = Vec::new();
    ld1.push(COM_STMT_SEND_LONG_DATA);
    ld1.extend_from_slice(&stmt_id.to_le_bytes());
    ld1.extend_from_slice(&1u16.to_le_bytes());
    ld1.extend_from_slice(b"stale-data");
    c.write_packet(0, &ld1).await;

    // Reset clears buffered long data
    let mut rst = vec![COM_STMT_RESET];
    rst.extend_from_slice(&stmt_id.to_le_bytes());
    c.write_packet(0, &rst).await;
    assert!(decode_ok(&c.read_packet().await).is_ok());

    // Now send two long-data chunks for param 1 (including raw non-UTF-8 bytes)
    let mut ld2 = vec![COM_STMT_SEND_LONG_DATA];
    ld2.extend_from_slice(&stmt_id.to_le_bytes());
    ld2.extend_from_slice(&1u16.to_le_bytes());
    ld2.extend_from_slice(&[0xDE, 0xAD]);
    c.write_packet(0, &ld2).await;

    let mut ld3 = vec![COM_STMT_SEND_LONG_DATA];
    ld3.extend_from_slice(&stmt_id.to_le_bytes());
    ld3.extend_from_slice(&1u16.to_le_bytes());
    ld3.extend_from_slice(&[0x00, 0xFF]);
    c.write_packet(0, &ld3).await;

    c.write_packet(
        0,
        &build_execute_payload(stmt_id, &[PsVal::I32(1), PsVal::LongDataOmitted(TYPE_BLOB)]),
    )
    .await;
    assert!(decode_ok(&c.read_packet().await).is_ok());

    send_com_query_bytes(&mut c, b"SELECT data FROM ps_long WHERE id = 1").await;
    let (_, rows) = read_text_result_with_meta(&mut c).await;
    assert_eq!(rows[0][0].as_deref(), Some([0xDE, 0xAD, 0x00, 0xFF].as_slice()));

    // 2. COM_SET_OPTION enables CLIENT_MULTI_STATEMENTS dynamically
    let mut opt_on = vec![COM_SET_OPTION];
    opt_on.extend_from_slice(&0u16.to_le_bytes()); // MYSQL_OPTION_MULTI_STATEMENTS_ON
    c.write_packet(0, &opt_on).await;
    let eof = c.read_packet().await;
    assert_eq!(eof[0], 0xFE, "COM_SET_OPTION must return EOF");

    let multi = c.query_all("SELECT 10; SELECT 20").await;
    assert_eq!(multi.len(), 2);
    assert_eq!(multi[0].rows(), [["10"]]);
    assert_eq!(multi[1].rows(), [["20"]]);

    // 3. Parameterized COM_STMT_EXECUTE CALL returning OUT param with SERVER_PS_OUT_PARAMS
    c.ok("CREATE PROCEDURE p_add(IN a INT, OUT total INT) BEGIN SET total = a + 5; END")
        .await;
    let (call_id, _) = stmt_prepare(&mut c, "CALL p_add(?, ?)").await;
    c.write_packet(0, &build_execute_payload(call_id, &[PsVal::I32(10), PsVal::Null]))
        .await;
    let (out_cols, out_rows, out_status) = read_binary_result_set(&mut c).await;
    assert_ne!(out_status & SERVER_PS_OUT_PARAMS, 0, "expected SERVER_PS_OUT_PARAMS");
    assert_ne!(
        out_status & SERVER_MORE_RESULTS_EXISTS,
        0,
        "expected SERVER_MORE_RESULTS_EXISTS before final OK"
    );
    assert_eq!(out_cols[0].name, "total");
    match out_rows[0][0] {
        BinField::I32(15) | BinField::I64(15) => {}
        ref other => panic!("expected 15, got {other:?}"),
    }
    let trailing_ok = decode_ok(&c.read_packet().await);
    assert!(trailing_ok.is_ok());
}

#[tokio::test]
async fn r2_1_eval_mysql_int_div_overflow_returns_error_not_panic() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    let (code, msg) = c.err("SELECT 9999999999999999999999999999 DIV 0.001").await;
    assert_ne!(code, 0, "expected SQL error on overflow, got code=0 msg={msg}");
    assert_eq!(c.scalar("SELECT 1").await, "1");
}

#[tokio::test]
async fn r2_2_derived_col_alias_quotes_expressions_under_permissive_sql_mode() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE items_r2 (id INT PRIMARY KEY, grp TEXT, name TEXT, sort_k INT)")
        .await;
    c.ok("INSERT INTO items_r2 VALUES (1, 'a', 'Alpha', 10), (2, 'b', 'Beta', 20)")
        .await;
    c.ok("SET SESSION sql_mode = ''").await;

    let ans = c
        .query("SELECT grp, sort_k + 1 FROM items_r2 GROUP BY grp ORDER BY grp")
        .await;
    assert_eq!(ans.rows(), [["a", "11"], ["b", "21"]]);

    let ans2 = c
        .query("SELECT grp, UPPER(name) FROM items_r2 GROUP BY grp ORDER BY grp")
        .await;
    assert_eq!(ans2.rows(), [["a", "ALPHA"], ["b", "BETA"]]);
}

#[tokio::test]
async fn r2_3_update_changed_rows_preserves_alias_and_from_in_snapshot() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE u_alias (id INT PRIMARY KEY, a INT, b INT)").await;
    c.ok("CREATE TABLE u_src (id INT PRIMARY KEY, v INT)").await;
    c.ok("INSERT INTO u_alias VALUES (1, 10, 20), (2, 30, 30)").await;
    c.ok("INSERT INTO u_src VALUES (1, 99)").await;

    // Self-dependent assignment forces SnapshotByPk with table alias.
    assert_eq!(
        c.affected("UPDATE u_alias AS ua SET a = b, b = a WHERE ua.id = 1")
            .await,
        1
    );
    assert_eq!(
        c.affected("UPDATE u_alias AS ua SET a = b, b = a WHERE ua.id = 2")
            .await,
        0
    );

    // Multi-table UPDATE ... FROM forces SnapshotByPk with FROM clause.
    assert_eq!(
        c.affected("UPDATE u_alias SET a = 99 FROM u_src WHERE u_alias.id = 1")
            .await,
        1
    );
    assert_eq!(
        c.affected("UPDATE u_alias SET a = 99 FROM u_src WHERE u_alias.id = 1")
            .await,
        0
    );
}

#[tokio::test]
async fn c1_1_zero_param_prepared_session_calls_vars_and_info_schema_use_binary_protocol() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE h9_tbl (id INT AUTO_INCREMENT PRIMARY KEY, v INT)")
        .await;
    c.ok("INSERT INTO h9_tbl (v) VALUES (10)").await;
    c.ok("SET @h9_v = 123").await;

    for sql in [
        "SELECT LAST_INSERT_ID()",
        "SELECT LAST_INSERT_ID(42)",
        "SELECT VERSION()",
        "SELECT CONNECTION_ID()",
        "SELECT FOUND_ROWS()",
        "SELECT @h9_v",
        "SELECT @@sql_mode",
        "SELECT table_name FROM information_schema.tables WHERE table_name = 'h9_tbl'",
    ] {
        let (sid, n) = stmt_prepare(&mut c, sql).await;
        assert_eq!(n, 0, "expected 0 params for {sql}");
        c.write_packet(0, &build_execute_payload(sid, &[])).await;
        let (cols, rows, _) = read_binary_result_set(&mut c).await;
        assert_eq!(cols.len(), 1, "sql={sql}");
        assert_eq!(rows.len(), 1, "sql={sql}");
    }
}

#[tokio::test]
async fn c1_2_type_blob_param_preserves_raw_bytes_and_charset63() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE t_h10_blob (id INT PRIMARY KEY, payload BLOB)")
        .await;

    let (ins_id, _) = stmt_prepare(&mut c, "INSERT INTO t_h10_blob VALUES (?, ?)").await;
    for (id, raw) in [(1, b"0xdeadbeef".to_vec()), (2, b"\\xdeadbeef".to_vec())] {
        c.write_packet(
            0,
            &build_execute_payload(ins_id, &[PsVal::I32(id), PsVal::Bytes(TYPE_BLOB, raw.clone())]),
        )
        .await;
        assert!(decode_ok(&c.read_packet().await).is_ok());
    }

    send_com_query_bytes(&mut c, b"SELECT payload FROM t_h10_blob ORDER BY id").await;
    let (_, rows) = read_text_result_with_meta(&mut c).await;
    assert_eq!(rows[0][0].as_deref(), Some(b"0xdeadbeef".as_slice()));
    assert_eq!(rows[1][0].as_deref(), Some(b"\\xdeadbeef".as_slice()));

    let (echo_id, _) = stmt_prepare(&mut c, "SELECT ? AS raw_echo").await;
    c.write_packet(
        0,
        &build_execute_payload(echo_id, &[PsVal::Bytes(TYPE_BLOB, b"A\x00B".to_vec())]),
    )
    .await;
    let (cols, bin_rows, _) = read_binary_result_set(&mut c).await;
    assert_eq!(cols[0].col_type, TYPE_BLOB);
    assert_eq!(cols[0].charset, 63);
    assert_ne!(cols[0].flags & 0x0080, 0);
    assert!(matches!(&bin_rows[0][0], BinField::Bytes(b) if b == b"A\x00B"));

    // Also via COM_STMT_SEND_LONG_DATA
    let mut ld = vec![COM_STMT_SEND_LONG_DATA];
    ld.extend_from_slice(&echo_id.to_le_bytes());
    ld.extend_from_slice(&0u16.to_le_bytes());
    ld.extend_from_slice(b"A\x00B");
    c.write_packet(0, &ld).await;
    c.write_packet(0, &build_execute_payload(echo_id, &[PsVal::LongDataOmitted(TYPE_BLOB)]))
        .await;
    let (ld_cols, ld_rows, _) = read_binary_result_set(&mut c).await;
    assert_eq!(ld_cols[0].col_type, TYPE_BLOB);
    assert_eq!(ld_cols[0].charset, 63);
    assert!(matches!(&ld_rows[0][0], BinField::Bytes(b) if b == b"A\x00B"));
}

#[tokio::test]
async fn c1_3_create_procedure_and_function_rejoin_without_multi_statements() {
    let db = test_db();
    // Connection WITHOUT CLIENT_MULTI_STATEMENTS
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE PROCEDURE p_rs_out(IN x INT, OUT total INT) BEGIN SELECT x AS val; SET total = x + 5; END")
        .await;
    c.ok("CREATE FUNCTION fn_c13(x INT) RETURNS INT DETERMINISTIC NO SQL BEGIN DECLARE y INT DEFAULT 1; SET y = x + y; RETURN y; END")
        .await;
    assert_eq!(c.scalar("SELECT fn_c13(4)").await, "5");

    let (call_id, _) = stmt_prepare(&mut c, "CALL p_rs_out(?, ?)").await;
    c.write_packet(0, &build_execute_payload(call_id, &[PsVal::I32(10), PsVal::Null]))
        .await;
    let (rs_cols, rs_rows, rs_status) = read_binary_result_set(&mut c).await;
    assert_ne!(rs_status & SERVER_MORE_RESULTS_EXISTS, 0);
    assert_eq!(rs_cols[0].name, "val");
    match rs_rows[0][0] {
        BinField::I32(10) | BinField::I64(10) => {}
        ref other => panic!("expected 10, got {other:?}"),
    }
    let (out_cols, out_rows, out_status) = read_binary_result_set(&mut c).await;
    assert_ne!(out_status & SERVER_PS_OUT_PARAMS, 0);
    assert_ne!(out_status & SERVER_MORE_RESULTS_EXISTS, 0);
    assert_eq!(out_cols[0].name, "total");
    match out_rows[0][0] {
        BinField::I32(15) | BinField::I64(15) => {}
        ref other => panic!("expected 15, got {other:?}"),
    }
    assert!(decode_ok(&c.read_packet().await).is_ok());
}

#[tokio::test]
async fn c1_4_send_long_data_overflow_emits_err_1153() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE ld_ovf (id INT PRIMARY KEY, b BLOB)").await;
    let (sid, _) = stmt_prepare(&mut c, "INSERT INTO ld_ovf VALUES (?, ?)").await;

    let half = 33 * 1024 * 1024;
    let mut pkt1 = Vec::with_capacity(7 + half);
    pkt1.push(COM_STMT_SEND_LONG_DATA);
    pkt1.extend_from_slice(&sid.to_le_bytes());
    pkt1.extend_from_slice(&1u16.to_le_bytes());
    pkt1.resize(7 + half, b'a');
    write_logical_packet(&mut c.stream, 0, &pkt1).await;

    // Second chunk pushes buffered long_data > MAX_ALLOWED_PACKET (64 MiB);
    // each COM_STMT_SEND_LONG_DATA command starts at sequence id 0.
    let mut pkt2 = Vec::with_capacity(7 + half);
    pkt2.push(COM_STMT_SEND_LONG_DATA);
    pkt2.extend_from_slice(&sid.to_le_bytes());
    pkt2.extend_from_slice(&1u16.to_le_bytes());
    pkt2.resize(7 + half, b'b');
    let _ = write_logical_packet(&mut c.stream, 0, &pkt2).await;

    let (_, resp) = read_logical_packet(&mut c).await;
    let ans = decode_err(&resp);
    assert_eq!(ans.err_code(), Some(1153), "expected ER_NET_PACKET_TOO_LARGE (1153), got {ans:?}");
    assert!(c.try_read_packet().await.is_none(), "connection must close after 1153");
}

#[tokio::test]
async fn c2_1_c2_2_multi_dash_runs_and_prepared_div_placeholders() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;

    assert_eq!(c.scalar("SELECT 5--1").await, "6");
    assert_eq!(c.scalar("SELECT 5---1").await, "4");
    assert_eq!(c.scalar("SELECT 5----1").await, "6");
    assert_eq!(c.scalar("SELECT '5---1'").await, "5---1");
    assert_eq!(c.scalar("SELECT 5 -- comment\n + 1").await, "6");

    for (sql, params, expected) in [
        ("SELECT ? DIV 2", vec![PsVal::I32(5)], 2i64),
        ("SELECT 5 DIV ?", vec![PsVal::I32(2)], 2i64),
        ("SELECT ? DIV ?", vec![PsVal::I32(-7), PsVal::I32(2)], -3i64),
    ] {
        let (sid, n) = stmt_prepare(&mut c, sql).await;
        assert_eq!(n as usize, params.len(), "sql={sql}");
        c.write_packet(0, &build_execute_payload(sid, &params)).await;
        let (_, rows, _) = read_binary_result_set(&mut c).await;
        match rows[0][0] {
            BinField::I32(v) => assert_eq!(i64::from(v), expected, "sql={sql}"),
            BinField::I64(v) => assert_eq!(v, expected, "sql={sql}"),
            ref other => panic!("sql={sql}: unexpected {other:?}"),
        }
    }
}

#[tokio::test]
async fn c2_3_replace_into_default_and_omitted_unique_remove_conflicts() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE t_rep_defuq (id INT PRIMARY KEY, u VARCHAR(20) UNIQUE DEFAULT 'same', note TEXT DEFAULT 'def')")
        .await;
    c.ok("INSERT INTO t_rep_defuq VALUES (1, 'same', 'first')").await;

    assert_eq!(
        c.affected("REPLACE INTO t_rep_defuq (id, u) VALUES (2, DEFAULT)").await,
        2
    );
    assert_eq!(
        c.rows("SELECT id, u, note FROM t_rep_defuq ORDER BY id").await,
        [["2", "same", "def"]]
    );

    assert_eq!(
        c.affected("REPLACE INTO t_rep_defuq (id) VALUES (3)").await,
        2
    );
    assert_eq!(
        c.rows("SELECT id, u, note FROM t_rep_defuq ORDER BY id").await,
        [["3", "same", "def"]]
    );
}

#[tokio::test]
async fn c2_4_sql_calc_found_rows_on_union() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE u_fr (id INT PRIMARY KEY)").await;
    c.ok("INSERT INTO u_fr VALUES (1), (2), (3), (4)").await;

    let ans = c
        .query("SELECT SQL_CALC_FOUND_ROWS id FROM u_fr UNION ALL SELECT id FROM u_fr LIMIT 2")
        .await;
    assert_eq!(ans.rows().len(), 2);
    assert_eq!(c.scalar("SELECT FOUND_ROWS()").await, "8");

    let ans2 = c
        .query("SELECT SQL_CALC_FOUND_ROWS id FROM u_fr UNION SELECT id FROM u_fr LIMIT 2")
        .await;
    assert_eq!(ans2.rows().len(), 2);
    assert_eq!(c.scalar("SELECT FOUND_ROWS()").await, "4");
}

#[tokio::test]
async fn c2_5_use_database_isolation_and_unknown_1049() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE pub_only_tbl (k INT PRIMARY KEY)").await;
    c.ok("INSERT INTO pub_only_tbl VALUES (1)").await;

    let (code, _) = c.err("USE no_such_db_xyz").await;
    assert_eq!(code, 1049);

    c.ok("CREATE DATABASE iso_db2").await;
    c.ok("USE iso_db2").await;
    let (miss_code, _) = c.err("SELECT * FROM pub_only_tbl").await;
    assert_eq!(miss_code, 1146);

    c.ok("USE public").await;
    assert_eq!(c.rows("SELECT k FROM pub_only_tbl").await, [["1"]]);
}

#[tokio::test]
async fn c2_6_only_full_group_by_implicit_aggregate_and_having() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE grp_c26 (id INT PRIMARY KEY, grp TEXT, sort_k INT)")
        .await;
    c.ok("INSERT INTO grp_c26 VALUES (1, 'a', 10), (2, 'a', 20), (3, 'b', 5)")
        .await;

    let (code1, _) = c.err("SELECT id, COUNT(*) FROM grp_c26").await;
    assert_eq!(code1, 1055);
    let (code2, _) = c
        .err("SELECT grp, COUNT(*) FROM grp_c26 GROUP BY grp HAVING sort_k > 0")
        .await;
    assert_eq!(code2, 1055);
    // Scalar subquery with aggregate must NOT trigger outer implicit aggregate check.
    assert_eq!(
        c.rows("SELECT id, (SELECT COUNT(*) FROM grp_c26) FROM grp_c26 ORDER BY id LIMIT 1")
            .await,
        [["1", "3"]]
    );

    c.ok("SET SESSION sql_mode = ''").await;
    let r1 = c.query("SELECT id, COUNT(*) FROM grp_c26").await;
    assert_eq!(r1.rows().len(), 1);
    let r2 = c
        .query("SELECT grp, COUNT(*) FROM grp_c26 GROUP BY grp HAVING sort_k > 0 ORDER BY grp")
        .await;
    assert_eq!(r2.rows(), [["a", "2"], ["b", "1"]]);
}

#[tokio::test]
async fn c1_1_prepared_show_describe_explain_and_last_insert_id_params() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE t_c11 (id INT AUTO_INCREMENT PRIMARY KEY, name VARCHAR(32))")
        .await;
    c.ok("INSERT INTO t_c11 (name) VALUES ('alice'), ('bob')").await;

    // Every SHOW / DESCRIBE / DESC / EXPLAIN variant prepared + executed must emit
    // binary-protocol rows (`0x00` header + NULL bitmap) rather than text rows.
    for sql in [
        "SHOW TABLES",
        "SHOW TABLES LIKE 't_%'",
        "SHOW DATABASES",
        "SHOW VARIABLES LIKE 'sql_mode'",
        "SHOW STATUS LIKE 'Threads%'",
        "SHOW COLUMNS FROM t_c11",
        "SHOW FULL COLUMNS FROM t_c11",
        "SHOW INDEX FROM t_c11",
        "SHOW CREATE TABLE t_c11",
        "SHOW TABLE STATUS",
        "SHOW ENGINES",
        "SHOW COLLATION",
        "SHOW CHARACTER SET",
        "SHOW PLUGINS",
        "SHOW PRIVILEGES",
        "SHOW GRANTS",
        "SHOW WARNINGS",
        "SHOW PROCESSLIST",
        "SHOW BRANCHES",
        "SHOW heliosdb.branch",
        "DESCRIBE t_c11",
        "DESC t_c11",
        "EXPLAIN t_c11",
        "EXPLAIN SELECT * FROM t_c11",
        "EXPLAIN ANALYZE SELECT * FROM t_c11",
        "DESCRIBE SELECT * FROM t_c11",
    ] {
        let (sid, n) = stmt_prepare(&mut c, sql).await;
        assert_eq!(n, 0, "sql={sql}");
        c.write_packet(0, &build_execute_payload(sid, &[])).await;
        let (cols, rows, _) = read_binary_result_set(&mut c).await;
        assert!(!cols.is_empty(), "sql={sql}");
        if sql == "SHOW WARNINGS" {
            assert!(rows.is_empty(), "sql={sql}");
        } else {
            assert!(!rows.is_empty(), "sql={sql}");
        }
        if matches!(sql, "DESCRIBE t_c11" | "DESC t_c11" | "EXPLAIN t_c11") {
            // `Default` column (index 4) has NULL encoded in the binary NULL bitmap.
            assert!(matches!(rows[0][4], BinField::Null), "sql={sql} row={:?}", rows[0]);
        }
    }

    // Parameterized EXPLAIN over COM_STMT_EXECUTE
    let (esid, en) = stmt_prepare(&mut c, "EXPLAIN SELECT * FROM t_c11 WHERE id = ?").await;
    assert_eq!(en, 1);
    c.write_packet(0, &build_execute_payload(esid, &[PsVal::I32(1)])).await;
    let (ecols, erows, _) = read_binary_result_set(&mut c).await;
    assert_eq!(ecols[0].name, "QUERY PLAN");
    assert!(!erows.is_empty());

    // COM_QUERY EXPLAIN & DESCRIBE <stmt> must return a QUERY PLAN result set, not OK.
    let exp_ans = c.query("EXPLAIN SELECT * FROM t_c11").await;
    assert!(!exp_ans.rows().is_empty(), "{exp_ans:?}");
    let desc_ans = c.query("DESCRIBE SELECT * FROM t_c11").await;
    assert!(!desc_ans.rows().is_empty(), "{desc_ans:?}");

    // LAST_INSERT_ID(?) and LAST_INSERT_ID(@x) in both COM_QUERY and COM_STMT_EXECUTE
    c.ok("SET @x = 77").await;
    assert_eq!(c.rows("SELECT LAST_INSERT_ID(@x)").await, [["77"]]);
    assert_eq!(c.scalar("SELECT LAST_INSERT_ID()").await, "77");

    let (lsid, ln) = stmt_prepare(&mut c, "SELECT LAST_INSERT_ID(?) AS lid").await;
    assert_eq!(ln, 1);
    c.write_packet(0, &build_execute_payload(lsid, &[PsVal::I32(123)])).await;
    let (lcols, lrows, _) = read_binary_result_set(&mut c).await;
    assert_eq!(lcols[0].name, "lid");
    match lrows[0][0] {
        BinField::I32(v) => assert_eq!(v, 123),
        BinField::I64(v) => assert_eq!(v, 123),
        ref other => panic!("unexpected {other:?}"),
    }
    assert_eq!(c.scalar("SELECT LAST_INSERT_ID()").await, "123");

    let (expr_sid, expr_n) = stmt_prepare(&mut c, "SELECT LAST_INSERT_ID(? + 5) AS lid").await;
    assert_eq!(expr_n, 1);
    c.write_packet(0, &build_execute_payload(expr_sid, &[PsVal::I32(40)])).await;
    let (_, expr_rows, _) = read_binary_result_set(&mut c).await;
    match expr_rows[0][0] {
        BinField::I32(v) => assert_eq!(v, 45),
        BinField::I64(v) => assert_eq!(v, 45),
        ref other => panic!("unexpected {other:?}"),
    }
    assert_eq!(c.scalar("SELECT LAST_INSERT_ID()").await, "45");

    c.ok("SET @y = 301").await;
    let (var_sid, _) = stmt_prepare(&mut c, "SELECT LAST_INSERT_ID(@y) AS lid").await;
    c.write_packet(0, &build_execute_payload(var_sid, &[])).await;
    let (_, var_rows, _) = read_binary_result_set(&mut c).await;
    match var_rows[0][0] {
        BinField::I32(v) => assert_eq!(v, 301),
        BinField::I64(v) => assert_eq!(v, 301),
        ref other => panic!("unexpected {other:?}"),
    }
    assert_eq!(c.scalar("SELECT LAST_INSERT_ID()").await, "301");
}

#[tokio::test]
async fn c1_3_mysql_procedures_functions_triggers_with_escapes_and_hash_comments() {
    let db = test_db();
    for caps in [CAPS, CAPS_MULTI] {
        let mut c = trust_session(&db, caps).await;
        c.ok("DROP PROCEDURE IF EXISTS p_sq").await;
        c.ok("DROP PROCEDURE IF EXISTS p_hash").await;
        c.ok("DROP FUNCTION IF EXISTS fn_hash").await;
        c.ok("DROP TABLE IF EXISTS t_c13_trg").await;
        c.ok("CREATE TABLE t_c13_trg (id INT PRIMARY KEY, v TEXT)").await;

        c.ok("CREATE PROCEDURE p_sq() BEGIN SELECT 'it\\'s; END;' AS s; SELECT 42 AS n; END")
            .await;
        c.ok("CREATE PROCEDURE p_hash() BEGIN SELECT 1 AS a; # comment (END) 'quote ; semi\n SELECT 2 AS b; END")
            .await;
        c.ok("CREATE FUNCTION fn_hash(x INT) RETURNS INT DETERMINISTIC NO SQL BEGIN # END\n RETURN x + 1; END")
            .await;
        c.ok(
            "CREATE TRIGGER trg_hash BEFORE INSERT ON t_c13_trg FOR EACH ROW \
             BEGIN # END 'quote; @var\n SET NEW.v = 'it\\'s; END;'; END # trailing",
        )
        .await;

        c.ok("INSERT INTO t_c13_trg (id) VALUES (1)").await;
        assert_eq!(c.rows("SELECT v FROM t_c13_trg WHERE id = 1").await, [["it's; END;"]]);
        assert_eq!(c.scalar("SELECT fn_hash(41)").await, "42");

        // Call p_sq() and consume both result sets + trailing OK
        send_com_query_bytes(&mut c, b"CALL p_sq()").await;
        let (_, r1) = read_text_result_with_meta(&mut c).await;
        assert_eq!(String::from_utf8_lossy(r1[0][0].as_ref().unwrap()), "it's; END;");
        let (_, r2) = read_text_result_with_meta(&mut c).await;
        assert_eq!(String::from_utf8_lossy(r2[0][0].as_ref().unwrap()), "42");
        let ok = c.read_packet().await;
        assert_eq!(ok[0], 0x00);

        // Single-statement trigger with `#` comment and `\'` escape
        c.ok("DROP TABLE IF EXISTS t_c13_simple").await;
        c.ok("CREATE TABLE t_c13_simple (id INT PRIMARY KEY, v TEXT)").await;
        c.ok("CREATE TRIGGER trg_simple BEFORE INSERT ON t_c13_simple FOR EACH ROW # comment\n SET NEW.v = 'it\\'s; ok';")
            .await;
        c.ok("INSERT INTO t_c13_simple (id) VALUES (1)").await;
        assert_eq!(c.rows("SELECT v FROM t_c13_simple WHERE id = 1").await, [["it's; ok"]]);

        // CREATE EVENT ... DO BEGIN ... END stays rejoined and hits routine_ddl event refusal, not 1064.
        let (ev_code, ev_msg) = c
            .err("CREATE EVENT ev1 ON SCHEDULE EVERY 1 HOUR DO BEGIN SELECT 1; SELECT 2; END")
            .await;
        assert_ne!(ev_code, 1064, "must not split inside BEGIN..END: {ev_msg}");
        assert!(ev_msg.contains("CREATE EVENT is not supported"), "{ev_code}: {ev_msg}");
    }
}

#[tokio::test]
async fn c2_1_wire_triple_and_quad_dashes_plus_binary_decode() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS_MULTI).await;

    assert_eq!(c.scalar("SELECT 5--1").await, "6");
    assert_eq!(c.scalar("SELECT 5---1").await, "4");
    assert_eq!(c.scalar("SELECT 5----1").await, "6");
    assert_eq!(c.scalar("SELECT 5 -- 1").await, "5");
    assert_eq!(c.scalar("SELECT 5 --- 1").await, "4");
    assert_eq!(c.scalar("SELECT 5 ---- 1").await, "6");
    assert_eq!(c.scalar("SELECT 5----- 1").await, "4");
    assert_eq!(c.scalar("SELECT 5--").await, "5");
    assert_eq!(c.scalar("SELECT '5 --- 1'").await, "5 --- 1");
    assert_eq!(c.scalar("SELECT `5 --- 1` FROM (SELECT 1 AS `5 --- 1`) t").await, "1");
    assert_eq!(c.scalar("SELECT /* 5 --- 1 */ 1").await, "1");
    assert_eq!(c.scalar("SELECT 1 # 5 --- 1").await, "1");

    let (bad_dash_code, _) = c.err("SELECT -- -1").await;
    assert_eq!(bad_dash_code, 1064);
    let (bad_col_code, _) = c.err("SELECT 5--comment").await;
    assert_eq!(bad_col_code, 1054);

    // Multi-statement batch: `5 --- 1` must not swallow `; SELECT 2`.
    send_com_query_bytes(&mut c, b"SELECT 5 --- 1; SELECT 2").await;
    let (_, r1) = read_text_result_with_meta(&mut c).await;
    assert_eq!(String::from_utf8_lossy(r1[0][0].as_ref().unwrap()), "4");
    let (_, r2) = read_text_result_with_meta(&mut c).await;
    assert_eq!(String::from_utf8_lossy(r2[0][0].as_ref().unwrap()), "2");

    // `5 --- X'61'` must NOT treat `--- X'61'` as a comment.
    send_com_query_bytes(&mut c, b"SELECT 5 --- X'61'").await;
    let (_, err_pkt) = read_logical_packet(&mut c).await;
    assert_eq!(err_pkt[0], 0xFF, "expected error for 5 - bytea, got {err_pkt:?}");
}

#[tokio::test]
async fn c2_6_r2_2_wildcards_having_aliases_and_fd_group_by() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE wp_t (ID INT PRIMARY KEY, title TEXT, non_pk INT)")
        .await;
    c.ok("INSERT INTO wp_t VALUES (1, 'one', 10), (2, 'two', 10)").await;

    c.ok("CREATE TABLE items_r22 (id INT PRIMARY KEY, grp TEXT, sort_k INT, name TEXT)")
        .await;
    c.ok("INSERT INTO items_r22 VALUES (1, 'g1', 10, 'alpha'), (2, 'g2', 20, 'beta'), (3, 'g2', 5, 'gamma')")
        .await;

    // ONLY_FULL_GROUP_BY ON
    assert_eq!(c.err("SELECT *, COUNT(*) FROM wp_t").await.0, 1055);
    assert_eq!(c.err("SELECT wp_t.*, COUNT(*) FROM wp_t").await.0, 1055);
    assert_eq!(c.err("SELECT *, COUNT(*) FROM wp_t GROUP BY non_pk").await.0, 1055);
    assert_eq!(c.err("SELECT *, COUNT(*) FROM no_such_tbl").await.0, 1146);

    // Functional dependency on PK allows `SELECT *, COUNT(*) FROM wp_t GROUP BY ID`.
    let pk_fd = c.query("SELECT *, COUNT(*) FROM wp_t GROUP BY ID ORDER BY ID").await;
    assert_eq!(pk_fd.columns(), ["ID", "title", "non_pk", "count"]);
    assert_eq!(pk_fd.rows(), [["1", "one", "10", "1"], ["2", "two", "10", "1"]]);

    assert_eq!(
        c.rows("SELECT grp AS g, COUNT(*) FROM items_r22 GROUP BY g HAVING g = 'g1'")
            .await,
        [["g1", "1"]]
    );
    assert_eq!(
        c.rows("SELECT grp, COUNT(*) FROM items_r22 GROUP BY grp HAVING grp = 'g1'")
            .await,
        [["g1", "1"]]
    );
    assert_eq!(
        c.rows("SELECT grp, COUNT(*) AS c FROM items_r22 GROUP BY grp HAVING c > 1 ORDER BY grp")
            .await,
        [["g2", "2"]]
    );
    assert_eq!(
        c.rows("SELECT grp, COUNT(*) AS sort_k FROM items_r22 GROUP BY grp HAVING sort_k > 1 ORDER BY grp")
            .await,
        [["g2", "2"]]
    );
    assert_eq!(
        c.err("SELECT grp, sort_k + 1 AS s1 FROM items_r22 GROUP BY grp HAVING s1 > 15")
            .await
            .0,
        1055
    );

    // sql_mode = ''
    c.ok("SET SESSION sql_mode = ''").await;
    let nonstrict_star = c.query("SELECT *, COUNT(*) FROM wp_t").await;
    assert_eq!(nonstrict_star.columns(), ["ID", "title", "non_pk", "count"]);
    assert_eq!(nonstrict_star.rows().len(), 1);
    assert_eq!(nonstrict_star.rows()[0][3], "2");
    assert!(
        nonstrict_star.rows()[0][1] == "one" || nonstrict_star.rows()[0][1] == "two",
        "{:?}",
        nonstrict_star.rows()
    );

    let qual_star_res = c.query("SELECT wp_t.*, COUNT(*) FROM wp_t").await;
    assert_eq!(qual_star_res.columns(), ["ID", "title", "non_pk", "count"]);
    assert_eq!(qual_star_res.rows().len(), 1);
    assert_eq!(qual_star_res.rows()[0][3], "2");

    assert_eq!(
        c.rows("SELECT grp, sort_k + 1 AS s1, UPPER(name) FROM items_r22 GROUP BY grp HAVING s1 > 15 ORDER BY grp")
            .await,
        [["g2", "21", "BETA"]]
    );
    assert_eq!(
        c.rows("SELECT grp AS g, COUNT(*) FROM items_r22 GROUP BY g HAVING g = 'g1'")
            .await,
        [["g1", "1"]]
    );
    assert_eq!(
        c.rows("SELECT grp, COUNT(*) AS c FROM items_r22 GROUP BY grp HAVING c > 0 ORDER BY grp")
            .await,
        [["g1", "1"], ["g2", "2"]]
    );
}

#[tokio::test]
async fn unchallenged_spatial_key_parenthesized_calc_found_rows_and_replace_triggers() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;

    // 1. ADD SPATIAL KEY -> SHOW INDEX reports Index_type = "SPATIAL"
    c.ok("CREATE TABLE t_sp (id INT PRIMARY KEY, geom TEXT)").await;
    c.ok("ALTER TABLE t_sp ADD SPATIAL KEY idx_sp (geom)").await;
    let idx_ans = c.query("SHOW INDEX FROM t_sp").await;
    let idx_rows = idx_ans.rows();
    let sp_row = idx_rows
        .iter()
        .find(|r| r.get(2).map(String::as_str) == Some("idx_sp"))
        .expect("idx_sp in SHOW INDEX");
    assert_eq!(sp_row[10], "SPATIAL");

    // 2. Parenthesized SQL_CALC_FOUND_ROWS on UNION ALL & single query + negative control
    c.ok("CREATE TABLE u_fr_p (id INT PRIMARY KEY)").await;
    c.ok("INSERT INTO u_fr_p VALUES (1), (2), (3), (4)").await;

    let u_ans = c
        .query("(SELECT SQL_CALC_FOUND_ROWS id FROM u_fr_p) UNION ALL (SELECT id FROM u_fr_p) LIMIT 2")
        .await;
    assert_eq!(u_ans.rows().len(), 2);
    assert_eq!(c.scalar("SELECT FOUND_ROWS()").await, "8");

    let (psid, pn) =
        stmt_prepare(&mut c, "(SELECT SQL_CALC_FOUND_ROWS id FROM u_fr_p) UNION ALL (SELECT id FROM u_fr_p) LIMIT ?")
            .await;
    assert_eq!(pn, 1);
    c.write_packet(0, &build_execute_payload(psid, &[PsVal::I32(2)])).await;
    let (_, prows, _) = read_binary_result_set(&mut c).await;
    assert_eq!(prows.len(), 2);
    assert_eq!(c.scalar("SELECT FOUND_ROWS()").await, "8");

    let single_paren = c.query("(SELECT SQL_CALC_FOUND_ROWS id FROM u_fr_p LIMIT 2)").await;
    assert_eq!(single_paren.rows().len(), 2);
    assert_eq!(c.scalar("SELECT FOUND_ROWS()").await, "4");

    // Negative control: nested scalar subquery SQL_CALC_FOUND_ROWS must not override outer FOUND_ROWS().
    let neg = c
        .query("SELECT id, (SELECT SQL_CALC_FOUND_ROWS id FROM u_fr_p LIMIT 1) AS sub FROM u_fr_p ORDER BY id LIMIT 1")
        .await;
    assert_eq!(neg.rows().len(), 1);
    assert_eq!(c.scalar("SELECT FOUND_ROWS()").await, "1");

    // 3. REPLACE INTO with BEFORE/AFTER DELETE and BEFORE/AFTER INSERT row triggers
    c.ok("CREATE TABLE rep_t (id INT AUTO_INCREMENT PRIMARY KEY, u INT UNIQUE, val TEXT)")
        .await;
    c.ok("CREATE TABLE rep_log (seq INT AUTO_INCREMENT PRIMARY KEY, phase TEXT, row_id INT, row_val TEXT)")
        .await;
    c.ok(
        "CREATE TRIGGER rep_bd BEFORE DELETE ON rep_t FOR EACH ROW \
         BEGIN \
           IF OLD.val = 'lock_del' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'delete blocked'; END IF; \
           INSERT INTO rep_log (phase, row_id, row_val) VALUES ('BD', OLD.id, OLD.val); \
         END",
    )
    .await;
    c.ok(
        "CREATE TRIGGER rep_ad AFTER DELETE ON rep_t FOR EACH ROW \
         INSERT INTO rep_log (phase, row_id, row_val) VALUES ('AD', OLD.id, OLD.val);",
    )
    .await;
    c.ok(
        "CREATE TRIGGER rep_bi BEFORE INSERT ON rep_t FOR EACH ROW \
         BEGIN \
           IF NEW.val = 'lock_ins' THEN SIGNAL SQLSTATE '45000' SET MESSAGE_TEXT = 'insert blocked'; END IF; \
           SET NEW.val = CONCAT('bi:', NEW.val); \
         END",
    )
    .await;
    c.ok(
        "CREATE TRIGGER rep_ai AFTER INSERT ON rep_t FOR EACH ROW \
         INSERT INTO rep_log (phase, row_id, row_val) VALUES ('AI', NEW.id, NEW.val);",
    )
    .await;

    c.ok("INSERT INTO rep_t (id, u, val) VALUES (1, 10, 'orig1'), (2, 20, 'orig2')")
        .await;
    c.ok("DELETE FROM rep_log").await;

    // Dual conflict (id=1 AND u=20) deletes 2 rows and inserts 1 row => affected = 3
    assert_eq!(c.affected("REPLACE INTO rep_t (id, u, val) VALUES (1, 20, 'v_dual')").await, 3);
    assert_eq!(c.rows("SELECT id, u, val FROM rep_t ORDER BY id").await, [["1", "20", "bi:v_dual"]]);
    let phases = c.rows("SELECT phase, row_id, row_val FROM rep_log ORDER BY seq").await;
    assert_eq!(phases.iter().filter(|r| r[0] == "BD").count(), 2, "{phases:?}");
    assert_eq!(phases.iter().filter(|r| r[0] == "AD").count(), 2, "{phases:?}");
    assert_eq!(phases.iter().filter(|r| r[0] == "AI").count(), 1, "{phases:?}");
    assert!(phases.iter().any(|r| r[0] == "AI" && r[1] == "1" && r[2] == "bi:v_dual"), "{phases:?}");

    // AUTO_INCREMENT PK visibility in AFTER INSERT via REPLACE INTO (no id given)
    c.ok("DELETE FROM rep_log").await;
    assert_eq!(c.affected("REPLACE INTO rep_t (u, val) VALUES (30, 'auto_v')").await, 1);
    let ai_rows = c.rows("SELECT row_id, row_val FROM rep_log WHERE phase = 'AI'").await;
    assert_eq!(ai_rows.len(), 1);
    assert!(ai_rows[0][0].parse::<i64>().unwrap() >= 2, "{ai_rows:?}");
    assert_eq!(ai_rows[0][1], "bi:auto_v");

    // Atomic rollback when BEFORE INSERT signals AFTER DELETE already ran for the replaced row
    c.ok("INSERT INTO rep_t (id, u, val) VALUES (50, 500, 'keep_me')").await;
    c.ok("DELETE FROM rep_log").await;
    let (sig_code, _) = c.err("REPLACE INTO rep_t (id, u, val) VALUES (50, 500, 'lock_ins')").await;
    assert_eq!(sig_code, 1644);
    assert_eq!(c.rows("SELECT val FROM rep_t WHERE id = 50").await, [["bi:keep_me"]]);
    assert_eq!(c.rows("SELECT phase FROM rep_log").await, Vec::<Vec<String>>::new());

    // Prepared REPLACE INTO fires row triggers too
    let (rsid, rn) = stmt_prepare(&mut c, "REPLACE INTO rep_t (id, u, val) VALUES (?, ?, ?)").await;
    assert_eq!(rn, 3);
    c.write_packet(
        0,
        &build_execute_payload(rsid, &[PsVal::I32(50), PsVal::I32(500), PsVal::Str("prep".into())]),
    )
    .await;
    let ok = c.read_packet().await;
    assert_eq!(ok[0], 0x00);
    assert_eq!(c.rows("SELECT val FROM rep_t WHERE id = 50").await, [["bi:prep"]]);
}
