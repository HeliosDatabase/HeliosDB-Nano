#![allow(
    clippy::large_futures,
    clippy::assert_is_empty,
    clippy::indexing_slicing,
    clippy::expect_used
)] // test-only: handler futures grow with the handler
//! Wire-level equivalence tests for the extended query protocol (R5.W1/W2).
//!
//! These drive Parse / Bind / Execute directly on the handler over a duplex
//! stream and decode the resulting wire bytes, asserting that the
//! direct-encoder path produces exactly the same DataRow payloads as the
//! simple-query path (which has used the direct encoder all along), and
//! that binary result-format requests still work via the legacy path.

use super::handler::PgConnectionHandler;
use crate::EmbeddedDatabase;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, DuplexStream};

/// Build a pre-authenticated handler over a duplex stream with a buffer
/// large enough that sequential (single-task) write/read tests don't
/// deadlock on duplex backpressure.
fn test_handler(db: Arc<EmbeddedDatabase>) -> (PgConnectionHandler<DuplexStream>, DuplexStream) {
    let (server, client) = tokio::io::duplex(8 << 20);
    (PgConnectionHandler::new_for_tests(db, server), client)
}

/// Read whatever bytes are currently buffered on the client end.
async fn drain(client: &mut DuplexStream) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = [0u8; 65536];
    loop {
        match tokio::time::timeout(std::time::Duration::from_millis(50), client.read(&mut buf)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => out.extend_from_slice(&buf[..n]),
            _ => break,
        }
    }
    out
}

/// Split a PG backend byte stream into (message_type, payload) frames.
fn parse_messages(bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos + 5 <= bytes.len() {
        let ty = bytes[pos];
        let len = i32::from_be_bytes([bytes[pos + 1], bytes[pos + 2], bytes[pos + 3], bytes[pos + 4]]) as usize;
        let end = pos + 1 + len;
        assert!(end <= bytes.len(), "truncated message {ty:#x}");
        out.push((ty, bytes[pos + 5..end].to_vec()));
        pos = end;
    }
    out
}

/// Decode a DataRow payload into per-column optional byte vectors.
fn decode_data_row(payload: &[u8]) -> Vec<Option<Vec<u8>>> {
    let ncols = i16::from_be_bytes([payload[0], payload[1]]) as usize;
    let mut pos = 2;
    let mut cols = Vec::with_capacity(ncols);
    for _ in 0..ncols {
        let len = i32::from_be_bytes([payload[pos], payload[pos + 1], payload[pos + 2], payload[pos + 3]]);
        pos += 4;
        if len < 0 {
            cols.push(None);
        } else {
            let len = len as usize;
            cols.push(Some(payload[pos..pos + len].to_vec()));
            pos += len;
        }
    }
    cols
}

fn data_rows(bytes: &[u8]) -> Vec<Vec<Option<Vec<u8>>>> {
    parse_messages(bytes)
        .into_iter()
        .filter(|(ty, _)| *ty == b'D')
        .map(|(_, payload)| decode_data_row(&payload))
        .collect()
}

fn wide_test_db(rows: usize) -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute(
        "CREATE TABLE wide (id INT PRIMARY KEY, a TEXT, b TEXT, c BIGINT, d DOUBLE PRECISION, \
         e TEXT, f INT, g TEXT, h BIGINT, i TEXT, j DOUBLE PRECISION, k TEXT)",
    )
    .expect("create");
    for n in 0..rows {
        db.execute(&format!(
            "INSERT INTO wide VALUES ({n}, 'alpha-{n}', 'beta-{n}', {}, {}.5, 'gamma-{n}', {}, \
             'delta-{n}', {}, 'epsilon-{n}', {}.25, 'zeta-{n}')",
            n * 1000,
            n,
            n % 97,
            (n as i64) * 7,
            n
        ))
        .expect("insert");
    }
    db
}

/// Extended-protocol Execute (text formats) must emit byte-identical
/// DataRows to the simple-query path for the same SELECT.
#[tokio::test]
async fn extended_select_matches_simple_query_data_rows() {
    let db = wide_test_db(50);

    // Simple query reference bytes
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    handler
        .handle_single_query("SELECT * FROM wide ORDER BY id")
        .await
        .expect("simple query");
    let simple_rows = data_rows(&drain(&mut client).await);
    assert_eq!(simple_rows.len(), 50);

    // Extended protocol on a fresh handler
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_parse_extended("s1".into(), "SELECT * FROM wide ORDER BY id".into(), vec![])
        .await
        .expect("parse");
    handler
        .handle_bind_extended("p1".into(), "s1".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler.handle_execute_extended("p1".into(), 0).await.expect("execute");
    let extended_rows = data_rows(&drain(&mut client).await);

    assert_eq!(extended_rows, simple_rows, "extended DataRows must be byte-identical");
}

/// Many text-format parameters must round-trip through Bind / Execute and
/// produce direct-encoded rows.
#[tokio::test]
async fn extended_select_with_many_params() {
    let db = wide_test_db(30);
    let (mut handler, mut client) = test_handler(db);

    let sql = "SELECT id, a, c FROM wide WHERE id = $1 OR id = $2 OR id = $3 OR id = $4 \
               OR id = $5 OR id = $6 OR id = $7 OR id = $8 ORDER BY id";
    handler
        .handle_parse_extended("s2".into(), sql.into(), vec![23; 8])
        .await
        .expect("parse");
    let params: Vec<Option<Vec<u8>>> = [1, 3, 5, 7, 11, 13, 17, 19]
        .iter()
        .map(|n: &i32| Some(n.to_string().into_bytes()))
        .collect();
    handler
        .handle_bind_extended("p2".into(), "s2".into(), vec![0; 8], params, vec![])
        .await
        .expect("bind");
    handler.handle_execute_extended("p2".into(), 0).await.expect("execute");

    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 8);
    assert_eq!(rows[0][0].as_deref(), Some(b"1".as_ref()));
    assert_eq!(rows[0][1].as_deref(), Some(b"alpha-1".as_ref()));
    assert_eq!(rows[0][2].as_deref(), Some(b"1000".as_ref()));
    assert_eq!(rows[7][0].as_deref(), Some(b"19".as_ref()));
    assert_eq!(rows[7][2].as_deref(), Some(b"19000".as_ref()));
}

/// NULL values must arrive as the -1 length sentinel through the direct
/// encoder on the extended path.
#[tokio::test]
async fn extended_select_null_handling() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE n (id INT PRIMARY KEY, v TEXT)")
        .expect("create");
    db.execute("INSERT INTO n VALUES (1, NULL), (2, 'x')").expect("insert");

    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_parse_extended("s3".into(), "SELECT v FROM n ORDER BY id".into(), vec![])
        .await
        .expect("parse");
    handler
        .handle_bind_extended("p3".into(), "s3".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler.handle_execute_extended("p3".into(), 0).await.expect("execute");

    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0][0], None, "NULL must be the -1 sentinel");
    assert_eq!(rows[1][0].as_deref(), Some(b"x".as_ref()));
}

/// A binary result-format request must keep working through the legacy
/// conversion path (W1 only reroutes all-text requests).
#[tokio::test]
async fn extended_select_binary_format_fallback() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE bi (id INT PRIMARY KEY)").expect("create");
    db.execute("INSERT INTO bi VALUES (305419896)").expect("insert"); // 0x12345678

    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_parse_extended("s4".into(), "SELECT id FROM bi".into(), vec![])
        .await
        .expect("parse");
    handler
        .handle_bind_extended("p4".into(), "s4".into(), vec![], vec![], vec![1])
        .await
        .expect("bind");
    handler.handle_execute_extended("p4".into(), 0).await.expect("execute");

    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0][0].as_deref(),
        Some([0x12u8, 0x34, 0x56, 0x78].as_ref()),
        "int4 must arrive as 4-byte big-endian binary"
    );
}

/// R5.W2: repeated Executes of the same prepared statement must keep
/// returning correct (identical) rows — the pinned plan serves every
/// Execute after the first.
#[tokio::test]
async fn repeated_execute_serves_identical_rows() {
    let db = wide_test_db(20);
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_parse_extended(
            "rep".into(),
            "SELECT id, a, c FROM wide WHERE id = $1 OR id = $2 ORDER BY id".into(),
            vec![23, 23],
        )
        .await
        .expect("parse");

    let mut first_rows = None;
    for i in 0..5 {
        let portal = format!("rp{i}");
        handler
            .handle_bind_extended(
                portal.clone(),
                "rep".into(),
                vec![0, 0],
                vec![Some(b"3".to_vec()), Some(b"7".to_vec())],
                vec![],
            )
            .await
            .expect("bind");
        handler.handle_execute_extended(portal, 0).await.expect("execute");
        let rows = data_rows(&drain(&mut client).await);
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0][0].as_deref(), Some(b"3".as_ref()));
        assert_eq!(rows[1][0].as_deref(), Some(b"7".as_ref()));
        match &first_rows {
            None => first_rows = Some(rows),
            Some(expected) => assert_eq!(&rows, expected, "execute #{i} diverged"),
        }
    }
}

/// R5.W2: DDL between Executes clears the engine plan cache (epoch bump);
/// the pinned plan must be re-fetched, not served stale.
#[tokio::test]
async fn ddl_between_executes_invalidates_pinned_plan() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE evolve (id INT PRIMARY KEY)").expect("create");
    db.execute("INSERT INTO evolve VALUES (1)").expect("insert");

    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    handler
        .handle_parse_extended("ev".into(), "SELECT * FROM evolve".into(), vec![])
        .await
        .expect("parse");
    handler
        .handle_bind_extended("evp1".into(), "ev".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler
        .handle_execute_extended("evp1".into(), 0)
        .await
        .expect("execute");
    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), 1, "one column before DDL");

    // Schema change through the embedded API (bumps the plan-cache epoch)
    db.execute("ALTER TABLE evolve ADD COLUMN extra TEXT").expect("alter");

    handler
        .handle_bind_extended("evp2".into(), "ev".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler
        .handle_execute_extended("evp2".into(), 0)
        .await
        .expect("execute");
    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows[0].len(),
        2,
        "SELECT * must see the new column — stale pinned plan detected"
    );
}

/// R5.W2: catalog-emulated queries (decided at Parse) must still be served
/// by the catalog dispatcher on the extended path.
#[tokio::test]
async fn catalog_query_still_served_after_parse_decision() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_parse_extended("cat".into(), "SELECT version()".into(), vec![])
        .await
        .expect("parse");
    handler
        .handle_bind_extended("catp".into(), "cat".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler
        .handle_execute_extended("catp".into(), 0)
        .await
        .expect("execute");

    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 1);
    let version = String::from_utf8(rows[0][0].clone().expect("version text")).expect("utf8");
    assert!(version.contains("PostgreSQL"), "catalog version() reply: {version}");
}

/// Foreground timing probe for R5.W2 — run with:
/// `cargo test --release --lib probe_w2 -- --ignored --nocapture`
/// Measures repeated Bind+Execute of a prepared two-parameter SELECT.
#[tokio::test]
#[ignore]
async fn probe_w2_repeated_prepared_execute() {
    let db = wide_test_db(1_000);
    let (server, mut client) = tokio::io::duplex(1 << 20);
    let mut handler = PgConnectionHandler::new_for_tests(db, server);

    let drain_task = tokio::spawn(async move {
        let mut buf = vec![0u8; 1 << 20];
        let mut total = 0u64;
        while let Ok(n) = client.read(&mut buf).await {
            if n == 0 {
                break;
            }
            total += n as u64;
        }
        total
    });

    handler
        .handle_parse_extended(
            "probe2".into(),
            "SELECT id, a, c FROM wide WHERE id = $1".into(),
            vec![23],
        )
        .await
        .expect("parse");

    const ITERS: usize = 20_000;
    let start = std::time::Instant::now();
    for i in 0..ITERS {
        let a = (i % 1000).to_string().into_bytes();
        handler
            .handle_bind_extended("".into(), "probe2".into(), vec![0], vec![Some(a)], vec![])
            .await
            .expect("bind");
        handler.handle_execute_extended("".into(), 0).await.expect("execute");
    }
    let elapsed = start.elapsed();
    drop(handler);
    let bytes = drain_task.await.expect("drain");

    println!(
        "W2 probe: {ITERS} Bind+Execute of prepared point-SELECT in {:?} ({:.1} us/exec, {:.1} KB total)",
        elapsed,
        elapsed.as_secs_f64() * 1e6 / ITERS as f64,
        bytes as f64 / 1024.0
    );
}

/// Foreground timing probe for R5.W1 — run with:
/// `cargo test --release -p heliosdb-nano --lib probe_w1 -- --ignored --nocapture`
/// Measures repeated extended-protocol Executes of a 10k-row × 12-column
/// SELECT, with a concurrent drain task standing in for the client.
#[tokio::test]
#[ignore]
async fn probe_w1_extended_select_10k_wide_rows() {
    let db = wide_test_db(10_000);
    let (server, mut client) = tokio::io::duplex(1 << 20);
    let mut handler = PgConnectionHandler::new_for_tests(db, server);

    // Concurrent drain so duplex backpressure doesn't serialize the writes.
    let drain_task = tokio::spawn(async move {
        let mut buf = vec![0u8; 1 << 20];
        let mut total = 0u64;
        while let Ok(n) = client.read(&mut buf).await {
            if n == 0 {
                break;
            }
            total += n as u64;
        }
        total
    });

    handler
        .handle_parse_extended("probe".into(), "SELECT * FROM wide".into(), vec![])
        .await
        .expect("parse");

    const ITERS: usize = 30;
    let start = std::time::Instant::now();
    for i in 0..ITERS {
        let portal = format!("portal{i}");
        handler
            .handle_bind_extended(portal.clone(), "probe".into(), vec![], vec![], vec![])
            .await
            .expect("bind");
        handler.handle_execute_extended(portal, 0).await.expect("execute");
    }
    let elapsed = start.elapsed();
    drop(handler);
    let bytes = drain_task.await.expect("drain");

    println!(
        "W1 probe: {ITERS} extended Executes of 10k×12 rows in {:?} ({:.2} ms/exec, {:.1} MB total)",
        elapsed,
        elapsed.as_secs_f64() * 1000.0 / ITERS as f64,
        bytes as f64 / (1024.0 * 1024.0)
    );
}

// ---------------------------------------------------------------------------
// Item 6 — pipelining contract: one ReadyForQuery per Sync, never per Execute.
// ---------------------------------------------------------------------------

/// A pipelined `Parse, Bind, Execute, Bind, Execute, Sync` must emit results
/// per Execute but EXACTLY ONE ReadyForQuery, as the LAST message. A
/// per-Execute RFQ would terminate the HeliosProxy batch relay early. This
/// drives the same `handle_message` dispatch the main loop uses.
#[tokio::test]
async fn pipelined_executes_emit_exactly_one_ready_for_query() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO t VALUES (1),(2),(3)").unwrap();

    let (mut handler, mut client) = test_handler(db);

    let pipeline = vec![
        FrontendMessage::Parse {
            statement_name: "s1".into(),
            query: "SELECT id FROM t ORDER BY id".into(),
            param_types: vec![],
        },
        FrontendMessage::Bind {
            portal_name: "p1".into(),
            statement_name: "s1".into(),
            param_formats: vec![],
            params: vec![],
            result_formats: vec![],
        },
        FrontendMessage::Execute {
            portal_name: "p1".into(),
            max_rows: 0,
        },
        FrontendMessage::Bind {
            portal_name: "p2".into(),
            statement_name: "s1".into(),
            param_formats: vec![],
            params: vec![],
            result_formats: vec![],
        },
        FrontendMessage::Execute {
            portal_name: "p2".into(),
            max_rows: 0,
        },
        FrontendMessage::Sync,
    ];
    for msg in pipeline {
        handler.handle_message(msg).await.expect("dispatch");
    }

    let out = drain(&mut client).await;
    let types: Vec<u8> = parse_messages(&out).iter().map(|(t, _)| *t).collect();
    let render: String = types.iter().map(|&t| t as char).collect();

    assert_eq!(
        types.iter().filter(|&&t| t == b'Z').count(),
        1,
        "exactly one ReadyForQuery for the whole pipeline: {render}"
    );
    assert_eq!(*types.last().unwrap(), b'Z', "ReadyForQuery must be last: {render}");
    assert_eq!(
        types.iter().filter(|&&t| t == b'1').count(),
        1,
        "one ParseComplete: {render}"
    );
    assert_eq!(
        types.iter().filter(|&&t| t == b'2').count(),
        2,
        "two BindComplete: {render}"
    );
    assert_eq!(
        types.iter().filter(|&&t| t == b'C').count(),
        2,
        "two CommandComplete: {render}"
    );
    assert_eq!(
        types.iter().filter(|&&t| t == b'D').count(),
        6,
        "six DataRows (3 per Execute): {render}"
    );
}

// ---------------------------------------------------------------------------
// Items 5 / 9 / 10 — session GUCs and DISCARD over the wire.
// ---------------------------------------------------------------------------

fn command_tags(bytes: &[u8]) -> Vec<String> {
    parse_messages(bytes)
        .into_iter()
        .filter(|(t, _)| *t == b'C')
        .map(|(_, p)| String::from_utf8_lossy(p.split(|&b| b == 0).next().unwrap_or(&[])).to_string())
        .collect()
}

/// PostgreSQL reports a procedure invocation with the bare `CALL` command
/// tag on both query-protocol families.  The procedure's own affected-row
/// count is deliberately absent from the tag.
#[tokio::test]
#[allow(clippy::expect_used, clippy::large_futures)]
async fn call_uses_postgresql_command_tag_on_both_protocol_families() {
    use super::messages::FrontendMessage;

    for query in [
        "CALL tag_probe()",
        "cAlL tag_probe()",
        "CALL\ntag_probe()",
        "CALL\ttag_probe()",
        "CALL\r\ntag_probe()",
        "CALL/**/tag_probe()",
        "/* leading */ CALL tag_probe()",
        "-- leading\nCALL tag_probe()",
    ] {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        let (mut handler, mut client) = test_handler(db);
        for not_call in ["callback()", "call_name()", "call$name()", "callé()"] {
            assert_eq!(handler.get_command_tag(not_call, 0), "OK 0", "{not_call}");
        }
        wire_setup(
            &mut handler,
            &mut client,
            "CREATE PROCEDURE tag_probe() LANGUAGE sql AS $$SELECT 1$$",
        )
        .await;

        let simple = wire_query(&mut handler, &mut client, query).await;
        assert_eq!(command_tags(&simple), vec!["CALL".to_string()], "simple: {query:?}");

        Box::pin(handler.dispatch_message(FrontendMessage::Parse {
            statement_name: "call_tag".into(),
            query: query.into(),
            param_types: vec![],
        }))
        .await
        .expect("parse CALL");
        Box::pin(handler.dispatch_message(FrontendMessage::Bind {
            portal_name: "call_tag_portal".into(),
            statement_name: "call_tag".into(),
            param_formats: vec![],
            params: vec![],
            result_formats: vec![],
        }))
        .await
        .expect("bind CALL");
        let _ = drain(&mut client).await;
        Box::pin(handler.dispatch_message(FrontendMessage::Execute {
            portal_name: "call_tag_portal".into(),
            max_rows: 0,
        }))
        .await
        .expect("execute CALL");
        let extended = drain(&mut client).await;
        assert_eq!(command_tags(&extended), vec!["CALL".to_string()], "extended: {query:?}");
    }
}

fn param_status(bytes: &[u8]) -> Vec<(String, String)> {
    parse_messages(bytes)
        .into_iter()
        .filter(|(t, _)| *t == b'S')
        .map(|(_, p)| {
            let mut it = p.split(|&b| b == 0);
            let name = String::from_utf8_lossy(it.next().unwrap_or(&[])).to_string();
            let val = String::from_utf8_lossy(it.next().unwrap_or(&[])).to_string();
            (name, val)
        })
        .collect()
}

fn first_data_row_text(bytes: &[u8]) -> Option<String> {
    data_rows(bytes)
        .into_iter()
        .next()
        .and_then(|r| r.into_iter().next().flatten())
        .map(|b| String::from_utf8_lossy(&b).to_string())
}

/// Item 9 + item 10: `SET helios.fast_autocommit = on` echoes a GUC_REPORT
/// `ParameterStatus` (so a capability-probing pool sees the change) and a
/// `SET` CommandComplete; `SHOW` reflects it; an invalid value errors cleanly.
#[tokio::test]
async fn helios_fast_autocommit_set_show_roundtrip() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query("SET helios.fast_autocommit = on")
        .await
        .unwrap();
    let out = drain(&mut client).await;
    assert!(
        param_status(&out)
            .iter()
            .any(|(n, v)| n == "helios.fast_autocommit" && v == "on"),
        "expected GUC_REPORT helios.fast_autocommit=on, got {:?}",
        param_status(&out)
    );
    assert!(command_tags(&out).iter().any(|t| t == "SET"), "expected SET tag");

    handler
        .handle_single_query("SHOW helios.fast_autocommit")
        .await
        .unwrap();
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("on"),
        "SHOW must reflect the SET"
    );

    // Invalid value must error cleanly (handler sends ErrorResponse, returns Ok).
    handler
        .handle_single_query("SET helios.fast_autocommit = banana")
        .await
        .unwrap();
    let out = drain(&mut client).await;
    assert!(
        parse_messages(&out).iter().any(|(t, _)| *t == b'E'),
        "invalid value must produce an ErrorResponse"
    );
}

/// Item 5: `DISCARD ALL` acks with the `DISCARD ALL` tag and resets the
/// session's `helios.fast_autocommit` GUC back to its default.
#[tokio::test]
async fn discard_all_resets_session_guc() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query("SET helios.fast_autocommit = on")
        .await
        .unwrap();
    let _ = drain(&mut client).await;

    handler.handle_single_query("DISCARD ALL").await.unwrap();
    let out = drain(&mut client).await;
    assert!(
        command_tags(&out).iter().any(|t| t == "DISCARD ALL"),
        "expected DISCARD ALL tag, got {:?}",
        command_tags(&out)
    );

    handler
        .handle_single_query("SHOW helios.fast_autocommit")
        .await
        .unwrap();
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("off"),
        "DISCARD ALL must reset helios.fast_autocommit to off"
    );
}

/// BUG E: bytea must be sent to the client as `\x<hex>` (PostgreSQL
/// bytea_output=hex), NOT as raw bytes. Raw bytes make libpq/psycopg2 apply
/// escape-format un-escaping to the field, silently dropping any 0x5C
/// (backslash) byte — corrupting Any2HeliosDB BLOB/RAW round-trips. The literal
/// below contains 0x5c (`5a5b5c5d5e`), the byte that was being lost.
#[tokio::test]
async fn bytea_text_output_is_hex_not_raw_bytes() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler.handle_single_query("CREATE TABLE wbt (b bytea)").await.unwrap();
    let _ = drain(&mut client).await;
    handler
        .handle_single_query("INSERT INTO wbt VALUES ('\\x5a5b5c5d5e')")
        .await
        .unwrap();
    let _ = drain(&mut client).await;
    handler.handle_single_query("SELECT b FROM wbt").await.unwrap();
    let out = drain(&mut client).await;
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("\\x5a5b5c5d5e"),
        "bytea text output must be `\\x`-hex encoded, not raw bytes"
    );
}

// ---------------------------------------------------------------------------
// W2.3 — Extended-protocol Parse reuse from the shared parameterized plan
// cache (OID-parity contract).
// ---------------------------------------------------------------------------

/// Decode a RowDescription ('T') payload stream into `(name, data_type_oid)`
/// per field. Field layout after the null-terminated name: table_oid(i32),
/// column_attr_num(i16), data_type_oid(i32), data_type_size(i16),
/// type_modifier(i32), format_code(i16) — 18 fixed bytes.
fn row_description(bytes: &[u8]) -> Vec<(String, i32)> {
    let mut out = Vec::new();
    for (ty, payload) in parse_messages(bytes) {
        if ty != b'T' {
            continue;
        }
        let nfields = i16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut pos = 2;
        for _ in 0..nfields {
            let name_end = pos + payload[pos..].iter().position(|&b| b == 0).expect("field name cstring");
            let name = String::from_utf8_lossy(&payload[pos..name_end]).to_string();
            pos = name_end + 1;
            let oid_pos = pos + 4 + 2; // skip table_oid(i32) + column_attr_num(i16)
            let oid = i32::from_be_bytes([
                payload[oid_pos],
                payload[oid_pos + 1],
                payload[oid_pos + 2],
                payload[oid_pos + 3],
            ]);
            out.push((name, oid));
            pos += 18; // table_oid+col_attr+type_oid+size+modifier+format
        }
    }
    out
}

/// W2.3 flip: parsing a plain SELECT must seed the prepared statement's
/// `cached_plan` from the SHARED parameterized plan cache AT PARSE TIME.
/// Pre-W2.3 the Describe schema came from a throwaway private plan and
/// `cached_plan` stayed `None` until the first Execute — this assertion flips
/// `None` → `Some`.
#[tokio::test]
async fn parse_seeds_shared_plan_for_select() {
    let db = wide_test_db(3);
    let (mut handler, _client) = test_handler(db);
    handler
        .handle_parse_extended("sp".into(), "SELECT id, a FROM wide WHERE id = $1".into(), vec![23])
        .await
        .expect("parse");
    let stmt = handler
        .prepared_statements
        .get_statement("sp")
        .expect("get")
        .expect("stmt present");
    assert!(
        stmt.cached_plan.is_some(),
        "SELECT Parse must seed cached_plan from the shared parameterized plan cache"
    );
}

/// W2.3 invariant: INSERT … RETURNING must NOT take the shared-plan path —
/// `LogicalPlan::schema()` is EMPTY for DML even with a RETURNING clause, so
/// routing it through the shared path would regress Describe to `NoData`. It
/// stays on the private `derive_result_schema` path: its Describe schema keeps
/// the RETURNING column and its `cached_plan` is left unseeded at Parse.
#[tokio::test]
async fn dml_returning_keeps_private_schema_path() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE ins (id INT PRIMARY KEY, v TEXT)")
        .expect("create");
    let (mut handler, _client) = test_handler(db);
    handler
        .handle_parse_extended(
            "dr".into(),
            "INSERT INTO ins (id, v) VALUES ($1, $2) RETURNING id".into(),
            vec![23, 25],
        )
        .await
        .expect("parse");
    let stmt = handler
        .prepared_statements
        .get_statement("dr")
        .expect("get")
        .expect("stmt present");
    assert!(
        stmt.cached_plan.is_none(),
        "DML-RETURNING must not be seeded via the shared plan path (empty LogicalPlan::schema)"
    );
    let schema = stmt
        .result_schema
        .expect("RETURNING must still yield a result schema (RowDescription), not NoData");
    assert_eq!(
        schema.columns.iter().map(|c| c.name.as_str()).collect::<Vec<_>>(),
        vec!["id"],
        "RETURNING column must survive the private fallback path"
    );
}

/// W2.3 OID-parity contract: the Describe RowDescription derived from the
/// SHARED plan cache must advertise the exact pg_type OIDs — crucially
/// numeric → 1700 (the 3.58.3 regression class), plus text→25, int4→23,
/// int8→20, varchar→1043 — and the correct column names.
#[tokio::test]
async fn describe_reports_pg_type_oids() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE acct (id INT PRIMARY KEY, name TEXT, bal NUMERIC, big BIGINT, code VARCHAR(8))")
        .expect("create");
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_parse_extended(
            "d".into(),
            "SELECT id, name, bal, big, code FROM acct WHERE id = $1".into(),
            vec![23],
        )
        .await
        .expect("parse");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "d".into())
        .await
        .expect("describe");
    let fields = row_description(&drain(&mut client).await);
    assert_eq!(
        fields,
        vec![
            ("id".to_string(), 23),
            ("name".to_string(), 25),
            ("bal".to_string(), 1700),
            ("big".to_string(), 20),
            ("code".to_string(), 1043),
        ],
        "Describe RowDescription names + pg_type OIDs (numeric MUST be 1700)"
    );
}

/// W2.3 aggregate alias: `count(*) AS n` must Describe as one column named
/// `n` with the int8 OID (20) — proving the shared path preserves projection
/// aliases and aggregate result typing on the Describe metadata.
#[tokio::test]
async fn describe_aggregate_alias_names_and_types() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE ev (id INT PRIMARY KEY, k TEXT)")
        .expect("create");
    db.execute("INSERT INTO ev VALUES (1,'a'),(2,'b'),(3,'a')")
        .expect("insert");
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_parse_extended("ag".into(), "SELECT count(*) AS n FROM ev".into(), vec![])
        .await
        .expect("parse");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "ag".into())
        .await
        .expect("describe");
    let fields = row_description(&drain(&mut client).await);
    assert_eq!(
        fields,
        vec![("n".to_string(), 20)],
        "count(*) AS n → int8 (OID 20) named n"
    );
}

/// W2.3 regression (review finding): the Describe schema is now sourced from
/// the SHARED parameterized plan cache, which is keyed by SQL TEXT. Regular
/// (non-materialized) views are INLINED into that cached plan, so redefining a
/// view (CREATE OR REPLACE VIEW) must invalidate the plan cache — otherwise a
/// second Parse of the SAME `SELECT * FROM v` text Describes the STALE column
/// set. Pre-fix `plan_invalidates_sql_caches` omitted CreateView/DropView, so
/// the shared path served the pre-redefine one-column plan and the `name`
/// column assertion below flips false → true with the fix. (Pre-W2.3 the
/// private `derive_result_schema` re-planned against the live view catalog on
/// every Parse, so this metadata was correct — W2.3 widened the hole to
/// Describe.)
#[tokio::test]
async fn view_redefine_invalidates_describe_schema() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE vt (id INT PRIMARY KEY, name TEXT)")
        .expect("create table");
    db.execute("CREATE VIEW vv AS SELECT id FROM vt").expect("create view");

    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    // First Parse+Describe caches the parameterized plan for the view text.
    handler
        .handle_parse_extended("v1".into(), "SELECT * FROM vv".into(), vec![])
        .await
        .expect("parse v1");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "v1".into())
        .await
        .expect("describe v1");
    let before = row_description(&drain(&mut client).await);
    assert_eq!(
        before,
        vec![("id".to_string(), 23)],
        "view Describe before redefine: single int4 column id"
    );

    // Redefine the SAME view name with an extra TEXT column. This must clear the
    // shared plan cache (CreateView invalidation) so the identical SQL text
    // re-plans against the new view shape instead of the stale cached entry.
    db.execute("CREATE OR REPLACE VIEW vv AS SELECT id, name FROM vt")
        .expect("replace view");

    handler
        .handle_parse_extended("v2".into(), "SELECT * FROM vv".into(), vec![])
        .await
        .expect("parse v2");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "v2".into())
        .await
        .expect("describe v2");
    let after = row_description(&drain(&mut client).await);
    assert_eq!(
        after,
        vec![("id".to_string(), 23), ("name".to_string(), 25)],
        "view Describe after CREATE OR REPLACE must reflect the added TEXT column \
         (a stale shared-plan-cache entry would still report only id)"
    );
}

/// W2.3 regression (review finding): the same stale-Describe hole, but with the
/// redefining DDL run over the EXTENDED protocol (Parse/Bind/Execute) — the
/// route psycopg3 / JDBC / Npgsql use by default (e.g. Alembic migrations).
/// That route lands in `execute_plan_with_params_inner`'s catch-all executor
/// arm, which the text-family `plan_invalidates_sql_caches` gate in
/// `execute_in_transaction_inner` never covers — so the
/// `CREATE OR REPLACE VIEW` executed here left the shared `"\0params\0<sql>"`
/// plan cache un-cleared and its epoch un-bumped, and the second Parse of the
/// SAME `SELECT * FROM vv` text Described the STALE single-column plan. Unlike
/// `view_redefine_invalidates_describe_schema` (which redefines via
/// `db.execute`, i.e. the already-gated route), THIS test drives the DDL
/// through the wire funnel, so the `name` column assertion below flips
/// false → true only with the params-funnel gate.
#[tokio::test]
async fn view_redefine_via_extended_protocol_invalidates_describe_schema() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE vt (id INT PRIMARY KEY, name TEXT)")
        .expect("create table");
    db.execute("CREATE VIEW vv AS SELECT id FROM vt").expect("create view");

    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    // First Parse+Describe caches the parameterized plan for the view text.
    handler
        .handle_parse_extended("v1".into(), "SELECT * FROM vv".into(), vec![])
        .await
        .expect("parse v1");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "v1".into())
        .await
        .expect("describe v1");
    let before = row_description(&drain(&mut client).await);
    assert_eq!(
        before,
        vec![("id".to_string(), 23)],
        "view Describe before redefine: single int4 column id"
    );

    // Redefine the SAME view via Parse/Bind/Execute — the extended-protocol
    // DDL funnel. Without the params-path gate this executes the view change
    // but never clears the shared plan cache.
    handler
        .handle_parse_extended(
            "ddl".into(),
            "CREATE OR REPLACE VIEW vv AS SELECT id, name FROM vt".into(),
            vec![],
        )
        .await
        .expect("parse ddl");
    handler
        .handle_bind_extended("ddlp".into(), "ddl".into(), vec![], vec![], vec![])
        .await
        .expect("bind ddl");
    handler
        .handle_execute_extended("ddlp".into(), 0)
        .await
        .expect("execute ddl");
    let _ = drain(&mut client).await; // discard CommandComplete for the DDL

    handler
        .handle_parse_extended("v2".into(), "SELECT * FROM vv".into(), vec![])
        .await
        .expect("parse v2");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "v2".into())
        .await
        .expect("describe v2");
    let after = row_description(&drain(&mut client).await);
    assert_eq!(
        after,
        vec![("id".to_string(), 23), ("name".to_string(), 25)],
        "view Describe after CREATE OR REPLACE via the extended protocol must reflect \
         the added TEXT column (a stale shared-plan-cache entry would still report only id)"
    );
}

/// Per-statement panic isolation must cover the extended/prepared path — and
/// specifically its third execution entry, the `is_dml_returning` branch that
/// calls `execute_params_returning`. A statement that fails at execute time on
/// that path must surface as a recoverable error (which the connection loop
/// renders as an ErrorResponse) and leave the connection fully usable for the
/// next statement, rather than unwinding the task and dropping the client.
///
/// The `run_guarded` unit test in `handler.rs` proves the panic→XX000
/// conversion deterministically; this drives the guarded DML-RETURNING path
/// end-to-end over the wire with a deterministic execute-time failure
/// (BIGINT overflow) and asserts the handler stays healthy afterwards.
#[tokio::test]
async fn extended_dml_returning_failure_keeps_connection_usable() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE ov (id BIGINT PRIMARY KEY)").expect("create");
    // i64::MAX — `id + 1` overflows when the UPDATE is evaluated.
    db.execute("INSERT INTO ov VALUES (9223372036854775807)")
        .expect("insert");

    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    // `UPDATE ... RETURNING` is not a row-returning (SELECT/CTE) query, so it
    // routes through the `is_dml_returning` branch -> the guarded
    // `execute_params_returning` call. The `id + 1` overflow raises a checked-
    // arithmetic error at execute time.
    handler
        .handle_parse_extended("bad".into(), "UPDATE ov SET id = id + 1 RETURNING id".into(), vec![])
        .await
        .expect("parse");
    handler
        .handle_bind_extended("bp".into(), "bad".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    let err = handler
        .handle_execute_extended("bp".into(), 0)
        .await
        .expect_err("overflowing UPDATE ... RETURNING must surface an error, not panic/drop");
    assert_eq!(
        super::handler::sqlstate_for_error(&err),
        "XX000",
        "a failure on the guarded DML-RETURNING path must map to a recoverable SQLSTATE; got {err}"
    );
    let _ = drain(&mut client).await;

    // The connection/handler must still be fully usable — the failed statement
    // did not corrupt state or drop the client.
    handler
        .handle_parse_extended("ok".into(), "SELECT id FROM ov ORDER BY id".into(), vec![])
        .await
        .expect("parse after error");
    handler
        .handle_bind_extended("op".into(), "ok".into(), vec![], vec![], vec![])
        .await
        .expect("bind after error");
    handler
        .handle_execute_extended("op".into(), 0)
        .await
        .expect("a fresh statement after the error must execute normally");
    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 1, "the row must be unchanged and the connection healthy");
    assert_eq!(
        rows[0][0].as_deref(),
        Some(b"9223372036854775807".as_ref()),
        "the overflowing UPDATE must not have mutated the row"
    );
}

/// Round-3 Stage-0 partitioning over the wire (simple-query path): a
/// `PARTITION OF` child and `ATTACH`/`DETACH PARTITION` must succeed with the
/// correct PostgreSQL command tags — the wire path diverges from embedded on
/// the CommandComplete tag, so it is asserted here specifically.
#[tokio::test]
#[allow(clippy::expect_used)] // Test code: `expect` documents the failing step.
async fn partition_of_and_attach_detach_over_the_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));

    // Parent + PARTITION OF child; the child must report "CREATE TABLE".
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    handler
        .handle_single_query("CREATE TABLE w_parent (id INT, label TEXT) PARTITION BY RANGE (id)")
        .await
        .expect("parent create");
    handler
        .handle_single_query("CREATE TABLE w_child PARTITION OF w_parent FOR VALUES FROM (0) TO (100)")
        .await
        .expect("child create");
    let tags = command_tags(&drain(&mut client).await);
    assert!(
        tags.iter().any(|t| t == "CREATE TABLE"),
        "PARTITION OF child must complete as CREATE TABLE, got {tags:?}"
    );

    // Child cloned the parent's columns → INSERT/SELECT over the wire work.
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    handler
        .handle_single_query("INSERT INTO w_child (id, label) VALUES (5, 'hi')")
        .await
        .expect("insert");
    let _ = drain(&mut client).await;
    handler
        .handle_single_query("SELECT id, label FROM w_child")
        .await
        .expect("select");
    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 1, "child SELECT must return the inserted row");

    // DETACH then ATTACH PARTITION, each with an "ALTER TABLE" tag. (The
    // order was ATTACH then DETACH while both were no-ops; attaching a table
    // that is a partition already is an error now.)
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    handler
        .handle_single_query("ALTER TABLE w_parent DETACH PARTITION w_child")
        .await
        .expect("detach");
    handler
        .handle_single_query("ALTER TABLE w_parent ATTACH PARTITION w_child FOR VALUES FROM (0) TO (100)")
        .await
        .expect("attach");
    let tags = command_tags(&drain(&mut client).await);
    assert_eq!(
        tags.iter().filter(|t| *t == "ALTER TABLE").count(),
        2,
        "ATTACH and DETACH PARTITION must each complete as ALTER TABLE, got {tags:?}"
    );
}

/// Schema namespacing over the wire: `SET search_path` scopes bare names, both
/// bare and qualified access resolve to the schema-scoped table, and switching
/// back to `public` un-resolves the bare name. FAILS on pre-change code, where
/// `SET search_path` is a silent no-op and every qualifier collapses to bare.
#[tokio::test]
async fn search_path_scopes_bare_names_over_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for stmt in [
        "CREATE SCHEMA wa",
        "SET search_path TO wa",
        "CREATE TABLE wt (v INT)",
        "INSERT INTO wt (v) VALUES (42)",
    ] {
        handler.handle_single_query(stmt).await.expect("setup stmt");
        let _ = drain(&mut client).await;
    }

    // SHOW reflects the current schema over the wire.
    handler.handle_single_query("SHOW search_path").await.expect("show");
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("wa, public"),
        "SHOW search_path must reflect the SET"
    );

    // A bare reference resolves to wa.wt.
    handler
        .handle_single_query("SELECT v FROM wt")
        .await
        .expect("bare select");
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("42"),
        "bare name resolves under search_path"
    );

    // The qualified reference resolves too.
    handler
        .handle_single_query("SELECT v FROM wa.wt")
        .await
        .expect("qualified select");
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("42"),
        "qualified name resolves"
    );

    // Back to public: the bare name no longer resolves (no public `wt`).
    handler
        .handle_single_query("SET search_path TO public")
        .await
        .expect("reset to public");
    let _ = drain(&mut client).await;
    handler
        .handle_single_query("SELECT v FROM wt")
        .await
        .expect("bare select public");
    let out = drain(&mut client).await;
    assert!(
        parse_messages(&out).iter().any(|(t, _)| *t == b'E'),
        "bare `wt` must error under public search_path"
    );
}

/// `search_path` is per-CONNECTION, not process-wide: two connections sharing
/// one `Arc<EmbeddedDatabase>` each resolve bare names against THEIR OWN
/// `search_path`, even when interleaved. This is the cross-session-leak
/// regression guard — a shared `current_schema` field steers connection A's
/// bare `INSERT` to whatever schema connection B set last (silent cross-tenant
/// wrong-table write). Both connections use the SAME bare name `orders`.
#[test]
fn search_path_is_isolated_per_connection() {
    // Dedicated 16 MiB thread: this test's async state machine (~22 awaits of
    // 64 KB-class handler futures across TWO connections) exceeds the 2 MiB
    // default test-thread stack in debug builds. Box::pin cannot help — the
    // machine is constructed on the stack BEFORE the heap move (gdb: stack-
    // probe SIGSEGV at first poll, no recursion). A bigger stack is the
    // deterministic fix; the body is unchanged.
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async move {
                    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
                    let (mut a, mut ca) = test_handler(db.clone());
                    let (mut b, mut cb) = test_handler(db);

                    // Two schemas (created once, globally); each connection will own one.
                    for stmt in ["CREATE SCHEMA sa", "CREATE SCHEMA sb"] {
                        a.handle_single_query(stmt).await.expect("schema");
                        let _ = drain(&mut ca).await;
                    }

                    // Pin each connection's search_path, then create a bare `orders` under each
                    // — they must land in different schemas (sa.orders vs sb.orders).
                    a.handle_single_query("SET search_path TO sa").await.expect("A set");
                    let _ = drain(&mut ca).await;
                    b.handle_single_query("SET search_path TO sb").await.expect("B set");
                    let _ = drain(&mut cb).await;
                    a.handle_single_query("CREATE TABLE orders (v INT)")
                        .await
                        .expect("A create");
                    let _ = drain(&mut ca).await;
                    b.handle_single_query("CREATE TABLE orders (v INT)")
                        .await
                        .expect("B create");
                    let _ = drain(&mut cb).await;

                    // Interleaved bare INSERTs. B set its search_path most recently, so a shared
                    // selector would send BOTH rows to sb.orders. Correct behavior: A -> sa, B -> sb.
                    a.handle_single_query("INSERT INTO orders VALUES (1)")
                        .await
                        .expect("A insert");
                    let _ = drain(&mut ca).await;
                    b.handle_single_query("INSERT INTO orders VALUES (2)")
                        .await
                        .expect("B insert");
                    let _ = drain(&mut cb).await;

                    // Qualified reads prove each row landed in its own schema.
                    a.handle_single_query("SELECT v FROM sa.orders").await.expect("read sa");
                    assert_eq!(
                        first_data_row_text(&drain(&mut ca).await).as_deref(),
                        Some("1"),
                        "A's row is in sa.orders"
                    );
                    b.handle_single_query("SELECT v FROM sb.orders").await.expect("read sb");
                    assert_eq!(
                        first_data_row_text(&drain(&mut cb).await).as_deref(),
                        Some("2"),
                        "B's row is in sb.orders"
                    );

                    // Neither schema's table absorbed the other connection's row.
                    a.handle_single_query("SELECT count(*) FROM sa.orders")
                        .await
                        .expect("count sa");
                    assert_eq!(
                        first_data_row_text(&drain(&mut ca).await).as_deref(),
                        Some("1"),
                        "sa.orders holds exactly one row"
                    );
                    b.handle_single_query("SELECT count(*) FROM sb.orders")
                        .await
                        .expect("count sb");
                    assert_eq!(
                        first_data_row_text(&drain(&mut cb).await).as_deref(),
                        Some("1"),
                        "sb.orders holds exactly one row"
                    );

                    // Each connection's BARE read resolves to its own schema.
                    a.handle_single_query("SELECT v FROM orders").await.expect("A bare");
                    assert_eq!(
                        first_data_row_text(&drain(&mut ca).await).as_deref(),
                        Some("1"),
                        "A bare orders -> sa"
                    );
                    b.handle_single_query("SELECT v FROM orders").await.expect("B bare");
                    assert_eq!(
                        first_data_row_text(&drain(&mut cb).await).as_deref(),
                        Some("2"),
                        "B bare orders -> sb"
                    );

                    // SHOW search_path is per-connection.
                    a.handle_single_query("SHOW search_path").await.expect("A show");
                    assert_eq!(
                        first_data_row_text(&drain(&mut ca).await).as_deref(),
                        Some("sa, public")
                    );
                    b.handle_single_query("SHOW search_path").await.expect("B show");
                    assert_eq!(
                        first_data_row_text(&drain(&mut cb).await).as_deref(),
                        Some("sb, public")
                    );
                });
        })
        .expect("spawn")
        .join()
        .expect("join");
}

/// FIX 1 over the wire: `SET CONSTRAINTS ALL DEFERRED` must arm transaction-
/// scoped FK deferral on the PG simple-query path too. The handler used to ack
/// `SET CONSTRAINTS` as a generic no-op SET, so a wire client's deferred FK
/// never armed and the valid "insert child, then parent, then COMMIT" sequence
/// was rejected IMMEDIATELY at the child insert. Mirrors the embedded
/// `set_constraints_defers_fk_on_partitioned_qualified_parent` (partitioned,
/// schema-qualified parent) but drives every statement through
/// `handle_single_query`. FAILS on pre-change code at the deferred child insert.
#[tokio::test]
async fn set_constraints_defers_fk_over_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    for stmt in [
        "CREATE SCHEMA fkpart9w",
        "SET search_path TO fkpart9w",
        // An ordinary parent: since 5.0 a foreign key referencing a
        // partitioned table is refused (0A000); the subject is SET CONSTRAINTS.
        "CREATE TABLE pk (a int PRIMARY KEY)",
        "CREATE TABLE fk (a int REFERENCES pk DEFERRABLE INITIALLY IMMEDIATE)",
    ] {
        handler.handle_single_query(stmt).await.expect("setup stmt");
        let _ = drain(&mut client).await;
    }

    // Immediate (no SET CONSTRAINTS): a reference to the empty parent is rejected
    // right away — the FK is real over the wire.
    handler
        .handle_single_query("INSERT INTO fk VALUES (1)")
        .await
        .expect_err("immediate FK must reject a reference to the empty parent");
    let _ = drain(&mut client).await;

    // Deferred: child before parent, both land, COMMIT finds the parent. On
    // pre-change code the child INSERT below panics here (rejected immediately
    // because `SET CONSTRAINTS` never armed deferral over the wire).
    for stmt in [
        "BEGIN",
        "SET CONSTRAINTS ALL DEFERRED",
        "INSERT INTO fk VALUES (1)", // child first — accepted only because deferral armed
        "INSERT INTO pk VALUES (1)", // parent gains a=1
        "COMMIT",                    // deferred check finds fkpart9w.pk(a)=1
    ] {
        handler
            .handle_single_query(stmt)
            .await
            .unwrap_or_else(|e| panic!("deferred flow `{stmt}` must succeed over the wire: {e}"));
        let _ = drain(&mut client).await;
    }

    // Both rows are present after the deferred COMMIT.
    handler
        .handle_single_query("SELECT a FROM fk")
        .await
        .expect("select fk");
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("1"),
        "the deferred child row must be committed"
    );
    handler
        .handle_single_query("SELECT a FROM pk")
        .await
        .expect("select pk");
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("1"),
        "the parent row must be committed"
    );

    // Transaction-scoped: after COMMIT the deferral is cleared, so a plain
    // autocommit dangling reference is rejected again.
    handler
        .handle_single_query("INSERT INTO fk VALUES (2)")
        .await
        .expect_err("deferral must not leak past the transaction it was set in");
}

// ---------------------------------------------------------------------------
// Catalog pre-parse interceptor removal: `version()` / `current_database()` /
// `current_user` were served by a blind `String::contains()` substring router
// in `PgCatalog::handle_query` that ran BEFORE the real parser saw the
// statement. ANY statement merely MENTIONING one of these substrings had its
// real content silently discarded and replaced with a canned single-row reply
// — including compound expressions (`current_database() ~ 'x'`), function
// wrapping (`length(version())`), multi-column projections, table scans, and,
// worst of all, WHERE clauses on UPDATE/DELETE (the write never executed while
// the client got a fake SELECT-shaped row). The interceptor is now deleted; the
// real parser/planner/evaluator handles all three uniformly. These tests guard
// (a) the common client-probe forms the interceptor existed for still work, and
// (b) the compound / DML danger cases are now answered correctly.
// ---------------------------------------------------------------------------

/// (a) Regression safety: the bare `version()` probe (SQLAlchemy / psql /
/// pgAdmin / DBeaver) still returns exactly one row/column with the version
/// string via the real evaluator path — no interceptor required.
#[tokio::test]
async fn test_wire_bare_version_still_works() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler.handle_single_query("SELECT version()").await.unwrap();
    let out = drain(&mut client).await;
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "version() must return exactly one row");
    assert_eq!(rows[0].len(), 1, "version() must return exactly one column");
    let text = first_data_row_text(&out).expect("version text");
    assert!(
        text.starts_with("PostgreSQL 18.0"),
        "version() must return the PostgreSQL version banner, got {text:?}"
    );
    assert!(
        text.contains("PG Wire Protocol v3.0"),
        "version() must include wire protocol label, got {text:?}"
    );
    assert!(
        text.contains(env!("CARGO_PKG_VERSION")),
        "version() must include crate version, got {text:?}"
    );
}

/// (a) Regression safety: `current_database()` still returns one row/column
/// `"heliosdb"` via the real evaluator path.
#[tokio::test]
async fn test_wire_bare_current_database_still_works() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler.handle_single_query("SELECT current_database()").await.unwrap();
    let out = drain(&mut client).await;
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "current_database() must return exactly one row");
    assert_eq!(rows[0].len(), 1, "current_database() must return exactly one column");
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("heliosdb"),
        "current_database() must return the database name"
    );
}

/// (a) Regression safety — the critical one: bare `current_user` (the PG
/// KEYWORD form, no parentheses — exactly how real clients write it, and the
/// form the deleted interceptor's `contains("current_user") && starts_with
/// ("select")` substring check was the ONLY thing answering) still returns one
/// row/column `"heliosdb"`. This proves the real parser turns the bare keyword
/// into an `Expr::Function` that the evaluator's `"current_user"` arm handles
/// independently, with no interceptor.
#[tokio::test]
async fn test_wire_bare_current_user_still_works() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler.handle_single_query("SELECT current_user").await.unwrap();
    let out = drain(&mut client).await;
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "current_user must return exactly one row");
    assert_eq!(rows[0].len(), 1, "current_user must return exactly one column");
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("heliosdb"),
        "bare current_user keyword must return the user name via the real evaluator"
    );
}

/// (b) `current_database() ~ 'hel'` is a boolean predicate, NOT a request for
/// the database name. Pre-fix the substring router hijacked it and returned
/// `[('heliosdb',)]`. It must now evaluate to boolean `true` (`'heliosdb'`
/// matches `hel`). Boolean text wire format is `t` / `f`.
#[tokio::test]
async fn test_wire_current_database_with_operator_not_hijacked() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_single_query("SELECT current_database() ~ 'hel'")
        .await
        .unwrap();
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("t"),
        "current_database() ~ 'hel' must evaluate to boolean true, not return the db name"
    );
}

/// (b) `current_user ~ 'nomatchxyz'` must evaluate to boolean `false`
/// (`'heliosdb'` does not match `nomatchxyz`), not return the canned user row.
#[tokio::test]
async fn test_wire_current_user_with_operator_not_hijacked() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_single_query("SELECT current_user ~ 'nomatchxyz'")
        .await
        .unwrap();
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("f"),
        "current_user ~ 'nomatchxyz' must evaluate to boolean false, not return the user name"
    );
}

/// (b) `length(version()) > 0` proves the WRAPPING function call determines the
/// query's real semantics now: the bare `version()` marker no longer short-
/// circuits the statement. The version string is non-empty, so this is `true`.
#[tokio::test]
async fn test_wire_version_wrapped_in_function_not_hijacked() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_single_query("SELECT length(version()) > 0")
        .await
        .unwrap();
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("t"),
        "length(version()) > 0 must evaluate to boolean true, not return the raw version string"
    );
}

/// (c) The high-severity case: a WHERE clause that merely MENTIONS
/// `current_user` must still SCAN AND FILTER the real table, not short-circuit
/// to a fake `current_user` row. Non-matching pattern → zero rows; matching
/// pattern → the real table rows.
#[tokio::test]
async fn test_wire_where_clause_with_current_user_scans_real_table() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for stmt in [
        "CREATE TABLE wcu (id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO wcu VALUES (1, 'alice'), (2, 'bob')",
    ] {
        handler.handle_single_query(stmt).await.expect("setup");
        let _ = drain(&mut client).await;
    }

    // `current_user` ('heliosdb') does NOT match 'nomatchxyz' → the predicate is
    // false for every row → the table is scanned and ZERO rows come back. A
    // hijack would instead return a fake single 'heliosdb' row.
    handler
        .handle_single_query("SELECT * FROM wcu WHERE current_user ~ 'nomatchxyz'")
        .await
        .expect("filtered select");
    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(
        rows.len(),
        0,
        "non-matching current_user predicate must scan the table and return zero rows, not a fake row"
    );

    // `current_user` DOES match 'helios' (substring of 'heliosdb') → predicate
    // true for every row → the REAL table rows come back (id/name), never the
    // canned 'heliosdb' text.
    handler
        .handle_single_query("SELECT id, name FROM wcu WHERE current_user ~ 'helios' ORDER BY id")
        .await
        .expect("matching select");
    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 2, "matching predicate must return the real table rows");
    assert_eq!(rows[0][0].as_deref(), Some(b"1".as_ref()));
    assert_eq!(rows[0][1].as_deref(), Some(b"alice".as_ref()));
    assert_eq!(rows[1][0].as_deref(), Some(b"2".as_ref()));
    assert_eq!(rows[1][1].as_deref(), Some(b"bob".as_ref()));
}

/// (c) The worst case: an `UPDATE ... WHERE current_database() = '...'` must
/// actually EXECUTE as an UPDATE (reporting a real `UPDATE <n>` command tag),
/// not be hijacked into a fake SELECT-shaped reply the client can't distinguish
/// from a real write. First an always-false condition → `UPDATE 0` and the row
/// is untouched; then an always-true condition → the row is genuinely mutated.
#[tokio::test]
async fn test_wire_update_with_current_database_in_where_actually_executes() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for stmt in [
        "CREATE TABLE wud (id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO wud VALUES (1, 'before')",
    ] {
        handler.handle_single_query(stmt).await.expect("setup");
        let _ = drain(&mut client).await;
    }

    // Always-false: current_database() is 'heliosdb', never 'nonexistent_db_name'.
    // A real UPDATE runs and matches zero rows → the `UPDATE 0` command tag. A
    // hijack would emit a SELECT-shaped response with no UPDATE tag at all.
    handler
        .handle_single_query("UPDATE wud SET name = 'after' WHERE current_database() = 'nonexistent_db_name'")
        .await
        .expect("update with always-false predicate");
    let tags = command_tags(&drain(&mut client).await);
    assert!(
        tags.iter().any(|t| t == "UPDATE 0"),
        "an UPDATE whose WHERE mentions current_database() must execute and report `UPDATE 0`, got {tags:?}"
    );

    // The row must be untouched by the zero-match UPDATE.
    handler
        .handle_single_query("SELECT name FROM wud WHERE id = 1")
        .await
        .expect("verify unchanged");
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("before"),
        "the always-false UPDATE must not have mutated the row"
    );

    // Always-true: current_database() = 'heliosdb' → the UPDATE genuinely
    // applies (`UPDATE 1`) and the follow-up read sees the new value.
    handler
        .handle_single_query("UPDATE wud SET name = 'after' WHERE current_database() = 'heliosdb'")
        .await
        .expect("update with always-true predicate");
    let tags = command_tags(&drain(&mut client).await);
    assert!(
        tags.iter().any(|t| t == "UPDATE 1"),
        "the always-true UPDATE must execute and report `UPDATE 1`, got {tags:?}"
    );
    handler
        .handle_single_query("SELECT name FROM wud WHERE id = 1")
        .await
        .expect("verify changed");
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("after"),
        "the always-true UPDATE must have genuinely applied the new value"
    );
}

/// Multi-element `CREATE SCHEMA foo CREATE TABLE … CREATE TABLE …` over the
/// wire: it must complete as `CREATE SCHEMA` and create both tables under the
/// new schema (the second bare-referencing the first), reachable via a follow-up
/// schema-qualified SELECT. Proves the fix routes through
/// `execute_in_transaction_inner` and so is reachable from the wire path, not
/// just the embedded `db.execute()` entry point. FAILS on pre-change code with a
/// `SQL parse error: … Expected: end of statement, found: CREATE`.
#[tokio::test]
async fn test_wire_multi_element_create_schema() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query(
            "CREATE SCHEMA wms \
             CREATE TABLE tbl1(f1 int PRIMARY KEY) \
             CREATE TABLE tbl2(f1 int REFERENCES tbl1)",
        )
        .await
        .expect("multi-element create schema over wire");
    let tags = command_tags(&drain(&mut client).await);
    assert!(
        tags.iter().any(|t| t == "CREATE SCHEMA"),
        "multi-element CREATE SCHEMA must complete as `CREATE SCHEMA`, got {tags:?}"
    );

    // Populate the schema-qualified tables (the FK resolves to wms.tbl1).
    handler
        .handle_single_query("INSERT INTO wms.tbl1 (f1) VALUES (11)")
        .await
        .expect("insert parent");
    let _ = drain(&mut client).await;
    handler
        .handle_single_query("INSERT INTO wms.tbl2 (f1) VALUES (11)")
        .await
        .expect("insert child referencing parent");
    let _ = drain(&mut client).await;

    // A follow-up SELECT against the newly created schema-qualified table
    // returns the row.
    handler
        .handle_single_query("SELECT f1 FROM wms.tbl2")
        .await
        .expect("select from newly created schema table");
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("11"),
        "the wire-created multi-element schema tables must be queryable and hold the inserted row"
    );

    // The cross-element FK genuinely enforces against wms.tbl1. A plain
    // (non-RETURNING) DML error propagates as a genuine `Err` from
    // `handle_single_query` itself — only the SELECT arm in handler.rs catches
    // and converts an error to a wire ErrorResponse inline; the plain-DML arm
    // propagates via `?` and relies on the higher-level simple-query run-loop
    // (not present when calling `handle_single_query` directly here) to convert
    // it to wire bytes. Assert on the propagated error directly instead.
    let err = handler
        .handle_single_query("INSERT INTO wms.tbl2 (f1) VALUES (999)")
        .await
        .expect_err("a dangling FK reference must be rejected");
    assert!(
        err.to_string().contains("wms.tbl1"),
        "the FK violation must reference wms.tbl1, proving tbl2's FK resolved into the new schema, got: {err}"
    );
}

/// Task #38 — the exact silent-write-loss reproducer from the audit. An
/// `UPDATE … SET note='see pg_tables' …` merely MENTIONS `pg_tables` inside a
/// string literal. Before the fix, `PgCatalog::handle_query`'s bare `pg_tables`
/// dispatch intercepted it on the raw statement text, returned the canned
/// SELECT-shaped pg_tables rows, and the UPDATE NEVER EXECUTED — a silent write
/// loss the client couldn't detect. After F1 (statement-kind gate) the UPDATE
/// runs for real: the command tag is `UPDATE 1` (not a SELECT-shaped reply) and
/// the mutated value is visible on read-back.
#[tokio::test]
async fn test_wire_update_with_pg_tables_in_literal_actually_executes() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for stmt in [
        "CREATE TABLE inventory (id INT PRIMARY KEY, note TEXT)",
        "INSERT INTO inventory VALUES (1, 'before')",
    ] {
        handler.handle_single_query(stmt).await.expect("setup");
        let _ = drain(&mut client).await;
    }

    // The literal mentions `pg_tables`. This must EXECUTE as an UPDATE and
    // report `UPDATE 1` — never a canned pg_tables SELECT response.
    handler
        .handle_single_query("UPDATE inventory SET note='see pg_tables' WHERE id=1")
        .await
        .expect("update with pg_tables in literal must execute");
    let tags = command_tags(&drain(&mut client).await);
    assert!(
        tags.iter().any(|t| t == "UPDATE 1"),
        "an UPDATE whose literal mentions pg_tables must execute and report `UPDATE 1`, got {tags:?}"
    );

    // The new value must have genuinely persisted.
    handler
        .handle_single_query("SELECT note FROM inventory WHERE id = 1")
        .await
        .expect("read back");
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("see pg_tables"),
        "the UPDATE must have genuinely written the new note value"
    );
}

// ---------------------------------------------------------------------------
// HC3 — catalog introspection over the WIRE.
//
// The repo's documented gotcha is that embedded tests never execute
// `src/protocol/postgres/catalog.rs`, so a catalog view could pass every
// embedded test and still be empty (or mis-shaped) for the only clients that
// matter here: psql, psycopg, JDBC, sqlx, drizzle-kit, Prisma. These tests
// drive the real PG wire — simple query AND the extended Parse/Describe/Bind/
// Execute path — and are the acceptance criterion for HC3; the embedded suite
// (tests/catalog_introspection_tests.rs) is the regression floor beneath them.
// ---------------------------------------------------------------------------

/// Decode the RowDescription column names from a backend byte stream.
/// Field layout after the NUL-terminated name: table_oid i32, col_attnum i16,
/// type_oid i32, type_len i16, type_mod i32, format i16 = 18 fixed bytes.
fn row_description_names(bytes: &[u8]) -> Vec<String> {
    for (ty, payload) in parse_messages(bytes) {
        if ty != b'T' {
            continue;
        }
        let n = i16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut pos = 2usize;
        let mut out = Vec::with_capacity(n);
        for _ in 0..n {
            let end = payload[pos..]
                .iter()
                .position(|&b| b == 0)
                .map(|i| pos + i)
                .expect("RowDescription field name must be NUL-terminated");
            out.push(String::from_utf8_lossy(&payload[pos..end]).to_string());
            pos = end + 1 + 18;
        }
        return out;
    }
    Vec::new()
}

/// Column index by name in a RowDescription, panicking with the full list.
fn rd_index(names: &[String], want: &str) -> usize {
    names
        .iter()
        .position(|n| n == want)
        .unwrap_or_else(|| panic!("column `{want}` missing from RowDescription; got {names:?}"))
}

/// Text of a DataRow cell, `None` for SQL NULL.
fn cell(row: &[Option<Vec<u8>>], idx: usize) -> Option<String> {
    row.get(idx)
        .and_then(|v| v.as_ref())
        .map(|b| String::from_utf8_lossy(b).to_string())
}

/// THE regression this whole change exists for. The single most common ORM
/// introspection query in existence — Prisma / Drizzle / Rails / SQLAlchemy all
/// send some variant of it — used to come back from the PG wire with ZERO ROWS,
/// because the wire's fixed 7-column `information_schema.columns` shape had no
/// `table_schema` at all: `row_value` returned NULL for it and `lit_eq_value`
/// dropped every row. Written WITHOUT spaces around `=` it instead hit the
/// "unknown predicate, keep the row" branch and then `project_columns` silently
/// DROPPED `table_schema` from the projection, so the client got 5 columns where
/// it asked for 6 — a different shape than RowDescription implied.
///
/// Both spellings must now return rows AND exactly the six requested columns.
#[tokio::test]
async fn wire_orm_columns_introspection_returns_six_columns_and_rows() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_single_query("CREATE TABLE wire_orm (id INT PRIMARY KEY, name TEXT)")
        .await
        .expect("create table");
    let _ = drain(&mut client).await;

    for sql in [
        "SELECT table_schema, table_name, column_name, data_type, is_nullable, column_default \
         FROM information_schema.columns WHERE table_schema = 'public'",
        "SELECT table_schema, table_name, column_name, data_type, is_nullable, column_default \
         FROM information_schema.columns WHERE table_schema='public'",
    ] {
        handler.handle_single_query(sql).await.expect("introspection query");
        let out = drain(&mut client).await;
        let names = row_description_names(&out);
        assert_eq!(
            names,
            vec![
                "table_schema".to_string(),
                "table_name".to_string(),
                "column_name".to_string(),
                "data_type".to_string(),
                "is_nullable".to_string(),
                "column_default".to_string(),
            ],
            "RowDescription must be exactly the six requested columns for `{sql}`"
        );

        let rows = data_rows(&out);
        assert!(
            !rows.is_empty(),
            "the ORM introspection query must return rows over the wire for `{sql}` (this returned ZERO before HC3)"
        );
        for row in &rows {
            assert_eq!(
                row.len(),
                6,
                "every DataRow must carry the six columns RowDescription promised"
            );
            assert_eq!(
                cell(row, 0).as_deref(),
                Some("public"),
                "WHERE table_schema = 'public' must actually filter"
            );
        }
        assert!(
            rows.iter().any(|r| cell(r, 1).as_deref() == Some("wire_orm")),
            "the user table's columns must be present for `{sql}`"
        );
    }
}

/// Schema namespacing over the wire: the deleted wire copy HARDCODED
/// `table_schema = 'public'` and emitted the raw `app.t` storage key as
/// `table_name`, so a table in another schema was reported twice-wrong. The
/// registry splits the key correctly and now answers the wire too.
#[tokio::test]
async fn wire_information_schema_reports_the_real_schema() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    for stmt in ["CREATE SCHEMA wapp", "CREATE TABLE wapp.t (c INT)"] {
        handler.handle_single_query(stmt).await.expect("setup");
        let _ = drain(&mut client).await;
    }

    handler
        .handle_single_query("SELECT table_schema, table_name FROM information_schema.tables")
        .await
        .expect("tables");
    let out = drain(&mut client).await;
    let rows = data_rows(&out);
    assert!(
        rows.iter()
            .any(|r| cell(r, 0).as_deref() == Some("wapp") && cell(r, 1).as_deref() == Some("t")),
        "a table in schema `wapp` must report table_schema='wapp', table_name='t' over the wire; got {rows:?}"
    );
    assert!(
        !rows.iter().any(|r| cell(r, 1).as_deref() == Some("wapp.t")),
        "table_name must never be the raw `schema.table` storage key"
    );

    // information_schema.schemata must enumerate the real schema list, not the
    // three hardcoded rows the wire copy returned.
    handler
        .handle_single_query("SELECT schema_name FROM information_schema.schemata")
        .await
        .expect("schemata");
    let schemata = data_rows(&drain(&mut client).await);
    assert!(
        schemata.iter().any(|r| cell(r, 0).as_deref() == Some("wapp")),
        "information_schema.schemata must list a CREATE SCHEMA schema; got {schemata:?}"
    );

    // The embedded route must agree exactly — the divergence is what HC3 removes.
    // NOTE: `Value`'s Display quotes strings, so unwrap the raw text explicitly
    // rather than comparing `'wapp'` against the wire's `wapp`.
    let raw = |v: &crate::Value| -> String {
        match v {
            crate::Value::String(s) => s.clone(),
            other => other.to_string(),
        }
    };
    let (embedded, cols) = db
        .query_with_columns("SELECT table_schema, table_name FROM information_schema.tables")
        .expect("embedded tables");
    assert_eq!(cols, vec!["table_schema".to_string(), "table_name".to_string()]);
    let embedded_pairs: Vec<(String, String)> = embedded
        .iter()
        .map(|r| (raw(&r.values[0]), raw(&r.values[1])))
        .collect();
    let wire_pairs: Vec<(String, String)> = rows
        .iter()
        .map(|r| (cell(r, 0).unwrap_or_default(), cell(r, 1).unwrap_or_default()))
        .collect();
    assert_eq!(
        wire_pairs, embedded_pairs,
        "the wire and embedded routes must return identical information_schema.tables rows"
    );
}

/// Extended-query family (psycopg / JDBC / sqlx / node-postgres all use it):
/// Describe derives RowDescription at PARSE time — before HC3 from the wire's
/// fixed shape, now from the planner. Describe and Execute MUST agree, or
/// SQLAlchemy's psycopg dialect raises. Guards handler_extended.rs:68 / :304.
#[tokio::test]
async fn wire_extended_describe_matches_execute_for_catalog_views() {
    use super::messages::DescribeTarget;

    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for stmt in [
        "CREATE TABLE wext (id INT PRIMARY KEY, name TEXT)",
        "CREATE VIEW wext_v AS SELECT id FROM wext",
    ] {
        handler.handle_single_query(stmt).await.expect("setup");
        let _ = drain(&mut client).await;
    }

    for (idx, sql) in [
        "SELECT table_name, column_name FROM information_schema.columns WHERE table_schema = 'public'",
        "SELECT schemaname, viewname, definition FROM pg_views",
    ]
    .iter()
    .enumerate()
    {
        let stmt_name = format!("hc3s{idx}");
        let portal = format!("hc3p{idx}");

        handler
            .handle_parse_extended(stmt_name.clone(), (*sql).to_string(), vec![])
            .await
            .expect("parse");
        handler
            .handle_describe_extended(DescribeTarget::Statement, stmt_name.clone())
            .await
            .expect("describe");
        let describe_names = row_description_names(&drain(&mut client).await);
        assert!(
            !describe_names.is_empty(),
            "Describe must produce a RowDescription for `{sql}`"
        );

        handler
            .handle_bind_extended(portal.clone(), stmt_name, vec![], vec![], vec![])
            .await
            .expect("bind");
        handler.handle_execute_extended(portal, 0).await.expect("execute");
        let out = drain(&mut client).await;
        let rows = data_rows(&out);
        assert!(!rows.is_empty(), "Execute must return rows for `{sql}`");
        for row in &rows {
            assert_eq!(
                row.len(),
                describe_names.len(),
                "Describe promised {} columns but Execute sent {} for `{sql}`",
                describe_names.len(),
                row.len()
            );
        }
    }
}

/// Views are visible over the wire on every surface at once.
#[tokio::test]
async fn wire_views_are_visible_in_pg_views_and_pg_class() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for stmt in [
        "CREATE TABLE wv_base (id INT PRIMARY KEY, n INT)",
        "CREATE VIEW wv AS SELECT id, n FROM wv_base",
    ] {
        handler.handle_single_query(stmt).await.expect("setup");
        let _ = drain(&mut client).await;
    }

    handler
        .handle_single_query("SELECT viewname, definition FROM pg_views")
        .await
        .expect("pg_views");
    let out = drain(&mut client).await;
    let names = row_description_names(&out);
    assert_eq!(names, vec!["viewname".to_string(), "definition".to_string()]);
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "one view exists; got {rows:?}");
    assert_eq!(cell(&rows[0], 0).as_deref(), Some("wv"));
    assert!(
        cell(&rows[0], 1).unwrap_or_default().contains("wv_base"),
        "pg_views.definition must be the stored body over the wire"
    );

    handler
        .handle_single_query("SELECT relname FROM pg_class WHERE relkind = 'v'")
        .await
        .expect("pg_class");
    let cls = data_rows(&drain(&mut client).await);
    assert!(
        cls.iter().any(|r| cell(r, 0).as_deref() == Some("wv")),
        "pg_class must expose the view with relkind='v' over the wire; got {cls:?}"
    );
}

/// `pg_indexes` moved from the wire router into the registry; it must still
/// answer over the wire (this is the "port, don't drop" check).
#[tokio::test]
async fn wire_pg_indexes_still_answers_after_the_migration() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for stmt in [
        "CREATE TABLE wpi (id INT PRIMARY KEY, email TEXT)",
        "CREATE INDEX wpi_email_idx ON wpi(email)",
    ] {
        handler.handle_single_query(stmt).await.expect("setup");
        let _ = drain(&mut client).await;
    }

    handler
        .handle_single_query("SELECT indexname, indexdef FROM pg_indexes")
        .await
        .expect("pg_indexes");
    let out = drain(&mut client).await;
    assert_eq!(
        row_description_names(&out),
        vec!["indexname".to_string(), "indexdef".to_string()]
    );
    let rows = data_rows(&out);
    assert!(
        rows.iter().any(|r| cell(r, 0).as_deref() == Some("wpi_email_idx")),
        "the manual index must still be listed over the wire; got {rows:?}"
    );
    assert!(
        rows.iter().any(|r| cell(r, 0).as_deref() == Some("wpi_pkey")),
        "the primary-key index must still be listed over the wire; got {rows:?}"
    );
}

/// Aggregates, GROUP BY and the drizzle-kit triple JOIN must keep working after
/// the deferral — they are the reason the deferral pattern existed at all.
#[tokio::test]
async fn wire_catalog_aggregates_and_joins_still_work() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_single_query("CREATE TABLE wagg (id INT PRIMARY KEY, name TEXT)")
        .await
        .expect("setup");
    let _ = drain(&mut client).await;

    handler
        .handle_single_query("SELECT count(*) FROM information_schema.tables")
        .await
        .expect("count");
    let count = first_data_row_text(&drain(&mut client).await).expect("count value");
    assert!(
        count.parse::<i64>().map(|n| n > 0).unwrap_or(false),
        "count(*) over information_schema.tables must be a positive integer, got {count:?}"
    );

    handler
        .handle_single_query("SELECT table_schema, count(*) FROM information_schema.columns GROUP BY table_schema")
        .await
        .expect("group by");
    let grouped = data_rows(&drain(&mut client).await);
    assert!(
        !grouped.is_empty(),
        "GROUP BY over information_schema.columns must return rows"
    );

    // drizzle-kit's introspection shape: three catalog views in one statement.
    // This shape ALREADY deferred to the planner before HC3 (the old
    // `needs_planner` check fired on " join "), so a failure here is a planner
    // gap, not an HC3 regression — but it must not start failing because of
    // this change either, which is exactly what the pin is for.
    handler
        .handle_single_query(
            "SELECT tc.constraint_name FROM information_schema.table_constraints tc \
             JOIN information_schema.key_column_usage kcu ON kcu.constraint_name = tc.constraint_name \
             JOIN information_schema.constraint_column_usage ccu ON ccu.constraint_name = tc.constraint_name",
        )
        .await
        .expect("drizzle triple join must plan and execute");
    let joined = data_rows(&drain(&mut client).await);
    assert!(
        !joined.is_empty(),
        "the drizzle-kit triple JOIN must return the table's PK constraint; got {joined:?}"
    );
}

/// NULL edge over the wire: a NOT NULL column with a DEFAULT and a nullable
/// column with none must render 'NO'/'YES' and a real SQL NULL (-1 length),
/// not an empty string.
#[tokio::test]
async fn wire_information_schema_columns_null_and_default_rendering() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_single_query("CREATE TABLE wnull (a INT NOT NULL DEFAULT 7, b TEXT)")
        .await
        .expect("setup");
    let _ = drain(&mut client).await;

    handler
        .handle_single_query(
            "SELECT column_name, is_nullable, column_default FROM information_schema.columns \
             WHERE table_name = 'wnull'",
        )
        .await
        .expect("columns");
    let out = drain(&mut client).await;
    let names = row_description_names(&out);
    let name_idx = rd_index(&names, "column_name");
    let null_idx = rd_index(&names, "is_nullable");
    let def_idx = rd_index(&names, "column_default");

    let rows = data_rows(&out);
    assert_eq!(rows.len(), 2, "two columns on wnull; got {rows:?}");

    let a = rows
        .iter()
        .find(|r| cell(r, name_idx).as_deref() == Some("a"))
        .expect("column a");
    assert_eq!(cell(a, null_idx).as_deref(), Some("NO"));
    assert!(
        cell(a, def_idx).unwrap_or_default().contains('7'),
        "a's default must read back as 7 over the wire"
    );

    let b = rows
        .iter()
        .find(|r| cell(r, name_idx).as_deref() == Some("b"))
        .expect("column b");
    assert_eq!(cell(b, null_idx).as_deref(), Some("YES"));
    assert_eq!(
        cell(b, def_idx),
        None,
        "a column with no default must be a real wire NULL, not an empty string"
    );
}

/// Task #38 boundary regression, re-pinned after the branch deletions: user
/// tables whose names merely CONTAIN a catalog marker must never be shadowed by
/// the catalog router. `pg_views_backup` and `app_pg_indexes` are the exact
/// shapes the word-boundary matcher exists for, and both markers just lost
/// their dispatch branches — the marker list keeps them, so the boundary check
/// is still the only thing standing between a user table and interception.
#[tokio::test]
async fn wire_user_tables_named_after_catalog_views_are_not_shadowed() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for stmt in [
        "CREATE TABLE pg_views_backup (id INT PRIMARY KEY, note TEXT)",
        "CREATE TABLE app_pg_indexes (id INT PRIMARY KEY, note TEXT)",
        "INSERT INTO pg_views_backup VALUES (1, 'mine')",
        "INSERT INTO app_pg_indexes VALUES (1, 'also mine')",
    ] {
        handler.handle_single_query(stmt).await.expect("setup");
        let _ = drain(&mut client).await;
    }

    for (table, expected) in [("pg_views_backup", "mine"), ("app_pg_indexes", "also mine")] {
        handler
            .handle_single_query(&format!("SELECT note FROM {table} WHERE id = 1"))
            .await
            .expect("user table read");
        assert_eq!(
            first_data_row_text(&drain(&mut client).await).as_deref(),
            Some(expected),
            "`{table}` is a USER table and must never be shadowed by the catalog router"
        );
    }
}

/// CHECK clauses reach the wire as SQL, not as the internal encoding.
#[tokio::test]
async fn wire_check_constraints_expose_the_clause() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_single_query("CREATE TABLE wck (qty INT, CONSTRAINT wck_qty_pos CHECK (qty > 0))")
        .await
        .expect("setup");
    let _ = drain(&mut client).await;

    handler
        .handle_single_query("SELECT constraint_name, check_clause FROM information_schema.check_constraints")
        .await
        .expect("check_constraints");
    let out = drain(&mut client).await;
    let rows = data_rows(&out);
    let row = rows
        .iter()
        .find(|r| cell(r, 0).as_deref() == Some("wck_qty_pos"))
        .unwrap_or_else(|| panic!("the CHECK must be listed over the wire; got {rows:?}"));
    let clause = cell(row, 1).unwrap_or_default();
    assert!(
        clause.contains("qty") && clause.contains('>'),
        "check_clause must be the SQL predicate over the wire, got {clause:?}"
    );
    assert!(
        !clause.contains("BinaryExpr"),
        "check_clause must not leak the internal expression encoding, got {clause:?}"
    );
}

// ---------------------------------------------------------------------------
// HC4 — roles / grants over the wire.
//
// These cover the paths the embedded suite CANNOT reach: the catalog
// interceptor's psql `\du` response, the command tags, and the SET intercept.
//
// Enforcement of what these record has its own suites (`tests/privilege_*.rs`).
// ---------------------------------------------------------------------------

/// SQLSTATE codes carried by every ErrorResponse in a byte stream.
/// ErrorResponse payload is a sequence of (field-type byte, NUL-terminated
/// string); field `C` is the SQLSTATE.
fn sqlstates(bytes: &[u8]) -> Vec<String> {
    let mut out = Vec::new();
    for (ty, payload) in parse_messages(bytes) {
        if ty != b'E' {
            continue;
        }
        let mut pos = 0;
        while pos < payload.len() && payload[pos] != 0 {
            let field = payload[pos];
            pos += 1;
            let start = pos;
            while pos < payload.len() && payload[pos] != 0 {
                pos += 1;
            }
            if field == b'C' {
                out.push(String::from_utf8_lossy(&payload[start..pos]).to_string());
            }
            pos += 1;
        }
    }
    out
}

/// psql's `\du` response is served by the catalog interceptor. It used to be
/// two hardcoded all-privilege superusers; it must now reflect the persisted
/// role catalog, with the created role's REAL bits.
#[tokio::test]
async fn wire_du_reflects_a_created_role() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_single_query("CREATE ROLE reporter NOLOGIN")
        .await
        .expect("CREATE ROLE over the wire");
    let _ = drain(&mut client).await;

    // The 11-column shape psql sends for \du.
    handler
        .handle_single_query(
            "SELECT r.rolname, r.rolsuper, r.rolinherit, r.rolcreaterole, r.rolcreatedb, \
             r.rolcanlogin, r.rolconnlimit, r.rolvaliduntil FROM pg_catalog.pg_roles r ORDER BY 1",
        )
        .await
        .expect("\\du query");
    let out = drain(&mut client).await;
    let rows = data_rows(&out);
    let row = rows
        .iter()
        .find(|r| cell(r, 0).as_deref() == Some("reporter"))
        .unwrap_or_else(|| panic!("\\du must list the created role; got {rows:?}"));
    // The wire renders booleans as PostgreSQL does: `t` / `f`.
    assert_eq!(
        cell(row, 1).as_deref(),
        Some("f"),
        "a created role is NOT a superuser — \\du used to claim it was"
    );
    assert_eq!(cell(row, 5).as_deref(), Some("f"), "NOLOGIN must be reported");
    // The built-ins are still listed for compatibility.
    assert!(
        rows.iter().any(|r| cell(r, 0).as_deref() == Some("postgres")),
        "the virtual built-in must remain listed"
    );
}

/// A GRANT issued over the wire is stored, and `table_privileges` reports it —
/// through the planner, since the substring router now defers these views.
#[tokio::test]
async fn wire_grant_is_stored_and_visible_in_table_privileges() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for setup in [
        "CREATE TABLE orders (id INT PRIMARY KEY)",
        "CREATE ROLE app",
        "GRANT SELECT ON orders TO app",
    ] {
        handler
            .handle_single_query(setup)
            .await
            .unwrap_or_else(|e| panic!("{setup}: {e}"));
        let out = drain(&mut client).await;
        assert!(
            sqlstates(&out).is_empty(),
            "{setup} must not error over the wire: {:?}",
            sqlstates(&out)
        );
    }

    handler
        .handle_single_query("SELECT grantee, table_name, privilege_type FROM information_schema.table_privileges")
        .await
        .expect("table_privileges");
    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(
        rows.len(),
        1,
        "the stored grant must be visible over the wire: {rows:?}"
    );
    assert_eq!(cell(&rows[0], 0).as_deref(), Some("app"));
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("orders"));
    assert_eq!(cell(&rows[0], 2).as_deref(), Some("SELECT"));
}

/// Command tags: PostgreSQL parity. `GRANT` used to report `OK 0`, which made a
/// stored grant indistinguishable from the old discard-everything no-op.
#[tokio::test]
async fn wire_role_ddl_command_tags() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_single_query("CREATE TABLE orders (id INT PRIMARY KEY)")
        .await
        .unwrap();
    let _ = drain(&mut client).await;

    for (sql, tag) in [
        ("CREATE ROLE app", "CREATE ROLE"),
        ("ALTER ROLE app WITH LOGIN", "ALTER ROLE"),
        ("GRANT SELECT ON orders TO app", "GRANT"),
        ("REVOKE SELECT ON orders FROM app", "REVOKE"),
        ("DROP ROLE app", "DROP ROLE"),
        ("CREATE USER u LOGIN", "CREATE ROLE"),
        ("DROP USER u", "DROP ROLE"),
    ] {
        handler
            .handle_single_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let out = drain(&mut client).await;
        assert!(sqlstates(&out).is_empty(), "{sql} errored: {:?}", sqlstates(&out));
        assert!(
            command_tags(&out).iter().any(|t| t == tag),
            "{sql} must report the `{tag}` tag, got {:?}",
            command_tags(&out)
        );
    }
}

/// `SET ROLE <x>` used to be acked with `SET` and zero effect — telling a
/// client it had dropped to a restricted identity when it had not. It is run
/// on the session now (5.0; through 4.42 it was refused with 0A000): a role
/// that does not exist is 42704, never an ack. `SET ROLE NONE` acks.
#[tokio::test]
async fn wire_set_role_errors_but_set_role_none_still_acks() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for sql in ["SET ROLE readonly_user", "SET SESSION AUTHORIZATION readonly_user"] {
        handler
            .handle_single_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let out = drain(&mut client).await;
        assert_eq!(
            sqlstates(&out),
            vec!["42704".to_string()],
            "{sql} names a role that does not exist: undefined_object, not a silent SET ack"
        );
        assert!(
            !command_tags(&out).iter().any(|t| t == "SET"),
            "{sql} must NOT be acknowledged as a successful SET"
        );
    }

    for sql in ["SET ROLE NONE", "SET SESSION AUTHORIZATION DEFAULT"] {
        handler
            .handle_single_query(sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let out = drain(&mut client).await;
        assert!(
            sqlstates(&out).is_empty(),
            "{sql} must not error: {:?}",
            sqlstates(&out)
        );
        assert!(
            command_tags(&out).iter().any(|t| t == "SET"),
            "{sql} is a genuine no-op and must still ack"
        );
    }

    // A GUC whose name merely starts with `role` must keep the generic ack.
    handler.handle_single_query("SET role_cache = on").await.unwrap();
    let out = drain(&mut client).await;
    assert!(
        command_tags(&out).iter().any(|t| t == "SET"),
        "an unrelated GUC must not be mistaken for SET ROLE"
    );
}

/// SQLSTATE mapping for the role errors: 42710 duplicate_object,
/// 42704 undefined_object, 2BP01 dependent_objects_still_exist.
///
/// Driven through `dispatch_message` — the connection run loop's own body —
/// NOT through `handle_single_query` directly: a failing DDL statement
/// deliberately propagates out of the per-statement handler (so a
/// multi-statement simple query aborts on the first failure), and the
/// ErrorResponse a client actually receives is rendered one level up. Calling
/// the inner handler and unwrapping would assert a contract no driver sees.
#[tokio::test]
async fn wire_role_error_sqlstates() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for setup in [
        "CREATE TABLE orders (id INT PRIMARY KEY)",
        "CREATE ROLE app",
        "GRANT SELECT ON orders TO app",
    ] {
        handler
            .dispatch_message(FrontendMessage::Query { query: setup.into() })
            .await
            .unwrap_or_else(|e| panic!("{setup}: {e}"));
        let out = drain(&mut client).await;
        assert!(
            sqlstates(&out).is_empty(),
            "{setup} must succeed over the wire, got {:?}",
            sqlstates(&out)
        );
    }

    for (sql, code) in [
        ("CREATE ROLE app", "42710"),
        ("DROP ROLE ghost", "42704"),
        ("ALTER ROLE ghost WITH LOGIN", "42704"),
        ("DROP ROLE app", "2BP01"),
    ] {
        handler
            .dispatch_message(FrontendMessage::Query { query: sql.into() })
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let out = drain(&mut client).await;
        assert_eq!(
            sqlstates(&out),
            vec![code.to_string()],
            "{sql} must map to SQLSTATE {code}"
        );
        // A rejected statement must NOT also be acknowledged as done: an
        // `ErrorResponse` beside a `CREATE ROLE` / `DROP ROLE` CommandComplete
        // is exactly the "silently succeeded" shape this slice exists to
        // remove.
        assert!(
            command_tags(&out).is_empty(),
            "{sql} was rejected and must not also be acked, got {:?}",
            command_tags(&out)
        );
        // ... and the connection must stay usable: the simple-query error path
        // owes the client a ReadyForQuery, or every subsequent statement in
        // this loop would hang a real driver.
        assert!(
            parse_messages(&out).iter().any(|(ty, _)| *ty == b'Z'),
            "{sql} must be followed by ReadyForQuery"
        );
    }
}

/// `DROP INDEX` over the PG WIRE: the command tag and the error SQLSTATEs.
///
/// Worth pinning separately from the engine tests because the wire is where
/// drivers read both, and because through 4.19.0 this statement DROPPED A TABLE
/// while reporting `OK 0`. The three shapes are:
///   * success                    → `DROP INDEX` tag, no SQLSTATE;
///   * missing index              → 42704 undefined_object (NOT 42P01 — the
///     message must never be classified as being about a relation);
///   * PK/UNIQUE backing index    → 2BP01 dependent_objects_still_exist.
///
/// Driven through `dispatch_message` for the same reason
/// `wire_role_error_sqlstates` is: the ErrorResponse a client receives is
/// rendered one level above `handle_single_query`.
#[tokio::test]
async fn wire_drop_index_tag_and_error_sqlstates() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for setup in [
        "CREATE TABLE docs (id INT PRIMARY KEY, status TEXT)",
        "INSERT INTO docs (id, status) VALUES (1, 'open')",
        "CREATE INDEX docs_status_idx ON docs (status)",
    ] {
        Box::pin(handler.dispatch_message(FrontendMessage::Query { query: setup.into() }))
            .await
            .unwrap_or_else(|e| panic!("{setup}: {e}"));
        let out = drain(&mut client).await;
        assert!(
            sqlstates(&out).is_empty(),
            "{setup} must succeed over the wire, got {:?}",
            sqlstates(&out)
        );
    }

    // Success: PostgreSQL's tag, not `OK 0`.
    Box::pin(handler.dispatch_message(FrontendMessage::Query {
        query: "DROP INDEX docs_status_idx".into(),
    }))
    .await
    .unwrap();
    let out = drain(&mut client).await;
    assert!(
        sqlstates(&out).is_empty(),
        "DROP INDEX must succeed over the wire, got {:?}",
        sqlstates(&out)
    );
    assert!(
        command_tags(&out).iter().any(|t| t == "DROP INDEX"),
        "DROP INDEX must report the `DROP INDEX` tag, got {:?}",
        command_tags(&out)
    );

    // IF EXISTS on the now-missing index is a genuine no-op success.
    Box::pin(handler.dispatch_message(FrontendMessage::Query {
        query: "DROP INDEX IF EXISTS docs_status_idx".into(),
    }))
    .await
    .unwrap();
    let out = drain(&mut client).await;
    assert!(
        sqlstates(&out).is_empty(),
        "DROP INDEX IF EXISTS on a missing index must not error, got {:?}",
        sqlstates(&out)
    );

    for (sql, code) in [
        // The index is gone, and `docs` is a TABLE — this must be 42704
        // undefined_object, never 42P01 undefined_table.
        ("DROP INDEX docs_status_idx", "42704"),
        ("DROP INDEX docs", "42704"),
        // The PRIMARY KEY's backing index is refused, not dropped.
        ("DROP INDEX docs_pkey", "2BP01"),
    ] {
        Box::pin(handler.dispatch_message(FrontendMessage::Query { query: sql.into() }))
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let out = drain(&mut client).await;
        assert_eq!(
            sqlstates(&out),
            vec![code.to_string()],
            "{sql} must map to SQLSTATE {code}"
        );
        assert!(
            command_tags(&out).is_empty(),
            "{sql} was rejected and must not also be acked, got {:?}",
            command_tags(&out)
        );
    }

    // The TABLE that shares a name with a failed `DROP INDEX` is untouched.
    Box::pin(handler.dispatch_message(FrontendMessage::Query {
        query: "SELECT id FROM docs".into(),
    }))
    .await
    .unwrap();
    let out = drain(&mut client).await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** DATA LOSS *** `DROP INDEX docs` destroyed the TABLE docs: {:?}",
        sqlstates(&out)
    );
}

/// The SUBSTRING-HIJACK boundary for the DROP INDEX SQLSTATE arms — Task #38's
/// question asked of a different classifier.
///
/// The first draft of `sqlstate_for_query_execution_message`'s index arms tested
/// a bare `lower.contains("index")` and sat AHEAD of the table/relation rules,
/// so every error about a TABLE whose name merely contains "index" was
/// reclassified: `Table 'app_pg_indexes' does not exist` became 42704
/// undefined_object instead of 42P01 undefined_table, and `already exists`
/// became 42710 instead of 42P07. psycopg/Django raise `UndefinedTable` on
/// 42P01, and Rails/sqlx migrations use 42P07 for idempotency, so this is a
/// driver-facing contract, not cosmetics.
///
/// `app_pg_indexes` is the same table name Task #38 used for the catalog-router
/// boundary (`wire_user_tables_named_after_catalog_views_are_not_shadowed`) —
/// deliberately, because it is the shape that keeps catching this repo out.
#[tokio::test]
async fn wire_index_named_table_still_maps_to_undefined_table() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    // Missing table whose name ends in "index"/"indexes" → 42P01, never 42704.
    for sql in ["SELECT * FROM app_pg_indexes", "SELECT * FROM search_index"] {
        handler
            .dispatch_message(FrontendMessage::Query { query: sql.into() })
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
        let out = drain(&mut client).await;
        assert_eq!(
            sqlstates(&out),
            vec!["42P01".to_string()],
            "{sql} names a missing TABLE — 42P01 undefined_table, not the index class"
        );
    }

    // ... and the duplicate-table half: 42P07, never 42710 duplicate_object.
    handler
        .dispatch_message(FrontendMessage::Query {
            query: "CREATE TABLE app_pg_indexes (id INT PRIMARY KEY)".into(),
        })
        .await
        .unwrap();
    let out = drain(&mut client).await;
    assert!(
        sqlstates(&out).is_empty(),
        "setup CREATE TABLE must succeed, got {:?}",
        sqlstates(&out)
    );

    handler
        .dispatch_message(FrontendMessage::Query {
            query: "CREATE TABLE app_pg_indexes (id INT PRIMARY KEY)".into(),
        })
        .await
        .unwrap();
    let out = drain(&mut client).await;
    assert_eq!(
        sqlstates(&out),
        vec!["42P07".to_string()],
        "a duplicate TABLE whose name contains \"index\" must be 42P07 duplicate_table"
    );

    // The genuine index error still classifies as an index error, so the fix
    // is an anchor and not a blanket disable.
    handler
        .dispatch_message(FrontendMessage::Query {
            query: "DROP INDEX app_pg_indexes".into(),
        })
        .await
        .unwrap();
    let out = drain(&mut client).await;
    assert_eq!(
        sqlstates(&out),
        vec!["42704".to_string()],
        "`DROP INDEX <name>` on a missing index is still 42704 undefined_object"
    );
}

/// HC3 deleted the PG wire's fixed-shape `information_schema` implementations,
/// so foreign-key reflection now travels the planner route on every interface.
/// `tests/markon_a4_reflection.rs` pins the engine half of that contract; this
/// pins the PG-WIRE half, which is where drizzle-kit / Prisma / Alembic
/// actually read it from. It also exercises the capability the deleted
/// substring router never had — a real WHERE clause — so "we deferred to the
/// planner" cannot quietly become "we returned everything" or "we returned
/// nothing".
#[tokio::test]
async fn wire_information_schema_exposes_foreign_key_reflection() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for stmt in [
        "CREATE TABLE wfk_parent (id INT PRIMARY KEY)",
        "CREATE TABLE wfk_child (id INT PRIMARY KEY, parent_id INT, \
         CONSTRAINT wfk_child_parent_fk FOREIGN KEY(parent_id) REFERENCES wfk_parent(id))",
    ] {
        handler.handle_single_query(stmt).await.expect("setup");
        let _ = drain(&mut client).await;
    }

    handler
        .handle_single_query(
            "SELECT constraint_name, table_name, column_name FROM information_schema.key_column_usage \
             WHERE constraint_name = 'wfk_child_parent_fk'",
        )
        .await
        .expect("key_column_usage over the wire");
    let out = drain(&mut client).await;
    assert_eq!(
        row_description_names(&out),
        vec![
            "constraint_name".to_string(),
            "table_name".to_string(),
            "column_name".to_string(),
        ]
    );
    let rows = data_rows(&out);
    // `wfk_child` also carries `wfk_child_pkey`, so an unfiltered or
    // wrongly-filtered answer cannot be exactly one row.
    assert_eq!(
        rows.len(),
        1,
        "the WHERE clause must be honoured over the wire; got {rows:?}"
    );
    let fk = rows.first().expect("the FK key_column_usage row");
    assert_eq!(cell(fk, 0).as_deref(), Some("wfk_child_parent_fk"));
    assert_eq!(cell(fk, 1).as_deref(), Some("wfk_child"));
    assert_eq!(cell(fk, 2).as_deref(), Some("parent_id"));

    handler
        .handle_single_query(
            "SELECT constraint_type FROM information_schema.table_constraints \
             WHERE constraint_name = 'wfk_child_parent_fk'",
        )
        .await
        .expect("table_constraints over the wire");
    let tc = data_rows(&drain(&mut client).await);
    assert_eq!(
        tc.len(),
        1,
        "table_constraints must expose exactly the FK constraint; got {tc:?}"
    );
    assert_eq!(tc.first().and_then(|r| cell(r, 0)).as_deref(), Some("FOREIGN KEY"));
}

// ---------------------------------------------------------------------------
// Task #89 / #86 — driver-facing error SQLSTATEs for NON-ROW-RETURNING
// statements, and the object-noun anchors that produce them.
//
// Everything below is driven through `dispatch_message` — the connection run
// loop's own body — for the reason spelled out on `wire_role_error_sqlstates`:
// a failing DDL/DML statement deliberately propagates out of
// `handle_single_query`, and the ErrorResponse a client actually receives is
// rendered one level up. Each case asserts the full three-part contract:
//
//   1. the SQLSTATE the driver branches on,
//   2. that a REJECTED statement is NOT also acknowledged with a CommandComplete
//      (the "silently succeeded" shape), and
//   3. that a ReadyForQuery follows, so the connection stays usable.
// ---------------------------------------------------------------------------

/// Transaction-status byte carried by each `ReadyForQuery`:
/// `I` idle, `T` inside a transaction block, `E` failed transaction.
fn ready_for_query_statuses(bytes: &[u8]) -> Vec<u8> {
    parse_messages(bytes)
        .into_iter()
        .filter(|(ty, _)| *ty == b'Z')
        .filter_map(|(_, payload)| payload.first().copied())
        .collect()
}

/// Send one simple query through the run-loop body and return the raw reply.
/// Boxed rather than a plain `async fn`, and that is load-bearing.
///
/// `dispatch_message`'s future is ~65 KB (clippy's `large_futures` lint flags it).
/// An `async fn`'s state is inlined into its CALLER's future, so a test issuing a
/// dozen statements accumulates a dozen copies and blows the 2 MB test-thread
/// stack — observed as `fatal runtime error: stack overflow` aborting the WHOLE
/// lib test binary with SIGABRT, which takes ~2,300 unrelated tests down with it
/// and reports no result at all. Boxing makes each await cost one pointer.
fn wire_query<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + 'a>> {
    use super::messages::FrontendMessage;
    Box::pin(async move {
        handler
            .dispatch_message(FrontendMessage::Query { query: sql.into() })
            .await
            .unwrap_or_else(|e| panic!("dispatch `{sql}`: {e}"));
        drain(client).await
    })
}

/// Setup statement that must not produce an ErrorResponse.
fn wire_setup<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>> {
    Box::pin(async move {
        let out = wire_query(handler, client, sql).await;
        assert!(
            sqlstates(&out).is_empty(),
            "setup `{sql}` must succeed over the wire, got {:?}",
            sqlstates(&out)
        );
    })
}

/// A statement that must be rejected with exactly `code`, with no command tag
/// and with a trailing ReadyForQuery.
fn assert_wire_sqlstate<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    sql: &'a str,
    code: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>> {
    Box::pin(async move {
        let out = wire_query(handler, client, sql).await;
        assert_eq!(
            sqlstates(&out),
            vec![code.to_string()],
            "`{sql}` must map to SQLSTATE {code}"
        );
        assert!(
            command_tags(&out).is_empty(),
            "`{sql}` was rejected and must not also be acked, got {:?}",
            command_tags(&out)
        );
        assert!(
            parse_messages(&out).iter().any(|(ty, _)| *ty == b'Z'),
            "`{sql}` must be followed by ReadyForQuery"
        );
    })
}

/// #89, the role arms. `roles` / `user_roles` are ordinary table names — Rails,
/// Django and Supabase schemas all ship them — and through v4.21.0 the bare
/// `lower.contains("role")` arms (shipped live in v4.20.0) reclassified every
/// error about them: `Table 'roles' does not exist` returned 42704
/// undefined_object instead of 42P01 undefined_table, and `already exists`
/// returned 42710 instead of 42P07.
///
/// The second half is the point: a GENUINE role error must still be classified
/// as one, so the fix is an anchor and not a blanket disable.
#[tokio::test]
async fn wire_role_named_table_still_maps_to_undefined_table() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for sql in ["SELECT * FROM roles", "SELECT * FROM user_roles"] {
        assert_wire_sqlstate(&mut handler, &mut client, sql, "42P01").await;
    }

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE user_roles (id INT PRIMARY KEY, label TEXT)",
    )
    .await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE TABLE user_roles (id INT PRIMARY KEY, label TEXT)",
        "42P07",
    )
    .await;

    // The anchor half: every role emitter writes `role "<name>"`, so real role
    // errors keep their codes.
    assert_wire_sqlstate(&mut handler, &mut client, "DROP ROLE nosuchrole", "42704").await;
    assert_wire_sqlstate(&mut handler, &mut client, "ALTER ROLE nosuchrole WITH LOGIN", "42704").await;
    // `postgres` is reserved (`storage::RESERVED_ROLE_NAMES`) → 42501.
    assert_wire_sqlstate(&mut handler, &mut client, "CREATE ROLE postgres", "42501").await;
}

/// #89, the ORDERING half of the role bug. The role arms sit ahead of the
/// column arm, so a message that mentions BOTH — `Column 'user_role' not found`
/// — used to be classified as an undefined ROLE (42704) instead of an undefined
/// COLUMN (42703). psycopg/Django raise `UndefinedColumn` on 42703.
#[tokio::test]
async fn wire_column_whose_name_contains_role_maps_to_undefined_column() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    // A row is required: projection expressions are evaluated per row, so an
    // empty table returns zero rows instead of the column error.
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE role_probe (id INT PRIMARY KEY, label TEXT)",
    )
    .await;
    wire_setup(&mut handler, &mut client, "INSERT INTO role_probe VALUES (1, 'x')").await;

    assert_wire_sqlstate(&mut handler, &mut client, "SELECT user_role FROM role_probe", "42703").await;
    assert_wire_sqlstate(&mut handler, &mut client, "SELECT nosuchcol FROM role_probe", "42703").await;
}

/// #89, the function and column arms. `functions` and `columns` are ordinary
/// table names; `Table 'functions' does not exist` used to return 42883
/// undefined_function and `Table 'columns' does not exist` 42703
/// undefined_column, because both arms were bare `contains` tests sitting ahead
/// of the table rules.
#[tokio::test]
async fn wire_function_and_column_named_tables_still_map_to_undefined_table() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for sql in ["SELECT * FROM functions", "SELECT * FROM columns"] {
        assert_wire_sqlstate(&mut handler, &mut client, sql, "42P01").await;
    }

    wire_setup(&mut handler, &mut client, "CREATE TABLE columns (id INT PRIMARY KEY)").await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE TABLE columns (id INT PRIMARY KEY)",
        "42P07",
    )
    .await;
}

/// #89, the anchor's hardest requirement: the UNQUOTED function emitters.
///
/// `Unknown scalar function: f` (src/sql/evaluator.rs) and
/// `Unknown window function: F` (src/sql/planner.rs) do not quote the name, so
/// an anchor built only from `function '` / `function "` would have demoted the
/// single most common function error a driver ever sees from 42883 to
/// `XX000 internal_error` — strictly WORSE than the wrong-but-specific code the
/// audit set out to fix. That degradation is what the `function: ` alternative
/// exists for, and this is its regression test.
#[tokio::test]
async fn wire_unquoted_unknown_function_shapes_map_to_undefined_function() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(&mut handler, &mut client, "CREATE TABLE fn_probe (id INT PRIMARY KEY)").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO fn_probe VALUES (1)").await;

    // `Unknown scalar function: no_such_scalar_fn`
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "SELECT no_such_scalar_fn(id) FROM fn_probe",
        "42883",
    )
    .await;
    // `Unknown window function: NO_SUCH_WINDOW_FN`
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "SELECT no_such_window_fn() OVER () FROM fn_probe",
        "42883",
    )
    .await;
}

/// #89 bonus arms, both same-class and both previously wrong:
///
/// * `Column 'c' already exists in table 't'` reached the
///   `(table||relation) && already exists` arm and reported 42P07
///   duplicate_TABLE for a duplicate COLUMN. PostgreSQL uses 42701.
/// * `Function 'f' already exists` matched nothing and reported
///   `XX000 internal_error`. PostgreSQL uses 42723.
#[tokio::test]
async fn wire_duplicate_column_and_duplicate_function_sqlstates() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(&mut handler, &mut client, "CREATE TABLE dup_col (id INT PRIMARY KEY)").await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE dup_col ADD COLUMN id INT",
        "42701",
    )
    .await;

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE FUNCTION dup_fn() RETURNS INTEGER LANGUAGE sql AS $$SELECT 1$$",
    )
    .await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE FUNCTION dup_fn() RETURNS INTEGER LANGUAGE sql AS $$SELECT 1$$",
        "42723",
    )
    .await;
}

/// #86 P0 — the missing cell. 23503 foreign_key_violation had NO coverage of
/// any kind (no wire test, no unit test), and it is the code an ORM branches on
/// to distinguish "your parent row is missing" from "retry this upsert".
///
/// Also the substring-hijack boundary: the FK message interpolates the OFFENDING
/// PARENT VALUES, so with the classifier's `contains("unique")` arm sitting
/// ahead of the `foreign key` arm, inserting the literal text `unique` against a
/// missing parent reported 23505 unique_violation — and an ON CONFLICT retry
/// loop keyed on 23505 would retry forever. The reverse direction is asserted
/// too, so the fix is an anchor and not a reordering that merely moves the bug.
#[tokio::test]
async fn wire_fk_violation_is_23503_and_is_not_hijacked_by_unique() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for stmt in [
        "CREATE TABLE fk_parent (id INT PRIMARY KEY)",
        "CREATE TABLE fk_child (id INT PRIMARY KEY, pid INT REFERENCES fk_parent(id) ON DELETE RESTRICT)",
        "INSERT INTO fk_parent VALUES (1)",
        "INSERT INTO fk_child VALUES (10, 1)",
    ] {
        wire_setup(&mut handler, &mut client, stmt).await;
    }

    // INSERT, UPDATE and the ON DELETE RESTRICT parent delete are three
    // different emitters; all three are 23503.
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "INSERT INTO fk_child VALUES (11, 999)",
        "23503",
    )
    .await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "UPDATE fk_child SET pid = 998 WHERE id = 10",
        "23503",
    )
    .await;
    assert_wire_sqlstate(&mut handler, &mut client, "DELETE FROM fk_parent WHERE id = 1", "23503").await;

    // The hijack: the offending value is the literal text `unique`.
    for stmt in [
        "CREATE TABLE unique_codes (code TEXT PRIMARY KEY)",
        "CREATE TABLE code_child (id INT PRIMARY KEY, code TEXT REFERENCES unique_codes(code))",
    ] {
        wire_setup(&mut handler, &mut client, stmt).await;
    }
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "INSERT INTO code_child VALUES (1, 'unique')",
        "23503",
    )
    .await;

    // ... and the other direction: a GENUINE unique violation on a table whose
    // name contains "foreign" must still be 23505.
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE foreign_key_registry (id INT PRIMARY KEY)",
    )
    .await;
    wire_setup(&mut handler, &mut client, "INSERT INTO foreign_key_registry VALUES (1)").await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "INSERT INTO foreign_key_registry VALUES (1)",
        "23505",
    )
    .await;
}

/// #86 P1 — 42P01 and 42703 were covered only through SELECT. These are the
/// non-row-returning routes: different planner paths, same codes.
#[tokio::test]
async fn wire_dml_against_missing_table_and_column_sqlstates() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for sql in [
        "INSERT INTO ghost_table VALUES (1)",
        "UPDATE ghost_table SET x = 1",
        "DELETE FROM ghost_table",
    ] {
        assert_wire_sqlstate(&mut handler, &mut client, sql, "42P01").await;
    }

    wire_setup(&mut handler, &mut client, "CREATE TABLE dml_probe (id INT PRIMARY KEY)").await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "INSERT INTO dml_probe (no_such_col) VALUES (1)",
        "42703",
    )
    .await;
}

/// #86 P0 — the EXTENDED protocol, which had ZERO error-SQLSTATE coverage even
/// though it is the family every real driver uses (psycopg3, JDBC, sqlx,
/// node-postgres, Drizzle) and the one the REST/BaaS layer writes through.
///
/// Asserts the three things the simple-query path cannot tell you:
///   * the code matches the simple-query path for the same violation,
///   * NO ReadyForQuery is emitted before the client's Sync (sending it early
///     wedges drivers), and
///   * after Sync the connection is usable again.
#[tokio::test]
async fn wire_extended_protocol_dml_error_sqlstates() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(&mut handler, &mut client, "CREATE TABLE ext_uniq (id INT PRIMARY KEY)").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO ext_uniq VALUES (1)").await;

    handler
        .dispatch_message(FrontendMessage::Parse {
            statement_name: "s_dup".into(),
            query: "INSERT INTO ext_uniq VALUES ($1)".into(),
            param_types: vec![23],
        })
        .await
        .expect("parse");
    handler
        .dispatch_message(FrontendMessage::Bind {
            portal_name: "p_dup".into(),
            statement_name: "s_dup".into(),
            param_formats: vec![0],
            params: vec![Some(b"1".to_vec())],
            result_formats: vec![],
        })
        .await
        .expect("bind");
    let _ = drain(&mut client).await;

    handler
        .dispatch_message(FrontendMessage::Execute {
            portal_name: "p_dup".into(),
            max_rows: 0,
        })
        .await
        .expect("execute");
    let out = drain(&mut client).await;
    assert_eq!(
        sqlstates(&out),
        vec!["23505".to_string()],
        "the extended path must report the same 23505 the simple path does"
    );
    assert!(
        command_tags(&out).is_empty(),
        "a rejected Execute must not also be acked, got {:?}",
        command_tags(&out)
    );
    assert!(
        ready_for_query_statuses(&out).is_empty(),
        "extended-protocol errors must defer ReadyForQuery until Sync"
    );

    handler.dispatch_message(FrontendMessage::Sync).await.expect("sync");
    let out = drain(&mut client).await;
    assert!(
        !ready_for_query_statuses(&out).is_empty(),
        "Sync must release the deferred ReadyForQuery"
    );

    // The connection is still usable.
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM ext_uniq").await;
    assert!(
        sqlstates(&out).is_empty(),
        "the connection must survive the extended-protocol error, got {:?}",
        sqlstates(&out)
    );
    assert_eq!(data_rows(&out).len(), 1);
}

// ---------------------------------------------------------------------------
// Task #104 — ONE transaction-control classifier.
//
// All four copies prefix-matched BEGIN/START TRANSACTION but used an EXACT
// `eq_ignore_ascii_case` for COMMIT and ROLLBACK, so `END`, `ABORT`,
// `COMMIT WORK`, `COMMIT TRANSACTION`, `ROLLBACK WORK` and
// `ROLLBACK TRANSACTION` all fell through to the SQL executor — which has no
// `Commit` operator. **`END;` did not commit.**
// ---------------------------------------------------------------------------

/// `END` commits, `ROLLBACK WORK` / `ABORT` roll back, and every spelling
/// reports the tag PostgreSQL reports (`COMMIT` for END, `ROLLBACK` for ABORT)
/// and leaves the connection idle.
#[tokio::test]
async fn wire_standard_transaction_control_spellings_reach_the_boundary() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(&mut handler, &mut client, "CREATE TABLE txnctl (id INT PRIMARY KEY)").await;

    // END must COMMIT.
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO txnctl VALUES (1)").await;
    let out = wire_query(&mut handler, &mut client, "END").await;
    assert!(
        sqlstates(&out).is_empty(),
        "`END` must not error (it used to reach `Operator not yet implemented: Commit`), got {:?}",
        sqlstates(&out)
    );
    assert_eq!(
        command_tags(&out),
        vec!["COMMIT".to_string()],
        "PostgreSQL reports END with the COMMIT tag"
    );
    assert_eq!(
        ready_for_query_statuses(&out),
        vec![b'I'],
        "`END` must leave the connection idle, not inside a transaction"
    );
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM txnctl").await;
    assert_eq!(data_rows(&out).len(), 1, "*** `END;` did not commit ***");

    // ROLLBACK WORK must roll back.
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO txnctl VALUES (2)").await;
    let out = wire_query(&mut handler, &mut client, "ROLLBACK WORK").await;
    assert!(sqlstates(&out).is_empty(), "`ROLLBACK WORK` must not error");
    assert_eq!(command_tags(&out), vec!["ROLLBACK".to_string()]);
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM txnctl").await;
    assert_eq!(data_rows(&out).len(), 1, "*** `ROLLBACK WORK;` did not roll back ***");

    // ABORT is PostgreSQL's synonym for ROLLBACK.
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO txnctl VALUES (3)").await;
    let out = wire_query(&mut handler, &mut client, "ABORT").await;
    assert!(sqlstates(&out).is_empty(), "`ABORT` must not error");
    assert_eq!(command_tags(&out), vec!["ROLLBACK".to_string()]);
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM txnctl").await;
    assert_eq!(data_rows(&out).len(), 1, "`ABORT` must roll back");

    // COMMIT TRANSACTION.
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO txnctl VALUES (4)").await;
    let out = wire_query(&mut handler, &mut client, "COMMIT TRANSACTION").await;
    assert!(sqlstates(&out).is_empty(), "`COMMIT TRANSACTION` must not error");
    assert_eq!(command_tags(&out), vec!["COMMIT".to_string()]);
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM txnctl").await;
    assert_eq!(data_rows(&out).len(), 2, "`COMMIT TRANSACTION` must commit");

    // `AND NO CHAIN` is the default behaviour, spelled out.
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO txnctl VALUES (5)").await;
    let out = wire_query(&mut handler, &mut client, "COMMIT WORK AND NO CHAIN").await;
    assert!(sqlstates(&out).is_empty(), "`COMMIT WORK AND NO CHAIN` must not error");
    assert_eq!(ready_for_query_statuses(&out), vec![b'I']);
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM txnctl").await;
    assert_eq!(data_rows(&out).len(), 3);
}

/// `COMMIT AND CHAIN` must open the NEXT transaction immediately. Accepting the
/// spelling and then not chaining would leave every following statement
/// autocommitting — an atomicity hole dressed as success.
#[tokio::test]
async fn wire_commit_and_chain_opens_the_next_transaction() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(&mut handler, &mut client, "CREATE TABLE chained (id INT PRIMARY KEY)").await;
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO chained VALUES (1)").await;

    let out = wire_query(&mut handler, &mut client, "COMMIT AND CHAIN").await;
    assert!(sqlstates(&out).is_empty(), "`COMMIT AND CHAIN` must not error");
    assert_eq!(
        ready_for_query_statuses(&out),
        vec![b'T'],
        "`AND CHAIN` must leave the connection INSIDE the next transaction"
    );

    // Proof it is a real transaction: this write is discarded by ROLLBACK.
    wire_setup(&mut handler, &mut client, "INSERT INTO chained VALUES (2)").await;
    wire_setup(&mut handler, &mut client, "ROLLBACK").await;
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM chained").await;
    assert_eq!(
        data_rows(&out).len(),
        1,
        "the chained transaction's write must be rolled back, so only the committed row survives"
    );
}

/// `ROLLBACK TO [SAVEPOINT] n` is NOT a transaction boundary and must never be
/// intercepted by the transaction-control classifier — doing so would silently
/// turn a partial rollback into a full one. This pins the CLASSIFICATION, not
/// the savepoint engine (that contract lives in
/// `tests/savepoint_rollback_regression_tests.rs`): after `ROLLBACK TO
/// SAVEPOINT` the connection must STILL be inside the transaction, and the
/// pre-savepoint work must survive the COMMIT.
#[tokio::test]
async fn wire_rollback_to_savepoint_does_not_end_the_transaction() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(&mut handler, &mut client, "CREATE TABLE sp_probe (id INT PRIMARY KEY)").await;
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO sp_probe VALUES (1)").await;
    wire_setup(&mut handler, &mut client, "SAVEPOINT sp1").await;

    let out = wire_query(&mut handler, &mut client, "ROLLBACK TO SAVEPOINT sp1").await;
    assert!(
        sqlstates(&out).is_empty(),
        "`ROLLBACK TO SAVEPOINT` must not error, got {:?}",
        sqlstates(&out)
    );
    assert_eq!(
        ready_for_query_statuses(&out),
        vec![b'T'],
        "`ROLLBACK TO SAVEPOINT` must leave the transaction OPEN"
    );

    wire_setup(&mut handler, &mut client, "COMMIT").await;
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM sp_probe").await;
    assert_eq!(
        data_rows(&out).len(),
        1,
        "work done before the savepoint must survive the COMMIT"
    );
}

/// The extended protocol reaches the SAME classifier: a driver that prepares
/// `END` (psycopg3, JDBC and sqlx all send Parse/Bind/Execute for statements
/// they cache) must commit, not receive an executor error.
#[tokio::test]
async fn wire_extended_execute_of_end_commits() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(&mut handler, &mut client, "CREATE TABLE ext_txn (id INT PRIMARY KEY)").await;
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO ext_txn VALUES (1)").await;

    handler
        .dispatch_message(FrontendMessage::Parse {
            statement_name: "s_end".into(),
            query: "END".into(),
            param_types: vec![],
        })
        .await
        .expect("parse END");
    handler
        .dispatch_message(FrontendMessage::Bind {
            portal_name: "p_end".into(),
            statement_name: "s_end".into(),
            param_formats: vec![],
            params: vec![],
            result_formats: vec![],
        })
        .await
        .expect("bind END");
    let _ = drain(&mut client).await;
    handler
        .dispatch_message(FrontendMessage::Execute {
            portal_name: "p_end".into(),
            max_rows: 0,
        })
        .await
        .expect("execute END");
    let out = drain(&mut client).await;
    assert!(
        sqlstates(&out).is_empty(),
        "extended `END` must not error, got {:?}",
        sqlstates(&out)
    );

    handler.dispatch_message(FrontendMessage::Sync).await.expect("sync");
    let _ = drain(&mut client).await;

    let out = wire_query(&mut handler, &mut client, "SELECT id FROM ext_txn").await;
    assert_eq!(
        data_rows(&out).len(),
        1,
        "*** extended-protocol `END` did not commit ***"
    );
}

// ---------------------------------------------------------------------------
// Prisma P0 spec 02 — RowDescription names for DML … RETURNING.
//
// Prisma 7.10 fully qualifies every RETURNING item and then maps the result
// row BY COLUMN NAME. Through v4.30.0 the planner named an unaliased RETURNING
// item with sqlparser's `Display` (`Planner::convert_returning` →
// `format!("{expr}")`), which re-emits the quote characters, so the wire
// advertised a field literally called `"public"."Account"."id"` where
// PostgreSQL calls it `id` — and the portal needed a client-side rename shim.
// A qualified column reference is now lowered to `ReturningItem::Column` on
// its bare part — same name as the SELECT list gives it, plus the catalog
// column's TYPE (int4, not the `Expression` fallback's hard-coded text) and its
// VALUE (resolved by bare name, not by a byte-exact qualifier match that a
// case-folded or aliased qualifier could never satisfy). Everything that is not
// a column reference keeps its `Expression` lowering but takes its name from
// `Planner::extract_expr_alias`, the same function the SELECT projection list
// uses.
//
// Both wire routes derive the RowDescription from the plan's ReturningItems
// via `EmbeddedDatabase::returning_schema`, but through different call sites:
// Describe on the extended protocol (`handler_extended::derive_result_schema`)
// and `derive_returning_schema` on the simple-query path.
// ---------------------------------------------------------------------------

/// Decode a RowDescription into `(name, data_type_oid, format_code)` per field.
/// [`row_description`] above drops the format code; the binary-result contract
/// below needs all three, because the defect was a field whose DECLARED type
/// and ACTUAL encoding disagreed.
fn row_description_fields(bytes: &[u8]) -> Vec<(String, i32, i16)> {
    let mut out = Vec::new();
    for (ty, payload) in parse_messages(bytes) {
        if ty != b'T' {
            continue;
        }
        let nfields = i16::from_be_bytes([payload[0], payload[1]]) as usize;
        let mut pos = 2;
        for _ in 0..nfields {
            let name_end = pos + payload[pos..].iter().position(|&b| b == 0).expect("field name cstring");
            let name = String::from_utf8_lossy(&payload[pos..name_end]).to_string();
            pos = name_end + 1;
            // skip table_oid(i32) + column_attr_num(i16)
            let oid_pos = pos + 4 + 2;
            let oid = i32::from_be_bytes([
                payload[oid_pos],
                payload[oid_pos + 1],
                payload[oid_pos + 2],
                payload[oid_pos + 3],
            ]);
            // …then skip data_type_size(i16) + type_modifier(i32)
            let fmt_pos = oid_pos + 4 + 2 + 4;
            let format = i16::from_be_bytes([payload[fmt_pos], payload[fmt_pos + 1]]);
            out.push((name, oid, format));
            pos += 18;
        }
    }
    out
}

/// Raw bytes of a DataRow cell, `None` for SQL NULL. The text-mode sibling
/// [`cell`] is lossy, and a binary-format cell is not UTF-8 at all.
fn cell_bytes(row: &[Option<Vec<u8>>], idx: usize) -> Option<&[u8]> {
    row.get(idx).and_then(|v| v.as_deref())
}

/// The Prisma `Account` table, quoted and mixed-case exactly as Prisma emits it.
fn prisma_account_db() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute(r#"CREATE TABLE "Account" (id INT PRIMARY KEY, email TEXT, "createdAt" TEXT, "updatedAt" TEXT)"#)
        .expect("create");
    db
}

/// Extended protocol (psycopg3 / Prisma / JDBC): the exact statement a
/// `prisma.account.create()` sends. Describe must advertise `id, email,
/// createdAt, updatedAt`.
///
/// FAILS on the unfixed tree twice over: the four field names come back as
/// `"public"."Account"."id"`, `"public"."Account"."email"`,
/// `"public"."Account"."createdAt"`, `"public"."Account"."updatedAt"` — and
/// `id` is advertised with OID 25 (text) instead of 23 (int4), because a
/// qualified reference was lowered to `ReturningItem::Expression`, which
/// `EmbeddedDatabase::returning_schema` types as `DataType::Text` regardless of
/// the catalog.
#[tokio::test]
async fn prisma_insert_returning_describe_names_bare_columns() {
    let db = prisma_account_db();
    let (mut handler, mut client) = test_handler(db);

    let sql = r#"INSERT INTO "public"."Account" ("id","email","createdAt","updatedAt") VALUES ($1,$2,$3,$4) RETURNING "public"."Account"."id", "public"."Account"."email", "public"."Account"."createdAt", "public"."Account"."updatedAt""#;
    handler
        .handle_parse_extended("prisma_ins".into(), sql.into(), vec![23, 25, 25, 25])
        .await
        .expect("parse");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "prisma_ins".into())
        .await
        .expect("describe");
    let described = drain(&mut client).await;
    assert_eq!(
        row_description_names(&described),
        vec![
            "id".to_string(),
            "email".to_string(),
            "createdAt".to_string(),
            "updatedAt".to_string()
        ],
        "RETURNING field names must be the bare column names PostgreSQL uses — \
         quotes stripped, quoted case preserved"
    );
    // …and the TYPES must come from the catalog column, exactly as the bare
    // `RETURNING id` spelling already did. A qualified reference lowered to
    // `ReturningItem::Expression` was hard-coded to `DataType::Text` by
    // `EmbeddedDatabase::returning_schema`, so the same INT column was
    // advertised as int4 (23) when written bare and as text (25) when written
    // the way Prisma writes it.
    assert_eq!(
        row_description(&described),
        vec![
            ("id".to_string(), 23),
            ("email".to_string(), 25),
            ("createdAt".to_string(), 25),
            ("updatedAt".to_string(), 25)
        ],
        "a qualified RETURNING reference must carry the CATALOG column's type \
         (id → int4/23), not the `Expression` fallback's hard-coded text/25"
    );

    // The rename must not disturb the rows: Bind/Execute still returns the
    // inserted row, in RETURNING order.
    let params: Vec<Option<Vec<u8>>> = vec![
        Some(b"1".to_vec()),
        Some(b"a@example.com".to_vec()),
        Some(b"2026-09-06".to_vec()),
        Some(b"2026-09-07".to_vec()),
    ];
    handler
        .handle_bind_extended("prisma_p".into(), "prisma_ins".into(), vec![0; 4], params, vec![])
        .await
        .expect("bind");
    handler
        .handle_execute_extended("prisma_p".into(), 0)
        .await
        .expect("execute");
    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 1, "INSERT … RETURNING must emit exactly one DataRow");
    assert_eq!(cell(&rows[0], 0).as_deref(), Some("1"));
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("a@example.com"));
    assert_eq!(cell(&rows[0], 2).as_deref(), Some("2026-09-06"));
    assert_eq!(cell(&rows[0], 3).as_deref(), Some("2026-09-07"));
}

/// Simple query protocol (psycopg2 / psql): the `prisma.account.update()`
/// shape. The simple path builds its RowDescription in
/// `PgConnectionHandler::derive_returning_schema`, a different call site from
/// the extended path's Describe — so it gets its own assertion.
///
/// FAILS on the unfixed tree with `"public"."Account"."id"` /
/// `"public"."Account"."email"` — and, once the names are right, with OID 25
/// on `id`: psycopg2 casts by OID, so a text-typed primary key comes back as
/// the str `"1"` where PostgreSQL hands back `1`.
#[tokio::test]
async fn prisma_update_returning_simple_query_names_bare_columns() {
    let db = prisma_account_db();
    db.execute(
        r#"INSERT INTO "public"."Account" ("id","email","createdAt","updatedAt")
           VALUES (1,'a@example.com','2026-09-06','2026-09-06')"#,
    )
    .expect("seed");
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query(
            r#"UPDATE "public"."Account" SET "email"='b@example.com' WHERE "public"."Account"."id"=1 RETURNING "public"."Account"."id", "public"."Account"."email""#,
        )
        .await
        .expect("update … returning");
    let out = drain(&mut client).await;
    assert_eq!(
        row_description(&out),
        vec![("id".to_string(), 23), ("email".to_string(), 25)],
        "simple-query UPDATE … RETURNING must name AND type its fields like \
         PostgreSQL (psycopg2 casts by OID, so id must be int4/23 here too)"
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "UPDATE … RETURNING must emit exactly one DataRow");
    assert_eq!(cell(&rows[0], 0).as_deref(), Some("1"));
    assert_eq!(
        cell(&rows[0], 1).as_deref(),
        Some("b@example.com"),
        "RETURNING must carry the POST-update value"
    );
}

/// `RETURNING *` must keep naming every column of the table — the shape
/// `tests/delete_returning_tests.rs` and drizzle depend on — and an explicit
/// `AS` alias must still win over the derived name.
#[tokio::test]
async fn returning_wildcard_and_alias_names_are_unchanged() {
    let db = prisma_account_db();
    db.execute(
        r#"INSERT INTO "public"."Account" ("id","email","createdAt","updatedAt")
           VALUES (1,'a@example.com','2026-09-06','2026-09-06')"#,
    )
    .expect("seed");
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query(r#"DELETE FROM "public"."Account" WHERE "public"."Account"."id"=1 RETURNING *"#)
        .await
        .expect("delete … returning *");
    let out = drain(&mut client).await;
    assert_eq!(
        row_description_names(&out),
        vec![
            "id".to_string(),
            "email".to_string(),
            "createdAt".to_string(),
            "updatedAt".to_string()
        ],
        "RETURNING * must still expand to the table's own column names"
    );
    assert_eq!(data_rows(&out).len(), 1);

    handler
        .handle_single_query(
            r#"INSERT INTO "public"."Account" ("id","email") VALUES (2,'c@example.com') RETURNING "public"."Account"."id" AS "accountId""#,
        )
        .await
        .expect("insert … returning alias");
    let out = drain(&mut client).await;
    assert_eq!(
        row_description_names(&out),
        vec!["accountId".to_string()],
        "an explicit alias must win over the derived name, case intact"
    );
}

/// The half of the defect a NAME-only fix leaves in place, and the reason the
/// planner lowers a qualified reference to `ReturningItem::Column` rather than
/// renaming an `Expression`.
///
/// `EmbeddedDatabase::returning_schema` types every `ReturningItem::Expression`
/// as `DataType::Text` (OID 25). `DataType::Text` IS in
/// `datatype_has_binary_result`, so `effective_result_format` grants
/// `format_code = 1` to a portal that asked for binary — while
/// `tuple_to_pg_values_with_formats` encodes the row's ACTUAL `Value::Int4`
/// with `value_to_pg_binary`, i.e. four big-endian bytes. The client is told
/// "text, binary format" and handed `00 00 00 01`, which it decodes as a UTF-8
/// string. tokio-postgres — the driver under Prisma's Rust query engine —
/// always requests binary results, so this is the shape that actually ships.
///
/// FAILS on the unfixed tree: `id` is advertised with OID 25 (text) instead of
/// 23 (int4) while its DataRow payload is int4-binary. Both new name tests
/// above bind with `vec![]` result formats (all text), so neither can catch it.
#[tokio::test]
async fn prisma_returning_types_are_coherent_with_binary_result_formats() {
    let db = prisma_account_db();
    let (mut handler, mut client) = test_handler(db);

    let sql = r#"INSERT INTO "public"."Account" ("id","email","createdAt","updatedAt") VALUES ($1,$2,$3,$4) RETURNING "public"."Account"."id", "public"."Account"."email""#;
    handler
        .handle_parse_extended("bin_ins".into(), sql.into(), vec![23, 25, 25, 25])
        .await
        .expect("parse");

    let params: Vec<Option<Vec<u8>>> = vec![
        Some(b"1".to_vec()),
        Some(b"a@example.com".to_vec()),
        Some(b"2026-09-06".to_vec()),
        Some(b"2026-09-07".to_vec()),
    ];
    // Result formats = binary for BOTH output columns.
    handler
        .handle_bind_extended("bin_p".into(), "bin_ins".into(), vec![0; 4], params, vec![1, 1])
        .await
        .expect("bind");
    let _ = drain(&mut client).await;

    handler
        .handle_describe_extended(super::messages::DescribeTarget::Portal, "bin_p".into())
        .await
        .expect("describe portal");
    let fields = row_description_fields(&drain(&mut client).await);
    assert_eq!(
        fields.iter().map(|f| (f.1, f.2)).collect::<Vec<_>>(),
        vec![(23, 1), (25, 1)],
        "the portal must advertise (int4, binary) for `id` and (text, binary) for \
         `email`; OID 25 on `id` is the `ReturningItem::Expression` text fallback \
         describing an int4 column as text while sending int4-binary bytes"
    );
    assert_eq!(
        fields.iter().map(|f| f.0.clone()).collect::<Vec<_>>(),
        vec!["id".to_string(), "email".to_string()]
    );

    handler
        .handle_execute_extended("bin_p".into(), 0)
        .await
        .expect("execute");
    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 1, "INSERT … RETURNING must emit exactly one DataRow");
    let int4_one = 1i32.to_be_bytes();
    assert_eq!(
        cell_bytes(&rows[0], 0),
        Some(&int4_one[..]),
        "int4 binary output is 4 big-endian bytes — and the field it lands in \
         must be the one advertised as int4"
    );
    assert_eq!(cell_bytes(&rows[0], 1), Some(&b"a@example.com"[..]));
}

/// A CASE-FOLDED qualifier (`Account.id` against table `"Account"`) and an
/// ALIAS qualifier (`AS x … RETURNING x."id"`) are the fail-open half of the
/// same defect: `Evaluator::evaluate` compares the qualifier to the catalog's
/// stamped `source_table_name` byte-exactly, misses, and
/// `project_returning_columns` maps the `Err` to `Value::Null`. Getting the
/// NAME right without the lowering would have made that worse — the field
/// would arrive over the wire under the exact name an ORM binds, carrying NULL
/// for the primary key, with no error anywhere.
///
/// FAILS on the unfixed tree on the NAMES (`Account.id`, `x."id"`); it also
/// fails on a name-only fix, on the NULL values.
#[tokio::test]
async fn returning_folded_and_alias_qualifiers_resolve_over_the_wire() {
    let db = prisma_account_db();
    db.execute(
        r#"INSERT INTO "public"."Account" ("id","email","createdAt","updatedAt")
           VALUES (1,'a@example.com','2026-09-06','2026-09-06'),
                  (2,'b@example.com','2026-09-06','2026-09-06')"#,
    )
    .expect("seed");
    let (mut handler, mut client) = test_handler(db);

    // GH#29: the qualifier is resolved at plan time like PostgreSQL — an
    // UNQUOTED `Account` folds to `account`, which names no FROM entry of
    // `"Account"`, so it is 42P01 (it used to resolve by bare name). The
    // QUOTED spelling is the contract, and the one Prisma sends.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "public"."Account" SET "email"='zz@example.com' WHERE id=1 RETURNING Account.id"#,
    )
    .await;
    assert_eq!(
        sqlstates(&out),
        vec!["42P01".to_string()],
        "an unquoted qualifier against a quoted table is missing-FROM-clause-entry (PostgreSQL)"
    );
    let _ = wire_query(&mut handler, &mut client, "ROLLBACK").await;
    handler
        .handle_single_query(
            r#"UPDATE "public"."Account" SET "email"='c@example.com' WHERE id=1 RETURNING "Account".id, "Account".email"#,
        )
        .await
        .expect("update … returning quoted qualifier");
    let out = drain(&mut client).await;
    assert_eq!(
        row_description_names(&out),
        vec!["id".to_string(), "email".to_string()],
        "a qualifier must not leak into the field name"
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell(&rows[0], 0).as_deref(),
        Some("1"),
        "*** fail-open: a case-folded qualifier projected NULL under the right name ***"
    );
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("c@example.com"));

    handler
        .handle_single_query(r#"DELETE FROM "Account" AS x WHERE id=2 RETURNING x."id", x."email""#)
        .await
        .expect("delete … returning alias qualifier");
    let out = drain(&mut client).await;
    assert_eq!(
        row_description_names(&out),
        vec!["id".to_string(), "email".to_string()],
        "an alias qualifier must not leak into the field name"
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell(&rows[0], 0).as_deref(),
        Some("2"),
        "*** fail-open: an alias-qualified RETURNING projected NULL ***"
    );
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("b@example.com"));
}

// Prisma P0 spec 03 — pg_advisory_lock over the wire.
//
// Prisma Migrate serialises every migration run with
// `SELECT pg_advisory_lock(72707369)` and releases it with
// `SELECT pg_advisory_unlock(72707369)`. Both raised
// `Unknown scalar function` (42883) before this change, so no migration could
// run against Nano at all. Two handlers over the same `Arc<EmbeddedDatabase>`
// are two connections: each mints its own wire session, and the handler's
// `Drop` is the disconnect.
// ---------------------------------------------------------------------------

/// The `void` then `true` result shapes psycopg / Prisma expect from the
/// canonical lock/unlock pair, on the simple-query path.
#[tokio::test]
async fn advisory_lock_then_unlock_returns_void_then_true() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query("SELECT pg_advisory_lock(72707369)")
        .await
        .expect("pg_advisory_lock must not fail");
    let out = drain(&mut client).await;
    assert!(
        sqlstates(&out).is_empty(),
        "pg_advisory_lock() must not error, got {:?}",
        sqlstates(&out)
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "pg_advisory_lock() returns exactly one row");
    let row = rows.first().expect("one row");
    assert_eq!(row.len(), 1, "pg_advisory_lock() returns exactly one column");
    let column = row.first().expect("one column");
    assert!(
        column.is_none(),
        "pg_advisory_lock() is a void function: the column is NULL-typed, got {column:?}"
    );

    handler
        .handle_single_query("SELECT pg_advisory_unlock(72707369)")
        .await
        .expect("pg_advisory_unlock must not fail");
    let out = drain(&mut client).await;
    assert!(
        sqlstates(&out).is_empty(),
        "pg_advisory_unlock() must not error, got {:?}",
        sqlstates(&out)
    );
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("t"),
        "the holder's pg_advisory_unlock() returns true"
    );
}

/// A holds the migration lock, B cannot take it, and B CAN take it as soon as
/// A's connection ends — the handler's `Drop` (Terminate, dropped socket and
/// error path alike) releases through `destroy_session`.
///
/// Also proves the result cache never serves an advisory answer: B runs the
/// byte-identical statement twice and gets `f` then `t`.
#[tokio::test]
async fn advisory_lock_is_released_when_the_holding_connection_drops() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut holder, mut holder_client) = test_handler(Arc::clone(&db));
    let (mut other, mut other_client) = test_handler(Arc::clone(&db));

    holder
        .handle_single_query("SELECT pg_advisory_lock(72707374)")
        .await
        .expect("holder acquires");
    let _ = drain(&mut holder_client).await;

    other
        .handle_single_query("SELECT pg_try_advisory_lock(72707374)")
        .await
        .expect("try must not error");
    assert_eq!(
        first_data_row_text(&drain(&mut other_client).await).as_deref(),
        Some("f"),
        "a second connection must not get the migration lock"
    );

    // The holding connection goes away.
    drop(holder);
    drop(holder_client);

    other
        .handle_single_query("SELECT pg_try_advisory_lock(72707374)")
        .await
        .expect("try must not error");
    assert_eq!(
        first_data_row_text(&drain(&mut other_client).await).as_deref(),
        Some("t"),
        "*** the lock outlived the connection that held it ***"
    );
}

/// A BLOCKING `pg_advisory_lock` on a busy key is granted once the holder's
/// connection drops, and it does not wedge the runtime while it waits — the
/// wait is handed to `block_in_place`, so the other task still runs.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn blocking_advisory_lock_is_granted_after_the_holder_disconnects() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut holder, mut holder_client) = test_handler(Arc::clone(&db));
    holder
        .handle_single_query("SELECT pg_advisory_lock(72707370)")
        .await
        .expect("holder acquires");
    let _ = drain(&mut holder_client).await;

    let (mut waiter, mut waiter_client) = test_handler(Arc::clone(&db));
    let waiting = tokio::spawn(async move {
        waiter
            .handle_single_query("SELECT pg_advisory_lock(72707370)")
            .await
            .expect("waiter must be granted the lock");
        waiter
    });

    // Still blocked while the holder keeps the key.
    tokio::time::sleep(std::time::Duration::from_millis(150)).await;
    assert!(!waiting.is_finished(), "the waiter must still be blocked");

    drop(holder);
    drop(holder_client);

    let waiter = tokio::time::timeout(std::time::Duration::from_secs(10), waiting)
        .await
        .expect("*** a blocked pg_advisory_lock was never granted after the holder disconnected ***")
        .expect("waiter task must not panic");
    let out = drain(&mut waiter_client).await;
    assert!(
        sqlstates(&out).is_empty(),
        "the granted pg_advisory_lock must not error, got {:?}",
        sqlstates(&out)
    );
    assert_eq!(data_rows(&out).len(), 1, "one void row");
    drop(waiter);
}

/// A transaction-level advisory lock taken over the wire is released by the
/// wire COMMIT, and by ROLLBACK.
#[tokio::test]
async fn advisory_xact_lock_is_released_by_wire_commit_and_rollback() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut a, mut ca) = test_handler(Arc::clone(&db));
    let (mut b, mut cb) = test_handler(Arc::clone(&db));

    for (finish, key) in [("COMMIT", 72707371_i64), ("ROLLBACK", 72707372_i64)] {
        a.handle_single_query("BEGIN").await.expect("begin");
        let _ = drain(&mut ca).await;
        a.handle_single_query(&format!("SELECT pg_advisory_xact_lock({key})"))
            .await
            .expect("xact lock");
        let out = drain(&mut ca).await;
        assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));

        b.handle_single_query(&format!("SELECT pg_try_advisory_lock({key})"))
            .await
            .expect("try");
        assert_eq!(
            first_data_row_text(&drain(&mut cb).await).as_deref(),
            Some("f"),
            "held for the duration of A's transaction"
        );

        a.handle_single_query(finish).await.expect("finish txn");
        let _ = drain(&mut ca).await;

        b.handle_single_query(&format!("SELECT pg_try_advisory_lock({key})"))
            .await
            .expect("try");
        assert_eq!(
            first_data_row_text(&drain(&mut cb).await).as_deref(),
            Some("t"),
            "*** {finish} did not release the transaction-level advisory lock ***"
        );
    }
}

/// The extended query protocol (Parse/Bind/Execute — the params family) serves
/// the advisory functions too, and attributes the lock to the same connection.
#[tokio::test]
async fn advisory_lock_works_on_the_extended_protocol() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut a, mut ca) = test_handler(Arc::clone(&db));
    let (mut b, mut cb) = test_handler(Arc::clone(&db));

    a.handle_parse_extended("adv".into(), "SELECT pg_advisory_lock(72707373)".into(), vec![])
        .await
        .expect("parse");
    a.handle_bind_extended("padv".into(), "adv".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    a.handle_execute_extended("padv".into(), 0).await.expect("execute");
    let out = drain(&mut ca).await;
    assert!(
        sqlstates(&out).is_empty(),
        "extended pg_advisory_lock() must not error, got {:?}",
        sqlstates(&out)
    );
    assert_eq!(data_rows(&out).len(), 1, "one void row");

    b.handle_single_query("SELECT pg_try_advisory_lock(72707373)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("f"),
        "*** the extended-protocol lock was never taken ***"
    );
}

/// Spec 03 / ownership: an advisory lock taken by an EXTENDED-protocol
/// `INSERT … RETURNING` belongs to the connection that took it, and dies with
/// it.
///
/// That arm (`handler_extended::handle_execute_extended`) routed through the
/// SESSION-LESS `execute_params_returning`, so the lock was attributed to the
/// process-wide embedded owner instead of this wire session: `destroy_session`
/// never matched it and `Drop` only fires for the last handle, so
/// `INSERT … RETURNING pg_try_advisory_lock(k)` over psycopg3 / JDBC / sqlx
/// stranded key `k` for the life of the server. The simple-query twin was
/// always session-aware — the "fixed in one family only" defect class.
///
/// FAILS on the unfixed tree at the last assertion (`f`, not `t`).
#[tokio::test]
async fn extended_dml_returning_advisory_lock_dies_with_the_connection() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE adv_ret (id INT PRIMARY KEY, got BOOLEAN)")
        .expect("create table");
    let (mut a, mut ca) = test_handler(Arc::clone(&db));
    let (mut b, mut cb) = test_handler(Arc::clone(&db));

    a.handle_parse_extended(
        "ins".into(),
        "INSERT INTO adv_ret VALUES (1, pg_try_advisory_lock(72707375)) RETURNING got".into(),
        vec![],
    )
    .await
    .expect("parse");
    a.handle_bind_extended("pins".into(), "ins".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    a.handle_execute_extended("pins".into(), 0).await.expect("execute");
    let out = drain(&mut ca).await;
    assert!(
        sqlstates(&out).is_empty(),
        "extended INSERT … RETURNING pg_try_advisory_lock must not error, got {:?}",
        sqlstates(&out)
    );
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("t"),
        "the RETURNING expression must actually take the lock"
    );

    b.handle_single_query("SELECT pg_try_advisory_lock(72707375)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("f"),
        "A holds it while its connection is alive"
    );

    // A's connection ends — Terminate, dropped socket and error path all funnel
    // through the handler's `Drop` → `destroy_session`.
    drop(a);
    drop(ca);

    b.handle_single_query("SELECT pg_try_advisory_lock(72707375)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("t"),
        "*** an extended-protocol RETURNING advisory lock outlived the connection that took it ***"
    );
}

/// Spec 03 / pooling: `DISCARD ALL` releases this session's advisory locks,
/// exactly as PostgreSQL documents (`DISCARD ALL` is defined to include
/// `SELECT pg_advisory_unlock_all();`).
///
/// Without it a pool that recycles a physical connection after a failed
/// migration leaves key 72707369 held: the client believes the lock is gone,
/// every other connection blocks forever, and the recycled session itself
/// re-enters the lock (same owner) and appears to succeed.
///
/// FAILS on the unfixed tree at the first assertion (`t`, not `f`): the lock
/// survives the reset.
#[tokio::test]
async fn discard_all_releases_session_advisory_locks() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut pooled, mut cp) = test_handler(Arc::clone(&db));
    let (mut other, mut co) = test_handler(Arc::clone(&db));

    pooled
        .handle_single_query("SELECT pg_advisory_lock(72707376)")
        .await
        .expect("holder acquires");
    let _ = drain(&mut cp).await;

    pooled.handle_single_query("DISCARD ALL").await.expect("discard all");
    let out = drain(&mut cp).await;
    assert!(
        sqlstates(&out).is_empty(),
        "DISCARD ALL must not error, got {:?}",
        sqlstates(&out)
    );

    // The recycled connection no longer owns the key...
    pooled
        .handle_single_query("SELECT pg_advisory_unlock(72707376)")
        .await
        .expect("unlock");
    assert_eq!(
        first_data_row_text(&drain(&mut cp).await).as_deref(),
        Some("f"),
        "*** DISCARD ALL left the migration lock held on the recycled connection ***"
    );

    // ... and the next client can take it.
    other
        .handle_single_query("SELECT pg_try_advisory_lock(72707376)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut co).await).as_deref(),
        Some("t"),
        "*** the migration lock was never released by DISCARD ALL ***"
    );
}

// ---------------------------------------------------------------------------
// Prisma P0 spec 04 — a parameterized DML … RETURNING must join the session's
// explicit transaction.
//
// Prisma binds every value and appends RETURNING to every create/update/delete,
// so every write inside `prisma.$transaction(...)` arrives as Parse/Bind/Execute
// of a DML … RETURNING with bound parameters. That arm of
// `handle_execute_extended` routed through the SESSION-LESS
// `execute_params_returning`, which resolves its transaction from the GLOBAL
// `current_transaction` slot a wire session never uses — so the write went
// straight to storage and AUTOCOMMITTED. Every neighbouring spelling honoured
// the transaction (the simple protocol, and the non-RETURNING parameterized
// form), which is exactly why it went unnoticed.
//
// Tests marked *** UNFIXED *** fail on the unfixed tree at the marked assertion.
// ---------------------------------------------------------------------------

/// Parse / Bind / Execute one statement over the EXTENDED protocol (no
/// Describe — the assertions below read DataRow / CommandComplete /
/// ErrorResponse only) and return the drained reply bytes.
///
/// Boxed for the same reason `wire_query` is: these futures are large, and an
/// `async fn`'s state is inlined into its caller's, so a test issuing half a
/// dozen statements otherwise overflows the 2 MB test-thread stack and aborts
/// the whole binary.
fn wire_extended<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    name: &'a str,
    sql: &'a str,
    param_types: Vec<i32>,
    params: Vec<Option<Vec<u8>>>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + 'a>> {
    Box::pin(async move {
        let portal = format!("portal_{name}");
        let formats = vec![0i16; params.len()];
        handler
            .handle_parse_extended(name.to_string(), sql.to_string(), param_types)
            .await
            .unwrap_or_else(|e| panic!("parse `{sql}`: {e}"));
        handler
            .handle_bind_extended(portal.clone(), name.to_string(), formats, params, vec![])
            .await
            .unwrap_or_else(|e| panic!("bind `{sql}`: {e}"));
        handler
            .handle_execute_extended(portal, 0)
            .await
            .unwrap_or_else(|e| panic!("execute `{sql}`: {e}"));
        drain(client).await
    })
}

/// An extended-protocol statement that must complete without an ErrorResponse.
fn assert_extended_ok(out: &[u8], sql: &str) {
    assert!(
        sqlstates(out).is_empty(),
        "`{sql}` must not error over the extended protocol, got {:?}",
        sqlstates(out)
    );
}

/// Every `id` in `t` visible to this connection, as wire text, sorted here
/// rather than by the engine (a bare scan keeps the read on the plain
/// `data:`-key path, which is the one an uncommitted row must be absent from).
///
/// Deliberately a row-returning scan rather than `SELECT count(*)`: COUNT(\*)
/// can be answered from the primary-key ART index, and that index is maintained
/// EAGERLY for in-transaction inserts (with a rollback undo log), so it is not a
/// witness for what a row read — or another connection — can actually see.
fn wire_ids<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<String>> + 'a>> {
    Box::pin(async move {
        let out = wire_query(handler, client, "SELECT id FROM t").await;
        assert!(
            sqlstates(&out).is_empty(),
            "`SELECT id FROM t` must not error, got {:?}",
            sqlstates(&out)
        );
        let mut seen: Vec<String> = data_rows(&out)
            .into_iter()
            .map(|row| {
                row.into_iter()
                    .next()
                    .flatten()
                    .map(|b| String::from_utf8_lossy(&b).to_string())
                    .unwrap_or_else(|| "NULL".to_string())
            })
            .collect();
        seen.sort();
        seen
    })
}

fn ids(list: &[&str]) -> Vec<String> {
    list.iter().map(|s| (*s).to_string()).collect()
}

/// The spec's literal reproducer:
/// `BEGIN; INSERT INTO t (id, v) VALUES ($1,$2) RETURNING id; ROLLBACK;`
///
/// *** UNFIXED ***: the final read still returns `["1"]` — the row autocommitted
/// straight past the open transaction, so `ROLLBACK` had nothing to undo.
#[tokio::test]
async fn extended_parameterized_insert_returning_honours_rollback() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;

    let sql = "INSERT INTO t (id, v) VALUES ($1, $2) RETURNING id";
    let out = wire_extended(
        &mut h,
        &mut c,
        "ins",
        sql,
        vec![23, 25],
        vec![Some(b"1".to_vec()), Some(b"alpha".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("1"),
        "RETURNING id must come back"
    );
    assert_eq!(command_tags(&out), vec!["INSERT 0 1".to_string()]);

    // Read-your-writes, and the connection is STILL inside the transaction
    // block: the statement joined the transaction rather than bypassing it.
    let inside = wire_query(&mut h, &mut c, "SELECT id FROM t").await;
    assert_eq!(
        data_rows(&inside).len(),
        1,
        "the inserting connection must see its own uncommitted RETURNING row"
    );
    assert_eq!(
        ready_for_query_statuses(&inside),
        vec![b'T'],
        "the RETURNING insert must not have ended the transaction block"
    );

    wire_setup(&mut h, &mut c, "ROLLBACK").await;
    assert_eq!(
        wire_ids(&mut h, &mut c).await,
        Vec::<String>::new(),
        "*** a parameterized INSERT … RETURNING escaped the session transaction: \
         ROLLBACK did not undo it ***"
    );
}

/// The COMMIT half — the write must still persist. Passes on the unfixed tree
/// (it autocommitted); pinned so the fix cannot turn the write into a no-op.
#[tokio::test]
async fn extended_parameterized_insert_returning_honours_commit() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;

    let sql = "INSERT INTO t (id, v) VALUES ($1, $2) RETURNING id";
    let out = wire_extended(
        &mut h,
        &mut c,
        "ins",
        sql,
        vec![23, 25],
        vec![Some(b"1".to_vec()), Some(b"alpha".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);

    wire_setup(&mut h, &mut c, "COMMIT").await;
    assert_eq!(
        wire_ids(&mut h, &mut c).await,
        ids(&["1"]),
        "a committed parameterized RETURNING insert must persist"
    );
}

/// *** UNFIXED ***: `v` is still `new` after ROLLBACK.
#[tokio::test]
async fn extended_parameterized_update_returning_honours_rollback() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'old')").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;

    let sql = "UPDATE t SET v = $1 WHERE id = $2 RETURNING v";
    let out = wire_extended(
        &mut h,
        &mut c,
        "upd",
        sql,
        vec![25, 23],
        vec![Some(b"new".to_vec()), Some(b"1".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("new"),
        "RETURNING must show the post-update value"
    );
    assert_eq!(command_tags(&out), vec!["UPDATE 1".to_string()]);

    wire_setup(&mut h, &mut c, "ROLLBACK").await;
    let out = wire_query(&mut h, &mut c, "SELECT v FROM t WHERE id = 1").await;
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("old"),
        "*** a parameterized UPDATE … RETURNING escaped the session transaction ***"
    );
}

/// *** UNFIXED ***: the table is empty after ROLLBACK — the delete was already
/// durable when ROLLBACK ran.
#[tokio::test]
async fn extended_parameterized_delete_returning_honours_rollback() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'old')").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;

    let sql = "DELETE FROM t WHERE id = $1 RETURNING v";
    let out = wire_extended(&mut h, &mut c, "del", sql, vec![23], vec![Some(b"1".to_vec())]).await;
    assert_extended_ok(&out, sql);
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("old"),
        "RETURNING must show the deleted row"
    );
    assert_eq!(command_tags(&out), vec!["DELETE 1".to_string()]);

    wire_setup(&mut h, &mut c, "ROLLBACK").await;
    assert_eq!(
        wire_ids(&mut h, &mut c).await,
        ids(&["1"]),
        "*** a parameterized DELETE … RETURNING escaped the session transaction ***"
    );
}

/// A second connection must not see the uncommitted RETURNING row.
///
/// *** UNFIXED ***: the observer's first read returns `["1"]` — an autocommitted
/// write is visible to everyone immediately, which is precisely the dirty read
/// an interactive transaction exists to prevent.
#[tokio::test]
async fn extended_parameterized_returning_insert_is_invisible_to_other_connections() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut writer, mut cw) = test_handler(Arc::clone(&db));
    let (mut observer, mut co) = test_handler(Arc::clone(&db));

    wire_setup(&mut writer, &mut cw, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut writer, &mut cw, "BEGIN").await;

    let sql = "INSERT INTO t (id, v) VALUES ($1, $2) RETURNING id";
    let out = wire_extended(
        &mut writer,
        &mut cw,
        "ins",
        sql,
        vec![23, 25],
        vec![Some(b"1".to_vec()), Some(b"alpha".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);

    assert_eq!(
        wire_ids(&mut observer, &mut co).await,
        Vec::<String>::new(),
        "*** a second connection saw an UNCOMMITTED parameterized RETURNING row ***"
    );

    wire_setup(&mut writer, &mut cw, "COMMIT").await;
    assert_eq!(
        wire_ids(&mut observer, &mut co).await,
        ids(&["1"]),
        "and must see it once the writer commits"
    );
}

/// `SAVEPOINT` / `ROLLBACK TO SAVEPOINT` must undo a parameterized RETURNING
/// insert, exactly as they undo every other write in the transaction.
///
/// *** UNFIXED ***: the surviving ids are `["1", "2"]` — the savepoint stack can
/// only restore the transaction's write set, and this row never entered it.
#[tokio::test]
async fn extended_parameterized_returning_insert_is_undone_by_rollback_to_savepoint() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'keep')").await;
    wire_setup(&mut h, &mut c, "SAVEPOINT sp1").await;

    let sql = "INSERT INTO t (id, v) VALUES ($1, $2) RETURNING id";
    let out = wire_extended(
        &mut h,
        &mut c,
        "ins",
        sql,
        vec![23, 25],
        vec![Some(b"2".to_vec()), Some(b"discard".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);

    wire_setup(&mut h, &mut c, "ROLLBACK TO SAVEPOINT sp1").await;
    wire_setup(&mut h, &mut c, "COMMIT").await;

    assert_eq!(
        wire_ids(&mut h, &mut c).await,
        ids(&["1"]),
        "*** ROLLBACK TO SAVEPOINT did not undo the parameterized RETURNING insert ***"
    );
}

/// The statement must READ the session's uncommitted state, which is what makes
/// the RETURNING projection correct: the first statement stages `v = 'mid'` in
/// the transaction, and the parameterized statement then selects on `v = 'mid'`.
///
/// *** UNFIXED ***: the tag is `UPDATE 0` and no DataRow arrives — running
/// outside the transaction, the statement only ever saw the committed `'old'`
/// row, so it matched nothing.
#[tokio::test]
async fn extended_parameterized_returning_reads_the_transactions_own_uncommitted_writes() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'old')").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;
    wire_setup(&mut h, &mut c, "UPDATE t SET v = 'mid' WHERE id = 1").await;

    let sql = "UPDATE t SET v = $1 WHERE v = $2 RETURNING v";
    let out = wire_extended(
        &mut h,
        &mut c,
        "upd",
        sql,
        vec![25, 25],
        vec![Some(b"new".to_vec()), Some(b"mid".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);
    assert_eq!(
        command_tags(&out),
        vec!["UPDATE 1".to_string()],
        "*** the parameterized RETURNING statement did not see its own transaction's \
         uncommitted write ***"
    );
    assert_eq!(first_data_row_text(&out).as_deref(), Some("new"));

    wire_setup(&mut h, &mut c, "ROLLBACK").await;
    let out = wire_query(&mut h, &mut c, "SELECT v FROM t WHERE id = 1").await;
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("old"),
        "both writes must roll back together"
    );
}

/// The same defect with ZERO bound parameters. Every driver that prepares
/// statements (JDBC, sqlx, node-postgres) sends Parse/Bind/Execute even when
/// there are no placeholders, so this is not a parameters bug — it is a
/// `RETURNING`-arm bug.
///
/// (psycopg3 falls back to the simple protocol when a statement has no
/// parameters, which is why the spike recorded "the same statement WITHOUT
/// bound parameters honours ROLLBACK": it was never on this path.)
///
/// *** UNFIXED ***: the final read still returns `["1"]`.
#[tokio::test]
async fn extended_zero_parameter_insert_returning_honours_rollback() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;

    let sql = "INSERT INTO t (id, v) VALUES (1, 'alpha') RETURNING id";
    let out = wire_extended(&mut h, &mut c, "ins0", sql, vec![], vec![]).await;
    assert_extended_ok(&out, sql);
    assert_eq!(first_data_row_text(&out).as_deref(), Some("1"));

    wire_setup(&mut h, &mut c, "ROLLBACK").await;
    assert_eq!(
        wire_ids(&mut h, &mut c).await,
        Vec::<String>::new(),
        "*** an unparameterized EXTENDED-protocol INSERT … RETURNING escaped the \
         session transaction ***"
    );
}

/// Pin: the NON-RETURNING parameterized form already honoured the transaction
/// (`execute_params_for_session`). It is the control for the failing tests
/// above — same family, same parameters, only `RETURNING` differs — and it must
/// keep working.
#[tokio::test]
async fn extended_parameterized_insert_without_returning_still_honours_rollback() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;

    let sql = "INSERT INTO t (id, v) VALUES ($1, $2)";
    let out = wire_extended(
        &mut h,
        &mut c,
        "insp",
        sql,
        vec![23, 25],
        vec![Some(b"1".to_vec()), Some(b"alpha".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);

    wire_setup(&mut h, &mut c, "ROLLBACK").await;
    assert_eq!(
        wire_ids(&mut h, &mut c).await,
        Vec::<String>::new(),
        "the non-RETURNING parameterized form must still roll back"
    );
}

/// Pin: the SIMPLE-protocol `RETURNING` form already honoured the transaction
/// (`execute_returning_for_session`) and must keep doing so.
#[tokio::test]
async fn simple_protocol_insert_returning_still_honours_rollback() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;

    let out = wire_query(&mut h, &mut c, "INSERT INTO t VALUES (1, 'alpha') RETURNING id").await;
    assert!(
        sqlstates(&out).is_empty(),
        "simple-protocol RETURNING must not error, got {:?}",
        sqlstates(&out)
    );
    assert_eq!(first_data_row_text(&out).as_deref(), Some("1"));

    wire_setup(&mut h, &mut c, "ROLLBACK").await;
    assert_eq!(
        wire_ids(&mut h, &mut c).await,
        Vec::<String>::new(),
        "the simple-protocol RETURNING form must still roll back"
    );
}

/// Pin: outside a transaction the extended RETURNING form still autocommits, so
/// another connection sees the row at once. Guards the new
/// `session_transactions` branch against swallowing the autocommit path.
#[tokio::test]
async fn extended_parameterized_returning_outside_a_transaction_still_autocommits() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut writer, mut cw) = test_handler(Arc::clone(&db));
    let (mut observer, mut co) = test_handler(Arc::clone(&db));

    wire_setup(&mut writer, &mut cw, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;

    let sql = "INSERT INTO t (id, v) VALUES ($1, $2) RETURNING id";
    let out = wire_extended(
        &mut writer,
        &mut cw,
        "ins",
        sql,
        vec![23, 25],
        vec![Some(b"1".to_vec()), Some(b"alpha".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);
    assert_eq!(first_data_row_text(&out).as_deref(), Some("1"));

    assert_eq!(
        wire_ids(&mut observer, &mut co).await,
        ids(&["1"]),
        "an autocommit RETURNING insert must be visible to every connection at once"
    );
}

/// Two parameterized `UPDATE … RETURNING`s against the SAME ROW in one
/// transaction — a Prisma `$transaction` that updates a record twice, and the
/// commonest shape of "write a row you already wrote".
///
/// Joining the session transaction (the change above) exposed an older defect
/// underneath it: row locks are held for the whole transaction, so the second
/// statement re-requested a lock the transaction was already holding, the
/// wait-for graph gained the self-edge `txn -> txn`, and the DFS cycle check
/// reported it as a deadlock — a transaction deadlocked against itself, with no
/// second connection anywhere.
///
/// *** UNFIXED ***: the second Execute fails with SQLSTATE 40P01
/// (`Deadlock detected for transaction N`).
#[tokio::test]
async fn extended_parameterized_returning_may_update_the_same_row_twice_in_one_transaction() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'old')").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;

    let sql = "UPDATE t SET v = $1 WHERE id = $2 RETURNING v";
    let first = wire_extended(
        &mut h,
        &mut c,
        "upd1",
        sql,
        vec![25, 23],
        vec![Some(b"first".to_vec()), Some(b"1".to_vec())],
    )
    .await;
    assert_extended_ok(&first, sql);
    assert_eq!(first_data_row_text(&first).as_deref(), Some("first"));

    let second = wire_extended(
        &mut h,
        &mut c,
        "upd2",
        sql,
        vec![25, 23],
        vec![Some(b"second".to_vec()), Some(b"1".to_vec())],
    )
    .await;
    assert!(
        sqlstates(&second).is_empty(),
        "*** the transaction deadlocked against its own row lock: {:?} ***",
        sqlstates(&second)
    );
    assert_eq!(
        command_tags(&second),
        vec!["UPDATE 1".to_string()],
        "the second update must match the row the first one wrote"
    );
    assert_eq!(first_data_row_text(&second).as_deref(), Some("second"));

    wire_setup(&mut h, &mut c, "ROLLBACK").await;
    let out = wire_query(&mut h, &mut c, "SELECT v FROM t WHERE id = 1").await;
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("old"),
        "both updates roll back together"
    );
}

// ---------------------------------------------------------------------------
// Prisma P0 — UNIQUE enforcement and ON CONFLICT over the wire.
//
// The statements below are the ones the HeliosDB Partner Portal (Prisma 7.10)
// actually emits, verbatim: quoted, schema-qualified, `CREATE UNIQUE INDEX` for
// every `@unique`, and `ON CONFLICT (…) DO UPDATE … RETURNING` for every
// upsert. All of them used to report success and enforce nothing:
//   * `CREATE UNIQUE INDEX` built an ordinary secondary index (the planner
//     discarded sqlparser's `unique` flag), so duplicates kept landing;
//   * a second table declaring the same UNIQUE column name could not register
//     its index at all (the ART registry is one GLOBAL name map and the index
//     was named after the bare COLUMN), so its constraint was enforced by
//     nothing — which is why enforcement looked state-dependent;
//   * `ON CONFLICT` discarded the conflict target, and its DO UPDATE leg could
//     not resolve the existing row for a composite constraint or a non-integer
//     primary key.
// ---------------------------------------------------------------------------

/// Prisma's `@unique`: `CREATE UNIQUE INDEX "Account_email_key" ON
/// "public"."Account"("email")`, then a duplicate INSERT through the EXTENDED
/// protocol (the family every real driver uses) — 23505, no command tag, and a
/// connection that survives.
#[tokio::test]
async fn wire_prisma_unique_index_rejects_a_duplicate_with_23505() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for setup in [
        "CREATE TABLE \"Account\" (\"id\" TEXT PRIMARY KEY, \"email\" TEXT, \"n\" INTEGER)",
        "CREATE UNIQUE INDEX \"Account_email_key\" ON \"public\".\"Account\"(\"email\")",
        "INSERT INTO \"public\".\"Account\" (\"id\", \"email\", \"n\") VALUES ('a', 'a@x.dev', 1)",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }

    handler
        .dispatch_message(FrontendMessage::Parse {
            statement_name: "s_acct".into(),
            query: "INSERT INTO \"public\".\"Account\" (\"id\", \"email\", \"n\") VALUES ($1, $2, $3)".into(),
            param_types: vec![25, 25, 23],
        })
        .await
        .expect("parse");
    handler
        .dispatch_message(FrontendMessage::Bind {
            portal_name: "p_acct".into(),
            statement_name: "s_acct".into(),
            param_formats: vec![0, 0, 0],
            params: vec![Some(b"b".to_vec()), Some(b"a@x.dev".to_vec()), Some(b"2".to_vec())],
            result_formats: vec![],
        })
        .await
        .expect("bind");
    let _ = drain(&mut client).await;

    handler
        .dispatch_message(FrontendMessage::Execute {
            portal_name: "p_acct".into(),
            max_rows: 0,
        })
        .await
        .expect("execute");
    let out = drain(&mut client).await;
    assert_eq!(
        sqlstates(&out),
        vec!["23505".to_string()],
        "*** UNENFORCED CONSTRAINT *** a duplicate email was accepted through CREATE UNIQUE INDEX"
    );
    assert!(
        command_tags(&out).is_empty(),
        "a rejected Execute must not also be acked, got {:?}",
        command_tags(&out)
    );

    handler.dispatch_message(FrontendMessage::Sync).await.expect("sync");
    let _ = drain(&mut client).await;

    // Exactly one row survives, and the connection is still usable.
    let out = wire_query(&mut handler, &mut client, "SELECT \"id\" FROM \"Account\"").await;
    assert!(sqlstates(&out).is_empty(), "connection wedged: {:?}", sqlstates(&out));
    assert_eq!(data_rows(&out).len(), 1, "the duplicate row was stored anyway");
}

/// A SECOND table declaring the same UNIQUE column name — the portal's
/// `"O1"."login"` / `"O2"."login"` finding.
#[tokio::test]
async fn wire_second_table_with_the_same_unique_column_still_enforces() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for setup in [
        "CREATE TABLE \"O1\" (\"id\" INT PRIMARY KEY, \"login\" VARCHAR(39) UNIQUE NOT NULL)",
        "CREATE TABLE \"O2\" (\"id\" INT PRIMARY KEY, \"login\" VARCHAR(39) NOT NULL UNIQUE)",
        "INSERT INTO \"O1\" (\"id\", \"login\") VALUES (1, 'octocat')",
        "INSERT INTO \"O2\" (\"id\", \"login\") VALUES (1, 'octocat')",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }

    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "INSERT INTO \"O2\" (\"id\", \"login\") VALUES (2, 'octocat')",
        "23505",
    )
    .await;

    let out = wire_query(&mut handler, &mut client, "SELECT \"id\" FROM \"O2\"").await;
    assert_eq!(data_rows(&out).len(), 1, "*** DUPLICATE STORED *** in the second table");
}

/// Prisma's upsert shape against a COMPOSITE unique: quoted multi-column target,
/// bound parameters, `EXCLUDED.*` and `RETURNING`. Run twice — the second run
/// must UPDATE the existing row, not add a second one.
#[tokio::test]
async fn wire_prisma_composite_upsert_updates_and_never_duplicates() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for setup in [
        "CREATE TABLE \"ContributorStat\" (\"id\" TEXT PRIMARY KEY, \"repo\" TEXT, \"login\" TEXT, \
         \"periodStart\" TEXT, \"commits\" INTEGER)",
        "CREATE UNIQUE INDEX \"ContributorStat_repo_login_periodStart_key\" ON \
         \"public\".\"ContributorStat\"(\"repo\", \"login\", \"periodStart\")",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }

    let upsert = "INSERT INTO \"public\".\"ContributorStat\" \
                  (\"id\", \"repo\", \"login\", \"periodStart\", \"commits\") \
                  VALUES ($1, $2, $3, $4, $5) \
                  ON CONFLICT (\"repo\", \"login\", \"periodStart\") \
                  DO UPDATE SET \"commits\" = EXCLUDED.\"commits\" \
                  RETURNING \"id\", \"commits\"";

    for (round, (id, commits)) in [("row-1", "3"), ("row-2", "9")].into_iter().enumerate() {
        let stmt = format!("s_up{round}");
        let portal = format!("p_up{round}");
        handler
            .dispatch_message(FrontendMessage::Parse {
                statement_name: stmt.clone(),
                query: upsert.into(),
                param_types: vec![25, 25, 25, 25, 23],
            })
            .await
            .unwrap_or_else(|e| panic!("round {round} parse: {e}"));
        handler
            .dispatch_message(FrontendMessage::Bind {
                portal_name: portal.clone(),
                statement_name: stmt,
                param_formats: vec![0, 0, 0, 0, 0],
                params: vec![
                    Some(id.as_bytes().to_vec()),
                    Some(b"helios/nano".to_vec()),
                    Some(b"octocat".to_vec()),
                    Some(b"2026-09-01".to_vec()),
                    Some(commits.as_bytes().to_vec()),
                ],
                result_formats: vec![],
            })
            .await
            .unwrap_or_else(|e| panic!("round {round} bind: {e}"));
        let _ = drain(&mut client).await;
        handler
            .dispatch_message(FrontendMessage::Execute {
                portal_name: portal,
                max_rows: 0,
            })
            .await
            .unwrap_or_else(|e| panic!("round {round} execute: {e}"));
        let out = drain(&mut client).await;
        assert!(
            sqlstates(&out).is_empty(),
            "round {round}: the Prisma upsert must succeed, got {:?}",
            sqlstates(&out)
        );
        handler.dispatch_message(FrontendMessage::Sync).await.expect("sync");
        let _ = drain(&mut client).await;
    }

    let out = wire_query(
        &mut handler,
        &mut client,
        "SELECT \"id\", \"commits\" FROM \"ContributorStat\"",
    )
    .await;
    let rows = data_rows(&out);
    assert_eq!(
        rows.len(),
        1,
        "*** DUPLICATE INSERTED *** the upsert added a second row for the same composite key"
    );
    let cells: Vec<String> = rows
        .first()
        .expect("one row")
        .iter()
        .map(|c| String::from_utf8_lossy(c.as_deref().unwrap_or(b"")).to_string())
        .collect();
    assert_eq!(
        cells.first().map(String::as_str),
        Some("row-1"),
        "the EXISTING row must be the one updated"
    );
    assert_eq!(
        cells.get(1).map(String::as_str),
        Some("9"),
        "EXCLUDED.commits was not applied"
    );
}

/// `ON CONFLICT` on a column no unique constraint covers is 42P10
/// invalid_column_reference, not a silent upsert against some other constraint.
#[tokio::test]
async fn wire_on_conflict_target_without_a_constraint_is_42p10() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for setup in [
        "CREATE TABLE oc_wire (id INT PRIMARY KEY, v TEXT UNIQUE, n INT)",
        "INSERT INTO oc_wire (id, v, n) VALUES (1, 'a', 1)",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }

    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "INSERT INTO oc_wire (id, v, n) VALUES (2, 'b', 2) ON CONFLICT (n) DO UPDATE SET v = EXCLUDED.v",
        "42P10",
    )
    .await;

    // The legitimate target still works, and still does not duplicate.
    let out = wire_query(
        &mut handler,
        &mut client,
        "INSERT INTO oc_wire (id, v, n) VALUES (3, 'a', 7) ON CONFLICT (v) DO UPDATE SET n = EXCLUDED.n",
    )
    .await;
    assert!(
        sqlstates(&out).is_empty(),
        "the valid target must work: {:?}",
        sqlstates(&out)
    );
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM oc_wire").await;
    assert_eq!(data_rows(&out).len(), 1, "*** DUPLICATE INSERTED *** by the upsert");
}

/// The ON CONFLICT target ARBITRATES: a conflict on a constraint the clause
/// does NOT name is 23505 over the wire, not a silent upsert onto a row the
/// statement never mentioned.
///
/// `oc_arb (id PK, v UNIQUE)` holds `(1,'a',1)`. The statement proposes
/// `(1,'z',5)` — clean on the named target `v`, colliding on the PRIMARY KEY.
/// PostgreSQL raises 23505 on `oc_arb_pkey`. Before the arbiter reached the
/// executor, the PK index was probed FIRST, its conflict was reported as the
/// one to upsert on, and row 1 was silently rewritten — a wrong-row write with a
/// success tag on the wire.
#[tokio::test]
async fn wire_on_conflict_non_target_conflict_is_23505_not_a_silent_upsert() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for setup in [
        "CREATE TABLE oc_arb (id INT PRIMARY KEY, v TEXT UNIQUE, n INT)",
        "INSERT INTO oc_arb (id, v, n) VALUES (1, 'a', 1)",
        "INSERT INTO oc_arb (id, v, n) VALUES (2, 'b', 2)",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }

    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "INSERT INTO oc_arb (id, v, n) VALUES (1, 'z', 5) ON CONFLICT (v) DO UPDATE SET n = EXCLUDED.n",
        "23505",
    )
    .await;

    // Nothing moved: neither row was rewritten by the rejected statement.
    let out = wire_query(&mut handler, &mut client, "SELECT id, n FROM oc_arb ORDER BY id").await;
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 2, "the rejected upsert changed the row count");
    let cell = |row: usize, col: usize| -> String {
        rows.get(row)
            .and_then(|r| r.get(col))
            .map(|c| String::from_utf8_lossy(c.as_deref().unwrap_or(b"")).to_string())
            .unwrap_or_default()
    };
    assert_eq!(
        cell(0, 1),
        "1",
        "*** WRONG ROW *** row id=1 was updated by a rejected statement"
    );
    assert_eq!(cell(1, 1), "2", "row id=2 was updated by a rejected statement");

    // And a row colliding on BOTH constraints updates the TARGET's row (id=1,
    // the one holding v='a'), never the PRIMARY KEY's (id=2).
    let out = wire_query(
        &mut handler,
        &mut client,
        "INSERT INTO oc_arb (id, v, n) VALUES (2, 'a', 9) ON CONFLICT (v) DO UPDATE SET n = EXCLUDED.n",
    )
    .await;
    assert!(
        sqlstates(&out).is_empty(),
        "an upsert on the NAMED target must succeed: {:?}",
        sqlstates(&out)
    );
    let out = wire_query(&mut handler, &mut client, "SELECT id, n FROM oc_arb ORDER BY id").await;
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 2, "*** DUPLICATE INSERTED *** by the upsert");
    let cell = |row: usize, col: usize| -> String {
        rows.get(row)
            .and_then(|r| r.get(col))
            .map(|c| String::from_utf8_lossy(c.as_deref().unwrap_or(b"")).to_string())
            .unwrap_or_default()
    };
    assert_eq!(
        cell(0, 1),
        "9",
        "the ON CONFLICT target's row (id=1, v='a') was not the one updated"
    );
    assert_eq!(
        cell(1, 1),
        "2",
        "*** WRONG ROW *** the PRIMARY KEY's row was updated instead of the target's"
    );
}

/// `ALTER TABLE … ADD CONSTRAINT … UNIQUE` over the wire: accepted (it used to
/// be "Unsupported ALTER TABLE operation"), enforced, and rejected with 23505
/// when the table already holds duplicates.
#[tokio::test]
async fn wire_alter_table_add_unique_is_supported_and_enforced() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for setup in [
        "CREATE TABLE alt_wire (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO alt_wire (id, v) VALUES (1, 'a')",
        "ALTER TABLE alt_wire ADD CONSTRAINT alt_wire_v_key UNIQUE (v)",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }

    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "INSERT INTO alt_wire (id, v) VALUES (2, 'a')",
        "23505",
    )
    .await;

    // A table that already holds duplicates cannot gain the constraint.
    for setup in [
        "CREATE TABLE alt_dup (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO alt_dup (id, v) VALUES (1, 'a')",
        "INSERT INTO alt_dup (id, v) VALUES (2, 'a')",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE alt_dup ADD CONSTRAINT alt_dup_v_key UNIQUE (v)",
        "23505",
    )
    .await;
}

/// A FOREIGN KEY to a missing table is 42P01 at DDL time, and to a missing
/// column 42703 — not an accepted constraint that enforces nothing.
#[tokio::test]
async fn wire_foreign_key_ddl_validates_its_target() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE TABLE fk_wire (id INT PRIMARY KEY, p INT REFERENCES nosuch(id))",
        "42P01",
    )
    .await;

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE fk_parent (id INT PRIMARY KEY, name TEXT)",
    )
    .await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE TABLE fk_wire2 (id INT PRIMARY KEY, p INT REFERENCES fk_parent(nocol))",
        "42703",
    )
    .await;

    // The valid spelling still works.
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE fk_child (id INT PRIMARY KEY, p INT REFERENCES fk_parent(id))",
    )
    .await;
}

// ===========================================================================
// COUNT(*) must obey MVCC: the primary-key fast path is not a licence to
// dirty-read another session's open transaction (sprinter ca2bd77d03d8).
// ===========================================================================

/// One `SELECT count(*)` over the wire, returning the scalar as text.
fn wire_count<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + 'a>> {
    Box::pin(async move {
        let out = wire_query(handler, client, sql).await;
        assert!(
            sqlstates(&out).is_empty(),
            "`{sql}` must not error, got {:?}",
            sqlstates(&out)
        );
        first_data_row_text(&out).unwrap_or_else(|| panic!("`{sql}` returned no row"))
    })
}

/// `SELECT count(*)` on a second connection must not count rows a first
/// connection has inserted but not committed.
///
/// `try_fast_count_pk_query` answers from `pk_index_len` — the ART primary-key
/// index — and gates itself on `in_transaction()`, which reads the GLOBAL
/// transaction slot only. Every wire client has used a per-SESSION transaction
/// since R0.1, so that gate is blind to exactly the transactions this database
/// actually runs: the observer takes the fast path, reads an index that already
/// carries the writer's staged rows, and reports them. A dirty read is the one
/// thing READ COMMITTED promises cannot happen, and it is worse here than a
/// merely stale answer, because the row can still be rolled back and un-happen.
#[tokio::test]
async fn count_star_does_not_see_another_sessions_uncommitted_rows() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut writer, mut cw) = test_handler(Arc::clone(&db));
    let (mut observer, mut co) = test_handler(Arc::clone(&db));

    wire_setup(&mut writer, &mut cw, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut writer, &mut cw, "INSERT INTO t (id, v) VALUES (1, 'committed')").await;

    assert_eq!(
        wire_count(&mut observer, &mut co, "SELECT count(*) FROM t").await,
        "1",
        "baseline: one committed row"
    );

    wire_setup(&mut writer, &mut cw, "BEGIN").await;
    wire_setup(&mut writer, &mut cw, "INSERT INTO t (id, v) VALUES (2, 'uncommitted')").await;

    assert_eq!(
        wire_count(&mut observer, &mut co, "SELECT count(*) FROM t").await,
        "1",
        "*** a second connection COUNTED an UNCOMMITTED row ***"
    );
    assert_eq!(
        wire_count(&mut observer, &mut co, "SELECT count(*) FROM t WHERE id = 2").await,
        "0",
        "*** the predicate form of the fast path also counted an UNCOMMITTED row ***"
    );

    // The writer sees its own write (read-your-own-writes is not a dirty read).
    assert_eq!(
        wire_count(&mut writer, &mut cw, "SELECT count(*) FROM t").await,
        "2",
        "the writing session must see its own uncommitted row"
    );

    wire_setup(&mut writer, &mut cw, "COMMIT").await;
    assert_eq!(
        wire_count(&mut observer, &mut co, "SELECT count(*) FROM t").await,
        "2",
        "and must see it once the writer commits"
    );
}

/// The same, for a transaction that ends in ROLLBACK: a count taken while the
/// write was open must never have included a row that then ceased to exist.
#[tokio::test]
async fn count_star_does_not_see_rows_a_rollback_removes() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut writer, mut cw) = test_handler(Arc::clone(&db));
    let (mut observer, mut co) = test_handler(Arc::clone(&db));

    wire_setup(&mut writer, &mut cw, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut writer, &mut cw, "BEGIN").await;
    wire_setup(&mut writer, &mut cw, "INSERT INTO t (id, v) VALUES (7, 'doomed')").await;

    let out = wire_query(&mut observer, &mut co, "SELECT count(*) FROM t").await;
    assert!(
        sqlstates(&out).is_empty(),
        "count must not error, got {:?}",
        sqlstates(&out)
    );
    let during = first_data_row_text(&out).expect("count row");

    wire_setup(&mut writer, &mut cw, "ROLLBACK").await;

    let out = wire_query(&mut observer, &mut co, "SELECT count(*) FROM t").await;
    let after = first_data_row_text(&out).expect("count row");

    assert_eq!(after, "0", "the rolled-back row must not survive");
    assert_eq!(
        during, "0",
        "*** the observer counted a row that ROLLBACK then removed — it never existed ***"
    );
}

/// Scope probe for the same defect class: the primary-key POINT-LOOKUP fast
/// path (`fast_select_lookup`) is gated by the same global-slot check as the
/// COUNT fast path. If it also bypasses session visibility, the leak is not
/// counts but ROW VALUES — a strictly worse disclosure.
#[tokio::test]
async fn point_lookup_does_not_see_another_sessions_uncommitted_row() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut writer, mut cw) = test_handler(Arc::clone(&db));
    let (mut observer, mut co) = test_handler(Arc::clone(&db));

    wire_setup(&mut writer, &mut cw, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut writer, &mut cw, "INSERT INTO t (id, v) VALUES (1, 'committed')").await;
    wire_setup(&mut writer, &mut cw, "BEGIN").await;
    wire_setup(
        &mut writer,
        &mut cw,
        "INSERT INTO t (id, v) VALUES (2, 'secret-uncommitted')",
    )
    .await;

    let out = wire_query(&mut observer, &mut co, "SELECT v FROM t WHERE id = 2").await;
    assert!(
        sqlstates(&out).is_empty(),
        "lookup must not error, got {:?}",
        sqlstates(&out)
    );
    let rows = data_rows(&out);
    let leaked: Vec<String> = rows
        .iter()
        .filter_map(|r| r.first().cloned().flatten())
        .map(|b| String::from_utf8_lossy(&b).to_string())
        .collect();

    assert!(
        leaked.is_empty(),
        "*** the point-lookup fast path returned another session's UNCOMMITTED ROW VALUES: {leaked:?} ***"
    );

    wire_setup(&mut writer, &mut cw, "COMMIT").await;
    let out = wire_query(&mut observer, &mut co, "SELECT v FROM t WHERE id = 2").await;
    assert_eq!(
        data_rows(&out).len(),
        1,
        "and the row must be visible once the writer commits"
    );
}

// ===== GitHub issue regression tests (proof-first) =====

// ---- GH#21 ----
// ---------------------------------------------------------------------------
// GH #21 over the wire — the reporter's own client shape.
//
// The issue was filed against psql (simple protocol) and Prisma 7.10 +
// `@prisma/adapter-pg` / node-pg 8 (extended protocol). This function drives the
// SIMPLE protocol with the issue's verbatim script; the extended-protocol legs
// for the same defect are already pinned by
// `wire_prisma_unique_index_rejects_a_duplicate_with_23505` and
// `wire_second_table_with_the_same_unique_column_still_enforces` above.
//
// Append to src/protocol/postgres/wire_tests.rs. Helpers used: `test_handler`,
// `wire_setup`, `wire_query`, `assert_wire_sqlstate`, `sqlstates`, `data_rows`
// — all already defined there. `FrontendMessage` is NOT needed by this
// function, so no per-function import.
//
// NOTE if the #22 snippet is appended in the same pass: that file has its own
// header, and neither header declares anything, so both can land as-is.
// ---------------------------------------------------------------------------

/// GH #21 over the wire, verbatim: the reporter's four tables in one session,
/// all naming the column `v`, plus the `ALTER TABLE … ADD CONSTRAINT … UNIQUE`
/// the issue says was rejected outright. Every duplicate must come back as
/// 23505, and the connection must stay usable afterwards.
#[tokio::test]
async fn wire_gh21_every_unique_spelling_is_23505_over_the_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for setup in [
        "CREATE TABLE u1 (id INT PRIMARY KEY, v VARCHAR(50) UNIQUE)",
        "CREATE TABLE u2 (id INT PRIMARY KEY, v VARCHAR(50), UNIQUE (v))",
        "CREATE TABLE u3 (id INT PRIMARY KEY, v VARCHAR(50), w INT, UNIQUE (v,w))",
        "CREATE TABLE u4 (id INT PRIMARY KEY, v VARCHAR(50))",
        "CREATE UNIQUE INDEX u4_v ON u4 (v)",
        // The issue: "Unsupported ALTER TABLE operation: AddConstraint".
        "ALTER TABLE u4 ADD CONSTRAINT u4_v_key UNIQUE (v)",
        "INSERT INTO u1 VALUES (1,'a')",
        "INSERT INTO u2 VALUES (1,'a')",
        "INSERT INTO u3 VALUES (1,'a',1)",
        "INSERT INTO u4 VALUES (1,'a')",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }

    // POSITIVE CONTROL, passes on the broken tree too: a column with NO unique
    // rule accepts a repeat over this same connection. If this errors, the wire
    // harness — not the constraint fix — is what the assertions below measure.
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE ctl (id INT PRIMARY KEY, w INT)",
    )
    .await;
    wire_setup(&mut handler, &mut client, "INSERT INTO ctl VALUES (1,7)").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO ctl VALUES (2,7)").await;
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM ctl").await;
    assert_eq!(
        data_rows(&out).len(),
        2,
        "POSITIVE CONTROL BROKEN: a non-unique column rejected a repeat over the wire"
    );

    for dup in [
        "INSERT INTO u1 VALUES (2,'a')",
        "INSERT INTO u2 VALUES (2,'a')",
        "INSERT INTO u3 VALUES (2,'a',1)",
        "INSERT INTO u4 VALUES (2,'a')",
    ] {
        assert_wire_sqlstate(&mut handler, &mut client, dup, "23505").await;
    }

    // …and every table still accepts a genuinely distinct value, so the four
    // 23505s above are enforcement and not blanket rejection.
    for setup in [
        "INSERT INTO u1 VALUES (3,'b')",
        "INSERT INTO u2 VALUES (3,'b')",
        "INSERT INTO u3 VALUES (3,'b',1)",
        "INSERT INTO u4 VALUES (3,'b')",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }

    for table in ["u1", "u2", "u3", "u4"] {
        let sql = format!("SELECT id FROM {table}");
        let out = wire_query(&mut handler, &mut client, &sql).await;
        assert!(sqlstates(&out).is_empty(), "connection wedged on `{sql}`");
        assert_eq!(
            data_rows(&out).len(),
            2,
            "*** DUPLICATE STORED *** in {table} — the constraint accepted the second row \
             (expected the original row plus the one distinct value inserted above)"
        );
    }
}

// ---- GH#22 ----
// ---------------------------------------------------------------------------
// GH #22 over the wire — the reporter's own client shape.
//
// The issue was filed against psql (simple protocol) and Prisma 7.10 +
// `@prisma/adapter-pg` / node-pg 8 (extended protocol), so BOTH are driven here.
// `wire_prisma_composite_upsert_updates_and_never_duplicates` above already
// covers a quoted COMPOSITE target with bound parameters; what is missing is the
// issue's literal SINGLE-column quoted target `ON CONFLICT ("v")` — reported as
// `column '"v"' not found` — and a second upsert against a row a first upsert
// already rewrote (the shape that used to lose the row's ART entries and then
// append a duplicate).
//
// Append to src/protocol/postgres/wire_tests.rs. Helpers used: `test_handler`,
// `wire_setup`, `wire_query`, `data_rows`, `sqlstates`, `command_tags`, `drain`
// — all already defined there — plus a per-function
// `use super::messages::FrontendMessage;` in the extended-protocol test,
// exactly as the surrounding Prisma tests do it.
// ---------------------------------------------------------------------------

/// GH #22 over the SIMPLE protocol (psql), verbatim: seed, unquoted-target
/// upsert, then the quoted-target upsert the issue says errored. One row at the
/// end, still id 1, and reachable through the UNIQUE column — a row that
/// survives in `SELECT *` but has lost its index entry is what let the SECOND
/// upsert append a duplicate.
#[tokio::test]
async fn wire_gh22_verbatim_upsert_sequence_never_duplicates() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for setup in [
        "CREATE TABLE k (id INT PRIMARY KEY, v VARCHAR(50) UNIQUE, n INT)",
        "INSERT INTO k VALUES (1,'a',0)",
        "INSERT INTO k (id, v, n) VALUES (2,'a',1) ON CONFLICT (v) DO UPDATE SET n = EXCLUDED.n",
        "INSERT INTO k (id, v, n) VALUES (3,'a',2) ON CONFLICT (\"v\") DO UPDATE SET n = EXCLUDED.n",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }

    let out = wire_query(&mut handler, &mut client, "SELECT id, n FROM k").await;
    let rows = data_rows(&out);
    assert_eq!(
        rows.len(),
        1,
        "*** DUPLICATE INSERTED *** ON CONFLICT DO UPDATE appended a row instead of updating"
    );
    let cells: Vec<String> = rows
        .first()
        .expect("one row")
        .iter()
        .map(|c| String::from_utf8_lossy(c.as_deref().unwrap_or(b"")).to_string())
        .collect();
    assert_eq!(
        cells.first().map(String::as_str),
        Some("1"),
        "the EXISTING row must be the one updated, not replaced by the proposed one"
    );
    assert_eq!(
        cells.get(1).map(String::as_str),
        Some("2"),
        "EXCLUDED.n from the quoted-target upsert was not applied"
    );

    // The row must still be reachable through the UNIQUE column, not only
    // through a full scan: losing the ART entry is what made the second upsert
    // see no conflict on the reported build.
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM k WHERE v = 'a'").await;
    assert!(sqlstates(&out).is_empty(), "lookup errored: {:?}", sqlstates(&out));
    assert_eq!(
        data_rows(&out).len(),
        1,
        "the updated row is not reachable through its UNIQUE column — its index entries were dropped"
    );

    // POSITIVE CONTROL, and it passes on the tree the issue was filed against
    // too: a NON-conflicting `ON CONFLICT` still INSERTS. If this fails, the
    // wire harness is broken, not the arbiter — and it also proves the two
    // "one row" assertions above are not passing because upserts silently write
    // nothing at all.
    wire_setup(
        &mut handler,
        &mut client,
        "INSERT INTO k (id, v, n) VALUES (9,'z',9) ON CONFLICT (v) DO UPDATE SET n = EXCLUDED.n",
    )
    .await;
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM k").await;
    assert_eq!(
        data_rows(&out).len(),
        2,
        "POSITIVE CONTROL BROKEN: a non-conflicting ON CONFLICT statement did not insert"
    );
}

/// GH #22 over the EXTENDED protocol with bound parameters — the node-pg /
/// `@prisma/adapter-pg` path the issue actually used. The same prepared upsert
/// is executed twice against the same conflicting value: the first Execute
/// updates, the second must update again and must not append.
#[tokio::test]
async fn wire_gh22_extended_protocol_quoted_target_upsert_updates_twice() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for setup in [
        "CREATE TABLE k (id INT PRIMARY KEY, v VARCHAR(50) UNIQUE, n INT)",
        "INSERT INTO k VALUES (1,'a',0)",
    ] {
        wire_setup(&mut handler, &mut client, setup).await;
    }

    let upsert = "INSERT INTO k (id, v, n) VALUES ($1, $2, $3) \
                  ON CONFLICT (\"v\") DO UPDATE SET n = EXCLUDED.n";

    for (round, (id, n)) in [("2", "1"), ("3", "2")].into_iter().enumerate() {
        let stmt = format!("s_gh22_{round}");
        let portal = format!("p_gh22_{round}");
        handler
            .dispatch_message(FrontendMessage::Parse {
                statement_name: stmt.clone(),
                query: upsert.into(),
                param_types: vec![23, 25, 23],
            })
            .await
            .unwrap_or_else(|e| panic!("round {round} parse: {e}"));
        handler
            .dispatch_message(FrontendMessage::Bind {
                portal_name: portal.clone(),
                statement_name: stmt,
                param_formats: vec![0, 0, 0],
                params: vec![
                    Some(id.as_bytes().to_vec()),
                    Some(b"a".to_vec()),
                    Some(n.as_bytes().to_vec()),
                ],
                result_formats: vec![],
            })
            .await
            .unwrap_or_else(|e| panic!("round {round} bind: {e}"));
        let _ = drain(&mut client).await;
        handler
            .dispatch_message(FrontendMessage::Execute {
                portal_name: portal,
                max_rows: 0,
            })
            .await
            .unwrap_or_else(|e| panic!("round {round} execute: {e}"));
        let out = drain(&mut client).await;
        assert!(
            sqlstates(&out).is_empty(),
            "round {round}: the quoted-target upsert must succeed over the extended protocol \
             (the issue got `column '\"v\"' not found`), got {:?}",
            sqlstates(&out)
        );
        assert_eq!(
            command_tags(&out).len(),
            1,
            "round {round}: exactly one CommandComplete, got {:?}",
            command_tags(&out)
        );
        handler.dispatch_message(FrontendMessage::Sync).await.expect("sync");
        let _ = drain(&mut client).await;
    }

    let out = wire_query(&mut handler, &mut client, "SELECT id, n FROM k").await;
    let rows = data_rows(&out);
    assert_eq!(
        rows.len(),
        1,
        "*** DUPLICATE INSERTED *** the parameterized upsert appended instead of updating"
    );
    let cells: Vec<String> = rows
        .first()
        .expect("one row")
        .iter()
        .map(|c| String::from_utf8_lossy(c.as_deref().unwrap_or(b"")).to_string())
        .collect();
    assert_eq!(
        cells.first().map(String::as_str),
        Some("1"),
        "the existing row must survive"
    );
    assert_eq!(
        cells.get(1).map(String::as_str),
        Some("2"),
        "the second upsert did not apply"
    );
}

// ---- GH#26 ----
// ===========================================================================
// GH #26 — the pg_advisory_lock family over the WIRE.
//
// APPEND to src/protocol/postgres/wire_tests.rs. Functions only — every
// helper used here (`test_handler`, `drain`, `data_rows`, `first_data_row_text`,
// `sqlstates`, `command_tags`, `wire_query`, `wire_setup`, `assert_wire_sqlstate`,
// `parse_messages`) already exists in that file.
//
// The existing advisory wire tests cover: lock/unlock shapes on the simple
// protocol, release on connection Drop, the blocking grant, COMMIT/ROLLBACK of
// an xact lock issued on the simple protocol, a LITERAL-keyed extended-protocol
// lock, the extended `INSERT … RETURNING` ownership case, and `DISCARD ALL`.
//
// What is NOT covered there, and is covered here:
//   * a BOUND PARAMETER key (`SELECT pg_try_advisory_lock($1)`) — the shape
//     node-pg / Prisma actually put on the wire, where the key arrives as a
//     text-format parameter of unknown type (OID 0 when this was written, 705
//     since sprinter 6ac716be10ea declined to type a function argument) and
//     must still coerce to a lock key rather than erroring or locking
//     something else;
//   * the (int, int) overload over the wire, on both protocols;
//   * `pg_advisory_unlock_all()` over the wire;
//   * an xact lock TAKEN on the extended protocol and COMMITted on the
//     extended protocol (the existing test commits on the simple one);
//   * the SQLSTATE a session-less refusal must NOT produce on a wire session.
//
// Keys: this block owns 91_1xx_xxx.
// ===========================================================================

/// Positive control for this block: the wire harness runs, a plain SELECT
/// comes back as one DataRow, and an unknown function still errors. Passes
/// before AND after any advisory-lock change.
#[tokio::test]
async fn gh26_wire_positive_control() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    handler.handle_single_query("SELECT 1").await.expect("select 1");
    let out = drain(&mut client).await;
    assert!(sqlstates(&out).is_empty(), "SELECT 1 must not error");
    assert_eq!(first_data_row_text(&out).as_deref(), Some("1"));

    // A genuinely missing function still reports 42883, so "it works" below
    // cannot be satisfied by a permissive fallback.
    //
    // NOTE (adversarial review): this MUST go through `wire_query` /
    // `assert_wire_sqlstate`. `handle_single_query` PROPAGATES the error
    // (src/protocol/postgres/handler.rs:931) — it is `dispatch_message`
    // (handler.rs:557-566) that turns it into an ErrorResponse on the socket.
    // Calling `handle_single_query` and then draining would find NO 'E'
    // message at all, so the original form of this control failed for a
    // harness reason rather than a real one. The `FROM` clause matches the
    // proven shape of `wire_unquoted_unknown_function_shapes_map_to_undefined_function`
    // (wire_tests.rs:2885).
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE gh26_probe (id INT PRIMARY KEY)",
    )
    .await;
    wire_setup(&mut handler, &mut client, "INSERT INTO gh26_probe VALUES (1)").await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "SELECT gh26_no_such_scalar_fn(id) FROM gh26_probe",
        "42883",
    )
    .await;
}

/// Every member of the family answers over the SIMPLE protocol without an
/// ErrorResponse, with PostgreSQL's own result shapes: `void` (NULL column)
/// for the two blocking acquirers and for `pg_advisory_unlock_all`, boolean
/// for the two `try` forms and for `pg_advisory_unlock`.
///
/// FAILS on a tree without the family: every statement returns 42883.
#[tokio::test]
async fn gh26_every_advisory_function_answers_on_the_simple_protocol() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    // (sql, expected shape) — `None` = void (one NULL column), `Some(t)` = that text.
    let cases: Vec<(String, Option<&str>)> = vec![
        ("SELECT pg_advisory_lock(91100001)".to_string(), None),
        ("SELECT pg_try_advisory_lock(91100002)".to_string(), Some("t")),
        ("SELECT pg_advisory_xact_lock(91100003)".to_string(), None),
        ("SELECT pg_try_advisory_xact_lock(91100004)".to_string(), Some("t")),
        ("SELECT pg_advisory_unlock(91100001)".to_string(), Some("t")),
        // Not held (it was a transaction-scope hold, already ended) → false,
        // never an error: PostgreSQL returns false with a WARNING.
        ("SELECT pg_advisory_unlock(91100003)".to_string(), Some("f")),
        ("SELECT pg_advisory_unlock_all()".to_string(), None),
    ];

    for (sql, expected) in cases {
        handler
            .handle_single_query(&sql)
            .await
            .unwrap_or_else(|e| panic!("*** `{sql}` FAILED on the wire: {e} ***"));
        let out = drain(&mut client).await;
        assert!(
            sqlstates(&out).is_empty(),
            "*** `{sql}` IS NOT IMPLEMENTED *** — got {:?}",
            sqlstates(&out)
        );
        let rows = data_rows(&out);
        assert_eq!(rows.len(), 1, "`{sql}` must return exactly one row");
        assert_eq!(rows[0].len(), 1, "`{sql}` must return exactly one column");
        match expected {
            None => assert!(
                rows[0][0].is_none(),
                "`{sql}` is a void function: the column must be NULL, got {:?}",
                rows[0][0]
            ),
            Some(text) => assert_eq!(
                first_data_row_text(&out).as_deref(),
                Some(text),
                "`{sql}` returned the wrong boolean"
            ),
        }
    }
}

/// The shape Prisma / node-pg actually send: the key arrives as a BOUND
/// PARAMETER over Parse/Bind/Execute, in text format, with the parameter type
/// left unspecified (OID 0) — so the engine sees `Value::String("91100010")`
/// and must still coerce it to an integer lock key.
///
/// A tree that only handles literal keys either errors here or (worse) locks
/// nothing while answering `t`, so the second connection is asserted too.
#[tokio::test]
async fn gh26_extended_protocol_advisory_lock_with_a_bound_parameter_key() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut a, mut ca) = test_handler(Arc::clone(&db));
    let (mut b, mut cb) = test_handler(Arc::clone(&db));

    // param_types empty → Parse infers the parameter's type itself, exactly as
    // node-pg leaves it. `pg_try_advisory_lock($1)` is a FUNCTION argument, and
    // `param_infer` deliberately declines to type those (sprinter
    // 6ac716be10ea), so this stays `unknown` — 705 now rather than 0, which
    // decodes to the same `Value::String("91100010")` the engine must coerce.
    a.handle_parse_extended("adv_p".into(), "SELECT pg_try_advisory_lock($1)".into(), vec![])
        .await
        .expect("parse");
    a.handle_bind_extended(
        "padv_p".into(),
        "adv_p".into(),
        vec![0],
        vec![Some(b"91100010".to_vec())],
        vec![],
    )
    .await
    .expect("bind");
    a.handle_execute_extended("padv_p".into(), 0).await.expect("execute");
    let out = drain(&mut ca).await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** a parameterized advisory key was rejected *** — got {:?}",
        sqlstates(&out)
    );
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("t"),
        "the parameterized pg_try_advisory_lock must acquire"
    );

    // It must be a REAL lock, not a `t` that locked nothing.
    b.handle_single_query("SELECT pg_try_advisory_lock(91100010)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("f"),
        "*** the parameterized advisory lock excluded nobody ***"
    );

    // And the unlock works with a bound key too.
    a.handle_parse_extended("unl_p".into(), "SELECT pg_advisory_unlock($1)".into(), vec![])
        .await
        .expect("parse");
    a.handle_bind_extended(
        "punl_p".into(),
        "unl_p".into(),
        vec![0],
        vec![Some(b"91100010".to_vec())],
        vec![],
    )
    .await
    .expect("bind");
    a.handle_execute_extended("punl_p".into(), 0).await.expect("execute");
    assert_eq!(
        first_data_row_text(&drain(&mut ca).await).as_deref(),
        Some("t"),
        "the parameterized pg_advisory_unlock must release the holder's lock"
    );

    b.handle_single_query("SELECT pg_try_advisory_lock(91100010)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("t"),
        "*** the parameterized unlock released nothing ***"
    );
}

/// The `(int, int)` overload over the wire — on the simple protocol AND the
/// extended one — is a distinct key space from the `bigint` overload.
#[tokio::test]
async fn gh26_int_pair_overload_over_the_wire() {
    fn single_query<'a>(
        h: &'a mut PgConnectionHandler<DuplexStream>,
        sql: &'a str,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = crate::Result<()>> + 'a>> {
        Box::pin(h.handle_single_query(sql))
    }

    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut a, mut ca) = test_handler(Arc::clone(&db));
    let (mut b, mut cb) = test_handler(Arc::clone(&db));

    // Simple protocol: (7, 91100020) is exclusive…
    single_query(&mut a, "SELECT pg_advisory_lock(7, 91100020)")
        .await
        .expect("pair lock");
    let out = drain(&mut ca).await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** pg_advisory_lock(int,int) IS NOT IMPLEMENTED *** — got {:?}",
        sqlstates(&out)
    );
    assert!(data_rows(&out)[0][0].is_none(), "pg_advisory_lock(int,int) is void");

    single_query(&mut b, "SELECT pg_try_advisory_lock(7, 91100020)")
        .await
        .expect("try pair");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("f"),
        "*** the (int,int) lock excluded nobody ***"
    );

    // … but the bigint key 91100020 is a DIFFERENT lock and is still free.
    single_query(&mut b, "SELECT pg_try_advisory_lock(91100020)")
        .await
        .expect("try bigint");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("t"),
        "*** (7, k) collided with the bigint key k ***"
    );

    // Extended protocol, both key components bound as parameters.
    let out = wire_extended(
        &mut a,
        &mut ca,
        "pair",
        "SELECT pg_try_advisory_lock($1, $2)",
        vec![],
        vec![Some(b"7".to_vec()), Some(b"91100021".to_vec())],
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "extended pair lock: {:?}", sqlstates(&out));
    assert_eq!(first_data_row_text(&out).as_deref(), Some("t"));

    single_query(&mut b, "SELECT pg_try_advisory_lock(7, 91100021)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("f"),
        "*** the extended-protocol (int,int) lock excluded nobody ***"
    );

    // The holder's unlock releases the pair key.
    single_query(&mut a, "SELECT pg_advisory_unlock(7, 91100021)")
        .await
        .expect("unlock pair");
    assert_eq!(
        first_data_row_text(&drain(&mut ca).await).as_deref(),
        Some("t"),
        "pg_advisory_unlock(int,int) must release the holder's pair lock"
    );
    single_query(&mut b, "SELECT pg_try_advisory_lock(7, 91100021)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("t"),
        "*** pg_advisory_unlock(int,int) released nothing ***"
    );
}

/// `pg_advisory_unlock_all()` over the wire releases every SESSION-scope hold
/// of the calling connection — both key kinds — and nothing belonging to
/// another connection.
#[tokio::test]
async fn gh26_unlock_all_over_the_wire_releases_only_this_connections_locks() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut a, mut ca) = test_handler(Arc::clone(&db));
    let (mut b, mut cb) = test_handler(Arc::clone(&db));

    for sql in [
        "SELECT pg_advisory_lock(91100030)",
        "SELECT pg_advisory_lock(91100030)", // held twice
        "SELECT pg_try_advisory_lock(7, 91100031)",
    ] {
        a.handle_single_query(sql).await.expect("acquire");
        let out = drain(&mut ca).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
    }
    b.handle_single_query("SELECT pg_advisory_lock(91100032)")
        .await
        .expect("B acquires its own key");
    let _ = drain(&mut cb).await;

    a.handle_single_query("SELECT pg_advisory_unlock_all()")
        .await
        .expect("unlock_all");
    let out = drain(&mut ca).await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** pg_advisory_unlock_all() IS NOT IMPLEMENTED *** — got {:?}",
        sqlstates(&out)
    );
    assert!(
        data_rows(&out)[0][0].is_none(),
        "pg_advisory_unlock_all() is a void function"
    );

    b.handle_single_query("SELECT pg_try_advisory_lock(91100030)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("t"),
        "*** unlock_all left the doubly-held bigint key held ***"
    );
    b.handle_single_query("SELECT pg_try_advisory_lock(7, 91100031)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut cb).await).as_deref(),
        Some("t"),
        "*** unlock_all left the (int,int) key held ***"
    );
    a.handle_single_query("SELECT pg_try_advisory_lock(91100032)")
        .await
        .expect("try");
    assert_eq!(
        first_data_row_text(&drain(&mut ca).await).as_deref(),
        Some("f"),
        "*** unlock_all released ANOTHER connection's lock ***"
    );
}

/// A transaction-scope lock TAKEN on the extended protocol and committed on
/// the extended protocol is released. (The existing test takes and commits it
/// on the simple protocol; extended Execute of `COMMIT` is delegated back to
/// `handle_single_query`, and this pins that delegation still ends the lock.)
#[tokio::test]
async fn gh26_extended_protocol_xact_lock_is_released_by_an_extended_commit() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut a, mut ca) = test_handler(Arc::clone(&db));
    let (mut b, mut cb) = test_handler(Arc::clone(&db));

    for (finish, key) in [("COMMIT", 91_100_040_i64), ("ROLLBACK", 91_100_041)] {
        // BEGIN over the extended protocol.
        a.handle_parse_extended(format!("bgn{key}"), "BEGIN".into(), vec![])
            .await
            .expect("parse begin");
        a.handle_bind_extended(format!("pbgn{key}"), format!("bgn{key}"), vec![], vec![], vec![])
            .await
            .expect("bind begin");
        a.handle_execute_extended(format!("pbgn{key}"), 0)
            .await
            .expect("execute begin");
        let _ = drain(&mut ca).await;

        // The xact lock, also over the extended protocol, with a bound key.
        a.handle_parse_extended(format!("xl{key}"), "SELECT pg_advisory_xact_lock($1)".into(), vec![])
            .await
            .expect("parse xact lock");
        a.handle_bind_extended(
            format!("pxl{key}"),
            format!("xl{key}"),
            vec![0],
            vec![Some(key.to_string().into_bytes())],
            vec![],
        )
        .await
        .expect("bind xact lock");
        a.handle_execute_extended(format!("pxl{key}"), 0)
            .await
            .expect("execute xact lock");
        let out = drain(&mut ca).await;
        assert!(
            sqlstates(&out).is_empty(),
            "extended pg_advisory_xact_lock($1): {:?}",
            sqlstates(&out)
        );

        b.handle_single_query(&format!("SELECT pg_try_advisory_lock({key})"))
            .await
            .expect("try");
        assert_eq!(
            first_data_row_text(&drain(&mut cb).await).as_deref(),
            Some("f"),
            "held for the duration of A's transaction"
        );

        // Finish over the extended protocol too.
        a.handle_parse_extended(format!("fin{key}"), finish.into(), vec![])
            .await
            .expect("parse finish");
        a.handle_bind_extended(format!("pfin{key}"), format!("fin{key}"), vec![], vec![], vec![])
            .await
            .expect("bind finish");
        a.handle_execute_extended(format!("pfin{key}"), 0)
            .await
            .expect("execute finish");
        let _ = drain(&mut ca).await;

        b.handle_single_query(&format!("SELECT pg_try_advisory_lock({key})"))
            .await
            .expect("try");
        assert_eq!(
            first_data_row_text(&drain(&mut cb).await).as_deref(),
            Some("t"),
            "*** an extended-protocol {finish} did not release the transaction-level advisory lock ***"
        );
    }
}

/// A WIRE session must never be told advisory locks "require a client session"
/// — that refusal (0A000, `advisory_lock::UNSCOPED_ADVISORY_MARKER`) belongs to
/// the session-LESS paths (REST/BaaS, MCP, the REPL, embedded `db.query()`).
/// A regression that dropped the wire session's ownership would surface here.
#[tokio::test]
async fn gh26_a_wire_connection_is_never_refused_the_session_scope_family() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    for sql in [
        "SELECT pg_advisory_lock(91100050)",
        "SELECT pg_try_advisory_lock(91100051)",
        "SELECT pg_advisory_unlock(91100050)",
        "SELECT pg_advisory_unlock_all()",
    ] {
        handler.handle_single_query(sql).await.expect("must not fail");
        let out = drain(&mut client).await;
        assert!(
            sqlstates(&out).is_empty(),
            "*** a wire connection was refused `{sql}` *** — got {:?}",
            sqlstates(&out)
        );
    }
}

// ---- GH#27 ----
// ===========================================================================
// GH #27 — a dangling FOREIGN KEY target must be 42P01 / 42703 ON THE WIRE.
//
// APPEND to src/protocol/postgres/wire_tests.rs. Functions only — `test_handler`,
// `wire_query`, `wire_setup`, `assert_wire_sqlstate`, `sqlstates`,
// `command_tags`, `drain`, `data_rows`, `first_data_row_text` and
// `parse_messages` already exist there.
//
// The embedded repro (tests/gh_issue_27.rs) pins the engine's REJECTION and its
// WORDING. This block pins the thing only the wire can prove: the SQLSTATE a
// driver actually receives. Prisma, Drizzle, Alembic and psycopg all branch on
// the five-character code, not on the message; a correct rejection reported as
// `XX000 internal_error` is still a migration failure a tool cannot classify,
// and poolers/HA proxies read XX000 as a server fault.
//
// The mapping under audit is `sqlstate_for_query_execution_message`
// (src/protocol/postgres/handler.rs:3745): `column "` + "does not exist" →
// 42703 (checked BEFORE the table arms), and "relation"/"table" + "does not
// exist" → 42P01.
// ===========================================================================

/// Positive control for this block: a LEGAL foreign key still succeeds over the
/// wire, with a `CREATE TABLE` command tag and no ErrorResponse — so the
/// rejections below cannot be an over-rejecting engine. Passes before AND after.
#[tokio::test]
async fn gh27_wire_positive_control_a_legal_foreign_key_still_works() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_parent (id INT PRIMARY KEY, name TEXT)",
    )
    .await;
    let out = wire_query(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_child (id INT PRIMARY KEY, p INT REFERENCES w27_parent(id))",
    )
    .await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** a LEGAL foreign key was rejected over the wire *** — got {:?}",
        sqlstates(&out)
    );
    assert_eq!(
        command_tags(&out),
        vec!["CREATE TABLE".to_string()],
        "a successful CREATE TABLE must be acked"
    );

    wire_setup(&mut handler, &mut client, "INSERT INTO w27_parent VALUES (1, 'a')").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO w27_child VALUES (1, 1)").await;

    // ... and the constraint is enforced (23503-class rejection, whatever the
    // engine's violation code is — the point is that it is NOT accepted).
    let out = wire_query(&mut handler, &mut client, "INSERT INTO w27_child VALUES (2, 99)").await;
    assert!(
        !sqlstates(&out).is_empty(),
        "*** the accepted foreign key is enforced by nothing ***"
    );
}

/// The issue's literal reproducer, over the wire: `42P01`, no command tag, and
/// the relation really is not there afterwards.
///
/// FAILS on the unfixed tree at the FIRST assertion — the CREATE TABLE was
/// acked (`CREATE TABLE`, no ErrorResponse) and the constraint was persisted
/// against a relation that does not exist.
#[tokio::test]
async fn gh27_create_table_with_a_dangling_reference_is_42p01_on_the_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_a (id INT PRIMARY KEY, parent_id INT REFERENCES parent(id))",
        "42P01",
    )
    .await;

    // The statement was atomic: no half-created relation survived it, so the
    // corrected migration can be re-run.
    assert_wire_sqlstate(&mut handler, &mut client, "SELECT * FROM w27_a", "42P01").await;
    wire_setup(&mut handler, &mut client, "CREATE TABLE parent (id INT PRIMARY KEY)").await;
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_a (id INT PRIMARY KEY, parent_id INT REFERENCES parent(id))",
    )
    .await;
}

/// The TABLE-LEVEL spelling of the same clause — the one migration tools emit —
/// must map to the same code. (Inline and table-level `REFERENCES` reach the
/// validator through different planner branches; "fixed in one spelling only"
/// is the v4.31.0 UNIQUE defect class.)
#[tokio::test]
async fn gh27_table_level_foreign_key_to_a_missing_table_is_42p01_on_the_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_b (id INT PRIMARY KEY, p INT, FOREIGN KEY (p) REFERENCES w27_nope(id))",
        "42P01",
    )
    .await;

    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_c (id INT PRIMARY KEY, p INT, \
         CONSTRAINT w27_c_p_fkey FOREIGN KEY (p) REFERENCES w27_nope(id))",
        "42P01",
    )
    .await;

    // `REFERENCES parent` with no column list is the same rejection.
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_d (id INT PRIMARY KEY, p INT REFERENCES w27_nope)",
        "42P01",
    )
    .await;
}

/// A missing referenced COLUMN is `42703 undefined_column`, NOT 42P01 — the
/// column arms of the classifier must stay ahead of the table arms.
#[tokio::test]
async fn gh27_foreign_key_to_a_missing_column_is_42703_on_the_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_p (id INT PRIMARY KEY, name TEXT)",
    )
    .await;

    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_e (id INT PRIMARY KEY, p INT REFERENCES w27_p(nocol))",
        "42703",
    )
    .await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_f (id INT PRIMARY KEY, p INT, FOREIGN KEY (p) REFERENCES w27_p(nocol))",
        "42703",
    )
    .await;
}

/// `ALTER TABLE … ADD FOREIGN KEY` reports the same two codes over the wire.
#[tokio::test]
async fn gh27_alter_table_add_foreign_key_reports_42p01_and_42703_on_the_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_ch (id INT PRIMARY KEY, p INT)",
    )
    .await;
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_par (id INT PRIMARY KEY, name TEXT)",
    )
    .await;

    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE w27_ch ADD CONSTRAINT w27_ch_fkey FOREIGN KEY (p) REFERENCES w27_missing(id)",
        "42P01",
    )
    .await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE w27_ch ADD CONSTRAINT w27_ch_fkey2 FOREIGN KEY (p) REFERENCES w27_par(nocol)",
        "42703",
    )
    .await;
    // A missing CHILD is 42P01 too.
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE w27_no_child ADD FOREIGN KEY (p) REFERENCES w27_par(id)",
        "42P01",
    )
    .await;

    // Over-rejection guard: the legal ALTER still succeeds over the wire.
    let out = wire_query(
        &mut handler,
        &mut client,
        "ALTER TABLE w27_ch ADD CONSTRAINT w27_ch_ok FOREIGN KEY (p) REFERENCES w27_par(id)",
    )
    .await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** a LEGAL ALTER … ADD FOREIGN KEY was rejected over the wire *** — got {:?}",
        sqlstates(&out)
    );
}

/// A self-referencing foreign key must still be accepted over the wire — the
/// table is not in the catalog yet when its own constraint is validated, so
/// this is the case an over-eager DDL-time check breaks first.
#[tokio::test]
async fn gh27_a_self_referencing_foreign_key_still_succeeds_on_the_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    let out = wire_query(
        &mut handler,
        &mut client,
        "CREATE TABLE w27_tree (id INT PRIMARY KEY, parent INT REFERENCES w27_tree(id))",
    )
    .await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** a self-referencing foreign key was rejected over the wire *** — got {:?}",
        sqlstates(&out)
    );

    wire_setup(&mut handler, &mut client, "INSERT INTO w27_tree VALUES (1, NULL)").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO w27_tree VALUES (2, 1)").await;
    let out = wire_query(&mut handler, &mut client, "INSERT INTO w27_tree VALUES (3, 99)").await;
    assert!(
        !sqlstates(&out).is_empty(),
        "the self-referencing FK must actually be enforced"
    );
}

/// ADJACENT GAP, not issue #27 — deliberately `#[ignore]`d, EXPECTED TO FAIL.
///
/// Justification for the `#[ignore]` (repo gate 1 requires one in writing):
/// this pins a defect the engine ALREADY documents as unimplemented, so it is
/// a specification, not a regression guard. `execute_plan_with_params_inner`
/// (src/lib.rs:14961-16383) has no `CreateTable` arm; the plan falls to the
/// catch-all at src/lib.rs:16384 → `Executor::plan_to_operator`'s default arm
/// (src/sql/executor/mod.rs:4952). The engine records this itself at
/// src/lib.rs:5072-5079: "The EXTENDED/parameterized route has NO CreateTable
/// handler today (executor default arm errors on every CREATE)". So a
/// `CREATE TABLE` sent by ANY driver that binds server-side (node-pg/Prisma,
/// psycopg3, JDBC, sqlx, Npgsql) is answered `XX000 internal_error`:
/// "Operator not yet implemented: CreateTable { … }".
///
/// It is NOT #27's silent-acceptance bug — nothing is accepted — but it means
/// the 42P01 this issue asks for is unreachable on the reporter's own client.
/// Un-ignore this when extended-protocol CREATE TABLE is implemented; it must
/// then route through `validate_create_table_fk_targets` exactly as the text
/// family does.
#[tokio::test]
async fn gh27_adjacent_gap_extended_protocol_create_table_should_report_42p01() {
    // NOTE (adversarial review): this MUST drive Parse/Bind/Execute/Sync through
    // `dispatch_message`, not through `handle_*_extended` directly.
    // `handle_execute_extended` PROPAGATES its error; it is `dispatch_message`
    // (src/protocol/postgres/handler.rs:557-566) that turns the error into an
    // ErrorResponse on the socket, and it also sets `awaiting_sync_after_error`,
    // which makes every later extended message a no-op until Sync. The original
    // form of this test called the handlers directly and swallowed the Result,
    // so it would have found NO 'E' message even after the feature lands, and
    // its second half would have been silently discarded. Pattern copied from
    // `wire_extended_protocol_dml_error_sqlstates` (wire_tests.rs:3055).
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);

    handler
        .dispatch_message(FrontendMessage::Parse {
            statement_name: "gh27_ct".into(),
            query: "CREATE TABLE w27_x (id INT PRIMARY KEY, p INT REFERENCES w27_x_missing(id))".into(),
            param_types: vec![],
        })
        .await
        .expect("parse dispatch");
    handler
        .dispatch_message(FrontendMessage::Bind {
            portal_name: "gh27_pct".into(),
            statement_name: "gh27_ct".into(),
            param_formats: vec![],
            params: vec![],
            result_formats: vec![],
        })
        .await
        .expect("bind dispatch");
    let _ = drain(&mut client).await;

    handler
        .dispatch_message(FrontendMessage::Execute {
            portal_name: "gh27_pct".into(),
            max_rows: 0,
        })
        .await
        .expect("execute dispatch");
    let out = drain(&mut client).await;
    assert_eq!(
        sqlstates(&out),
        vec!["42P01".to_string()],
        "extended-protocol CREATE TABLE with a dangling FK must report 42P01 (today it is \
         XX000 `Operator not yet implemented: CreateTable`), got {:?}",
        sqlstates(&out)
    );
    assert!(
        command_tags(&out).is_empty(),
        "a rejected CREATE TABLE must not also be acked, got {:?}",
        command_tags(&out)
    );
    // Extended-protocol errors defer ReadyForQuery until Sync, and every
    // message before that Sync is discarded — so the second half below is
    // unreachable without it.
    handler.dispatch_message(FrontendMessage::Sync).await.expect("sync");
    let _ = drain(&mut client).await;

    // And the LEGAL extended-protocol CREATE TABLE must work at all.
    handler
        .dispatch_message(FrontendMessage::Parse {
            statement_name: "gh27_ct2".into(),
            query: "CREATE TABLE w27_y (id INT PRIMARY KEY)".into(),
            param_types: vec![],
        })
        .await
        .expect("parse dispatch 2");
    handler
        .dispatch_message(FrontendMessage::Bind {
            portal_name: "gh27_pct2".into(),
            statement_name: "gh27_ct2".into(),
            param_formats: vec![],
            params: vec![],
            result_formats: vec![],
        })
        .await
        .expect("bind dispatch 2");
    let _ = drain(&mut client).await;
    handler
        .dispatch_message(FrontendMessage::Execute {
            portal_name: "gh27_pct2".into(),
            max_rows: 0,
        })
        .await
        .expect("execute dispatch 2");
    let out = drain(&mut client).await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** extended-protocol CREATE TABLE is unimplemented *** — got {:?}",
        sqlstates(&out)
    );
    assert_eq!(
        command_tags(&out),
        vec!["CREATE TABLE".to_string()],
        "the legal extended CREATE TABLE must be acked"
    );
    handler.dispatch_message(FrontendMessage::Sync).await.expect("sync 2");
}

// ---- GH#29 ----
// ===========================================================================
// GH#29 — the four items the issue reports as PROTOCOL-visible, driven through
// the real PostgreSQL handler.
//
// APPEND to src/protocol/postgres/wire_tests.rs. Uses only helpers that file
// already defines: test_handler, wire_query, wire_setup, sqlstates, data_rows,
// first_data_row_text, row_description_names, command_tags, wire_extended,
// assert_extended_ok, drain.
//
// Why wire tests and not only embedded ones: item 2 is reported as failing on
// the SIMPLE protocol and working on the extended one, and item 4 is a query
// the simple-query path used to answer from a substring router
// (`Catalog::handle_query`, src/protocol/postgres/catalog.rs:34) BEFORE the
// planner ever saw it. Neither claim can be settled from the embedded API.
//
// Item 1 already has wire coverage in this file
// (`simple_protocol_insert_returning_still_honours_rollback`,
// `extended_parameterized_insert_returning_honours_rollback`) and is not
// duplicated here.
// ===========================================================================

/// Read one text value out of the single-column, single-row reply of `sql`,
/// asserting the statement did not error.
fn wire_scalar<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + 'a>> {
    Box::pin(async move {
        let out = wire_query(handler, client, sql).await;
        assert!(
            sqlstates(&out).is_empty(),
            "`{sql}` must not error over the simple-query protocol, got {:?}",
            sqlstates(&out)
        );
        first_data_row_text(&out).unwrap_or_else(|| panic!("`{sql}` returned no DataRow"))
    })
}

/// GH#29 item 2 — `SELECT "t1"."id" FROM "public"."t" AS "t1"` was reported to
/// fail with `Column 't1.id' not found` over psql (simple protocol) while
/// working over the extended protocol.
///
/// The alias survives planning (`Planner::table_factor_to_plan`,
/// src/sql/planner.rs:3024) and is stamped onto every scanned column's
/// `source_table` (`scan::handle_scan`, src/sql/executor/scan.rs:2251), which
/// `Schema::get_qualified_column_index` (src/types.rs:662) matches. Nothing on
/// that route is protocol-specific — so assert BOTH protocols here, in one
/// test, against the same database.
#[tokio::test]
async fn wire_quoted_table_alias_resolves_on_both_protocols() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, r#"CREATE TABLE "t" ("id" INT PRIMARY KEY, "v" TEXT)"#).await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'a')").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (2, 'b')").await;

    // --- simple protocol (psql) -----------------------------------------
    let sql = r#"SELECT "t1"."id" FROM "public"."t" AS "t1" WHERE "t1"."id" = 2"#;
    let out = wire_query(&mut h, &mut c, sql).await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** GH#29 item 2: a quoted table alias failed on the SIMPLE protocol, got {:?} ***",
        sqlstates(&out)
    );
    assert_eq!(data_rows(&out).len(), 1, "one row matches on the simple protocol");
    assert_eq!(first_data_row_text(&out).as_deref(), Some("2"));
    assert_eq!(
        row_description_names(&out),
        vec!["id".to_string()],
        "the field is named `id`, not `t1.id`"
    );

    // --- extended protocol (node-pg / Prisma) ---------------------------
    let ext_sql = r#"SELECT "t1"."id" FROM "public"."t" AS "t1" WHERE "t1"."id" = $1"#;
    let out = wire_extended(&mut h, &mut c, "alias1", ext_sql, vec![23], vec![Some(b"2".to_vec())]).await;
    assert_extended_ok(&out, ext_sql);
    assert_eq!(data_rows(&out).len(), 1, "one row matches on the extended protocol");
    assert_eq!(first_data_row_text(&out).as_deref(), Some("2"));
}

/// GH#29 item 2, the shapes around it: alias without `AS`, unquoted alias,
/// alias-qualified ORDER BY, and an alias-qualified self-join — all on the
/// SIMPLE protocol, which is the one the issue reports as broken.
#[tokio::test]
async fn wire_simple_query_alias_spellings() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, r#"CREATE TABLE "t" ("id" INT PRIMARY KEY, "v" TEXT)"#).await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'a')").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (2, 'b')").await;

    for sql in [
        r#"SELECT "t1"."id" FROM "public"."t" AS "t1""#,
        r#"SELECT t1.id FROM public.t AS t1"#,
        r#"SELECT t1.id FROM t t1"#,
        r#"SELECT "t1"."id" FROM "public"."t" AS "t1" ORDER BY "t1"."id""#,
    ] {
        let out = wire_query(&mut h, &mut c, sql).await;
        assert!(
            sqlstates(&out).is_empty(),
            "`{sql}` must resolve on the simple protocol, got {:?}",
            sqlstates(&out)
        );
        assert_eq!(data_rows(&out).len(), 2, "`{sql}` must return both rows");
    }

    let join = r#"SELECT "a"."id" FROM "public"."t" AS "a" JOIN "public"."t" AS "b" ON "a"."id" = "b"."id""#;
    let out = wire_query(&mut h, &mut c, join).await;
    assert!(
        sqlstates(&out).is_empty(),
        "an alias-qualified self-join must resolve on the simple protocol, got {:?}",
        sqlstates(&out)
    );
    assert_eq!(data_rows(&out).len(), 2);

    // Teeth: an unknown column behind a valid alias must still be an error, so
    // the assertions above are not "every qualified name resolves to something".
    let bad = r#"SELECT "t1"."nope" FROM "public"."t" AS "t1""#;
    let out = wire_query(&mut h, &mut c, bad).await;
    assert!(
        !sqlstates(&out).is_empty(),
        "an unknown column must still raise an ErrorResponse"
    );
}

/// GH#29 item 4 — `SELECT count(*) FROM information_schema.columns WHERE
/// table_name = 'Account'` returned 0 while the unfiltered query listed the
/// columns.
///
/// This is the simple-query path's most dangerous historical shape: the wire's
/// substring router used to answer catalog queries itself, with no ability to
/// filter or project. It now DEFERS every `information_schema.columns` query to
/// the planner (`return Ok(None)`, src/protocol/postgres/catalog.rs:168), and
/// the COUNT(*) storage fast path declines for registry-backed views
/// (`is_registry_backed_system_view`, src/sql/executor/mod.rs:3880) instead of
/// answering 0 from a row counter that has never heard of the view.
///
/// The table name is the mixed-case, quoted `"Account"` Prisma creates — a
/// lower-case stand-in would not reproduce the reported shape.
#[tokio::test]
async fn wire_simple_query_information_schema_columns_count_with_where_filter() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "Account" ("id" INT PRIMARY KEY, "email" TEXT NOT NULL, "createdAt" TIMESTAMP)"#,
    )
    .await;

    // The unfiltered listing (the half the issue says works).
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT table_name, column_name FROM information_schema.columns",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "unfiltered listing must not error");
    // Compare as UTF-8 text rather than as raw bytes: `b"Account".as_ref()`
    // leaves the `AsRef` target for rustc to infer through the `==`, which is
    // needlessly fragile in a file this size.
    let account_rows = data_rows(&out)
        .into_iter()
        .filter(|r| {
            r.first()
                .and_then(|v| v.as_deref())
                .map(|b| String::from_utf8_lossy(b).to_string())
                .as_deref()
                == Some("Account")
        })
        .count();
    assert_eq!(account_rows, 3, "the UNFILTERED view must list Account's 3 columns");

    // The filtered count (the half the issue says returns 0).
    let got = wire_scalar(
        &mut h,
        &mut c,
        "SELECT count(*) FROM information_schema.columns WHERE table_name = 'Account'",
    )
    .await;
    assert_eq!(
        got, "3",
        "*** GH#29 item 4: a filtered information_schema.columns count returned {got} \
         while the unfiltered query listed 3 columns ***"
    );

    // The filtered row listing must agree with the count.
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT column_name FROM information_schema.columns WHERE table_name = 'Account' \
         ORDER BY ordinal_position",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "filtered listing must not error");
    let names: Vec<String> = data_rows(&out)
        .into_iter()
        .map(|r| {
            r.into_iter()
                .next()
                .flatten()
                .map(|b| String::from_utf8_lossy(&b).to_string())
                .unwrap_or_default()
        })
        .collect();
    assert_eq!(
        names,
        vec!["id".to_string(), "email".to_string(), "createdAt".to_string()],
        "filtered information_schema.columns must list Account's columns in order"
    );

    // Negative control: a filter that matches nothing must return 0, so "3"
    // above is a real filter result and not the unfiltered view leaking through.
    let none = wire_scalar(
        &mut h,
        &mut c,
        "SELECT count(*) FROM information_schema.columns WHERE table_name = 'NoSuchTable'",
    )
    .await;
    assert_eq!(none, "0", "a filter matching nothing must count 0");
}

/// GH#29 item 3 — `CREATE TABLE c (v CHAR(32))` was rejected with
/// "Data type not yet supported: Char(Some(IntegerLength { length: 32 }))".
/// `Planner::sql_data_type_to_data_type` handles Char/Character since the
/// Pagila work (src/sql/planner.rs:5993). Asserted over the wire because the
/// type must also survive RowDescription (bpchar, OID 1042) and introspection.
#[tokio::test]
async fn wire_simple_query_char_n_ddl_and_readback() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);

    let out = wire_query(&mut h, &mut c, "CREATE TABLE ch (id INT PRIMARY KEY, v CHAR(32))").await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** GH#29 item 3: CHAR(32) rejected in DDL over the wire, got {:?} ***",
        sqlstates(&out)
    );
    wire_setup(&mut h, &mut c, "CREATE TABLE ch2 (id INT PRIMARY KEY, v CHARACTER(20))").await;
    wire_setup(&mut h, &mut c, "INSERT INTO ch VALUES (1, 'abc')").await;

    let got = wire_scalar(&mut h, &mut c, "SELECT v FROM ch WHERE id = 1").await;
    assert_eq!(
        got.trim_end(),
        "abc",
        "the CHAR(32) value must round-trip over the wire (blank padding tolerated)"
    );

    let udt = wire_scalar(
        &mut h,
        &mut c,
        "SELECT udt_name FROM information_schema.columns WHERE table_name = 'ch' AND column_name = 'v'",
    )
    .await;
    assert!(
        udt.to_lowercase().contains("char"),
        "CHAR(32) must introspect as a character type, got {udt:?}"
    );
}

/// GH#29 item 5 — `SELECT payload #>> '{b,c}' FROM j` failed with
/// "Binary operator not yet supported: HashLongArrow". Mapped at
/// src/sql/planner.rs:5009, evaluated at src/sql/evaluator.rs:5232.
///
/// The full operator set is asserted here on the simple protocol, including
/// `?|` / `?&` (which survive the `?`→`$N` SQLite-compat rewrite by an explicit
/// exemption at src/sql/sqlite_compat.rs:183) and the bare `?` that does NOT.
#[tokio::test]
async fn wire_simple_query_json_operators() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE j (id INT PRIMARY KEY, payload JSONB)").await;
    wire_setup(
        &mut h,
        &mut c,
        r#"INSERT INTO j VALUES (1, '{"a":1,"b":{"c":"deep"},"arr":["x","y"]}')"#,
    )
    .await;

    let got = wire_scalar(&mut h, &mut c, "SELECT payload #>> '{b,c}' FROM j WHERE id = 1").await;
    assert_eq!(
        got, "deep",
        "*** GH#29 item 5: `#>>` must extract a path as bare text over the wire ***"
    );

    let got = wire_scalar(&mut h, &mut c, "SELECT payload #> '{b,c}' FROM j WHERE id = 1").await;
    assert_eq!(got, "\"deep\"", "`#>` keeps JSON typing, so the string stays quoted");

    for pred in [
        "payload -> 'a' IS NOT NULL",
        "payload ->> 'a' = '1'",
        "payload #> '{b,c}' IS NOT NULL",
        "payload #>> '{b,c}' = 'deep'",
        r#"payload @> '{"a":1}'"#,
        "payload ?| ARRAY['a','nope']",
        "payload ?& ARRAY['a','b']",
    ] {
        let sql = format!("SELECT id FROM j WHERE {pred}");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(
            sqlstates(&out).is_empty(),
            "`{pred}` must be supported over the wire, got {:?}",
            sqlstates(&out)
        );
        assert_eq!(data_rows(&out).len(), 1, "`{pred}` must match row 1");
    }

    // Negative control for the matrix above.
    let out = wire_query(&mut h, &mut c, "SELECT id FROM j WHERE payload ?& ARRAY['a','missing']").await;
    assert!(sqlstates(&out).is_empty(), "`?&` must not error");
    assert_eq!(data_rows(&out).len(), 0, "`?&` must require ALL keys");

    // PINNED LIMITATION: the bare `?` key-existence operator is rewritten into
    // a positional placeholder before the parser sees it
    // (src/sql/sqlite_compat.rs:182), so it cannot work. If this assertion ever
    // fails, `?` became reachable — update docs/llms.txt in the same change.
    let out = wire_query(&mut h, &mut c, "SELECT id FROM j WHERE payload ? 'a'").await;
    assert!(
        !sqlstates(&out).is_empty(),
        "a bare `?` is consumed as a placeholder; the supported spelling is `?| ARRAY['a']`"
    );
}

/// GH#29 item 4, EXTENDED protocol — the half `wire_simple_query_…` above does
/// not reach, and the one Prisma/node-pg actually send.
///
/// This is not redundant with the embedded params-family assertions in
/// `tests/gh_issue_29.rs`: the wire's catalog interceptor runs on the extended
/// path too (`maybe_catalog` → `Catalog::handle_query` on the
/// parameter-substituted text, src/protocol/postgres/handler_extended.rs:310-327)
/// BEFORE `query_params_for_session` is ever called. Only a wire test can prove
/// that interceptor defers instead of answering with an unfiltered fixed shape.
#[tokio::test]
async fn wire_extended_information_schema_columns_count_with_where_filter() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "Account" ("id" INT PRIMARY KEY, "email" TEXT NOT NULL, "createdAt" TIMESTAMP)"#,
    )
    .await;

    // Bound parameter, exactly as an ORM introspection round sends it.
    let sql = "SELECT count(*) FROM information_schema.columns WHERE table_name = $1";
    let out = wire_extended(
        &mut h,
        &mut c,
        "isc_cnt",
        sql,
        vec![25], // TEXT
        vec![Some(b"Account".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("3"),
        "*** GH#29 item 4 on the EXTENDED protocol: the filtered count must be 3 ***"
    );

    // Negative control: the same shape with a name that matches nothing.
    let out = wire_extended(
        &mut h,
        &mut c,
        "isc_cnt0",
        sql,
        vec![25],
        vec![Some(b"NoSuchTable".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("0"),
        "a bound filter matching nothing must count 0, not the whole view"
    );

    // And the row listing, so "3" is not a count computed over a wider set.
    let list = "SELECT column_name FROM information_schema.columns WHERE table_name = $1 ORDER BY ordinal_position";
    let out = wire_extended(
        &mut h,
        &mut c,
        "isc_list",
        list,
        vec![25],
        vec![Some(b"Account".to_vec())],
    )
    .await;
    assert_extended_ok(&out, list);
    let names: Vec<String> = data_rows(&out)
        .into_iter()
        .map(|r| {
            r.into_iter()
                .next()
                .flatten()
                .map(|b| String::from_utf8_lossy(&b).to_string())
                .unwrap_or_default()
        })
        .collect();
    assert_eq!(
        names,
        vec!["id".to_string(), "email".to_string(), "createdAt".to_string()],
        "the extended-protocol filtered listing must match the count"
    );
}

/// GH#29 item 5, EXTENDED protocol — `#>>` with a BOUND left-hand row and a
/// bound path, the shape an ORM sends. The simple-query test above cannot
/// exercise the parameter binding that `json_path_get_op` has a dedicated
/// branch for (`Value::Array` / bound `text[]` vs the `'{a,b}'` text form,
/// src/sql/evaluator.rs:5245-5259).
#[tokio::test]
async fn wire_extended_json_path_operator_with_bound_parameter() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE j (id INT PRIMARY KEY, payload JSONB)").await;
    wire_setup(
        &mut h,
        &mut c,
        r#"INSERT INTO j VALUES (1, '{"a":1,"b":{"c":"deep"}}')"#,
    )
    .await;

    let sql = "SELECT payload #>> '{b,c}' FROM j WHERE id = $1";
    let out = wire_extended(&mut h, &mut c, "jp1", sql, vec![23], vec![Some(b"1".to_vec())]).await;
    assert_extended_ok(&out, sql);
    assert_eq!(
        first_data_row_text(&out).as_deref(),
        Some("deep"),
        "*** GH#29 item 5 on the EXTENDED protocol: `#>>` must extract bare text ***"
    );

    // Negative control: a path that does not exist must yield NULL, not "deep".
    let miss = "SELECT payload #>> '{b,nope}' FROM j WHERE id = $1";
    let out = wire_extended(&mut h, &mut c, "jp2", miss, vec![23], vec![Some(b"1".to_vec())]).await;
    assert_extended_ok(&out, miss);
    assert_eq!(data_rows(&out).len(), 1, "one row is still returned for a missing path");
    assert!(
        data_rows(&out)[0][0].is_none(),
        "a missing JSON path must render as NULL over the wire"
    );
}

// ---- GH#30 ----
// ---------------------------------------------------------------------------
// GH #30 — a parameterized `INSERT … RETURNING` sent over the EXTENDED protocol
// inside `BEGIN … ROLLBACK` must not be persisted.
//
// APPEND THESE TO `src/protocol/postgres/wire_tests.rs`.
//
// Why the wire, and not `tests/gh_issue_30.rs`: the engine-level contract is
// pinned by `tests/prisma_p0_extended_returning_txn.rs` and by
// `tests/gh_issue_30.rs`. Neither can see the ROUTING decision — that
// `handle_execute_extended`'s `is_dml_returning` arm calls
// `execute_params_returning_for_session(self.session_id, …)`
// (`src/protocol/postgres/handler_extended.rs:414`) rather than the
// session-less `execute_params_returning`, which resolves its transaction from
// the GLOBAL `current_transaction` slot a wire session never uses. Reverting
// that ONE call site reintroduces the exact bug the issue reports while every
// embedded test still passes. These tests are the only ones that fail.
//
// Expected outcome on the tree as of `e6ed61f` (v4.31.1): all PASS.
// ---------------------------------------------------------------------------

/// Parse + Bind + Execute one extended-protocol statement and return the bytes
/// Execute produced (Parse/Bind acknowledgements are drained and discarded).
///
/// Boxed for the same reason `wire_query` is: `dispatch_message`'s future is
/// ~65 KB and an `async fn` inlines it into its caller, overflowing the test
/// thread's stack once a test issues several statements.
fn wire_extended_dispatch<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    tag: &'a str,
    sql: &'a str,
    param_types: Vec<i32>,
    params: Vec<Option<Vec<u8>>>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + 'a>> {
    use super::messages::FrontendMessage;
    Box::pin(async move {
        let stmt = format!("s_{tag}");
        let portal = format!("p_{tag}");
        handler
            .dispatch_message(FrontendMessage::Parse {
                statement_name: stmt.clone(),
                query: sql.into(),
                param_types,
            })
            .await
            .unwrap_or_else(|e| panic!("parse `{sql}`: {e}"));
        handler
            .dispatch_message(FrontendMessage::Bind {
                portal_name: portal.clone(),
                statement_name: stmt,
                param_formats: vec![0; params.len()],
                params,
                result_formats: vec![],
            })
            .await
            .unwrap_or_else(|e| panic!("bind `{sql}`: {e}"));
        let _ = drain(client).await;
        handler
            .dispatch_message(FrontendMessage::Execute {
                portal_name: portal,
                max_rows: 0,
            })
            .await
            .unwrap_or_else(|e| panic!("execute `{sql}`: {e}"));
        drain(client).await
    })
}

/// The issue's UUID probe id.
const GH30_ID: &str = "a1b2c3d4-0000-4000-8000-000000000001";

/// The literal node-pg / Prisma sequence from GH #30:
///
/// ```text
/// BEGIN                                                    (simple query)
/// INSERT INTO rbprobe (id,v) VALUES ($1,$2) RETURNING id   (Parse/Bind/Execute)
/// ROLLBACK                                                 (simple query)
/// SELECT id FROM rbprobe                                   → must be empty
/// ```
///
/// node-pg uses the simple protocol for `BEGIN`/`ROLLBACK` (no values bound) and
/// the extended protocol for the parameterized write — which is precisely why
/// only this shape leaked: `BEGIN` opened a SESSION transaction, and the
/// extended DML-RETURNING arm used to resolve its transaction from the global
/// slot instead.
#[tokio::test]
async fn wire_extended_params_returning_insert_rolls_back_with_the_session_transaction() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE rbprobe (id UUID PRIMARY KEY, v INTEGER)",
    )
    .await;

    // POSITIVE CONTROL: an autocommit extended-protocol RETURNING insert IS
    // persisted. Proves the harness drives the extended path at all — a test
    // whose INSERT silently never ran would "pass" the rollback assertion.
    let out = wire_extended_dispatch(
        &mut handler,
        &mut client,
        "ctl",
        "INSERT INTO rbprobe (id, v) VALUES ($1, $2) RETURNING id",
        vec![2950, 23],
        vec![
            Some(b"a1b2c3d4-0000-4000-8000-00000000000f".to_vec()),
            Some(b"9".to_vec()),
        ],
    )
    .await;
    assert!(
        sqlstates(&out).is_empty(),
        "control insert must succeed, got {:?}",
        sqlstates(&out)
    );
    assert_eq!(data_rows(&out).len(), 1, "control: RETURNING must emit one DataRow");
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM rbprobe").await;
    assert_eq!(
        data_rows(&out).len(),
        1,
        "control: an autocommit extended RETURNING insert must persist"
    );
    wire_setup(&mut handler, &mut client, "DELETE FROM rbprobe").await;

    // The reproducer.
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    let out = wire_extended_dispatch(
        &mut handler,
        &mut client,
        "gh30",
        "INSERT INTO rbprobe (id, v) VALUES ($1, $2) RETURNING id",
        vec![2950, 23],
        vec![Some(GH30_ID.as_bytes().to_vec()), Some(b"1".to_vec())],
    )
    .await;
    assert!(
        sqlstates(&out).is_empty(),
        "the in-transaction insert must succeed, got {:?}",
        sqlstates(&out)
    );
    assert_eq!(
        data_rows(&out).len(),
        1,
        "vacuity: RETURNING must have produced a row, else the rollback proves nothing"
    );
    assert!(
        command_tags(&out).iter().any(|t| t == "INSERT 0 1"),
        "expected `INSERT 0 1`, got {:?}",
        command_tags(&out)
    );

    wire_setup(&mut handler, &mut client, "ROLLBACK").await;

    let out = wire_query(&mut handler, &mut client, "SELECT id FROM rbprobe").await;
    assert_eq!(
        data_rows(&out).len(),
        0,
        "*** GH#30: a parameterized extended-protocol INSERT … RETURNING survived ROLLBACK ***"
    );
}

/// The issue's second symptom: after the `ROLLBACK`, retrying the identical
/// bound statement must succeed instead of raising 23505. A leaked write leaves
/// the primary key occupied even when a later cleanup hid the row.
#[tokio::test]
async fn wire_extended_params_returning_retry_after_rollback_is_not_a_duplicate_key() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE rbprobe (id UUID PRIMARY KEY, v INTEGER)",
    )
    .await;

    wire_setup(&mut handler, &mut client, "BEGIN").await;
    let out = wire_extended_dispatch(
        &mut handler,
        &mut client,
        "first",
        "INSERT INTO rbprobe (id, v) VALUES ($1, $2) RETURNING id",
        vec![2950, 23],
        vec![Some(GH30_ID.as_bytes().to_vec()), Some(b"1".to_vec())],
    )
    .await;
    assert_eq!(data_rows(&out).len(), 1, "vacuity: the first insert must have run");
    wire_setup(&mut handler, &mut client, "ROLLBACK").await;
    handler
        .dispatch_message(super::messages::FrontendMessage::Sync)
        .await
        .expect("sync");
    let _ = drain(&mut client).await;

    let out = wire_extended_dispatch(
        &mut handler,
        &mut client,
        "retry",
        "INSERT INTO rbprobe (id, v) VALUES ($1, $2) RETURNING id",
        vec![2950, 23],
        vec![Some(GH30_ID.as_bytes().to_vec()), Some(b"1".to_vec())],
    )
    .await;
    assert!(
        sqlstates(&out).is_empty(),
        "*** GH#30: retrying the rolled-back INSERT was rejected ({:?}) — the rolled-back \
         row still occupies the primary key ***",
        sqlstates(&out)
    );
    assert_eq!(data_rows(&out).len(), 1, "the retry must insert and return one row");
}

/// The COMMIT half over the wire: the same statement must PERSIST when the
/// transaction commits, and must be invisible to the store until then. Guards
/// the fix from becoming "make extended RETURNING a no-op".
#[tokio::test]
async fn wire_extended_params_returning_insert_commits_with_the_session_transaction() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE rbprobe (id UUID PRIMARY KEY, v INTEGER)",
    )
    .await;

    wire_setup(&mut handler, &mut client, "BEGIN").await;
    let out = wire_extended_dispatch(
        &mut handler,
        &mut client,
        "commit",
        "INSERT INTO rbprobe (id, v) VALUES ($1, $2) RETURNING id",
        vec![2950, 23],
        vec![Some(GH30_ID.as_bytes().to_vec()), Some(b"5".to_vec())],
    )
    .await;
    assert_eq!(data_rows(&out).len(), 1, "vacuity: RETURNING must have produced a row");

    // Before COMMIT, a session-less read of the same handle must not see it —
    // if it does, the write went straight to storage (the GH#30 leak) and the
    // ROLLBACK test above would only be passing because of a later cleanup.
    let uncommitted = db.query("SELECT id FROM rbprobe", &[]).expect("session-less read");
    assert!(
        uncommitted.is_empty(),
        "*** GH#30: the uncommitted extended RETURNING row was already in storage ***"
    );

    wire_setup(&mut handler, &mut client, "COMMIT").await;
    let out = wire_query(&mut handler, &mut client, "SELECT id FROM rbprobe").await;
    assert_eq!(
        data_rows(&out).len(),
        1,
        "a COMMITTED extended-protocol RETURNING insert must persist"
    );
}

/// The psycopg3 / JDBC / sqlx spelling: `BEGIN` itself is sent as
/// Parse/Bind/Execute. It must open the SAME session transaction the DML arm
/// later joins — otherwise a driver that pipelines everything through the
/// extended protocol still leaks the write.
#[tokio::test]
async fn wire_extended_begin_then_params_returning_still_rolls_back() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE ints (id INT PRIMARY KEY, v INT)",
    )
    .await;

    let out = wire_extended_dispatch(&mut handler, &mut client, "begin", "BEGIN", vec![], vec![]).await;
    assert!(
        sqlstates(&out).is_empty(),
        "extended BEGIN must succeed, got {:?}",
        sqlstates(&out)
    );

    let out = wire_extended_dispatch(
        &mut handler,
        &mut client,
        "ins",
        "INSERT INTO ints (id, v) VALUES ($1, $2) RETURNING id",
        vec![23, 23],
        vec![Some(b"1".to_vec()), Some(b"10".to_vec())],
    )
    .await;
    assert_eq!(data_rows(&out).len(), 1, "vacuity: the insert must have run");

    let out = wire_extended_dispatch(&mut handler, &mut client, "rb", "ROLLBACK", vec![], vec![]).await;
    assert!(
        sqlstates(&out).is_empty(),
        "extended ROLLBACK must succeed, got {:?}",
        sqlstates(&out)
    );
    handler
        .dispatch_message(super::messages::FrontendMessage::Sync)
        .await
        .expect("sync");
    let _ = drain(&mut client).await;

    let out = wire_query(&mut handler, &mut client, "SELECT id FROM ints").await;
    assert_eq!(
        data_rows(&out).len(),
        0,
        "*** GH#30: an all-extended-protocol BEGIN/INSERT…RETURNING/ROLLBACK leaked the write ***"
    );
}

/// `UPDATE … RETURNING` and `DELETE … RETURNING` take the same arm of
/// `handle_execute_extended`; Prisma's `update`/`delete` send exactly these.
#[tokio::test]
async fn wire_extended_params_returning_update_and_delete_roll_back() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE ints (id INT PRIMARY KEY, v INT)",
    )
    .await;
    wire_setup(&mut handler, &mut client, "INSERT INTO ints VALUES (1, 10), (2, 20)").await;

    wire_setup(&mut handler, &mut client, "BEGIN").await;
    let out = wire_extended_dispatch(
        &mut handler,
        &mut client,
        "upd",
        "UPDATE ints SET v = $1 WHERE id = $2 RETURNING v",
        vec![23, 23],
        vec![Some(b"99".to_vec()), Some(b"1".to_vec())],
    )
    .await;
    assert_eq!(data_rows(&out).len(), 1, "vacuity: the UPDATE must have matched a row");
    let out = wire_extended_dispatch(
        &mut handler,
        &mut client,
        "del",
        "DELETE FROM ints WHERE id = $1 RETURNING id",
        vec![23],
        vec![Some(b"2".to_vec())],
    )
    .await;
    assert_eq!(data_rows(&out).len(), 1, "vacuity: the DELETE must have matched a row");
    wire_setup(&mut handler, &mut client, "ROLLBACK").await;

    let out = wire_query(&mut handler, &mut client, "SELECT id, v FROM ints ORDER BY id").await;
    let rows = data_rows(&out);
    assert_eq!(
        rows.len(),
        2,
        "*** GH#30: a rolled-back extended DELETE … RETURNING still removed the row ***"
    );
    let first_v = rows[0][1].clone().map(|b| String::from_utf8_lossy(&b).to_string());
    assert_eq!(
        first_v.as_deref(),
        Some("10"),
        "*** GH#30: a rolled-back extended UPDATE … RETURNING still changed the row ***"
    );
}

// ---- GH#27 (candidate 1) ----

/// Prove a column is ABSENT via the catalog. `SELECT col FROM t` cannot: on an
/// empty table it succeeds with zero rows (the projection is never evaluated —
/// a separate lenient-resolution defect), so an SQLSTATE assertion on it is
/// vacuous. Boxed for the same stack reason as `wire_query`.
fn assert_wire_column_absent<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    table: &'a str,
    column: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>> {
    Box::pin(async move {
        let sql = format!(
            "SELECT column_name FROM information_schema.columns WHERE table_name = '{table}' AND column_name = '{column}'"
        );
        let out = wire_query(handler, client, &sql).await;
        assert!(
            sqlstates(&out).is_empty(),
            "catalog probe `{sql}` errored: {:?}",
            sqlstates(&out)
        );
        assert!(
            data_rows(&out).is_empty(),
            "column `{column}` was left behind on `{table}` (catalog still lists it)"
        );
    })
}

// ===========================================================================
// GH#27 (residual) — `ALTER TABLE … ADD COLUMN … REFERENCES` and the
// list-less table-level `FOREIGN KEY (c) REFERENCES p`, over the wire.
//
// Through v4.31.1 the first was ACCEPTED with the constraint silently thrown
// away (no 42P01 for a missing parent, no enforcement for a real one), and the
// second was a hard 42601 parse error. Both are the same clause; both now
// validate at DDL time and produce the same SQLSTATEs CREATE TABLE does.
// ===========================================================================

#[tokio::test]
async fn wire_gh27_add_column_references_is_validated_atomically_and_enforced() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(&mut handler, &mut client, "CREATE TABLE g27w_par (id INT PRIMARY KEY)").await;
    wire_setup(&mut handler, &mut client, "CREATE TABLE g27w_nopk (id INT)").await;
    wire_setup(&mut handler, &mut client, "CREATE TABLE g27w_c (id INT PRIMARY KEY)").await;

    // A dangling parent is 42P01, and the column is NOT left behind.
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE g27w_c ADD COLUMN p INT REFERENCES g27w_nosuch(id)",
        "42P01",
    )
    .await;
    assert_wire_column_absent(&mut handler, &mut client, "g27w_c", "p").await;

    // A missing parent column is 42703; a key-less parent with no list is 42704.
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE g27w_c ADD COLUMN p INT REFERENCES g27w_par(nocol)",
        "42703",
    )
    .await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE g27w_c ADD COLUMN p INT REFERENCES g27w_nopk",
        "42704",
    )
    .await;
    assert_wire_column_absent(&mut handler, &mut client, "g27w_c", "p").await;

    // A legal one (list-less, binding to the parent PK) succeeds — and is
    // CREATED, not merely validated: an orphan INSERT is 23503.
    wire_setup(
        &mut handler,
        &mut client,
        "ALTER TABLE g27w_c ADD COLUMN p INT REFERENCES g27w_par",
    )
    .await;
    wire_setup(&mut handler, &mut client, "INSERT INTO g27w_par VALUES (1)").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO g27w_c VALUES (1, 1)").await;
    assert_wire_sqlstate(&mut handler, &mut client, "INSERT INTO g27w_c VALUES (2, 99)", "23503").await;
}

#[tokio::test]
async fn wire_gh27_list_less_add_foreign_key_parses_and_validates() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(&mut handler, &mut client, "CREATE TABLE g27l_par (id INT PRIMARY KEY)").await;
    wire_setup(&mut handler, &mut client, "CREATE TABLE g27l_nopk (id INT)").await;
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE g27l_c (id INT PRIMARY KEY, p INT, q INT)",
    )
    .await;

    // Was 42601 (parse error) through v4.31.1; now the real diagnostics.
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE g27l_c ADD FOREIGN KEY (p) REFERENCES g27l_nosuch",
        "42P01",
    )
    .await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE g27l_c ADD CONSTRAINT g27l_c_p_fkey FOREIGN KEY (p) REFERENCES g27l_nopk",
        "42704",
    )
    .await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE g27l_c ADD FOREIGN KEY (p, q) REFERENCES g27l_par",
        "42830",
    )
    .await;
    // The legal one binds to the PK and is enforced.
    wire_setup(
        &mut handler,
        &mut client,
        "ALTER TABLE g27l_c ADD CONSTRAINT g27l_c_p_fkey FOREIGN KEY (p) REFERENCES g27l_par",
    )
    .await;
    wire_setup(&mut handler, &mut client, "INSERT INTO g27l_par VALUES (1)").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO g27l_c VALUES (1, 1, NULL)").await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "INSERT INTO g27l_c VALUES (2, 99, NULL)",
        "23503",
    )
    .await;
}

/// The EXTENDED protocol (params family) for the list-less `ADD FOREIGN KEY`:
/// Parse/Bind/Execute reach the shared `alter_table_add_foreign_key` body, so
/// the SQLSTATE must match the simple-query path, with ReadyForQuery deferred
/// until Sync.
#[tokio::test]
async fn wire_gh27_extended_protocol_list_less_add_foreign_key() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE g27x_c (id INT PRIMARY KEY, p INT)",
    )
    .await;
    wire_setup(&mut handler, &mut client, "CREATE TABLE g27x_nopk (id INT)").await;

    for (name, sql, code) in [
        (
            "g27x_missing",
            "ALTER TABLE g27x_c ADD FOREIGN KEY (p) REFERENCES g27x_nosuch",
            "42P01",
        ),
        (
            "g27x_nopk",
            "ALTER TABLE g27x_c ADD FOREIGN KEY (p) REFERENCES g27x_nopk",
            "42704",
        ),
    ] {
        handler
            .dispatch_message(FrontendMessage::Parse {
                statement_name: name.into(),
                query: sql.into(),
                param_types: vec![],
            })
            .await
            .expect("parse");
        handler
            .dispatch_message(FrontendMessage::Bind {
                portal_name: name.into(),
                statement_name: name.into(),
                param_formats: vec![],
                params: vec![],
                result_formats: vec![],
            })
            .await
            .expect("bind");
        let _ = drain(&mut client).await;
        handler
            .dispatch_message(FrontendMessage::Execute {
                portal_name: name.into(),
                max_rows: 0,
            })
            .await
            .expect("execute");
        let out = drain(&mut client).await;
        assert_eq!(
            sqlstates(&out),
            vec![code.to_string()],
            "`{sql}` over the extended protocol must report {code}"
        );
        assert!(
            command_tags(&out).is_empty(),
            "a rejected Execute must not also be acked, got {:?}",
            command_tags(&out)
        );
        assert!(
            ready_for_query_statuses(&out).is_empty(),
            "extended-protocol errors must defer ReadyForQuery until Sync"
        );
        handler.dispatch_message(FrontendMessage::Sync).await.expect("sync");
        let out = drain(&mut client).await;
        assert!(
            !ready_for_query_statuses(&out).is_empty(),
            "Sync must emit ReadyForQuery"
        );
    }

    // The connection is usable afterwards and nothing was recorded.
    wire_setup(&mut handler, &mut client, "INSERT INTO g27x_c VALUES (1, 77)").await;
}
// ---- GH#23 ----
// ===========================================================================
// GH #23 — RETURNING RowDescription: field names AND dataTypeIDs.
//
// APPEND these functions to `src/protocol/postgres/wire_tests.rs`. They reuse
// that file's existing helpers (`test_handler`, `drain`, `row_description`,
// `row_description_names`, `data_rows`, `cell`, `wire_query`, `wire_setup`)
// and add no `use` statements.
//
// ---------------------------------------------------------------------------
// State of the defect on main (v4.31.1)
// ---------------------------------------------------------------------------
// The NAME half and the "qualified column reference is typed from the catalog"
// half were fixed by the Prisma-P0-spec-02 work: `Planner::convert_returning`
// (src/sql/planner.rs:6516-6523) now lowers `"public"."T"."id"` to
// `ReturningItem::Column("id")`, and `EmbeddedDatabase::returning_schema`
// (src/lib.rs:14825-14864) clones the CATALOG column for a `Column` item. Both
// wire routes read that schema: `derive_result_schema`
// (src/protocol/postgres/handler_extended.rs:660-755) on the extended protocol
// and `derive_returning_schema` (src/protocol/postgres/handler.rs:2522-2556) on
// the simple protocol.
//
// Three halves are STILL OPEN, and each has its own test below:
//
//   (A) `ReturningItem::Expression` is hard-coded to `DataType::Text`
//       (src/lib.rs:14850-14862). Every RETURNING item that is not a bare or
//       qualified column reference lands there — which includes EVERY ALIASED
//       COLUMN, because `SelectItem::ExprWithAlias` is lowered to `Expression`
//       (src/sql/planner.rs:6534-6540). So `RETURNING "id" AS "uid"` still
//       advertises OID 25 for a UUID column. Prisma/Drizzle/Kysely alias
//       RETURNING items routinely.
//
//   (B) The same fallback types real expressions (`"n" + 1`, `upper("note")`)
//       as text, where the SELECT projection list types them through
//       `TypeInference::to_column` (src/sql/type_inference.rs:448-464). The
//       issue's contract is "derive the OID ... exactly as SELECT does".
//
//   (C) `TIMESTAMPTZ` never reaches OID 1184 anywhere in the engine:
//       `Planner::sql_data_type_to_data_type` maps `SqlDataType::Timestamp(_, _)`
//       to `DataType::Timestamp` (src/sql/planner.rs:6025) and
//       `parse_data_type_string` maps the string "TIMESTAMPTZ" to
//       `DataType::Timestamp` (src/sql/planner.rs:309) — discarding
//       sqlparser's `TimezoneInfo::Tz`. `DataType::Timestamptz` exists
//       (src/types.rs:139) and every consumer already handles it, including
//       `datatype_to_oid` -> 1184 (handler.rs:2849),
//       `SystemViewRegistry::data_type_to_oid` (src/sql/system_views.rs:2684),
//       `format_pg_type_name` (src/sql/phase3/system_views.rs:2761),
//       `phase3` OIDs (:4590), `row_blob_fast_skip_supported`
//       (src/storage/engine.rs:1714), the catalog (catalog.rs:946/1466/1924)
//       and `pg_typeof` (evaluator.rs:8032) — every one of those arms is
//       ALREADY PRESENT, so this is a two-line planner change, not a
//       tree-wide one. The variant IS constructed today, but only by the
//       built-in system views (src/sql/system_views.rs:348/414/562/…): NO
//       user-DDL path can ever produce it. The issue explicitly requires
//       TIMESTAMPTZ -> 1184.
// ===========================================================================

/// The declared type of every column of the GH#23 fixture table, with the
/// PostgreSQL OID that `RowDescription.dataTypeID` must carry for it.
/// `tsz`/TIMESTAMPTZ is deliberately NOT here — it has its own test, because it
/// is broken for plain SELECT too and would otherwise mask the RETURNING-only
/// regressions.
const GH23_TYPES: &[(&str, i32)] = &[
    ("id", 2950),    // UUID
    ("isStaff", 16), // BOOLEAN
    ("n", 23),       // INTEGER
    ("big", 20),     // BIGINT
    ("amt", 1700),   // NUMERIC
    ("ts", 1114),    // TIMESTAMP
    ("meta", 3802),  // JSONB
    ("blob", 17),    // BYTEA
    ("note", 25),    // TEXT
    ("vc", 1043),    // VARCHAR(32)
];

/// A table quoted and mixed-cased exactly the way Prisma emits it, covering
/// every type the issue names.
fn gh23_typed_db() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute(
        r#"CREATE TABLE "Typed" (
             "id" UUID PRIMARY KEY,
             "isStaff" BOOLEAN NOT NULL,
             "n" INTEGER NOT NULL,
             "big" BIGINT,
             "amt" NUMERIC,
             "ts" TIMESTAMP,
             "tsz" TIMESTAMPTZ,
             "meta" JSONB,
             "blob" BYTEA,
             "note" TEXT,
             "vc" VARCHAR(32)
           )"#,
    )
    .expect("create \"Typed\"");
    db
}

/// Seed one row. `blob` and `tsz` stay NULL — RowDescription is derived from
/// the CATALOG, never from the values, so a NULL cell cannot mask a type bug.
fn gh23_seed(db: &EmbeddedDatabase) {
    db.execute(
        r#"INSERT INTO "public"."Typed" ("id","isStaff","n","big","amt","ts","meta","note","vc")
           VALUES ('550e8400-e29b-41d4-a716-446655440000', true, 7, 9000000000, 12.34,
                   '2026-01-02 03:04:05', '{"a":1}', 'hello', 'nano')"#,
    )
    .expect("seed \"Typed\"");
}

/// `"public"."Typed"."<col>", …` — the fully qualified RETURNING list Prisma
/// emits.
fn gh23_qualified_list(cols: &[(&str, i32)]) -> String {
    cols.iter()
        .map(|(c, _)| format!("\"public\".\"Typed\".\"{c}\""))
        .collect::<Vec<_>>()
        .join(", ")
}

/// Parse + Describe(Statement) one SQL text and return the decoded
/// RowDescription as `(name, dataTypeID)` pairs. NOTHING is executed, so a
/// Describe-only assertion cannot be perturbed by row contents.
///
/// Boxed on purpose: see the note on [`wire_query`] — an `async fn` inlines
/// `dispatch_message`'s ~65 KB future into every caller and overflows the test
/// thread stack.
fn gh23_describe<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    stmt: &'a str,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<(String, i32)>> + 'a>> {
    Box::pin(async move {
        handler
            .handle_parse_extended(stmt.to_string(), sql.to_string(), vec![])
            .await
            .unwrap_or_else(|e| panic!("parse `{sql}`: {e}"));
        handler
            .handle_describe_extended(super::messages::DescribeTarget::Statement, stmt.to_string())
            .await
            .unwrap_or_else(|e| panic!("describe `{sql}`: {e}"));
        row_description(&drain(client).await)
    })
}

// ---------------------------------------------------------------------------
// 1. POSITIVE CONTROL + the half that is already fixed.
// ---------------------------------------------------------------------------

/// POSITIVE CONTROL — must pass BEFORE and AFTER the fix. If this one ever
/// fails, the harness (fixture DDL, Describe plumbing, OID decoder) is broken
/// and every other assertion in this block is meaningless.
///
/// It pins the two references the issue compares against:
///   * a plain SELECT of the same columns types them from the catalog, and
///   * `RETURNING *` and a BARE `RETURNING "n"` already carry the catalog type.
#[tokio::test]
async fn gh23_positive_control_select_and_bare_returning_are_typed() {
    let db = gh23_typed_db();
    let (mut handler, mut client) = test_handler(db);

    // (a) plain SELECT — the reference the issue calls "typed correctly".
    let got = gh23_describe(
        &mut handler,
        &mut client,
        "ctl_sel",
        r#"SELECT "id", "isStaff", "n", "note" FROM "public"."Typed""#,
    )
    .await;
    assert_eq!(
        got,
        vec![
            ("id".to_string(), 2950),
            ("isStaff".to_string(), 16),
            ("n".to_string(), 23),
            ("note".to_string(), 25),
        ],
        "CONTROL: a plain SELECT must type its columns from the catalog"
    );

    // (b) a BARE (unqualified, unaliased) RETURNING item — the spelling that
    // has been typed from the catalog since long before this issue.
    let got = gh23_describe(
        &mut handler,
        &mut client,
        "ctl_bare",
        r#"INSERT INTO "public"."Typed" ("id","isStaff","n") VALUES ('550e8400-e29b-41d4-a716-446655440000', true, 1) RETURNING "id", "n""#,
    )
    .await;
    assert_eq!(
        got,
        vec![("id".to_string(), 2950), ("n".to_string(), 23)],
        "CONTROL: a bare RETURNING column must carry the catalog type"
    );

    // (c) `RETURNING *` expands to the table's own columns, names and types.
    let got = gh23_describe(
        &mut handler,
        &mut client,
        "ctl_star",
        r#"DELETE FROM "public"."Typed" RETURNING *"#,
    )
    .await;
    assert_eq!(got.len(), 11, "CONTROL: RETURNING * must expand to all 11 columns");
    for (name, oid) in GH23_TYPES {
        let found = got
            .iter()
            .find(|(n, _)| n == name)
            .unwrap_or_else(|| panic!("CONTROL: RETURNING * dropped column `{name}`; got {got:?}"));
        assert_eq!(
            found.1, *oid,
            "CONTROL: RETURNING * must type `{name}` as OID {oid}, got {}",
            found.1
        );
    }
}

/// The reported shape, extended protocol: a fully qualified RETURNING list on
/// INSERT / UPDATE / DELETE must come back with BARE field names and the
/// CATALOG type for every one of them.
///
/// Expected to PASS on v4.31.1 — this is the half the Prisma-P0 work fixed, and
/// it is here so a future refactor cannot silently undo it.
#[tokio::test]
async fn gh23_qualified_returning_names_and_types_extended() {
    let db = gh23_typed_db();
    let (mut handler, mut client) = test_handler(db);

    let list = gh23_qualified_list(GH23_TYPES);
    let want: Vec<(String, i32)> = GH23_TYPES.iter().map(|(n, o)| ((*n).to_string(), *o)).collect();

    let ins = format!(r#"INSERT INTO "public"."Typed" ("id","isStaff","n") VALUES ($1, $2, $3) RETURNING {list}"#);
    assert_eq!(
        gh23_describe(&mut handler, &mut client, "q_ins", &ins).await,
        want,
        "INSERT … RETURNING: field names must be bare and every dataTypeID must \
         come from the catalog column (OID 25 on all of them is the defect)"
    );

    let upd = format!(r#"UPDATE "public"."Typed" SET "n" = 2 RETURNING {list}"#);
    assert_eq!(
        gh23_describe(&mut handler, &mut client, "q_upd", &upd).await,
        want,
        "UPDATE … RETURNING must name and type its fields like PostgreSQL"
    );

    let del = format!(r#"DELETE FROM "public"."Typed" RETURNING {list}"#);
    assert_eq!(
        gh23_describe(&mut handler, &mut client, "q_del", &del).await,
        want,
        "DELETE … RETURNING must name and type its fields like PostgreSQL"
    );
}

/// Same matrix on the SIMPLE query protocol (psql / psycopg2), which builds its
/// RowDescription in `PgConnectionHandler::derive_returning_schema` — a
/// DIFFERENT call site from the extended path's Describe, so it gets its own
/// assertion. Executes for real, so it also proves the DataRow still lines up
/// with the description.
///
/// Expected to PASS on v4.31.1.
#[tokio::test]
async fn gh23_qualified_returning_names_and_types_simple_query() {
    let db = gh23_typed_db();
    gh23_seed(&db);
    let (mut handler, mut client) = test_handler(db);

    let list = gh23_qualified_list(GH23_TYPES);
    let want: Vec<(String, i32)> = GH23_TYPES.iter().map(|(n, o)| ((*n).to_string(), *o)).collect();

    let out = wire_query(
        &mut handler,
        &mut client,
        &format!(r#"UPDATE "public"."Typed" SET "n" = 8 RETURNING {list}"#),
    )
    .await;
    assert_eq!(
        row_description(&out),
        want,
        "simple-query UPDATE … RETURNING must name AND type its fields like PostgreSQL"
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "UPDATE … RETURNING must emit exactly one DataRow");
    // Text-mode payloads: PostgreSQL sends 't' for a true boolean and the plain
    // digits for an int4. Those are CORRECT on the wire; what the issue's
    // client mis-parsed is the declared type sitting next to them.
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("t"), "bool text form is 't'");
    assert_eq!(
        cell(&rows[0], 2).as_deref(),
        Some("8"),
        "RETURNING carries the POST-update value"
    );

    let out = wire_query(
        &mut handler,
        &mut client,
        &format!(r#"DELETE FROM "public"."Typed" RETURNING {list}"#),
    )
    .await;
    assert_eq!(
        row_description(&out),
        want,
        "simple-query DELETE … RETURNING must name AND type its fields like PostgreSQL"
    );
    assert_eq!(data_rows(&out).len(), 1, "DELETE … RETURNING must emit the deleted row");
}

// ---------------------------------------------------------------------------
// 2. OPEN half (A): an ALIASED column loses its type.
// ---------------------------------------------------------------------------

/// FAILS on v4.31.1.
///
/// `SelectItem::ExprWithAlias` is lowered to `ReturningItem::Expression`
/// (src/sql/planner.rs:6534-6540) and `EmbeddedDatabase::returning_schema`
/// hard-codes every `Expression` to `DataType::Text`
/// (src/lib.rs:14850-14862). So `RETURNING "id" AS "uid"` advertises OID 25
/// for a UUID column while the identical unaliased `RETURNING "id"` advertises
/// 2950 — the exact same "one spelling is typed, the other is text" split the
/// issue reported for the qualified spelling, just moved to the alias.
///
/// This is not a corner case: aliasing a RETURNING item is how every ORM maps a
/// snake_case column onto a camelCase field, and PostgreSQL types the aliased
/// column exactly as the unaliased one.
#[tokio::test]
async fn gh23_aliased_returning_column_keeps_catalog_type_extended() {
    let db = gh23_typed_db();
    let (mut handler, mut client) = test_handler(db);

    // Bare column + alias.
    let got = gh23_describe(
        &mut handler,
        &mut client,
        "al_ins",
        r#"INSERT INTO "public"."Typed" ("id","isStaff","n") VALUES ('550e8400-e29b-41d4-a716-446655440000', true, 1)
           RETURNING "id" AS "uid", "isStaff" AS "staff", "n" AS "cnt", "big" AS "b", "amt" AS "a", "meta" AS "m""#,
    )
    .await;
    assert_eq!(
        got,
        vec![
            ("uid".to_string(), 2950),
            ("staff".to_string(), 16),
            ("cnt".to_string(), 23),
            ("b".to_string(), 20),
            ("a".to_string(), 1700),
            ("m".to_string(), 3802),
        ],
        "an ALIASED RETURNING column must keep the catalog column's type — an \
         alias renames a column, it does not retype it to text"
    );

    // Qualified column + alias — the two halves of the defect combined.
    let got = gh23_describe(
        &mut handler,
        &mut client,
        "al_upd",
        r#"UPDATE "public"."Typed" SET "n" = 2
           RETURNING "public"."Typed"."id" AS "uid", "public"."Typed"."n" AS "cnt", "public"."Typed"."note" AS "label""#,
    )
    .await;
    assert_eq!(
        got,
        vec![
            ("uid".to_string(), 2950),
            ("cnt".to_string(), 23),
            ("label".to_string(), 25),
        ],
        "a QUALIFIED + ALIASED RETURNING column must keep the catalog type too"
    );

    let got = gh23_describe(
        &mut handler,
        &mut client,
        "al_del",
        r#"DELETE FROM "public"."Typed" RETURNING "id" AS "uid", "vc" AS "v", "ts" AS "t""#,
    )
    .await;
    assert_eq!(
        got,
        vec![
            ("uid".to_string(), 2950),
            ("v".to_string(), 1043),
            ("t".to_string(), 1114),
        ],
        "DELETE … RETURNING <col> AS <alias> must keep the catalog type"
    );
}

/// The same defect on the SIMPLE query protocol, executed for real: the
/// declared type is wrong AND the value must still be the true value (an
/// aliased QUALIFIED reference is resolved through `Evaluator::evaluate`, which
/// matches the qualifier against `source_table` / `source_table_name`
/// byte-exactly and maps a miss to `Value::Null` in
/// `project_returning_columns`, src/lib.rs:14658-14663 — so a type-only fix
/// that leaves the `Expression` lowering in place must not regress the value).
///
/// FAILS on v4.31.1 on the OIDs.
#[tokio::test]
async fn gh23_aliased_returning_column_keeps_catalog_type_simple_query() {
    let db = gh23_typed_db();
    gh23_seed(&db);
    let (mut handler, mut client) = test_handler(db);

    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "public"."Typed" SET "n" = 9
           RETURNING "public"."Typed"."n" AS "cnt", "isStaff" AS "staff", "note" AS "label""#,
    )
    .await;
    assert_eq!(
        row_description(&out),
        vec![
            ("cnt".to_string(), 23),
            ("staff".to_string(), 16),
            ("label".to_string(), 25),
        ],
        "simple-query UPDATE … RETURNING <col> AS <alias> must keep the catalog type"
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "UPDATE … RETURNING must emit exactly one DataRow");
    assert_eq!(
        cell(&rows[0], 0).as_deref(),
        Some("9"),
        "an aliased QUALIFIED reference must carry the row's value, never NULL"
    );
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("t"));
    assert_eq!(cell(&rows[0], 2).as_deref(), Some("hello"));
}

// ---------------------------------------------------------------------------
// 3. OPEN half (B): an EXPRESSION is typed text instead of as SELECT types it.
// ---------------------------------------------------------------------------

/// FAILS on v4.31.1.
///
/// The issue's contract is "derive the OID from the table schema / expression
/// type exactly as SELECT does … including expressions". The SELECT projection
/// list types an expression through `TypeInference::to_column`
/// (src/sql/type_inference.rs:448-464, reached from `LogicalPlan::schema()`'s
/// `Project` arm, src/sql/logical_plan.rs:2297-2311). `returning_schema` does
/// not call it at all.
///
/// The assertion is RELATIVE — whatever OID the SELECT list gives the very same
/// expression, RETURNING must give it too — with an explicit non-vacuity guard
/// so it can never pass by both sides agreeing on text.
#[tokio::test]
async fn gh23_returning_expression_types_match_the_select_list() {
    let db = gh23_typed_db();
    let (mut handler, mut client) = test_handler(db);

    let select_oids = gh23_describe(
        &mut handler,
        &mut client,
        "ex_sel",
        r#"SELECT "n" + 1 AS "n1", "isStaff" AS "staff2" FROM "public"."Typed""#,
    )
    .await;
    // Non-vacuity guard: if the SELECT reference itself degraded to text this
    // test would pass for the wrong reason.
    assert_ne!(
        select_oids.first().map(|f| f.1),
        Some(25),
        "GUARD: the SELECT reference must type `\"n\" + 1` as a numeric OID, not text; \
         got {select_oids:?} — fix the reference before trusting the comparison"
    );

    let returning_oids = gh23_describe(
        &mut handler,
        &mut client,
        "ex_ins",
        r#"INSERT INTO "public"."Typed" ("id","isStaff","n") VALUES ('550e8400-e29b-41d4-a716-446655440000', true, 1)
           RETURNING "n" + 1 AS "n1", "isStaff" AS "staff2""#,
    )
    .await;

    assert_eq!(
        returning_oids, select_oids,
        "a RETURNING expression must be typed exactly as the SELECT list types \
         the same expression; RETURNING hard-codes every non-column item to \
         DataType::Text (OID 25)"
    );
}

// ---------------------------------------------------------------------------
// 4. OPEN half (C): TIMESTAMPTZ never reaches OID 1184.
// ---------------------------------------------------------------------------

/// FAILS on v4.31.1 — on BOTH sides, which is the point: the engine discards
/// sqlparser's `TimezoneInfo::Tz` at DDL time
/// (`Planner::sql_data_type_to_data_type`, src/sql/planner.rs:6025, and
/// `parse_data_type_string`, src/sql/planner.rs:309), so a `TIMESTAMPTZ` column
/// is stored as `DataType::Timestamp` and advertised as 1114 by every surface.
/// `DataType::Timestamptz` exists (src/types.rs:139) and `datatype_to_oid`
/// already maps it to 1184 (src/protocol/postgres/handler.rs:2849); it is
/// constructed only by the built-in system-view schemas
/// (src/sql/system_views.rs:348/414/562/…), never by any user-DDL path.
///
/// The issue requires TIMESTAMPTZ → 1184 explicitly. A client that reads 1114
/// parses the value as a local timestamp and silently drops the zone.
#[tokio::test]
async fn gh23_timestamptz_column_is_oid_1184_on_select_and_returning() {
    let db = gh23_typed_db();
    let (mut handler, mut client) = test_handler(db);

    let got = gh23_describe(
        &mut handler,
        &mut client,
        "tz_sel",
        r#"SELECT "tsz" FROM "public"."Typed""#,
    )
    .await;
    assert_eq!(
        got,
        vec![("tsz".to_string(), 1184)],
        "a TIMESTAMPTZ column must be advertised as timestamptz (1184), not \
         timestamp (1114): the DDL path drops sqlparser's TimezoneInfo::Tz"
    );

    let got = gh23_describe(
        &mut handler,
        &mut client,
        "tz_ins",
        r#"INSERT INTO "public"."Typed" ("id","isStaff","n") VALUES ('550e8400-e29b-41d4-a716-446655440000', true, 1)
           RETURNING "public"."Typed"."tsz""#,
    )
    .await;
    assert_eq!(
        got,
        vec![("tsz".to_string(), 1184)],
        "INSERT … RETURNING must advertise a TIMESTAMPTZ column as 1184"
    );
}

/// The simple-query SELECT path types its RowDescription from the first row's
/// VALUES (`PgConnectionHandler::schema_from_query_columns`,
/// src/protocol/postgres/handler.rs:1586-1617, reached at :1511/:1516/:1542)
/// while the RETURNING path types it from the CATALOG
/// (`derive_returning_schema`, handler.rs:2522, reached at :1559). That is the
/// structural reason the two surfaces can disagree at all, and it is what must
/// not be left half-fixed: once TIMESTAMPTZ and VARCHAR are modelled, a
/// simple-query SELECT must report the same OID the same statement's RETURNING
/// reports.
///
/// FAILS on v4.31.1. The per-column assertions below name exactly which side is
/// wrong, because the two sides are wrong for DIFFERENT reasons and a bare
/// vector comparison would hide that:
///
///   * `vc` (VARCHAR(32)): 1043 through RETURNING (catalog) vs 25 through the
///     simple SELECT (`Value::String` → `DataType::Text`, src/types.rs:258+267).
///   * `tsz` (TIMESTAMPTZ): 1114 through RETURNING (the DDL collapsed the zone,
///     src/sql/planner.rs:6025) vs 25 through the simple SELECT — the seeded row
///     leaves `tsz` NULL and `Value::Null::data_type()` is `Text`
///     (src/types.rs:258). So the SELECT side is wrong TWICE over: value-derived
///     typing cannot see a declared type at all when the first row is NULL.
///   * `id` (UUID) and `n` (INTEGER) agree today — they are the non-vacuity
///     anchor proving the comparison itself is meaningful.
#[tokio::test]
async fn gh23_simple_query_select_and_returning_agree_on_types() {
    let db = gh23_typed_db();
    gh23_seed(&db);
    let (mut handler, mut client) = test_handler(db);

    let sel = wire_query(
        &mut handler,
        &mut client,
        r#"SELECT "id", "n", "vc", "tsz" FROM "public"."Typed""#,
    )
    .await;
    let ret = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "public"."Typed" SET "n" = 11 RETURNING "id", "n", "vc", "tsz""#,
    )
    .await;

    let sel_rd = row_description(&sel);
    let ret_rd = row_description(&ret);

    // Non-vacuity: both surfaces must actually have produced a RowDescription
    // with all four fields, or the comparisons below compare nothing.
    assert_eq!(sel_rd.len(), 4, "SELECT must describe 4 fields, got {sel_rd:?}");
    assert_eq!(ret_rd.len(), 4, "RETURNING must describe 4 fields, got {ret_rd:?}");
    // …and the columns that already agree must keep agreeing (the anchor).
    assert_eq!(sel_rd[0], ("id".to_string(), 2950), "ANCHOR: SELECT types uuid as 2950");
    assert_eq!(
        ret_rd[0],
        ("id".to_string(), 2950),
        "ANCHOR: RETURNING types uuid as 2950"
    );
    assert_eq!(sel_rd[1], ("n".to_string(), 23), "ANCHOR: SELECT types int4 as 23");
    assert_eq!(ret_rd[1], ("n".to_string(), 23), "ANCHOR: RETURNING types int4 as 23");

    let want = vec![
        ("id".to_string(), 2950),
        ("n".to_string(), 23),
        ("vc".to_string(), 1043),
        ("tsz".to_string(), 1184),
    ];
    assert_eq!(
        ret_rd, want,
        "RETURNING must advertise the DECLARED column types (varchar 1043, \
         timestamptz 1184); 1114 on `tsz` is the DDL dropping TimezoneInfo::Tz"
    );
    assert_eq!(
        sel_rd, want,
        "a simple-query SELECT must advertise the DECLARED column types too — \
         it derives them from the FIRST ROW'S VALUES instead, so VARCHAR reads \
         as text (25) and a NULL-in-first-row column reads as text regardless \
         of its declaration"
    );
    assert_eq!(
        sel_rd, ret_rd,
        "the SAME columns must carry the SAME dataTypeIDs whether they come \
         back from a SELECT or from a RETURNING clause"
    );
}

/// One RETURNING field of a simple-query reply must arrive under `name`
/// carrying `want` — or the statement must have been REFUSED with an
/// ErrorResponse (which is fail-closed and PostgreSQL-shaped for a qualifier
/// that names no relation in scope). What it must never do is answer OK with a
/// NULL in that field.
///
/// Not `async`: it inspects already-drained bytes, so it adds nothing to any
/// caller's future.
fn gh23_assert_field_or_refusal(out: &[u8], index: usize, name: &str, want: &str, what: &str) {
    if !sqlstates(out).is_empty() {
        // Refused outright — fail-closed, acceptable.
        return;
    }
    let names = row_description_names(out);
    assert!(
        names.len() > index,
        "{what}: expected at least {} RowDescription fields, got {names:?}",
        index + 1
    );
    assert_eq!(names[index], name, "{what}: the item alias must win the field name");
    let rows = data_rows(out);
    assert_eq!(rows.len(), 1, "{what}: exactly one DataRow");
    let got = cell(&rows[0], index);
    assert!(
        got.is_some(),
        "*** {what}: fail-open — the field arrived under the exact name the ORM \
         binds (`{name}`) carrying NULL, with no ErrorResponse anywhere ***"
    );
    assert_eq!(got.as_deref(), Some(want), "{what}: …and the value must be the row's");
}

/// FAIL-OPEN, on the wire, under the alias a client binds — the shape that is
/// strictly worse than a wrong OID.
///
/// The existing test `returning_folded_and_alias_qualifiers_resolve_over_the_wire`
/// (src/protocol/postgres/wire_tests.rs:3652) pins the UNALIASED spellings
/// (`RETURNING Account.id`, `RETURNING x."id"`), which the qualified-reference
/// lowering fixed. Adding `AS "…"` to the very same reference routes it back
/// into `ReturningItem::Expression` (src/sql/planner.rs:6534-6540), whose VALUE
/// is resolved by `Evaluator::evaluate` (src/sql/evaluator.rs:265-271) against a
/// schema whose `source_table_name` is the CANONICAL table name (`Account`,
/// stamped at src/storage/catalog.rs:1019). `Account.id` folds to qualifier
/// `account` (src/sql/planner.rs:329) and `x."id"` is a FROM-alias: neither
/// matches, `Evaluator::evaluate` returns `Err`, and
/// `project_returning_columns` maps it to `Value::Null` (src/lib.rs:14658-14663).
///
/// So the field arrives named exactly what the ORM asked for, carrying NULL for
/// a primary key, with no ErrorResponse anywhere.
///
/// FAILS on v4.31.1. Written to accept EITHER correct behaviour (the value) or
/// fail-closed behaviour (an ErrorResponse), so it does not over-constrain the
/// fix — only the silent NULL is rejected.
#[tokio::test]
async fn gh23_aliased_folded_and_alias_qualifiers_must_not_send_null() {
    let db = prisma_account_db();
    db.execute(
        r#"INSERT INTO "public"."Account" ("id","email","createdAt","updatedAt")
           VALUES (1,'a@example.com','2026-09-06','2026-09-06'),
                  (2,'b@example.com','2026-09-06','2026-09-06')"#,
    )
    .expect("seed");
    let (mut handler, mut client) = test_handler(db);

    // CONTROL — passes before AND after the fix. The UNALIASED spelling already
    // resolves (that is the half the qualified-reference lowering fixed), so if
    // this fails the fixture or the harness is broken, not the alias lowering.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "public"."Account" SET "email"='c@example.com' WHERE id=1 RETURNING "Account".id"#,
    )
    .await;
    assert!(
        sqlstates(&out).is_empty(),
        "CONTROL: the unaliased quoted-qualifier statement must succeed, got {:?}",
        sqlstates(&out)
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "CONTROL: one row");
    assert_eq!(
        cell(&rows[0], 0).as_deref(),
        Some("1"),
        "CONTROL: an UNALIASED folded-qualifier item already carries the value"
    );

    // Case-folded qualifier + item alias.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "public"."Account" SET "email"='d@example.com' WHERE id=1 RETURNING "Account".id AS "accountId""#,
    )
    .await;
    gh23_assert_field_or_refusal(&out, 0, "accountId", "1", "quoted qualifier + item alias");

    // FROM-alias qualifier + item alias, on DELETE — a different projection
    // call site (src/lib.rs:16067) and a qualifier no quoting can ever match.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"DELETE FROM "Account" AS x WHERE id=2 RETURNING x."id" AS "accountId", x."email" AS "mail""#,
    )
    .await;
    gh23_assert_field_or_refusal(&out, 0, "accountId", "2", "FROM-alias qualifier + item alias (id)");
    gh23_assert_field_or_refusal(
        &out,
        1,
        "mail",
        "b@example.com",
        "FROM-alias qualifier + item alias (email)",
    );
}

// ---------------------------------------------------------------------------
// 5. Type/encoding coherence under a BINARY result format.
// ---------------------------------------------------------------------------

/// The reason a wrong OID is worse than cosmetic on the extended protocol.
///
/// `datatype_has_binary_result` (src/protocol/postgres/handler.rs:2812-2826)
/// includes `DataType::Text`, so a portal that asked for binary gets
/// `format_code = 1` on a field advertised as text — while
/// `tuple_to_pg_values_with_formats` encodes the row's ACTUAL value in binary.
/// The client is told "text, binary format" and handed 4 big-endian bytes.
/// tokio-postgres — the driver under Prisma's Rust query engine — always
/// requests binary results.
///
/// FAILS on v4.31.1: the aliased `"n" AS "cnt"` field is described as (25, 1)
/// while its DataRow payload is int4-binary.
#[tokio::test]
async fn gh23_aliased_returning_binary_format_is_coherent() {
    let db = gh23_typed_db();
    let (mut handler, mut client) = test_handler(db);

    // A single INT parameter — the UUID is a literal, so this test cannot fail
    // for a reason unrelated to the RowDescription it is about.
    let sql = r#"INSERT INTO "public"."Typed" ("id","isStaff","n")
                 VALUES ('550e8400-e29b-41d4-a716-446655440000', true, $1)
                 RETURNING "n" AS "cnt", "note" AS "label""#;
    handler
        .handle_parse_extended("bin23".into(), sql.into(), vec![23])
        .await
        .expect("parse");

    let params: Vec<Option<Vec<u8>>> = vec![Some(b"5".to_vec())];
    handler
        .handle_bind_extended("bin23p".into(), "bin23".into(), vec![0; 1], params, vec![1, 1])
        .await
        .expect("bind");
    let _ = drain(&mut client).await;

    handler
        .handle_describe_extended(super::messages::DescribeTarget::Portal, "bin23p".into())
        .await
        .expect("describe portal");
    let fields = row_description_fields(&drain(&mut client).await);
    assert_eq!(
        fields.iter().map(|f| (f.1, f.2)).collect::<Vec<_>>(),
        vec![(23, 1), (25, 1)],
        "the portal must advertise (int4, binary) for the aliased `n` and \
         (text, binary) for the aliased `note`; OID 25 on `cnt` is the \
         ReturningItem::Expression text fallback describing an int4 column as \
         text while sending int4-binary bytes"
    );

    handler
        .handle_execute_extended("bin23p".into(), 0)
        .await
        .expect("execute");
    let rows = data_rows(&drain(&mut client).await);
    assert_eq!(rows.len(), 1, "INSERT … RETURNING must emit exactly one DataRow");
    let int4_five = 5i32.to_be_bytes();
    assert_eq!(
        cell_bytes(&rows[0], 0),
        Some(&int4_five[..]),
        "int4 binary output is 4 big-endian bytes — and the field it lands in \
         must be the one advertised as int4"
    );
}

// ---- GH#25 ----
// ---------------------------------------------------------------------------
// GH#25 — BYTEA on the wire: the four combinations {text,binary} x
// {SELECT,RETURNING}, at >4 KiB, over BOTH protocols.
//
// Reported against 3.58.1: a `SELECT` of a BYTEA column never completes for
// node-pg (extended protocol), requesting BINARY results returned 4516 bytes
// for a 4633-byte value, and `INSERT/UPDATE … RETURNING` of a BYTEA column
// shipped the RAW bytes as text. psql was fine throughout.
//
// The 4633 -> 4516 arithmetic is the whole clue. 4516 is not a truncation and
// not a re-encoding: it is the number of UNICODE CODE POINTS you get when you
// UTF-8-decode those 4633 raw bytes (~117 of them pair up into valid two-byte
// sequences). node-pg hands a field to `String(buffer)` — i.e. utf8 — whenever
// the field's advertised type OID has no parser for the format the field was
// sent in. So the client was handed RAW BYTEA BYTES under a NON-BYTEA OID.
// The server never has to send a malformed length for that to happen: it only
// has to describe a bytea column as something else while still encoding the
// runtime `Value::Bytes`.
//
// This engine has two independent ways to do exactly that, and they are what
// these tests pin:
//
//   1. SIMPLE-QUERY PATH. `PgConnectionHandler::schema_from_query_columns`
//      (handler.rs) types every RowDescription field from `rows[0]`'s RUNTIME
//      value — `rows.first().and_then(|r| r.values.get(i)).map(Value::data_type)
//      .unwrap_or(DataType::Text)`. A bytea column whose first row is NULL, or
//      an empty result set, is therefore advertised as text/25 (because
//      `Value::Null.data_type()` is `DataType::Text`, types.rs). Every later
//      row's `\x…` payload then reaches the client as a STRING, not a Buffer —
//      the reported "the client value is lossy".
//
//   2. RETURNING SCHEMA. `EmbeddedDatabase::returning_schema` (lib.rs) types a
//      `ReturningItem::Expression` — which is what an ALIASED item lowers to —
//      as `DataType::Text` regardless of the catalog. `datatype_has_binary_result`
//      (handler.rs) claims Text is binary-capable, so `effective_result_format`
//      stamps format_code = 1 on that field while `tuple_to_pg_values_with_formats`
//      encodes the actual `Value::Bytes` through `value_to_pg_binary` — RAW
//      BYTES. The client is told "text, binary format" and handed bytea binary:
//      4633 bytes in, 4516 characters out.
//
// The format code and the payload must come from ONE decision. Today the code
// comes from the DECLARED column type and the payload from the RUNTIME value,
// and every test below that fails is a place where those two disagree.
// ---------------------------------------------------------------------------

/// The reporter's payload size (4,633 bytes), carrying every byte class the
/// bytea escape/hex encoders and any UTF-8 decoder in the path can trip over:
/// 0x00 (NUL — dies in a cstring), 0x5c (backslash — dropped by escape-format
/// un-escaping), 0x27 (single quote — breaks literal splicing), 0x22 (double
/// quote), 0x7f/0x80/0xa5/0xc3/0xff (high bytes — the ones that decide whether
/// a UTF-8 decode shortens the value), and 0x0a (newline).
///
/// The length also deliberately crosses the handler's 4,096-byte `write_buf`
/// capacity and its 8,192-byte `BufWriter`, so a length-prefix or chunking bug
/// cannot hide behind a small value.
fn gh25_blob() -> Vec<u8> {
    const PATTERN: [u8; 10] = [0x00, 0x5c, 0x27, 0x22, 0x0a, 0x7f, 0x80, 0xa5, 0xc3, 0xff];
    let mut out = Vec::with_capacity(4633);
    while out.len() < 4633 {
        out.push(PATTERN[out.len() % PATTERN.len()]);
    }
    out
}

/// PostgreSQL's `bytea_output = hex` text form: `\x` followed by lowercase hex.
fn gh25_hex_text(raw: &[u8]) -> Vec<u8> {
    let mut out = Vec::with_capacity(2 + raw.len() * 2);
    out.extend_from_slice(b"\\x");
    out.extend_from_slice(hex::encode(raw).as_bytes());
    out
}

fn gh25_db() -> Arc<EmbeddedDatabase> {
    Arc::new(EmbeddedDatabase::new_in_memory().expect("db"))
}

/// COMBINATION 1 of 4 — RETURNING, text format — plus the node-pg Bind shape.
///
/// node-pg serialises a `Buffer` parameter as RAW BYTES with param format code
/// 1 (binary) while declaring NO parameter types at Parse (pg-protocol's
/// `useBinary` branch). `handle_parse_extended` fills the missing types in —
/// since sprinter 6ac716be10ea by INFERRING them, so `$2` is now typed `bytea`
/// (17) from the INSERT column list rather than left at OID 0 — and
/// `decode_binary_parameter` has no arm for 17 either, so its catch-all still
/// maps the payload to `Value::Bytes`. The value must survive verbatim and
/// come back from RETURNING as `\x`-hex under OID 17.
///
/// POSITIVE CONTROL for this file: it exercises the same handler, the same
/// >4 KiB payload and the same decoders as the failing tests below, and it
/// passes both before and after the fix. If this one ever fails, the harness
/// — not the fix — is what broke.
#[tokio::test]
async fn gh25_nodepg_binary_bytea_param_round_trips_through_returning() {
    let (mut h, mut c) = test_handler(gh25_db());
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "B" ("id" INT PRIMARY KEY, "blob" BYTEA, "note" TEXT)"#,
    )
    .await;

    let blob = gh25_blob();
    h.handle_parse_extended(
        "gh25_ins".into(),
        r#"INSERT INTO "B" ("id","blob","note") VALUES ($1,$2,$3) RETURNING "blob","note""#.into(),
        // node-pg declares no parameter types.
        vec![],
    )
    .await
    .expect("parse");
    h.handle_bind_extended(
        "gh25_ins_p".into(),
        "gh25_ins".into(),
        // …and marks ONLY the Buffer parameter binary.
        vec![0, 1, 0],
        vec![Some(b"1".to_vec()), Some(blob.clone()), Some(b"hello".to_vec())],
        vec![],
    )
    .await
    .expect("bind");
    let _ = drain(&mut c).await;

    h.handle_describe_extended(super::messages::DescribeTarget::Portal, "gh25_ins_p".into())
        .await
        .expect("describe portal");
    assert_eq!(
        row_description_fields(&drain(&mut c).await),
        vec![("blob".to_string(), 17, 0), ("note".to_string(), 25, 0)],
        "RETURNING must describe a BYTEA column as bytea/17 in text format"
    );

    h.handle_execute_extended("gh25_ins_p".into(), 0)
        .await
        .expect("execute");
    let out = drain(&mut c).await;
    assert!(
        sqlstates(&out).is_empty(),
        "a node-pg-shaped binary bytea parameter must not error, got {:?}",
        sqlstates(&out)
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "INSERT … RETURNING must emit exactly one DataRow");
    assert_eq!(
        cell_bytes(&rows[0], 0),
        Some(gh25_hex_text(&blob).as_slice()),
        "RETURNING bytea in text format must be `\\x`-hex of the EXACT bytes bound \
         (raw bytes here are the 3.58.1 defect: libpq/node-pg then un-escape the \
         field and drop every 0x5c)"
    );
    assert_eq!(cell_bytes(&rows[0], 1), Some(&b"hello"[..]), "text column unchanged");
}

/// COMBINATION 2 of 4 — RETURNING, binary format — and the exact 4633 -> 4516
/// mechanism.
///
/// An ALIASED RETURNING item lowers to `ReturningItem::Expression`, which
/// `EmbeddedDatabase::returning_schema` hard-codes to `DataType::Text`. Text is
/// in `datatype_has_binary_result`, so the portal is told format_code = 1 while
/// the DataRow carries `value_to_pg_binary(Value::Bytes)` — the raw bytea
/// bytes. "text OID + binary format + bytea bytes" is precisely what makes
/// node-pg run `String(buffer)` and report 4516 characters for 4633 bytes.
///
/// FAILS on the current tree: the field is advertised as (25, 1).
#[tokio::test]
async fn gh25_aliased_returning_bytea_is_described_as_bytea_not_text() {
    let (mut h, mut c) = test_handler(gh25_db());
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "B" ("id" INT PRIMARY KEY, "blob" BYTEA)"#,
    )
    .await;

    let blob = gh25_blob();
    h.handle_parse_extended(
        "gh25_alias".into(),
        r#"INSERT INTO "B" ("id","blob") VALUES ($1,$2) RETURNING "blob" AS "b""#.into(),
        vec![],
    )
    .await
    .expect("parse");
    h.handle_bind_extended(
        "gh25_alias_p".into(),
        "gh25_alias".into(),
        vec![0, 1],
        vec![Some(b"1".to_vec()), Some(blob.clone())],
        // Binary results, the way tokio-postgres (Prisma's engine) always asks.
        vec![1],
    )
    .await
    .expect("bind");
    let _ = drain(&mut c).await;

    h.handle_describe_extended(super::messages::DescribeTarget::Portal, "gh25_alias_p".into())
        .await
        .expect("describe portal");
    assert_eq!(
        row_description_fields(&drain(&mut c).await),
        vec![("b".to_string(), 17, 1)],
        "*** an aliased RETURNING of a BYTEA column is advertised as text/25 while \
         the DataRow carries raw bytea BINARY bytes: the client decodes those \
         bytes as UTF-8 and 4633 bytes become 4516 characters ***"
    );

    h.handle_execute_extended("gh25_alias_p".into(), 0)
        .await
        .expect("execute");
    let out = drain(&mut c).await;
    assert!(
        sqlstates(&out).is_empty(),
        "execute must not error, got {:?}",
        sqlstates(&out)
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell_bytes(&rows[0], 0),
        Some(blob.as_slice()),
        "bytea in BINARY format is the raw bytes, byte for byte — and the field it \
         lands in must be the one advertised as bytea"
    );
}

/// COMBINATION 3 of 4 — SELECT, text format — over BOTH protocols, with the
/// value present in row 0.
///
/// This is the shape the existing `bytea_text_output_is_hex_not_raw_bytes`
/// covers for five bytes; here it is 4,633 bytes crossing the write buffer, and
/// it additionally pins the TYPE OID (which no existing test asserts) and the
/// extended-protocol Describe.
///
/// Expected to PASS on the current tree — it is the second positive control,
/// and the contrast that proves tests 4 and 5 are about the METADATA, not the
/// payload.
#[tokio::test]
async fn gh25_select_bytea_text_format_both_protocols() {
    let (mut h, mut c) = test_handler(gh25_db());
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "B" ("id" INT PRIMARY KEY, "blob" BYTEA)"#,
    )
    .await;

    let blob = gh25_blob();
    let hex_text = gh25_hex_text(&blob);
    h.handle_parse_extended(
        "gh25_seed".into(),
        r#"INSERT INTO "B" ("id","blob") VALUES ($1,$2)"#.into(),
        vec![],
    )
    .await
    .expect("parse");
    h.handle_bind_extended(
        "gh25_seed_p".into(),
        "gh25_seed".into(),
        vec![0, 1],
        vec![Some(b"1".to_vec()), Some(blob.clone())],
        vec![],
    )
    .await
    .expect("bind");
    h.handle_execute_extended("gh25_seed_p".into(), 0)
        .await
        .expect("execute");
    let _ = drain(&mut c).await;

    // --- simple query protocol (psql, and node-pg's no-parameter form) -------
    let simple = wire_query(&mut h, &mut c, r#"SELECT "blob" FROM "B""#).await;
    assert!(
        sqlstates(&simple).is_empty(),
        "simple SELECT errored: {:?}",
        sqlstates(&simple)
    );
    assert_eq!(
        row_description_fields(&simple),
        vec![("blob".to_string(), 17, 0)],
        "simple-query SELECT of a BYTEA column must advertise bytea/17 in text format"
    );
    let simple_rows = data_rows(&simple);
    assert_eq!(simple_rows.len(), 1);
    assert_eq!(
        cell_bytes(&simple_rows[0], 0),
        Some(hex_text.as_slice()),
        "4,633 bytes must arrive as `\\x`+9,266 hex chars — intact across the \
         4 KiB write_buf and the 8 KiB BufWriter"
    );

    // --- extended query protocol (node-pg with values, Prisma) --------------
    h.handle_parse_extended("gh25_sel".into(), r#"SELECT "blob" FROM "B""#.into(), vec![])
        .await
        .expect("parse");
    h.handle_bind_extended("gh25_sel_p".into(), "gh25_sel".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    let _ = drain(&mut c).await;
    h.handle_describe_extended(super::messages::DescribeTarget::Portal, "gh25_sel_p".into())
        .await
        .expect("describe portal");
    assert_eq!(
        row_description_fields(&drain(&mut c).await),
        vec![("blob".to_string(), 17, 0)],
        "extended-protocol Describe must advertise bytea/17 in text format"
    );
    h.handle_execute_extended("gh25_sel_p".into(), 0)
        .await
        .expect("execute");
    let ext = drain(&mut c).await;
    assert!(
        sqlstates(&ext).is_empty(),
        "extended SELECT errored: {:?}",
        sqlstates(&ext)
    );
    let ext_rows = data_rows(&ext);
    assert_eq!(ext_rows.len(), 1, "the extended SELECT must complete with one row");
    assert_eq!(
        cell_bytes(&ext_rows[0], 0),
        Some(hex_text.as_slice()),
        "the extended path must emit byte-identical DataRows to the simple path"
    );
    assert_eq!(
        command_tags(&ext),
        vec!["SELECT 1".to_string()],
        "the SELECT must actually complete — GH#25 reports it never does for node-pg"
    );
}

/// COMBINATION 4 of 4 — SELECT, binary format.
///
/// PostgreSQL's binary representation of bytea IS the raw bytes, so the payload
/// here is correct on the current tree; what this pins is that it is only ever
/// sent under OID 17 with format_code 1. Expected to PASS — it is the
/// compliance pin that stops a future "fix" from hex-encoding the binary form.
#[tokio::test]
async fn gh25_select_bytea_binary_format_is_raw_bytes_under_oid_17() {
    let (mut h, mut c) = test_handler(gh25_db());
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "B" ("id" INT PRIMARY KEY, "blob" BYTEA)"#,
    )
    .await;

    let blob = gh25_blob();
    h.handle_parse_extended(
        "gh25_bseed".into(),
        r#"INSERT INTO "B" ("id","blob") VALUES ($1,$2)"#.into(),
        vec![],
    )
    .await
    .expect("parse");
    h.handle_bind_extended(
        "gh25_bseed_p".into(),
        "gh25_bseed".into(),
        vec![0, 1],
        vec![Some(b"1".to_vec()), Some(blob.clone())],
        vec![],
    )
    .await
    .expect("bind");
    h.handle_execute_extended("gh25_bseed_p".into(), 0)
        .await
        .expect("execute");
    let _ = drain(&mut c).await;

    h.handle_parse_extended("gh25_bin".into(), r#"SELECT "blob" FROM "B""#.into(), vec![])
        .await
        .expect("parse");
    h.handle_bind_extended("gh25_bin_p".into(), "gh25_bin".into(), vec![], vec![], vec![1])
        .await
        .expect("bind");
    let _ = drain(&mut c).await;
    h.handle_describe_extended(super::messages::DescribeTarget::Portal, "gh25_bin_p".into())
        .await
        .expect("describe portal");
    assert_eq!(
        row_description_fields(&drain(&mut c).await),
        vec![("blob".to_string(), 17, 1)],
        "a binary result request for a BYTEA column must be answered as (bytea/17, binary)"
    );
    h.handle_execute_extended("gh25_bin_p".into(), 0)
        .await
        .expect("execute");
    let out = drain(&mut c).await;
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell_bytes(&rows[0], 0),
        Some(blob.as_slice()),
        "bytea binary output is the raw bytes — all 4,633 of them, including \
         0x00, 0x5c, 0x27 and the high bytes"
    );
}

/// The lossy half of GH#25, isolated: a NULL in ROW 0.
///
/// `schema_from_query_columns` types the whole result set from `rows[0]`, and
/// `Value::Null.data_type()` is `DataType::Text`. So one leading NULL retypes a
/// bytea column to text/25 for every row behind it — node-pg and psycopg2 both
/// cast by OID, so the app receives the string `"\\x…"` instead of a Buffer.
/// psql prints the same characters either way, which is exactly why "psql is
/// fine" in the report.
///
/// FAILS on the current tree: OID 25.
#[tokio::test]
async fn gh25_simple_select_bytea_oid_survives_a_null_first_row() {
    let (mut h, mut c) = test_handler(gh25_db());
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "B" ("id" INT PRIMARY KEY, "blob" BYTEA)"#,
    )
    .await;

    let blob = gh25_blob();
    h.handle_parse_extended(
        "gh25_nseed".into(),
        r#"INSERT INTO "B" ("id","blob") VALUES ($1,$2)"#.into(),
        vec![],
    )
    .await
    .expect("parse");
    h.handle_bind_extended(
        "gh25_nseed_p".into(),
        "gh25_nseed".into(),
        vec![0, 1],
        vec![Some(b"2".to_vec()), Some(blob.clone())],
        vec![],
    )
    .await
    .expect("bind");
    h.handle_execute_extended("gh25_nseed_p".into(), 0)
        .await
        .expect("execute");
    let _ = drain(&mut c).await;
    wire_setup(&mut h, &mut c, r#"INSERT INTO "B" ("id","blob") VALUES (1, NULL)"#).await;

    let out = wire_query(&mut h, &mut c, r#"SELECT "blob" FROM "B" ORDER BY "id""#).await;
    assert!(sqlstates(&out).is_empty(), "SELECT errored: {:?}", sqlstates(&out));
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 2, "both rows must come back");
    assert_eq!(cell_bytes(&rows[0], 0), None, "row 1 is SQL NULL (-1 length sentinel)");
    assert_eq!(
        cell_bytes(&rows[1], 0),
        Some(gh25_hex_text(&blob).as_slice()),
        "row 2 still carries the full `\\x`-hex payload"
    );
    assert_eq!(
        row_description_fields(&out),
        vec![("blob".to_string(), 17, 0)],
        "*** the column TYPE must come from the catalog, not from row 0: one \
         leading NULL currently retypes a BYTEA column to text/25 and every \
         OID-casting driver then hands the app a string instead of a Buffer ***"
    );
}

/// The same defect with no rows at all — and it is not bytea-specific: an empty
/// result set describes EVERY column as text/25, so `int` comes back as 23 when
/// the table has rows and 25 when it does not. A driver that caches field
/// metadata per statement (node-pg does) then decodes the next, non-empty
/// execution of that statement with the wrong parsers.
///
/// FAILS on the current tree: (25, 25) instead of (23, 17).
#[tokio::test]
async fn gh25_simple_select_column_types_do_not_depend_on_row_count() {
    let (mut h, mut c) = test_handler(gh25_db());
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "B" ("id" INT PRIMARY KEY, "blob" BYTEA)"#,
    )
    .await;
    wire_setup(&mut h, &mut c, r#"INSERT INTO "B" ("id","blob") VALUES (1, '\x0027')"#).await;

    // Control: with a row present the types are right, so the failure below is
    // about the ROW COUNT and nothing else.
    let with_rows = wire_query(&mut h, &mut c, r#"SELECT "id","blob" FROM "B" WHERE "id" = 1"#).await;
    assert_eq!(
        row_description_fields(&with_rows)
            .iter()
            .map(|f| (f.0.clone(), f.1))
            .collect::<Vec<_>>(),
        vec![("id".to_string(), 23), ("blob".to_string(), 17)],
        "with a row present the simple path already reports int4/23 and bytea/17"
    );

    let empty = wire_query(&mut h, &mut c, r#"SELECT "id","blob" FROM "B" WHERE "id" = 999"#).await;
    assert!(sqlstates(&empty).is_empty(), "SELECT errored: {:?}", sqlstates(&empty));
    assert!(data_rows(&empty).is_empty(), "the WHERE must match nothing");
    assert_eq!(
        row_description_fields(&empty)
            .iter()
            .map(|f| (f.0.clone(), f.1))
            .collect::<Vec<_>>(),
        vec![("id".to_string(), 23), ("blob".to_string(), 17)],
        "*** an empty result set currently describes every column as text/25 \
         (`schema_from_query_columns` falls back to DataType::Text when there is \
         no row 0 to sniff), so the SAME statement changes its advertised types \
         with the data ***"
    );
}

/// The `\x`-hex text form as a `String`, for splicing into a simple-query
/// literal (the `Vec<u8>` sibling above is for comparing wire payloads).
fn gh25_hex_string(raw: &[u8]) -> String {
    format!("\\x{}", hex::encode(raw))
}

/// ADVERSARIAL-REVIEW ADDITION 1 — the REPORTER'S EXACT STATEMENT, with the
/// binary result format that produced the reported "4516 bytes for a 4633-byte
/// value".
///
/// GH#25's script is `INSERT INTO "B" VALUES ($1,$2) RETURNING "blob"` — a BARE,
/// unaliased column reference, which the planner lowers to
/// `ReturningItem::Column` and `EmbeddedDatabase::returning_schema` therefore
/// types from the CATALOG. That half is genuinely fixed on main, and the
/// original triage never pinned it under a BINARY result request — its only
/// bare-RETURNING test binds `vec![]` result formats (all text), which cannot
/// distinguish a correct `(17, 1)` from the `(25, 1)` lie that the aliased
/// spelling still produces.
///
/// Expected to PASS on the current tree. It is the THIRD positive control and
/// the regression pin for the reported half: if a future change to
/// `returning_schema` or `tuple_to_pg_values_with_formats` re-breaks the bare
/// spelling, this fails before any user does.
#[tokio::test]
async fn gh25_bare_returning_bytea_binary_matches_the_reporters_statement() {
    let (mut h, mut c) = test_handler(gh25_db());
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "B" ("id" INT PRIMARY KEY, "blob" BYTEA)"#,
    )
    .await;

    let blob = gh25_blob();
    // No column list and no declared parameter types — node-pg's exact shape.
    h.handle_parse_extended(
        "gh25_rep".into(),
        r#"INSERT INTO "B" VALUES ($1,$2) RETURNING "blob""#.into(),
        vec![],
    )
    .await
    .expect("parse");
    h.handle_bind_extended(
        "gh25_rep_p".into(),
        "gh25_rep".into(),
        vec![0, 1],
        vec![Some(b"1".to_vec()), Some(blob.clone())],
        // tokio-postgres / Prisma always ask for binary; node-pg asks for it
        // per-column when it has a binary parser for the OID.
        vec![1],
    )
    .await
    .expect("bind");
    let _ = drain(&mut c).await;

    h.handle_describe_extended(super::messages::DescribeTarget::Portal, "gh25_rep_p".into())
        .await
        .expect("describe portal");
    assert_eq!(
        row_description_fields(&drain(&mut c).await),
        vec![("blob".to_string(), 17, 1)],
        "a BARE `RETURNING \"blob\"` under a binary result request must be \
         (bytea/17, binary) — the type and the format code must name the same \
         encoding, or the client decodes raw bytea bytes as UTF-8 and 4,633 \
         bytes become 4,516 characters"
    );

    h.handle_execute_extended("gh25_rep_p".into(), 0)
        .await
        .expect("execute");
    let out = drain(&mut c).await;
    assert!(
        sqlstates(&out).is_empty(),
        "execute must not error, got {:?}",
        sqlstates(&out)
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "INSERT … RETURNING must emit exactly one DataRow");
    assert_eq!(
        cell_bytes(&rows[0], 0),
        Some(blob.as_slice()),
        "bytea binary output is the raw bytes, all 4,633 of them"
    );
    assert_eq!(
        command_tags(&out),
        vec!["INSERT 0 1".to_string()],
        "the statement must actually complete"
    );
}

/// ADVERSARIAL-REVIEW ADDITION 2 — the SECOND CALL SITE of the same defect.
///
/// `EmbeddedDatabase::returning_schema` is reached from TWO independent places:
/// `handler_extended::derive_result_schema` (extended protocol, the shape
/// `gh25_aliased_returning_bytea_is_described_as_bytea_not_text` covers) and
/// `PgConnectionHandler::derive_returning_schema` (simple protocol —
/// `handle_query`'s `is_dml_returning` arm). A fix applied only where the
/// extended test fails leaves psql / `psycopg2.execute()` in simple mode / the
/// MySQL-style single-statement path still describing an aliased bytea
/// RETURNING as text/25.
///
/// The simple protocol always sends text format, so there is no raw-bytes
/// corruption here — the payload assertion below passes today and is the
/// in-test control. What fails is the TYPE: an OID-casting driver hands the
/// application a `str` instead of a `bytes`, silently.
///
/// FAILS on the current tree: `("b", 25, 0)`.
#[tokio::test]
async fn gh25_simple_query_aliased_returning_bytea_is_described_as_bytea() {
    let (mut h, mut c) = test_handler(gh25_db());
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "B" ("id" INT PRIMARY KEY, "blob" BYTEA)"#,
    )
    .await;

    let blob = gh25_blob();
    let sql = format!(
        r#"INSERT INTO "B" ("id","blob") VALUES (1, '{}') RETURNING "blob" AS "b""#,
        gh25_hex_string(&blob)
    );
    let out = wire_query(&mut h, &mut c, &sql).await;
    assert!(
        sqlstates(&out).is_empty(),
        "INSERT … RETURNING errored: {:?}",
        sqlstates(&out)
    );

    // Control — passes today: the simple path's text encoder already emits
    // `\x`-hex, so only the METADATA is wrong.
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1, "one RETURNING row");
    assert_eq!(
        cell_bytes(&rows[0], 0),
        Some(gh25_hex_text(&blob).as_slice()),
        "the aliased item must still resolve to the STORED bytes (a `Value::Null` \
         here would be the `Expression` value-resolution half of the same defect)"
    );

    assert_eq!(
        row_description_fields(&out),
        vec![("b".to_string(), 17, 0)],
        "*** the SIMPLE-query call site of `returning_schema` types an aliased \
         RETURNING item as text/25 too: fixing only the extended protocol leaves \
         psql and simple-mode psycopg2 handed a str where a bytes belongs ***"
    );
}

/// ADVERSARIAL-REVIEW ADDITION 3 — the defect is not bytea-specific on the
/// RETURNING side either, and this is the cheapest proof that the fix must type
/// the `Expression` arm from the catalog rather than special-case bytea.
///
/// An aliased INT column (`RETURNING "id" AS "pk"`) under a binary result
/// request is told text/25 while its DataRow carries four big-endian bytes —
/// the identical shape `prisma_returning_types_are_coherent_with_binary_result_formats`
/// pins for the QUALIFIED spelling that commit 79e2255 fixed. The alias
/// spelling was never covered.
///
/// FAILS on the current tree: `("pk", 25, 1)`.
#[tokio::test]
async fn gh25_aliased_returning_int_is_described_as_int4_not_text() {
    let (mut h, mut c) = test_handler(gh25_db());
    wire_setup(
        &mut h,
        &mut c,
        r#"CREATE TABLE "B" ("id" INT PRIMARY KEY, "blob" BYTEA)"#,
    )
    .await;

    h.handle_parse_extended(
        "gh25_ali".into(),
        r#"INSERT INTO "B" ("id","blob") VALUES ($1,$2) RETURNING "id" AS "pk""#.into(),
        vec![23, 17],
    )
    .await
    .expect("parse");
    h.handle_bind_extended(
        "gh25_ali_p".into(),
        "gh25_ali".into(),
        vec![0, 0],
        vec![Some(b"7".to_vec()), Some(b"\\x00ff".to_vec())],
        vec![1],
    )
    .await
    .expect("bind");
    let _ = drain(&mut c).await;

    h.handle_describe_extended(super::messages::DescribeTarget::Portal, "gh25_ali_p".into())
        .await
        .expect("describe portal");
    assert_eq!(
        row_description_fields(&drain(&mut c).await),
        vec![("pk".to_string(), 23, 1)],
        "*** an ALIASED RETURNING item is typed `DataType::Text` by \
         `EmbeddedDatabase::returning_schema`; `Text` is binary-capable, so the \
         portal is told (text, binary) while the DataRow carries int4-binary ***"
    );

    h.handle_execute_extended("gh25_ali_p".into(), 0)
        .await
        .expect("execute");
    let out = drain(&mut c).await;
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    let seven = 7i32.to_be_bytes();
    assert_eq!(
        cell_bytes(&rows[0], 0),
        Some(&seven[..]),
        "int4 binary output is 4 big-endian bytes — and the field must be the one \
         advertised as int4"
    );
}

// ---- GH#23 (candidate 1) ----
//
// New coverage added WITH the fix (the observed-failing `gh23_*` tests live in
// the coordinator's overlay). Every probe below reads an ACTUAL row or an
// aggregate over a non-empty table — never `SELECT col FROM empty_table`.

/// One typed table, one seeded row: `n = 7`, `note = 'hello'`, a TIMESTAMP and
/// a TIMESTAMPTZ holding the same wall-clock instant.
fn gh23_c1_db() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute(
        r#"CREATE TABLE "C1" (
             "id" INTEGER PRIMARY KEY,
             "n" INTEGER NOT NULL,
             "note" TEXT,
             "vc" VARCHAR(8),
             "ts" TIMESTAMP,
             "tsz" TIMESTAMPTZ
           )"#,
    )
    .expect("create \"C1\"");
    db.execute(
        r#"INSERT INTO "C1" ("id","n","note","vc","ts","tsz")
           VALUES (1, 7, 'hello', 'nano', '2026-01-02 03:04:05', '2026-01-02 03:04:05+00')"#,
    )
    .expect("seed \"C1\"");
    db
}

/// `SELECT count(*) FROM "C1"` as text — a real aggregate row, so a probe of
/// "nothing was written" cannot pass vacuously.
fn gh23_c1_count<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + 'a>> {
    Box::pin(async move {
        let out = wire_query(handler, client, r#"SELECT count(*) FROM "C1""#).await;
        let rows = data_rows(&out);
        assert_eq!(rows.len(), 1, "count(*) must produce one row");
        cell(&rows[0], 0).expect("count(*) is never NULL")
    })
}

/// `SELECT "n" FROM "C1" WHERE "id" = 1` as text — the seeded row's value.
fn gh23_c1_n_of_row_1<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + 'a>> {
    Box::pin(async move {
        let out = wire_query(handler, client, r#"SELECT "n" FROM "C1" WHERE "id" = 1"#).await;
        let rows = data_rows(&out);
        assert_eq!(rows.len(), 1, "row 1 must still exist");
        cell(&rows[0], 0).expect("\"n\" is NOT NULL")
    })
}

/// A RETURNING item that names no column of the target table is REFUSED with
/// 42703 — on every DML verb, in autocommit and inside a transaction — and the
/// refusal happens BEFORE any row is touched. Through v4.31.1 the field was
/// described as text and sent as NULL.
#[tokio::test]
async fn gh23_c1_returning_unknown_column_is_refused_42703_with_zero_rows_written() {
    let db = gh23_c1_db();
    let (mut handler, mut client) = test_handler(db);

    // UPDATE, autocommit: the write must not have happened.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "C1" SET "n" = 99 RETURNING nosuch"#,
    )
    .await;
    assert_eq!(sqlstates(&out), vec!["42703".to_string()], "bare unknown column");
    assert!(data_rows(&out).is_empty(), "a refused statement sends no DataRow");
    assert_eq!(
        gh23_c1_n_of_row_1(&mut handler, &mut client).await,
        "7",
        "UPDATE must not have been applied"
    );

    // UPDATE, aliased + qualified unknown column, inside an explicit transaction.
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "C1" AS x SET "n" = 99 RETURNING "n" + 1 AS "n1", x.nosuch AS "c""#,
    )
    .await;
    assert_eq!(
        sqlstates(&out),
        vec!["42703".to_string()],
        "qualified + aliased unknown column"
    );
    // Without the alias the qualifier itself is unknown: 42P01 (GH#29), and
    // still nothing is written.
    let _ = wire_query(&mut handler, &mut client, "ROLLBACK").await;
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "C1" SET "n" = 99 RETURNING "n" + 1 AS "n1", x.nosuch AS "c""#,
    )
    .await;
    assert_eq!(sqlstates(&out), vec!["42P01".to_string()], "unknown qualifier");
    let _ = wire_query(&mut handler, &mut client, "ROLLBACK").await;
    assert_eq!(gh23_c1_n_of_row_1(&mut handler, &mut client).await, "7");

    // DELETE: the row must survive.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"DELETE FROM "C1" RETURNING nosuch AS "gone""#,
    )
    .await;
    assert_eq!(sqlstates(&out), vec!["42703".to_string()], "DELETE … RETURNING unknown");
    assert_eq!(
        gh23_c1_count(&mut handler, &mut client).await,
        "1",
        "DELETE must not have removed the row"
    );

    // INSERT: nothing may be inserted.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"INSERT INTO "C1" ("id","n") VALUES (2, 8) RETURNING "id", nosuch"#,
    )
    .await;
    assert_eq!(sqlstates(&out), vec!["42703".to_string()], "INSERT … RETURNING unknown");
    assert_eq!(
        gh23_c1_count(&mut handler, &mut client).await,
        "1",
        "INSERT must not have written the row"
    );
}

/// `EXCLUDED.col` is only meaningful in `ON CONFLICT DO UPDATE SET`; in a
/// RETURNING list PostgreSQL refuses it (42P01, missing FROM-clause entry).
/// Answering with the stored row's column would be silently wrong.
///
/// Pinned on the aliased spelling: the UNALIASED `RETURNING EXCLUDED."n"` is
/// lowered by `Planner::convert_returning` to a bare `Column("n")` before the
/// binder can see the qualifier (GH#29's lenient-qualifier family).
#[tokio::test]
async fn gh23_c1_returning_excluded_qualifier_is_refused_42p01() {
    let db = gh23_c1_db();
    let (mut handler, mut client) = test_handler(db);
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"INSERT INTO "C1" ("id","n") VALUES (1, 8)
           ON CONFLICT ("id") DO UPDATE SET "n" = EXCLUDED."n" RETURNING EXCLUDED."n" AS "x""#,
    )
    .await;
    assert_eq!(sqlstates(&out), vec!["42P01".to_string()]);
    assert!(data_rows(&out).is_empty());
    assert_eq!(
        gh23_c1_n_of_row_1(&mut handler, &mut client).await,
        "7",
        "the DO UPDATE must not have run"
    );
}

/// The same refusal on the EXTENDED protocol: Parse succeeds (the statement is
/// described from the AST), Execute is refused with 42703 and no DataRow, and
/// the table is untouched.
#[tokio::test]
async fn gh23_c1_returning_unknown_column_is_refused_on_the_extended_protocol() {
    use super::messages::FrontendMessage;
    let db = gh23_c1_db();
    let (mut handler, mut client) = test_handler(db);

    for msg in [
        FrontendMessage::Parse {
            statement_name: "c1_bad".into(),
            query: r#"UPDATE "C1" SET "n" = $1 RETURNING "n" AS "cnt", nosuch"#.into(),
            param_types: vec![23],
        },
        FrontendMessage::Bind {
            portal_name: "c1_bad_p".into(),
            statement_name: "c1_bad".into(),
            param_formats: vec![0],
            params: vec![Some(b"99".to_vec())],
            result_formats: vec![],
        },
        FrontendMessage::Execute {
            portal_name: "c1_bad_p".into(),
            max_rows: 0,
        },
        FrontendMessage::Sync,
    ] {
        handler.dispatch_message(msg).await.expect("dispatch");
    }
    let out = drain(&mut client).await;
    assert_eq!(sqlstates(&out), vec!["42703".to_string()]);
    assert!(data_rows(&out).is_empty(), "no DataRow may accompany the refusal");
    assert_eq!(
        gh23_c1_n_of_row_1(&mut handler, &mut client).await,
        "7",
        "Execute must not have written"
    );
}

/// A RETURNING expression that fails at runtime surfaces as an error, exactly
/// as it does in PostgreSQL — never as a NULL cell — and nothing is written.
#[tokio::test]
async fn gh23_c1_returning_runtime_error_is_an_error_not_null() {
    let db = gh23_c1_db();
    let (mut handler, mut client) = test_handler(db);
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "C1" SET "n" = 0 RETURNING "n" / 0 AS "q""#,
    )
    .await;
    assert!(
        !sqlstates(&out).is_empty(),
        "division by zero in RETURNING must be an ErrorResponse"
    );
    assert!(data_rows(&out).is_empty(), "…and must not send a row with a NULL in it");
    assert_eq!(
        gh23_c1_n_of_row_1(&mut handler, &mut client).await,
        "7",
        "the UPDATE must not have been applied"
    );
}

/// `RETURNING *, "n" AS "again"` describes N+1 fields and sends N+1 values —
/// the wildcard expands in sequence with its siblings (v4.31.1 returned the
/// bare tuple for `*` and dropped every sibling).
#[tokio::test]
async fn gh23_c1_returning_star_with_sibling_sends_every_field() {
    let db = gh23_c1_db();
    let (mut handler, mut client) = test_handler(db);
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "C1" SET "n" = 8 RETURNING *, "n" AS "again""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "got {:?}", sqlstates(&out));
    let rd = row_description(&out);
    assert_eq!(
        rd,
        vec![
            ("id".to_string(), 23),
            ("n".to_string(), 23),
            ("note".to_string(), 25),
            ("vc".to_string(), 1043),
            ("ts".to_string(), 1114),
            ("tsz".to_string(), 1184),
            ("again".to_string(), 23),
        ]
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), rd.len(), "DataRow arity must equal RowDescription arity");
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("8"));
    assert_eq!(cell(&rows[0], 6).as_deref(), Some("8"));
}

/// A TIMESTAMPTZ column is advertised as 1184 AND its text form carries the
/// session zone offset (`+00` under the server's pinned `TimeZone=UTC`), while
/// the TIMESTAMP column next to it keeps the offset-less form under 1114. The
/// two must ship together: 1184 without the offset makes a typed client
/// re-resolve the instant in its own zone.
#[tokio::test]
async fn gh23_c1_timestamptz_returning_is_1184_with_utc_offset_text() {
    let db = gh23_c1_db();
    let (mut handler, mut client) = test_handler(db);
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "C1" SET "n" = 7 RETURNING "ts", "tsz", "tsz" AS "when""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "got {:?}", sqlstates(&out));
    assert_eq!(
        row_description(&out),
        vec![
            ("ts".to_string(), 1114),
            ("tsz".to_string(), 1184),
            ("when".to_string(), 1184),
        ]
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell(&rows[0], 0).as_deref(),
        Some("2026-01-02 03:04:05.000000"),
        "timestamp: no zone"
    );
    assert_eq!(
        cell(&rows[0], 1).as_deref(),
        Some("2026-01-02 03:04:05.000000+00"),
        "timestamptz: +00"
    );
    assert_eq!(
        cell(&rows[0], 2).as_deref(),
        Some("2026-01-02 03:04:05.000000+00"),
        "aliased timestamptz"
    );
}

/// Describe/Execute coherence under PER-COLUMN Bind format codes: `[1, 0]` on
/// `("n" int4, "tsz" timestamptz)` must describe `(23, 1), (1184, 0)` and then
/// send 4 big-endian bytes followed by the `+00` text form — the descriptor and
/// the payload are read from the same wire plan. The `[1]` shorthand asks for
/// binary everywhere: since 5.0 `timestamptz` has a binary encoder too, so it
/// is `(1184, 1)` with PostgreSQL's 8-byte microseconds-since-2000 form.
#[tokio::test]
async fn gh23_c1_per_column_bind_formats_describe_and_execute_agree() {
    let db = gh23_c1_db();
    let (mut handler, mut client) = test_handler(db);
    let sql = r#"UPDATE "C1" SET "n" = $1 RETURNING "n", "tsz""#;
    handler
        .handle_parse_extended("c1_fmt".into(), sql.into(), vec![23])
        .await
        .expect("parse");
    let _ = drain(&mut client).await;

    for (portal, formats, tsz_binary) in [("c1_fmt_p", vec![1i16, 0], false), ("c1_fmt_q", vec![1i16], true)] {
        handler
            .handle_bind_extended(
                portal.into(),
                "c1_fmt".into(),
                vec![0],
                vec![Some(b"5".to_vec())],
                formats.clone(),
            )
            .await
            .expect("bind");
        let _ = drain(&mut client).await;

        handler
            .handle_describe_extended(super::messages::DescribeTarget::Portal, portal.into())
            .await
            .expect("describe portal");
        let fields = row_description_fields(&drain(&mut client).await);
        assert_eq!(
            fields.iter().map(|f| (f.1, f.2)).collect::<Vec<_>>(),
            vec![(23, 1), (1184, i16::from(tsz_binary))],
            "formats {formats:?}: int4 binary where requested, timestamptz as requested"
        );

        handler
            .handle_execute_extended(portal.into(), 0)
            .await
            .expect("execute");
        let rows = data_rows(&drain(&mut client).await);
        assert_eq!(rows.len(), 1, "formats {formats:?}: one DataRow");
        let five = 5i32.to_be_bytes();
        assert_eq!(
            cell_bytes(&rows[0], 0),
            Some(&five[..]),
            "formats {formats:?}: int4 binary"
        );
        if tsz_binary {
            let micros = chrono::NaiveDate::from_ymd_opt(2026, 1, 2)
                .and_then(|d| d.and_hms_opt(3, 4, 5))
                .expect("date")
                .and_utc()
                .timestamp_micros()
                - 946_684_800_000_000;
            let want = micros.to_be_bytes();
            assert_eq!(
                cell_bytes(&rows[0], 1),
                Some(&want[..]),
                "formats {formats:?}: timestamptz binary is microseconds since 2000-01-01"
            );
        } else {
            assert_eq!(
                cell(&rows[0], 1).as_deref(),
                Some("2026-01-02 03:04:05.000000+00"),
                "formats {formats:?}: timestamptz text form under format 0"
            );
        }
    }
}

/// A simple-query SELECT types its RowDescription from the PLAN — the same
/// source the extended protocol's Describe reads — not from the first row's
/// values: VARCHAR is 1043 (not 25), a column whose FIRST value is NULL keeps
/// its declared type, TIMESTAMPTZ is 1184 with the `+00` text form, and the
/// result-cache hit (third pass; admission is on the second sighting)
/// describes the result exactly like the miss did.
#[tokio::test]
async fn gh23_c1_simple_query_select_types_from_the_plan_not_row_zero() {
    let db = gh23_c1_db();
    db.execute(r#"INSERT INTO "C1" ("id","n","note","vc","ts","tsz") VALUES (0, 1, NULL, NULL, NULL, NULL)"#)
        .expect("all-NULL row");
    let (mut handler, mut client) = test_handler(db);

    let want = vec![
        ("vc".to_string(), 1043),
        ("tsz".to_string(), 1184),
        ("note".to_string(), 25),
        ("n".to_string(), 23),
    ];
    let sql = r#"SELECT "vc", "tsz", "note", "n" FROM "C1" ORDER BY "id""#;
    for pass in 0..3 {
        let out = wire_query(&mut handler, &mut client, sql).await;
        assert!(sqlstates(&out).is_empty(), "pass {pass}: got {:?}", sqlstates(&out));
        assert_eq!(
            row_description(&out),
            want,
            "pass {pass}: declared types, NULL first row or not"
        );
        let rows = data_rows(&out);
        assert_eq!(rows.len(), 2, "pass {pass}");
        assert_eq!(cell(&rows[0], 0), None, "pass {pass}: the first row's vc IS NULL");
        assert_eq!(cell(&rows[0], 1), None, "pass {pass}: the first row's tsz IS NULL");
        assert_eq!(cell(&rows[1], 0).as_deref(), Some("nano"), "pass {pass}");
        assert_eq!(
            cell(&rows[1], 1).as_deref(),
            Some("2026-01-02 03:04:05.000000+00"),
            "pass {pass}: a SELECTed timestamptz carries the same +00 text form RETURNING does"
        );
    }

    // …and a plain SELECT agrees with RETURNING on the very same columns.
    let ret = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "C1" SET "n" = 7 WHERE "id" = 1 RETURNING "vc", "tsz", "note", "n""#,
    )
    .await;
    assert_eq!(row_description(&ret), want, "RETURNING and SELECT must agree");
}

// ---- GH#23 (candidate 2) ----
//
// Review fixes on top of candidate 1: TIMESTAMPTZ input honours the literal's
// offset (FIX 2), the simple-query RowDescription is a per-column hybrid of
// plan type and row witness (FIX 3), and a binary cell is encoded by the
// DECLARED OID or refused with 22P03 (FIX 4). Every probe reads an actual row
// or an aggregate over a non-empty table.

/// `"T2"`: a NOT NULL int, a nullable int, a nullable bool, text, a TIMESTAMP
/// and a TIMESTAMPTZ. One seeded row with `k`/`b` NULL.
fn gh23_c2_db() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute(
        r#"CREATE TABLE "T2" (
             "id" INTEGER PRIMARY KEY,
             "n" INTEGER NOT NULL,
             "k" INTEGER,
             "b" BOOLEAN,
             "note" TEXT,
             "ts" TIMESTAMP,
             "tsz" TIMESTAMPTZ
           )"#,
    )
    .expect("create \"T2\"");
    db.execute(
        r#"INSERT INTO "T2" ("id","n","note","ts","tsz")
           VALUES (1, 7, 'hello', '2026-01-02 03:04:05', '2026-01-02 03:04:05+00')"#,
    )
    .expect("seed \"T2\"");
    db
}

/// `SELECT "<col>" FROM "T2" WHERE "id" = <id>` as text — one cell, or `None`
/// for NULL. Panics if the row is missing (a probe must never pass vacuously).
fn gh23_c2_cell_of<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    col: &'a str,
    id: i32,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Option<String>> + 'a>> {
    Box::pin(async move {
        let sql = format!(r#"SELECT "{col}" FROM "T2" WHERE "id" = {id}"#);
        let out = wire_query(handler, client, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        let rows = data_rows(&out);
        assert_eq!(rows.len(), 1, "`{sql}`: row {id} must exist");
        cell(&rows[0], 0)
    })
}

/// One full extended-protocol round: Parse → Bind → Describe(Portal) →
/// Execute → Sync, every step through `dispatch_message` so an Execute-time
/// refusal arrives as an ErrorResponse (not a Rust `Err`). Returns the
/// Describe(Portal) fields `(name, oid, format)` and the bytes drained AFTER
/// Describe (the Execute + Sync reply). Boxed for the same stack reason as
/// [`wire_query`].
#[allow(clippy::too_many_arguments)]
fn gh23_c2_extended<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    name: &'a str,
    sql: &'a str,
    param_types: Vec<i32>,
    param_formats: Vec<i16>,
    params: Vec<Option<Vec<u8>>>,
    result_formats: Vec<i16>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = (Vec<(String, i32, i16)>, Vec<u8>)> + 'a>> {
    use super::messages::{DescribeTarget, FrontendMessage};
    Box::pin(async move {
        let portal = format!("{name}_p");
        for msg in [
            FrontendMessage::Parse {
                statement_name: name.to_string(),
                query: sql.to_string(),
                param_types,
            },
            FrontendMessage::Bind {
                portal_name: portal.clone(),
                statement_name: name.to_string(),
                param_formats,
                params,
                result_formats,
            },
            FrontendMessage::Describe {
                target: DescribeTarget::Portal,
                name: portal.clone(),
            },
        ] {
            handler.dispatch_message(msg).await.expect("dispatch");
        }
        let described = drain(client).await;
        assert!(
            sqlstates(&described).is_empty(),
            "`{sql}`: Parse/Bind/Describe must not fail, got {:?}",
            sqlstates(&described)
        );
        let fields = row_description_fields(&described);
        for msg in [
            FrontendMessage::Execute {
                portal_name: portal,
                max_rows: 0,
            },
            FrontendMessage::Sync,
        ] {
            handler.dispatch_message(msg).await.expect("dispatch");
        }
        (fields, drain(client).await)
    })
}

/// The 8-byte binary `timestamptz` parameter form: microseconds since
/// 2000-01-01 00:00:00 UTC, big-endian.
fn gh23_c2_pg_binary_timestamp(rfc3339: &str) -> Vec<u8> {
    const PG_EPOCH_OFFSET_MICROS: i64 = 946_684_800_000_000;
    let instant = chrono::DateTime::parse_from_rfc3339(rfc3339).expect("rfc3339");
    (instant.timestamp_micros() - PG_EPOCH_OFFSET_MICROS)
        .to_be_bytes()
        .to_vec()
}

/// FIX 2: a TIMESTAMPTZ literal's zone offset is the INSTANT it denotes.
/// `10:00:00+02:00` is 08:00 UTC and reads back as `08:00:00.000000+00` —
/// on every path into a timestamptz cell: the text family (simple-query
/// INSERT and UPDATE), the params family (RETURNING), an extended TEXT
/// parameter under OID 1184 and an extended BINARY parameter. A literal
/// without an offset is UTC and reads back unchanged (`+00`). The TIMESTAMP
/// column next to it keeps its naive semantics: the offset is dropped.
#[tokio::test]
async fn gh23_c2_timestamptz_literal_offset_is_honoured_on_every_write_path() {
    let db = gh23_c2_db();
    let (mut handler, mut client) = test_handler(db);

    // Text family, INSERT (simple query, no RETURNING).
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"INSERT INTO "T2" ("id","n","tsz") VALUES (2, 1, '2026-01-01 10:00:00+02:00')"#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "insert: {:?}", sqlstates(&out));
    assert_eq!(
        gh23_c2_cell_of(&mut handler, &mut client, "tsz", 2).await.as_deref(),
        Some("2026-01-01 08:00:00.000000+00"),
        "text-family INSERT: `+02:00` is the instant 08:00 UTC"
    );

    // Text family, UPDATE (simple query, no RETURNING), PostgreSQL's `+02` spelling.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "T2" SET "tsz" = '2026-02-01 10:00:00+02' WHERE "id" = 1"#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "update: {:?}", sqlstates(&out));
    assert_eq!(
        gh23_c2_cell_of(&mut handler, &mut client, "tsz", 1).await.as_deref(),
        Some("2026-02-01 08:00:00.000000+00"),
        "text-family UPDATE: `+02` is the instant 08:00 UTC"
    );

    // Params family (RETURNING), a negative offset: 10:00-05:00 is 15:00 UTC.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "T2" SET "tsz" = '2026-03-01 10:00:00-05:00' WHERE "id" = 1 RETURNING "tsz""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "returning: {:?}", sqlstates(&out));
    assert_eq!(row_description(&out), vec![("tsz".to_string(), 1184)]);
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell(&rows[0], 0).as_deref(),
        Some("2026-03-01 15:00:00.000000+00"),
        "params-family RETURNING: `-05:00` is the instant 15:00 UTC"
    );

    // No offset: UTC, read back unchanged, with the `+00` suffix.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"INSERT INTO "T2" ("id","n","tsz") VALUES (3, 1, '2026-04-01 10:00:00')"#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "insert no-offset: {:?}", sqlstates(&out));
    assert_eq!(
        gh23_c2_cell_of(&mut handler, &mut client, "tsz", 3).await.as_deref(),
        Some("2026-04-01 10:00:00.000000+00"),
        "an offset-less timestamptz literal is UTC and reads back unchanged"
    );

    // Extended protocol, TEXT parameter under OID 1184 (arrives as a string
    // and takes the same offset-honouring cast).
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c2_tz_text",
        r#"UPDATE "T2" SET "tsz" = $1 WHERE "id" = 1 RETURNING "tsz""#,
        vec![1184],
        vec![0],
        vec![Some(b"2026-05-01 10:00:00+02:00".to_vec())],
        vec![],
    )
    .await;
    assert_eq!(fields, vec![("tsz".to_string(), 1184, 0)]);
    assert!(sqlstates(&out).is_empty(), "text param: {:?}", sqlstates(&out));
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell(&rows[0], 0).as_deref(),
        Some("2026-05-01 08:00:00.000000+00"),
        "extended TEXT parameter under 1184 honours the offset"
    );

    // Extended protocol, BINARY parameter (already an instant): round trip.
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c2_tz_bin",
        r#"UPDATE "T2" SET "tsz" = $1 WHERE "id" = 1 RETURNING "tsz""#,
        vec![1184],
        vec![1],
        vec![Some(gh23_c2_pg_binary_timestamp("2026-06-01T12:34:56Z"))],
        vec![],
    )
    .await;
    assert_eq!(fields, vec![("tsz".to_string(), 1184, 0)]);
    assert!(sqlstates(&out).is_empty(), "binary param: {:?}", sqlstates(&out));
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell(&rows[0], 0).as_deref(),
        Some("2026-06-01 12:34:56.000000+00"),
        "extended BINARY parameter round-trips as the same instant"
    );
    assert_eq!(
        gh23_c2_cell_of(&mut handler, &mut client, "tsz", 1).await.as_deref(),
        Some("2026-06-01 12:34:56.000000+00"),
        "…and a plain SELECT reads the same instant back"
    );

    // CONTROL: the TIMESTAMP (1114) column keeps the written wall-clock and
    // drops the offset — the pre-existing `::timestamp` rule is untouched.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "T2" SET "ts" = '2026-01-01 10:00:00+02:00' WHERE "id" = 1 RETURNING "ts""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "timestamp control: {:?}", sqlstates(&out));
    assert_eq!(row_description(&out), vec![("ts".to_string(), 1114)]);
    let rows = data_rows(&out);
    assert_eq!(
        cell(&rows[0], 0).as_deref(),
        Some("2026-01-01 10:00:00.000000"),
        "CONTROL: `timestamp` keeps the wall-clock, no zone"
    );
}

/// FIX 3: the simple-query RowDescription is a per-column HYBRID. A catalog
/// column keeps its plan type even when the first row is NULL; an expression
/// the inferencer types as `Text` by FALLBACK (`coalesce`, `nextval`,
/// `pg_try_advisory_lock`) keeps the OID main derived from the row's value
/// — no simple-protocol client (psycopg2) sees a type get worse than it was;
/// and an expression that is NULL in every row stays `text` (fail-closed).
#[tokio::test]
async fn gh23_c2_simple_query_hybrid_keeps_main_oids_for_text_fallback_expressions() {
    use super::messages::{DescribeTarget, FrontendMessage};
    let db = gh23_c2_db();
    db.execute(r#"INSERT INTO "T2" ("id","n","k","b") VALUES (2, 8, 5, true)"#)
        .expect("second row");
    db.execute(r#"CREATE SEQUENCE "s23""#).expect("sequence");
    let (mut handler, mut client) = test_handler(db);

    // (a) Catalog columns with a NULL FIRST row: typed from the plan.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"SELECT "k", "b", "note" FROM "T2" ORDER BY "id""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        row_description(&out),
        vec![("k".to_string(), 23), ("b".to_string(), 16), ("note".to_string(), 25)],
        "a catalog column whose first row is NULL keeps its declared type"
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 2);
    assert_eq!(cell(&rows[0], 0), None, "the first row's k IS NULL");
    assert_eq!(cell(&rows[0], 1), None, "the first row's b IS NULL");
    assert_eq!(cell(&rows[1], 0).as_deref(), Some("5"));
    assert_eq!(cell(&rows[1], 1).as_deref(), Some("t"));

    // Non-vacuity GUARD: the inferencer really does fall back to `text` for
    // `coalesce` — that is what makes the hybrid load-bearing. Read through
    // the extended protocol's Describe(Statement), which is typed from the
    // plan alone. If this guard ever fails, the inferencer learned `coalesce`:
    // move the probes below to a function it still does not know.
    for msg in [
        FrontendMessage::Parse {
            statement_name: "c2_guard".into(),
            query: r#"SELECT coalesce("k", 0) AS "c" FROM "T2""#.into(),
            param_types: vec![],
        },
        FrontendMessage::Describe {
            target: DescribeTarget::Statement,
            name: "c2_guard".into(),
        },
        FrontendMessage::Sync,
    ] {
        handler.dispatch_message(msg).await.expect("dispatch");
    }
    let guard = row_description(&drain(&mut client).await);
    assert_eq!(
        guard,
        vec![("c".to_string(), 25)],
        "GUARD: the plan types `coalesce(int, int)` as text by fallback; \
         if it no longer does, retarget this test's fallback probes"
    );

    // (b) Text-by-fallback expressions keep main's row-derived OID on the
    // simple protocol: int4 for coalesce over an int (first row's value is
    // the `0` default), int8 for nextval, bool for pg_try_advisory_lock.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"SELECT coalesce("k", 0) AS "c" FROM "T2" ORDER BY "id""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        row_description(&out),
        vec![("c".to_string(), 23)],
        "simple-query `coalesce(int, 0)` must stay int4 (main's OID), not the Text fallback"
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 2);
    assert_eq!(cell(&rows[0], 0).as_deref(), Some("0"));
    assert_eq!(cell(&rows[1], 0).as_deref(), Some("5"));

    let out = wire_query(&mut handler, &mut client, r#"SELECT nextval('s23') AS "v""#).await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        row_description(&out).iter().map(|f| f.1).collect::<Vec<_>>(),
        vec![20],
        "simple-query `nextval(…)` must stay int8 (main's OID)"
    );
    assert_eq!(cell(&data_rows(&out)[0], 0).as_deref(), Some("1"));

    let out = wire_query(
        &mut handler,
        &mut client,
        r#"SELECT pg_try_advisory_lock(72723) AS "ok""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        row_description(&out).iter().map(|f| f.1).collect::<Vec<_>>(),
        vec![16],
        "simple-query `pg_try_advisory_lock(…)` must stay bool (main's OID)"
    );
    assert_eq!(cell(&data_rows(&out)[0], 0).as_deref(), Some("t"));

    // (c) A fallback-typed expression that is NULL in every row: `text`,
    // because a NULL witnesses no type (fail-closed, same as main).
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"SELECT nullif("note", 'hello') AS "z" FROM "T2" ORDER BY "id""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(row_description(&out), vec![("z".to_string(), 25)]);
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 2);
    assert!(rows.iter().all(|r| cell(r, 0).is_none()), "every z IS NULL");
}

/// FIX 4: under a binary Bind, a cell is encoded BY THE DECLARED OID, never
/// by the runtime value's width. `length("note")` is inferred `int8` (20)
/// but produced as `Value::Int4`: the wire must carry 8 bytes. `coalesce("n",
/// 0)` is typed `text` (25) by the inferencer's fallback while its value is
/// an int4: that cell cannot be represented as text-in-binary, so the row is
/// REFUSED with 22P03 — never 4 bytes under OID 25, never a one-cell text
/// downgrade. Both on RETURNING and on SELECT (one shared encoder), and the
/// connection stays usable afterwards.
#[tokio::test]
async fn gh23_c2_binary_bind_encodes_by_the_declared_oid_on_returning_and_select() {
    let db = gh23_c2_db();
    let (mut handler, mut client) = test_handler(db);

    // RETURNING, widened: (int8, binary) advertised → 8 big-endian bytes.
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c2_len_ret",
        r#"UPDATE "T2" SET "n" = $1 WHERE "id" = 1 RETURNING length("note") AS "l", "n""#,
        vec![23],
        vec![0],
        vec![Some(b"9".to_vec())],
        vec![1],
    )
    .await;
    assert_eq!(
        fields,
        vec![("l".to_string(), 20, 1), ("n".to_string(), 23, 1)],
        "RETURNING length(): advertised (int8, binary); the catalog column (int4, binary)"
    );
    assert!(sqlstates(&out).is_empty(), "RETURNING length(): {:?}", sqlstates(&out));
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell_bytes(&rows[0], 0),
        Some(&5i64.to_be_bytes()[..]),
        "length('hello') must be sent as the 8-byte int8 the field was advertised as, \
         not the 4-byte int4 the function produced"
    );
    assert_eq!(cell_bytes(&rows[0], 1), Some(&9i32.to_be_bytes()[..]));

    // SELECT, widened: the same encoder.
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c2_len_sel",
        r#"SELECT length("note") AS "l" FROM "T2" WHERE "id" = 1"#,
        vec![],
        vec![],
        vec![],
        vec![1],
    )
    .await;
    assert_eq!(fields, vec![("l".to_string(), 20, 1)]);
    assert!(sqlstates(&out).is_empty(), "SELECT length(): {:?}", sqlstates(&out));
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(cell_bytes(&rows[0], 0), Some(&5i64.to_be_bytes()[..]));

    // RETURNING, not representable: (text, binary) advertised, int4 produced
    // → 22P03 invalid_binary_representation, no DataRow.
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c2_coal_ret",
        r#"UPDATE "T2" SET "n" = $1 WHERE "id" = 1 RETURNING coalesce("n", 0) AS "c""#,
        vec![23],
        vec![0],
        vec![Some(b"9".to_vec())],
        vec![1],
    )
    .await;
    assert_eq!(
        fields,
        vec![("c".to_string(), 25, 1)],
        "GUARD: coalesce is still typed text by fallback and granted binary"
    );
    assert_eq!(
        sqlstates(&out),
        vec!["22P03".to_string()],
        "an int4 value under a (text, binary) field must be refused, not sent as 4 bytes"
    );
    assert!(data_rows(&out).is_empty(), "no DataRow may accompany the refusal");

    // SELECT, not representable: same refusal from the same encoder.
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c2_coal_sel",
        r#"SELECT coalesce("n", 0) AS "c" FROM "T2" WHERE "id" = 1"#,
        vec![],
        vec![],
        vec![],
        vec![1],
    )
    .await;
    assert_eq!(fields, vec![("c".to_string(), 25, 1)]);
    assert_eq!(sqlstates(&out), vec!["22P03".to_string()]);
    assert!(data_rows(&out).is_empty());

    // Text format is unaffected: the same statement under format 0 sends "9".
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c2_coal_txt",
        r#"SELECT coalesce("n", 0) AS "c" FROM "T2" WHERE "id" = 1"#,
        vec![],
        vec![],
        vec![],
        vec![0],
    )
    .await;
    assert_eq!(fields, vec![("c".to_string(), 25, 0)]);
    assert!(sqlstates(&out).is_empty(), "text format: {:?}", sqlstates(&out));
    assert_eq!(cell(&data_rows(&out)[0], 0).as_deref(), Some("9"));

    // The connection is still usable after the refusals.
    let out = wire_query(&mut handler, &mut client, r#"SELECT count(*) FROM "T2""#).await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(cell(&data_rows(&out)[0], 0).as_deref(), Some("1"));
}

/// The refusal `codec::encode_binary` raises classifies as 22P03 through the
/// handler's SQLSTATE mapping (marker-const discipline, like the advisory arm).
#[test]
fn gh23_c2_invalid_binary_representation_classifies_as_22p03() {
    let err = crate::Error::query_execution(format!(
        "{}: a INTEGER value cannot be sent as TEXT (OID 25) in binary format",
        super::codec::INVALID_BINARY_REPRESENTATION_MARKER
    ));
    assert_eq!(super::handler::sqlstate_for_error(&err), "22P03");
}

// ---- GH#23 (candidate 3) ----
//
// FIX A: `round` / `floor` / `ceil` / `ceiling` are typed like their first
// argument (the evaluator keeps the argument's variant), so a NUMERIC column
// stays 1700 on every surface — and a binary Bind on a 1700 field now ships
// PostgreSQL's `numeric_send` bytes instead of text under format 0.
// FIX B: an aggregate / window function in a RETURNING list is refused at
// bind, before any write, with PostgreSQL's wording and SQLSTATE.

/// The `M` (message) field of every ErrorResponse in `bytes`.
fn gh23_c3_error_messages(bytes: &[u8]) -> Vec<String> {
    let mut out = Vec::new();
    for (ty, payload) in parse_messages(bytes) {
        if ty != b'E' {
            continue;
        }
        let mut pos = 0;
        while pos < payload.len() && payload[pos] != 0 {
            let field = payload[pos];
            pos += 1;
            let start = pos;
            while pos < payload.len() && payload[pos] != 0 {
                pos += 1;
            }
            if field == b'M' {
                out.push(String::from_utf8_lossy(&payload[start..pos]).to_string());
            }
            pos += 1;
        }
    }
    out
}

/// One row: `price` NUMERIC 10.456, `qty` INTEGER 7, `ratio` FLOAT8 2.5.
fn gh23_c3_db() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute(
        r#"CREATE TABLE "T3" (
             "id" INTEGER PRIMARY KEY,
             "price" NUMERIC,
             "qty" INTEGER,
             "ratio" DOUBLE PRECISION
           )"#,
    )
    .expect("create \"T3\"");
    db.execute(r#"INSERT INTO "T3" ("id","price","qty","ratio") VALUES (1, 10.456, 7, 2.5)"#)
        .expect("seed \"T3\"");
    db
}

/// PostgreSQL `numeric_send` bytes of 10.46: ndigits 2, weight 0, positive,
/// dscale 2, groups [10, 4600].
fn gh23_c3_numeric_10_46() -> Vec<u8> {
    [2i16, 0, 0, 2, 10, 4600].iter().flat_map(|w| w.to_be_bytes()).collect()
}

/// FIX A. `round("price", 2)` over a NUMERIC column is 1700 with its text
/// intact — on the simple protocol, on the extended protocol's Describe, and
/// on RETURNING — while an INTEGER argument stays 23 and a FLOAT8 argument
/// stays 701. Through candidate 2 the inferencer hard-coded 701 and the
/// simple-protocol hybrid trusted it (v4.31.1 sniffed 1700 from the row), so
/// a money value was handed to a typed client as a float.
#[tokio::test]
async fn gh23_c3_round_keeps_the_argument_type_on_simple_extended_and_returning() {
    let db = gh23_c3_db();
    let (mut handler, mut client) = test_handler(db);

    // Simple protocol: RowDescription from the plan, text intact.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"SELECT round("price", 2) AS "r", round("qty") AS "q", round("ratio", 1) AS "f" FROM "T3""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        row_description(&out),
        vec![("r".to_string(), 1700), ("q".to_string(), 23), ("f".to_string(), 701)],
        "simple protocol: round() must be typed like its argument (numeric / int4 / float8)"
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell(&rows[0], 0).as_deref(),
        Some("10.46"),
        "the decimal text must be intact"
    );
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("7"));
    assert_eq!(cell(&rows[0], 2).as_deref(), Some("2.5"));

    // floor / ceil / ceiling follow the same rule on the simple protocol.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"SELECT floor("price") AS "a", ceil("price") AS "b", ceiling("qty") AS "c", floor("ratio") AS "d" FROM "T3""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        row_description(&out).iter().map(|f| f.1).collect::<Vec<_>>(),
        vec![1700, 1700, 23, 701]
    );
    let rows = data_rows(&out);
    assert_eq!(cell(&rows[0], 0).as_deref(), Some("10"));
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("11"));
    assert_eq!(cell(&rows[0], 2).as_deref(), Some("7"));
    // (`floor(2.5)` is 2.0; its float8 text form is the encoder's business,
    // the OID 701 above is what this test pins.)

    // Extended protocol, text format: Describe(Portal) agrees with the row.
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c3_sel",
        r#"SELECT round("price", 2) AS "r", round("qty") AS "q", round("ratio", 1) AS "f" FROM "T3""#,
        vec![],
        vec![],
        vec![],
        vec![0],
    )
    .await;
    assert_eq!(
        fields,
        vec![
            ("r".to_string(), 1700, 0),
            ("q".to_string(), 23, 0),
            ("f".to_string(), 701, 0)
        ],
        "extended Describe: the plan type, which must now match the runtime variant"
    );
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(cell(&rows[0], 0).as_deref(), Some("10.46"));
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("7"));
    assert_eq!(cell(&rows[0], 2).as_deref(), Some("2.5"));

    // RETURNING on the simple protocol (text family): same typing.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "T3" SET "qty" = 8 WHERE "id" = 1
           RETURNING round("price", 2) AS "r", round("qty") AS "q", round("ratio", 1) AS "f""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        row_description(&out),
        vec![("r".to_string(), 1700), ("q".to_string(), 23), ("f".to_string(), 701)],
        "RETURNING round(): typed like the argument on the text family"
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(cell(&rows[0], 0).as_deref(), Some("10.46"));
    assert_eq!(cell(&rows[0], 1).as_deref(), Some("8"));
    assert_eq!(cell(&rows[0], 2).as_deref(), Some("2.5"));

    // RETURNING under a binary Bind (params family): (numeric, binary) is
    // advertised AND encoded — PostgreSQL's numeric_send bytes, never the
    // text form, never float8 bytes. The int4 sibling ships 4 bytes.
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c3_ret_bin",
        r#"UPDATE "T3" SET "qty" = $1 WHERE "id" = 1 RETURNING round("price", 2) AS "r", round("qty") AS "q""#,
        vec![23],
        vec![0],
        vec![Some(b"9".to_vec())],
        vec![1],
    )
    .await;
    assert_eq!(
        fields,
        vec![("r".to_string(), 1700, 1), ("q".to_string(), 23, 1)],
        "a binary Bind on a numeric RETURNING field must be granted binary (there is an encoder now)"
    );
    assert!(
        sqlstates(&out).is_empty(),
        "binary RETURNING round(): {:?}",
        sqlstates(&out)
    );
    let rows = data_rows(&out);
    assert_eq!(rows.len(), 1);
    assert_eq!(
        cell_bytes(&rows[0], 0),
        Some(&gh23_c3_numeric_10_46()[..]),
        "numeric under binary must be the numeric_send form of 10.46"
    );
    assert_eq!(cell_bytes(&rows[0], 1), Some(&9i32.to_be_bytes()[..]));

    // The same field under a text Bind keeps the text.
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c3_ret_txt",
        r#"UPDATE "T3" SET "qty" = $1 WHERE "id" = 1 RETURNING round("price", 2) AS "r""#,
        vec![23],
        vec![0],
        vec![Some(b"7".to_vec())],
        vec![0],
    )
    .await;
    assert_eq!(fields, vec![("r".to_string(), 1700, 0)]);
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(cell(&data_rows(&out)[0], 0).as_deref(), Some("10.46"));

    // GUARD: the catalog column itself under a binary Bind, and a SELECT
    // through the shared plan, use the same numeric encoder.
    let (fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c3_sel_bin",
        r#"SELECT round("price", 2) AS "r", "price" FROM "T3" WHERE "id" = 1"#,
        vec![],
        vec![],
        vec![],
        vec![1],
    )
    .await;
    assert_eq!(fields, vec![("r".to_string(), 1700, 1), ("price".to_string(), 1700, 1)]);
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    let rows = data_rows(&out);
    assert_eq!(cell_bytes(&rows[0], 0), Some(&gh23_c3_numeric_10_46()[..]));
    let price_10_456: Vec<u8> = [2i16, 0, 0, 3, 10, 4560].iter().flat_map(|w| w.to_be_bytes()).collect();
    assert_eq!(cell_bytes(&rows[0], 1), Some(&price_10_456[..]));
}

/// FIX B. `RETURNING count(*)` — and an aggregate nested inside an
/// expression, and a window call — is refused with PostgreSQL's wording and
/// class (42803 grouping_error / 42P20 windowing_error) on every DML verb,
/// on the simple AND the extended protocol, and nothing is written: the row
/// count and the seeded value are unchanged after every refusal. Through
/// candidate 2 the extended path answered XX000 (`Expression not yet
/// implemented: AggregateFunction`) after binding; v4.31.1 sent a NULL row.
#[tokio::test]
async fn gh23_c3_returning_aggregate_and_window_are_refused_with_zero_rows_written() {
    let db = gh23_c2_db();
    let (mut handler, mut client) = test_handler(db);

    let cases: &[(&str, &str, &str)] = &[
        (
            r#"INSERT INTO "T2" ("id","n") VALUES (2, 1) RETURNING count(*)"#,
            "42803",
            "aggregate functions are not allowed in RETURNING",
        ),
        (
            r#"UPDATE "T2" SET "n" = 99 WHERE "id" = 1 RETURNING count(*) AS "c""#,
            "42803",
            "aggregate functions are not allowed in RETURNING",
        ),
        (
            r#"UPDATE "T2" SET "n" = 99 WHERE "id" = 1 RETURNING coalesce(max("n"), 0) AS "m""#,
            "42803",
            "aggregate functions are not allowed in RETURNING",
        ),
        (
            r#"DELETE FROM "T2" WHERE "id" = 1 RETURNING "n", count(*)"#,
            "42803",
            "aggregate functions are not allowed in RETURNING",
        ),
        (
            r#"UPDATE "T2" SET "n" = 99 WHERE "id" = 1 RETURNING row_number() OVER ()"#,
            "42P20",
            "window functions are not allowed in RETURNING",
        ),
        (
            r#"DELETE FROM "T2" WHERE "id" = 1 RETURNING rank() OVER (ORDER BY "n")"#,
            "42P20",
            "window functions are not allowed in RETURNING",
        ),
    ];

    for (i, &(sql, code, wording)) in cases.iter().enumerate() {
        // Simple protocol.
        let out = wire_query(&mut handler, &mut client, sql).await;
        assert_eq!(sqlstates(&out), vec![code.to_string()], "simple `{sql}`");
        assert!(
            gh23_c3_error_messages(&out).iter().any(|m| m.contains(wording)),
            "simple `{sql}`: message must carry `{wording}`, got {:?}",
            gh23_c3_error_messages(&out)
        );
        assert!(command_tags(&out).is_empty(), "simple `{sql}` must not be acked");
        assert!(data_rows(&out).is_empty(), "simple `{sql}` must send no DataRow");
        assert!(
            parse_messages(&out).iter().any(|(ty, _)| *ty == b'Z'),
            "simple `{sql}` must be followed by ReadyForQuery"
        );

        // Extended protocol: the refusal arrives at Execute, before any write.
        let name = format!("c3_agg_{i}");
        let (_fields, out) =
            gh23_c2_extended(&mut handler, &mut client, &name, sql, vec![], vec![], vec![], vec![0]).await;
        assert_eq!(sqlstates(&out), vec![code.to_string()], "extended `{sql}`");
        assert!(
            gh23_c3_error_messages(&out).iter().any(|m| m.contains(wording)),
            "extended `{sql}`: message must carry `{wording}`, got {:?}",
            gh23_c3_error_messages(&out)
        );
        assert!(command_tags(&out).is_empty(), "extended `{sql}` must not be acked");
        assert!(data_rows(&out).is_empty(), "extended `{sql}` must send no DataRow");

        // Nothing was written by either protocol.
        let out = wire_query(&mut handler, &mut client, r#"SELECT count(*) FROM "T2""#).await;
        assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
        assert_eq!(
            cell(&data_rows(&out)[0], 0).as_deref(),
            Some("1"),
            "`{sql}` must write nothing"
        );
        assert_eq!(
            gh23_c2_cell_of(&mut handler, &mut client, "n", 1).await.as_deref(),
            Some("7"),
            "`{sql}` must change nothing"
        );
    }

    // GUARD: the same statement shapes with an ordinary expression still
    // write and project on both protocols.
    let out = wire_query(
        &mut handler,
        &mut client,
        r#"UPDATE "T2" SET "n" = 8 WHERE "id" = 1 RETURNING coalesce("n", 0) AS "c""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(cell(&data_rows(&out)[0], 0).as_deref(), Some("8"));
    let (_fields, out) = gh23_c2_extended(
        &mut handler,
        &mut client,
        "c3_guard",
        r#"UPDATE "T2" SET "n" = $1 WHERE "id" = 1 RETURNING coalesce("n", 0) AS "c""#,
        vec![23],
        vec![0],
        vec![Some(b"7".to_vec())],
        vec![0],
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(cell(&data_rows(&out)[0], 0).as_deref(), Some("7"));
}

/// The two refusals classify through the handler's SQLSTATE mapping by their
/// emitter consts (marker-const discipline), and a message that merely
/// mentions a function elsewhere is not hijacked by the new arms.
#[test]
fn gh23_c3_returning_aggregate_and_window_classify_as_42803_and_42p20() {
    let agg = crate::Error::query_execution(crate::sql::returning::AGGREGATE_IN_RETURNING);
    assert_eq!(super::handler::sqlstate_for_error(&agg), "42803");
    let win = crate::Error::query_execution(crate::sql::returning::WINDOW_IN_RETURNING);
    assert_eq!(super::handler::sqlstate_for_error(&win), "42P20");
    let unrelated = crate::Error::query_execution("Unknown scalar function: 'aggregate_me'");
    assert_eq!(super::handler::sqlstate_for_error(&unrelated), "42883");
}

/// An aggregate's FILTER clause: the planner's four refusals classify by their
/// emitter consts (marker-const discipline), in PostgreSQL's classes.
#[test]
fn aggregate_filter_refusals_classify_as_postgresql_does() {
    use crate::sql::planner::{
        AGGREGATE_IN_FILTER, FILTER_ON_NON_AGGREGATE_PREFIX, FILTER_ON_NON_AGGREGATE_WINDOW, WINDOW_IN_FILTER,
    };
    let class = |message: String| super::handler::sqlstate_for_error(&crate::Error::query_execution(message));
    assert_eq!(class(AGGREGATE_IN_FILTER.to_string()), "42803");
    assert_eq!(class(WINDOW_IN_FILTER.to_string()), "42P20");
    assert_eq!(class(FILTER_ON_NON_AGGREGATE_WINDOW.to_string()), "0A000");
    assert_eq!(
        class(format!(
            "{FILTER_ON_NON_AGGREGATE_PREFIX}upper is not an aggregate function"
        )),
        "42809"
    );
}
// ---- GH#28 ----
// ===========================================================================
// GH #28 — the wire half: the timeout GUCs do not exist on the PostgreSQL
// SHOW/SET arms, and the SHOW table is a hardcoded lie.
//
// APPEND these functions to src/protocol/postgres/wire_tests.rs. They use only
// helpers that already live in that file: `test_handler` (:17), `drain` (:23),
// `parse_messages` (:37), `command_tags` (:521) and `first_data_row_text`
// (:542). No new `use` statements are required.
//
// Expected on the CURRENT tree (v4.31.1):
//   gh28_wire_control_show_server_version_answers            PASS  (control)
//   gh28_wire_control_show_helios_fast_autocommit_answers    PASS  (control)
//   gh28_wire_show_idle_session_timeout_is_answered          FAIL
//   gh28_wire_show_idle_in_transaction_timeout_is_answered   FAIL
//   gh28_wire_set_show_idle_session_timeout_roundtrip        FAIL
//   gh28_wire_set_authentication_timeout_is_refused          FAIL
// ===========================================================================

/// CONTROL. `resolve_show_parameter` (src/protocol/postgres/handler.rs:2620)
/// answers the parameters it knows about. If this fails, the SHOW arm itself is
/// broken and the #28 assertions below mean nothing.
#[tokio::test]
async fn gh28_wire_control_show_server_version_answers() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler.handle_single_query("SHOW server_version").await.unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW server_version row");
    assert!(!v.is_empty(), "control: SHOW server_version must answer a value");
}

/// CONTROL. A GUC that IS wired end-to-end on the wire (item 9's
/// `helios.fast_autocommit`, handler.rs:1046-1060 / :1176-1183) round-trips
/// through SET and SHOW. This is the exact shape the three timeout GUCs must
/// acquire — so a failure below is "not implemented", not "impossible here".
#[tokio::test]
async fn gh28_wire_control_show_helios_fast_autocommit_answers() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query("SET helios.fast_autocommit = on")
        .await
        .unwrap();
    let _ = drain(&mut client).await;
    handler
        .handle_single_query("SHOW helios.fast_autocommit")
        .await
        .unwrap();
    assert_eq!(
        first_data_row_text(&drain(&mut client).await).as_deref(),
        Some("on"),
        "control: an end-to-end wire GUC round-trips through SET and SHOW"
    );
}

/// GH #28 ask 1. `SHOW idle_session_timeout` currently falls into
/// `resolve_show_parameter`'s `_ => String::new()` catch-all
/// (src/protocol/postgres/handler.rs:2638) and hands the client a DataRow
/// containing an empty string — a client cannot distinguish "unsupported" from
/// "set to nothing". The setting must be answered with the effective value.
#[tokio::test]
async fn gh28_wire_show_idle_session_timeout_is_answered() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler.handle_single_query("SHOW idle_session_timeout").await.unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
    assert!(
        !v.trim().is_empty(),
        "GH #28: SHOW idle_session_timeout answered {v:?}. The wire SHOW arm \
         (handler.rs:1164-1207) never consults SessionSettings and \
         resolve_show_parameter has no entry for it (handler.rs:2620-2641)."
    );
}

/// Same for the in-transaction variant.
#[tokio::test]
async fn gh28_wire_show_idle_in_transaction_timeout_is_answered() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query("SHOW idle_in_transaction_session_timeout")
        .await
        .unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
    assert!(
        !v.trim().is_empty(),
        "GH #28: SHOW idle_in_transaction_session_timeout answered {v:?}"
    );
}

/// GH #28 ask 1, the write half. The generic wire `SET` arm acks anything it
/// does not recognise with a bare `CommandComplete(\"SET\")`
/// (handler.rs:1122-1124), so `SET idle_session_timeout = '30s'` currently
/// succeeds and does nothing at all.
#[tokio::test]
async fn gh28_wire_set_show_idle_session_timeout_roundtrip() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query("SET idle_session_timeout = '30s'")
        .await
        .unwrap();
    let out = drain(&mut client).await;
    assert!(
        command_tags(&out).iter().any(|t| t == "SET"),
        "SET idle_session_timeout must ack with a SET tag, got {:?}",
        command_tags(&out)
    );

    handler.handle_single_query("SHOW idle_session_timeout").await.unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
    assert!(
        v.contains("30"),
        "GH #28: SET idle_session_timeout = '30s' was acked but SHOW returned \
         {v:?} — the generic CommandComplete(\"SET\") at handler.rs:1122-1124 \
         swallowed it, exactly like the HC4 `SET ROLE` defect."
    );
}

/// GH #28 ask 2, FAIL-CLOSED. `authentication_timeout` is postmaster-scoped in
/// PostgreSQL: a session must not be able to lengthen its own authentication
/// window. Today the generic SET arm acks it silently, which is the same
/// "false security claim" the HC4 `SET ROLE` fix (handler.rs:1075-1090) already
/// ruled unacceptable in this repo. It must produce an ErrorResponse.
#[tokio::test]
async fn gh28_wire_set_authentication_timeout_is_refused() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    // The handler reports statement errors as an ErrorResponse frame and still
    // returns Ok — same convention as `helios_fast_autocommit_set_show_roundtrip`.
    handler
        .handle_single_query("SET authentication_timeout = '5s'")
        .await
        .unwrap();
    let out = drain(&mut client).await;
    assert!(
        parse_messages(&out).iter().any(|(t, _)| *t == b'E'),
        "GH #28: `SET authentication_timeout = '5s'` produced no ErrorResponse \
         (frames: {:?}). A postmaster-scoped, security-relevant setting must be \
         refused, never acked with a no-op.",
        parse_messages(&out).iter().map(|(t, _)| *t as char).collect::<Vec<_>>()
    );
    assert!(
        !command_tags(&out).iter().any(|t| t == "SET"),
        "a refused SET must not also emit a SET CommandComplete"
    );
}

// ---- GH#28 (candidate 1) ----
// Connection-lifetime GUCs on the in-crate wire handler (no socket, no
// listener policy: `new_for_tests` seeds a DISABLED policy, so every value
// below is the PostgreSQL "off" rendering unless a SET changed it).

/// `SHOW idle_session_timeout` answers the effective value (`"0"` = disabled),
/// not the empty-string catch-all.
#[tokio::test]
async fn gh28_c1_wire_show_idle_session_timeout_answers_disabled_as_zero() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler.handle_single_query("SHOW idle_session_timeout").await.unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
    assert_eq!(v, "0", "PostgreSQL renders a disabled idle_session_timeout as \"0\"");

    handler
        .handle_single_query("SHOW idle_in_transaction_session_timeout")
        .await
        .unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
    assert_eq!(v, "0");

    handler
        .handle_single_query("SHOW authentication_timeout")
        .await
        .unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
    assert_eq!(v, "0", "the test handler's policy is disabled");
}

/// `SHOW max_connections` answers the database's `[server] max_connections`
/// (the seed of a handler with no listener), never a literal.
#[tokio::test]
async fn gh28_c1_wire_show_max_connections_is_not_a_literal() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let expected = db.storage.config().server.max_connections.to_string();
    let (mut handler, mut client) = test_handler(db);

    handler.handle_single_query("SHOW max_connections").await.unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
    assert_eq!(v, expected);
}

/// SET (PostgreSQL syntax: bare ms, `'30s'`, `'5min'`) sticks on THIS session,
/// SHOW renders it like PostgreSQL, and RESET returns to the policy value.
#[tokio::test]
async fn gh28_c1_wire_set_show_reset_idle_session_timeout_roundtrip() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for (set, shown) in [
        ("SET idle_session_timeout = '30s'", "30s"),
        ("SET idle_session_timeout = 45000", "45s"),
        ("SET idle_session_timeout TO '5min'", "5min"),
        ("SET idle_in_transaction_session_timeout = '1500ms'", "1500ms"),
    ] {
        handler.handle_single_query(set).await.unwrap();
        let out = drain(&mut client).await;
        assert!(
            command_tags(&out).iter().any(|t| t == "SET"),
            "{set}: expected a SET tag, got {:?}",
            command_tags(&out)
        );
        let name = if set.contains("in_transaction") {
            "idle_in_transaction_session_timeout"
        } else {
            "idle_session_timeout"
        };
        handler.handle_single_query(&format!("SHOW {name}")).await.unwrap();
        let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
        assert_eq!(v, shown, "{set}");
    }

    handler.handle_single_query("RESET idle_session_timeout").await.unwrap();
    let out = drain(&mut client).await;
    assert!(
        command_tags(&out).iter().any(|t| t == "RESET"),
        "{:?}",
        command_tags(&out)
    );
    handler.handle_single_query("SHOW idle_session_timeout").await.unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
    assert_eq!(v, "0", "RESET must return to the listener policy (disabled here)");
}

/// An unparsable duration is refused with 22023 and a units HINT — and no
/// SET tag.
#[tokio::test]
async fn gh28_c1_wire_set_idle_session_timeout_bad_value_is_22023() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query("SET idle_session_timeout = 'banana'")
        .await
        .unwrap();
    let out = drain(&mut client).await;
    let err = parse_messages(&out)
        .into_iter()
        .find(|(t, _)| *t == b'E')
        .expect("an ErrorResponse");
    let payload = String::from_utf8_lossy(&err.1).to_string();
    assert!(payload.contains("C22023"), "expected SQLSTATE 22023, got {payload:?}");
    assert!(
        payload.contains("invalid value for parameter \"idle_session_timeout\""),
        "PostgreSQL wording expected, got {payload:?}"
    );
    assert!(payload.contains("Valid units"), "units HINT expected, got {payload:?}");
    assert!(!command_tags(&out).iter().any(|t| t == "SET"));
    // The bad SET must not have changed anything.
    handler.handle_single_query("SHOW idle_session_timeout").await.unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
    assert_eq!(v, "0");
}

/// `authentication_timeout` is postmaster-scoped: SET and RESET are refused
/// with 55P02 cant_change_runtime_param, never the generic ack.
#[tokio::test]
async fn gh28_c1_wire_set_and_reset_authentication_timeout_are_55p02() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    for (sql, tag) in [
        ("SET authentication_timeout = '5s'", "SET"),
        ("RESET authentication_timeout", "RESET"),
    ] {
        handler.handle_single_query(sql).await.unwrap();
        let out = drain(&mut client).await;
        let err = parse_messages(&out)
            .into_iter()
            .find(|(t, _)| *t == b'E')
            .unwrap_or_else(|| panic!("{sql}: expected an ErrorResponse"));
        let payload = String::from_utf8_lossy(&err.1).to_string();
        assert!(
            payload.contains("C55P02"),
            "{sql}: expected SQLSTATE 55P02, got {payload:?}"
        );
        assert!(
            payload.contains("parameter \"authentication_timeout\" cannot be changed now"),
            "{sql}: PostgreSQL wording expected, got {payload:?}"
        );
        assert!(
            !command_tags(&out).iter().any(|t| t == tag),
            "{sql}: a refused statement must not also emit a {tag} CommandComplete"
        );
        // ...and the session is still usable (ReadyForQuery followed).
        assert!(
            out.contains(&b'Z'),
            "{sql}: ReadyForQuery must follow the ErrorResponse"
        );
    }
}

/// The extended protocol: Describe advertises one TEXT column for the timeout
/// SHOW names, and Execute emits a DataRow + `SHOW` tag; SET delegates to the
/// simple arm (sticks / refused) instead of reaching the params planner.
#[tokio::test]
async fn gh28_c1_extended_show_and_set_timeout_gucs() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    // SET over the extended path sticks.
    handler
        .handle_parse_extended("s_set".into(), "SET idle_session_timeout = '30s'".into(), vec![])
        .await
        .unwrap();
    handler
        .handle_bind_extended("p_set".into(), "s_set".into(), vec![], vec![], vec![])
        .await
        .unwrap();
    handler.handle_execute_extended("p_set".into(), 0).await.unwrap();
    let out = drain(&mut client).await;
    assert!(
        command_tags(&out).iter().any(|t| t == "SET"),
        "{:?}",
        command_tags(&out)
    );

    // SHOW over the extended path: RowDescription at Describe, DataRow at Execute.
    handler
        .handle_parse_extended("s_show".into(), "SHOW idle_session_timeout".into(), vec![])
        .await
        .unwrap();
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "s_show".into())
        .await
        .unwrap();
    let described = drain(&mut client).await;
    assert!(
        parse_messages(&described).iter().any(|(t, _)| *t == b'T'),
        "Describe must send a RowDescription (not NoData) for SHOW idle_session_timeout"
    );
    handler
        .handle_bind_extended("p_show".into(), "s_show".into(), vec![], vec![], vec![])
        .await
        .unwrap();
    handler.handle_execute_extended("p_show".into(), 0).await.unwrap();
    let out = drain(&mut client).await;
    assert_eq!(first_data_row_text(&out).as_deref(), Some("30s"));
    assert!(
        command_tags(&out).iter().any(|t| t == "SHOW"),
        "{:?}",
        command_tags(&out)
    );
    assert!(
        !parse_messages(&out).iter().any(|(t, _)| *t == b'T'),
        "Execute must not repeat the RowDescription"
    );

    // Refused over the extended path too.
    handler
        .handle_parse_extended("s_auth".into(), "SET authentication_timeout = '5s'".into(), vec![])
        .await
        .unwrap();
    handler
        .handle_bind_extended("p_auth".into(), "s_auth".into(), vec![], vec![], vec![])
        .await
        .unwrap();
    handler.handle_execute_extended("p_auth".into(), 0).await.unwrap();
    let out = drain(&mut client).await;
    assert!(parse_messages(&out).iter().any(|(t, _)| *t == b'E'));
    assert!(!command_tags(&out).iter().any(|t| t == "SET"));
}

/// The three SQLSTATE mappings this feature adds.
#[test]
fn gh28_c1_sqlstate_mappings() {
    let e = crate::Error::query_execution("parameter \"authentication_timeout\" cannot be changed now");
    assert_eq!(super::handler::sqlstate_for_error(&e), "55P02");
    let e = crate::Error::query_execution("invalid value for parameter \"idle_session_timeout\": \"banana\"");
    assert_eq!(super::handler::sqlstate_for_error(&e), "22023");
}

/// Embedded / params families: the registry answers all three names, SET of
/// the idle names is validated (fail closed) and `authentication_timeout` is
/// read-only there too.
#[test]
fn gh28_c1_registry_families_validate_and_refuse() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    assert!(db.execute("SET idle_session_timeout = 'banana'").is_err());
    assert!(db.execute_params("SET idle_session_timeout = 'banana'", &[]).is_err());
    db.execute("SET idle_session_timeout = '30s'").unwrap();
    let rows = db.query_params("SHOW idle_session_timeout", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    assert!(db.execute("RESET authentication_timeout").is_err());
    assert!(db.execute_params("SET authentication_timeout = 0", &[]).is_err());
}

// ---- GH#28 (candidate 2) ----
// Fix 1: the params-family registry hook is narrowed so an extended-protocol
// `SET` of an ordinary registry GUC can never reach the process-global
// registry; fix 2: the FATAL on expiry names the timer whose budget ran out;
// fix 4: `SET LOCAL` of the idle GUCs is refused, `TO DEFAULT` clears.

/// Connection A issues `SET statement_timeout = 1` (and `SET bulk_load_mode =
/// on`) over the EXTENDED protocol — the path psycopg3 / JDBC / sqlx /
/// node-postgres use. Connection B must be unaffected and the process-global
/// `SessionSettings` registry must be untouched.
///
/// sprinter a3077a3f68d8 UPDATED the expected outcome for A. GH#28 asserted
/// that these statements ERROR on this path, because the only place a value
/// could have landed was the one process-global registry, and landing there was
/// a cross-session denial-of-service lever. They are now per-session state, so
/// the safe answer is no longer "refuse" but "apply it to A" — which is what
/// PostgreSQL does and what every extended-protocol driver expects. The
/// invariant the test exists to protect is unchanged and is asserted below: B
/// does not see it, and the registry never does.
#[tokio::test]
async fn gh28_c2_extended_set_of_a_registry_guc_never_crosses_sessions() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE gh28_c2_rows (id INTEGER PRIMARY KEY, v TEXT)")
        .unwrap();
    for i in 0..64 {
        db.execute(&format!("INSERT INTO gh28_c2_rows VALUES ({i}, 'row {i}')"))
            .unwrap();
    }
    assert!(
        db.session_settings.statement_timeout().is_none(),
        "precondition: no process-wide statement_timeout"
    );
    assert!(!db.storage.is_bulk_load_mode(), "precondition: bulk load off");

    let (mut a, mut a_client) = test_handler(Arc::clone(&db));
    let (mut b, mut b_client) = test_handler(Arc::clone(&db));

    for (i, sql) in ["SET statement_timeout = 1", "SET bulk_load_mode = 'on'"]
        .into_iter()
        .enumerate()
    {
        let stmt = format!("s_c2_{i}");
        let portal = format!("p_c2_{i}");
        a.handle_parse_extended(stmt.clone(), sql.to_string(), vec![])
            .await
            .unwrap_or_else(|e| panic!("{sql}: Parse must succeed (sqlparser SetVariable): {e}"));
        a.handle_bind_extended(portal.clone(), stmt, vec![], vec![], vec![])
            .await
            .unwrap_or_else(|e| panic!("{sql}: Bind: {e}"));
        a.handle_execute_extended(portal, 0)
            .await
            .unwrap_or_else(|e| panic!("{sql}: Execute: {e}"));
        let out = drain(&mut a_client).await;
        assert!(
            !parse_messages(&out).iter().any(|(t, _)| *t == b'E'),
            "{sql}: sprinter a3077a3f68d8 — a session-scoped GUC must now APPLY on the \
             extended protocol, not error: {:?}",
            String::from_utf8_lossy(&out)
        );
        assert!(
            command_tags(&out).iter().any(|t| t == "SET"),
            "{sql}: the extended path delegates to the simple arm for the SET tag; got {:?}",
            command_tags(&out)
        );
    }

    // The ONE process-global registry was never written.
    assert!(
        db.session_settings.statement_timeout().is_none(),
        "SET statement_timeout over the extended protocol leaked into the process-global registry"
    );
    assert!(
        !db.storage.is_bulk_load_mode(),
        "SET bulk_load_mode over the extended protocol flipped the engine-wide bulk flag"
    );
    assert!(
        !db.bulk_load_mode(),
        "SET bulk_load_mode on connection A reached the session-less embedded backend"
    );

    // Connection B is not impacted: its statement runs and returns rows.
    b.handle_single_query("SELECT count(*) FROM gh28_c2_rows")
        .await
        .unwrap();
    let out = drain(&mut b_client).await;
    assert!(
        !parse_messages(&out).iter().any(|(t, _)| *t == b'E'),
        "connection B's SELECT must not fail after A's SET: {:?}",
        String::from_utf8_lossy(&out)
    );
    assert_eq!(first_data_row_text(&out).as_deref(), Some("64"));

    // A really did get the value it set — proof the statement was applied
    // somewhere, not merely acked (the HC4 / f4f5d450e816 failure mode).
    a.handle_single_query("SHOW statement_timeout").await.unwrap();
    assert_eq!(
        first_data_row_text(&drain(&mut a_client).await).as_deref(),
        Some("1ms"),
        "connection A's own SET statement_timeout must be visible to A"
    );
    b.handle_single_query("SHOW statement_timeout").await.unwrap();
    assert_eq!(
        first_data_row_text(&drain(&mut b_client).await).as_deref(),
        Some("0"),
        "connection B must still see the server default"
    );

    // Positive control for the narrowing: SHOW still reaches the registry from
    // the params family (a read), and the timeout GUCs still land on A's
    // SESSION over the same extended path — never the registry.
    a.handle_parse_extended("s_c2_idle".into(), "SET idle_session_timeout = '30s'".into(), vec![])
        .await
        .unwrap();
    a.handle_bind_extended("p_c2_idle".into(), "s_c2_idle".into(), vec![], vec![], vec![])
        .await
        .unwrap();
    a.handle_execute_extended("p_c2_idle".into(), 0).await.unwrap();
    let out = drain(&mut a_client).await;
    assert!(
        command_tags(&out).iter().any(|t| t == "SET"),
        "{:?}",
        command_tags(&out)
    );
    b.handle_single_query("SHOW idle_session_timeout").await.unwrap();
    let v = first_data_row_text(&drain(&mut b_client).await).expect("SHOW returned no DataRow");
    assert_eq!(v, "0", "A's SET idle_session_timeout must not be visible on B");
    let registry = db.query_params("SHOW idle_session_timeout", &[]).unwrap();
    assert_eq!(registry.len(), 1, "params-family SHOW still answers from the registry");
}

/// Fix 2: the timer reported on expiry is the one whose budget ran out. With
/// only `idle_session_timeout` set, a session sitting inside a transaction
/// block is closed by the idle-SESSION budget (57P05), not 25P03; when both
/// are set the min-of-both rule names the shorter one.
#[tokio::test]
async fn gh28_c2_expiring_timer_is_named_by_the_budget_that_fired() {
    use super::timeouts::SessionActivity::{Idle, IdleInTransaction};
    use std::time::Duration;

    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    // Nothing configured: nothing armed in either state.
    assert_eq!(handler.effective_armed_timer(Idle), None);
    assert_eq!(handler.effective_armed_timer(IdleInTransaction), None);

    handler
        .handle_single_query("SET idle_session_timeout = '2s'")
        .await
        .unwrap();
    drain(&mut client).await;
    assert_eq!(
        handler.effective_armed_timer(IdleInTransaction),
        Some((Idle, Duration::from_secs(2))),
        "only idle_session_timeout is configured: inside a block it is STILL that budget \
         (57P05) that fires"
    );
    assert_eq!(
        handler.effective_armed_timer(Idle),
        Some((Idle, Duration::from_secs(2)))
    );

    handler
        .handle_single_query("SET idle_in_transaction_session_timeout = '1s'")
        .await
        .unwrap();
    drain(&mut client).await;
    assert_eq!(
        handler.effective_armed_timer(IdleInTransaction),
        Some((IdleInTransaction, Duration::from_secs(1))),
        "both set, in-transaction shorter: 25P03 is the one armed"
    );

    handler
        .handle_single_query("SET idle_in_transaction_session_timeout = '3s'")
        .await
        .unwrap();
    drain(&mut client).await;
    assert_eq!(
        handler.effective_armed_timer(IdleInTransaction),
        Some((Idle, Duration::from_secs(2))),
        "both set, idle-session shorter: 57P05 is the one armed"
    );

    handler.handle_single_query("RESET idle_session_timeout").await.unwrap();
    drain(&mut client).await;
    assert_eq!(
        handler.effective_armed_timer(IdleInTransaction),
        Some((IdleInTransaction, Duration::from_secs(3)))
    );
    assert_eq!(handler.effective_armed_timer(Idle), None);
}

/// Fix 4: `SET LOCAL` of the two idle GUCs is refused (0A000, no SET tag,
/// session still usable, override unchanged) instead of being silently
/// widened to the session; `SET <name> TO DEFAULT` clears the override like
/// `RESET`. Same answers over the extended protocol.
#[tokio::test]
async fn gh28_c2_wire_set_local_is_refused_and_to_default_clears() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);

    handler
        .handle_single_query("SET idle_session_timeout = '30s'")
        .await
        .unwrap();
    drain(&mut client).await;

    for sql in [
        "SET LOCAL idle_session_timeout = '1s'",
        "SET LOCAL idle_in_transaction_session_timeout TO '1s'",
        "set local idle_session_timeout to default",
    ] {
        handler.handle_single_query(sql).await.unwrap();
        let out = drain(&mut client).await;
        let err = parse_messages(&out)
            .into_iter()
            .find(|(t, _)| *t == b'E')
            .unwrap_or_else(|| panic!("{sql}: expected an ErrorResponse"));
        let payload = String::from_utf8_lossy(&err.1).to_string();
        assert!(
            payload.contains("C0A000"),
            "{sql}: expected SQLSTATE 0A000, got {payload:?}"
        );
        assert!(
            payload.contains("SET LOCAL is not supported for parameter"),
            "{sql}: clear wording expected, got {payload:?}"
        );
        assert!(
            !command_tags(&out).iter().any(|t| t == "SET"),
            "{sql}: a refused SET LOCAL must not also emit a SET tag"
        );
        assert!(out.contains(&b'Z'), "{sql}: ReadyForQuery must follow");
    }
    // The refused statements changed nothing.
    handler.handle_single_query("SHOW idle_session_timeout").await.unwrap();
    let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
    assert_eq!(v, "30s");

    // SET LOCAL of the postmaster-scoped name stays 55P02 (checked first).
    handler
        .handle_single_query("SET LOCAL authentication_timeout = '5s'")
        .await
        .unwrap();
    let out = drain(&mut client).await;
    let payload = parse_messages(&out)
        .into_iter()
        .find(|(t, _)| *t == b'E')
        .map(|(_, p)| String::from_utf8_lossy(&p).to_string())
        .expect("an ErrorResponse");
    assert!(payload.contains("C55P02"), "{payload:?}");

    // TO DEFAULT clears the session override (was 22023 on candidate 1).
    for (name, set_default) in [
        ("idle_session_timeout", "SET idle_session_timeout TO DEFAULT"),
        (
            "idle_in_transaction_session_timeout",
            "SET idle_in_transaction_session_timeout = DEFAULT",
        ),
    ] {
        handler
            .handle_single_query(&format!("SET {name} = '45s'"))
            .await
            .unwrap();
        drain(&mut client).await;
        handler.handle_single_query(set_default).await.unwrap();
        let out = drain(&mut client).await;
        assert!(
            !parse_messages(&out).iter().any(|(t, _)| *t == b'E'),
            "{set_default}: must not error: {:?}",
            String::from_utf8_lossy(&out)
        );
        assert!(
            command_tags(&out).iter().any(|t| t == "SET"),
            "{set_default}: expected a SET tag, got {:?}",
            command_tags(&out)
        );
        handler.handle_single_query(&format!("SHOW {name}")).await.unwrap();
        let v = first_data_row_text(&drain(&mut client).await).expect("SHOW returned no DataRow");
        assert_eq!(
            v, "0",
            "{set_default}: must return to the listener policy (disabled here)"
        );
    }

    // Extended protocol: same refusal, same code.
    handler
        .handle_parse_extended(
            "s_c2_local".into(),
            "SET LOCAL idle_session_timeout = '1s'".into(),
            vec![],
        )
        .await
        .unwrap();
    handler
        .handle_bind_extended("p_c2_local".into(), "s_c2_local".into(), vec![], vec![], vec![])
        .await
        .unwrap();
    handler.handle_execute_extended("p_c2_local".into(), 0).await.unwrap();
    let out = drain(&mut client).await;
    let payload = parse_messages(&out)
        .into_iter()
        .find(|(t, _)| *t == b'E')
        .map(|(_, p)| String::from_utf8_lossy(&p).to_string())
        .expect("extended SET LOCAL: an ErrorResponse");
    assert!(payload.contains("C0A000"), "{payload:?}");
    assert!(!command_tags(&out).iter().any(|t| t == "SET"));
}

/// The 0A000 mapping fix 4 adds, anchored on the emitter's marker const.
#[test]
fn gh28_c2_set_local_classifies_as_0a000() {
    let e = crate::Error::query_execution(format!(
        "{} \"idle_session_timeout\": …",
        crate::SET_LOCAL_TIMEOUT_GUC_UNSUPPORTED
    ));
    assert_eq!(super::handler::sqlstate_for_error(&e), "0A000");
}

/// Embedded / params families (session-less): the hook answers `SHOW`, the three
/// timeout GUCs and — sprinter a3077a3f68d8 — every USER-SETTABLE GUC, which is
/// now session state rather than a process-global registry write. The registry
/// is still never written by any of it, and an UNREGISTERED name still falls
/// through to the planner and errors exactly as on main.
#[test]
fn gh28_c2_params_family_hook_is_narrowed_to_show_and_timeout_gucs() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    assert!(db.session_settings.statement_timeout().is_none());
    // sprinter a3077a3f68d8: these now APPLY on the params path (every
    // extended-protocol driver reaches it for every statement it sends). GH#28
    // had to refuse them only because the one place they could land was shared.
    db.execute_params("SET statement_timeout = 1", &[])
        .expect("a session-scoped GUC must apply on the params path");
    db.execute_params("SET bulk_load_mode = 'on'", &[]).unwrap();
    assert!(db.bulk_load_mode(), "the handle's own backend took the value");
    // ...and the ONE process-global registry / engine flag still never sees them.
    assert!(db.session_settings.statement_timeout().is_none());
    assert!(!db.storage.is_bulk_load_mode());
    db.execute_params("RESET statement_timeout", &[]).unwrap();
    db.execute_params("RESET bulk_load_mode", &[]).unwrap();
    assert!(!db.bulk_load_mode());
    // A name this server does not declare keeps failing on the params path.
    assert!(
        db.execute_params("SET helios_no_such_guc = 1", &[]).is_err(),
        "an unregistered name must keep erroring on the params path"
    );
    // Still answered: SHOW (a read) and the three timeout GUCs.
    assert_eq!(db.query_params("SHOW statement_timeout", &[]).unwrap().len(), 1);
    db.execute_params("SET idle_session_timeout = '30s'", &[]).unwrap();
    assert!(db.execute_params("SET authentication_timeout = 0", &[]).is_err());
    db.execute_params("RESET idle_session_timeout", &[]).unwrap();
    // The text family lands in the same session-scoped place, never the registry.
    db.execute("SET statement_timeout = 5000").unwrap();
    assert!(db.session_settings.statement_timeout().is_none());
    assert_eq!(
        db.query_params("SHOW statement_timeout", &[]).unwrap()[0].values[0],
        crate::Value::String("5s".to_string())
    );
}
// ---- GH#29 (candidate 1) ----
//
// Plan-time name resolution on the wire (`sql::scope`). The five alias /
// qualifier defects found while confirming GH#29 item 2, plus the root behind
// them (sprinter b96bc6b51ae5: an unknown column on an EMPTY table was not an
// error because resolution only ran per row), are refused at plan time with
// PostgreSQL's SQLSTATEs on BOTH protocols. The classifier arms for the two
// new codes (42712 / 42702) and the 0A000 shadowed-materialized-view refusal
// anchor on the emitter's consts (marker-const discipline, as `gh23_c3_*`).

/// Simple protocol: `SELECT nosuch FROM t` on an EMPTY table is 42703 (it was
/// an empty, successful result through v4.31.1), an unknown wildcard qualifier
/// is 42P01 (it was the whole row), and the positive controls on the same
/// empty table still answer with a RowDescription and zero rows.
#[tokio::test]
async fn gh29_c1_simple_unknown_column_on_empty_table_is_42703_and_bogus_wildcard_is_42p01() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, r#"CREATE TABLE "t" ("id" INT PRIMARY KEY, "v" TEXT)"#).await;

    // The root: no rows, still an error.
    assert_wire_sqlstate(&mut h, &mut c, "SELECT nosuch FROM t", "42703").await;
    assert_wire_sqlstate(&mut h, &mut c, r#"SELECT "t1"."nope" FROM t AS "t1""#, "42703").await;
    assert_wire_sqlstate(&mut h, &mut c, "SELECT id FROM t WHERE nosuch = 1", "42703").await;
    assert_wire_sqlstate(&mut h, &mut c, "SELECT id FROM t ORDER BY nosuch", "42703").await;
    // Unknown qualifier, column or wildcard: 42P01, never widened.
    assert_wire_sqlstate(&mut h, &mut c, "SELECT bogus.id FROM t a", "42P01").await;
    assert_wire_sqlstate(&mut h, &mut c, r#"SELECT "nosuch".* FROM "t" AS "a""#, "42P01").await;
    assert_wire_sqlstate(&mut h, &mut c, r#"SELECT "T1".id FROM t AS T1"#, "42P01").await;
    // Duplicate alias.
    assert_wire_sqlstate(&mut h, &mut c, "SELECT a.id FROM t a JOIN t a ON a.id = a.id", "42712").await;
    // Candidate 2: a sub-select column shadowed by a base table and a
    // column-alias list both RESOLVE now (see `gh29_c2_*`); they are positive
    // controls below rather than the 42702 / 0A000 refusals candidate 1 pinned.

    // Positive controls on the SAME empty table.
    for sql in [
        "SELECT id FROM t",
        "SELECT T1.id FROM t AS T1",
        "SELECT a.* FROM t a",
        "SELECT s.x FROM (SELECT id AS x FROM t) s",
        "SELECT s.id FROM t JOIN (SELECT id FROM t) s ON s.id = t.id",
        "SELECT * FROM (SELECT id FROM t) s(x)",
    ] {
        let out = wire_query(&mut h, &mut c, sql).await;
        assert!(
            sqlstates(&out).is_empty(),
            "`{sql}` must plan on the simple protocol, got {:?}",
            sqlstates(&out)
        );
        assert!(data_rows(&out).is_empty(), "`{sql}`: the table is empty");
        assert!(
            !row_description_names(&out).is_empty(),
            "`{sql}` must still describe its columns"
        );
    }
}

/// Simple protocol: `a.*` over a self-join describes exactly `a`'s two fields
/// (v4.31.1: all four), and an unquoted mixed-case alias is folded (`T.*`).
#[tokio::test]
async fn gh29_c1_simple_qualified_wildcard_projects_only_that_alias() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, r#"CREATE TABLE "t" ("id" INT PRIMARY KEY, "v" TEXT)"#).await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").await;

    let out = wire_query(
        &mut h,
        &mut c,
        r#"SELECT "a".* FROM "t" AS "a" JOIN "t" AS "b" ON "a"."id" = "b"."id""#,
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        row_description_names(&out),
        vec!["id".to_string(), "v".to_string()],
        "`a.*` over a self-join is a's two columns"
    );
    assert_eq!(data_rows(&out).len(), 2);
    assert_eq!(data_rows(&out)[0].len(), 2, "…and the rows are that wide");

    let out = wire_query(&mut h, &mut c, "SELECT T.*, b.id FROM t AS T JOIN t b ON T.id = b.id").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        row_description_names(&out),
        vec!["id".to_string(), "v".to_string(), "id".to_string()]
    );
}

/// Extended protocol (node-pg / Prisma): the same refusals reach the client
/// as one ErrorResponse with the same SQLSTATE, whichever of Parse / Bind /
/// Execute plans the statement, and a valid alias-qualified statement with a
/// bound parameter still runs.
#[tokio::test]
async fn gh29_c1_extended_unknown_column_on_empty_table_is_42703() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, r#"CREATE TABLE "t" ("id" INT PRIMARY KEY, "v" TEXT)"#).await;

    for (i, (sql, code)) in [
        ("SELECT nosuch FROM t WHERE id = $1", "42703"),
        (r#"SELECT "t1"."nope" FROM t AS "t1" WHERE "t1"."id" = $1"#, "42703"),
        ("SELECT bogus.* FROM t a WHERE a.id = $1", "42P01"),
    ]
    .into_iter()
    .enumerate()
    {
        let name = format!("gh29_ext_{i}");
        let portal = format!("gh29_portal_{i}");
        let mut all = Vec::new();
        h.dispatch_message(FrontendMessage::Parse {
            statement_name: name.clone(),
            query: sql.into(),
            param_types: vec![23],
        })
        .await
        .unwrap_or_else(|e| panic!("parse `{sql}`: {e}"));
        all.extend(drain(&mut c).await);
        if sqlstates(&all).is_empty() {
            h.dispatch_message(FrontendMessage::Bind {
                portal_name: portal.clone(),
                statement_name: name.clone(),
                param_formats: vec![0],
                params: vec![Some(b"1".to_vec())],
                result_formats: vec![],
            })
            .await
            .unwrap_or_else(|e| panic!("bind `{sql}`: {e}"));
            all.extend(drain(&mut c).await);
        }
        if sqlstates(&all).is_empty() {
            h.dispatch_message(FrontendMessage::Execute {
                portal_name: portal.clone(),
                max_rows: 0,
            })
            .await
            .unwrap_or_else(|e| panic!("execute `{sql}`: {e}"));
            all.extend(drain(&mut c).await);
        }
        h.dispatch_message(FrontendMessage::Sync)
            .await
            .unwrap_or_else(|e| panic!("sync `{sql}`: {e}"));
        all.extend(drain(&mut c).await);
        assert_eq!(
            sqlstates(&all),
            vec![code.to_string()],
            "`{sql}` must be refused with {code} exactly once over the extended protocol"
        );
        assert!(
            data_rows(&all).is_empty(),
            "`{sql}` must not also return rows, got {:?}",
            data_rows(&all)
        );
    }

    // Positive control with a bound parameter on the same empty table.
    let sql = "SELECT T1.id, T1.v FROM t AS T1 WHERE T1.id = $1";
    let out = wire_extended(&mut h, &mut c, "gh29_ok", sql, vec![23], vec![Some(b"1".to_vec())]).await;
    assert_extended_ok(&out, sql);
    assert!(data_rows(&out).is_empty(), "the table is empty");
}

/// The three new refusal classes classify through the handler's SQLSTATE
/// mapping by their emitter consts; the 42703 / 42P01 wordings land on the
/// existing shape arms; a message that merely mentions a column elsewhere is
/// not hijacked.
#[test]
fn gh29_c1_scope_refusals_classify_by_marker_const() {
    use crate::sql::scope;
    let dup = scope::duplicate_range_entry("a");
    assert_eq!(super::handler::sqlstate_for_error(&dup), "42712");
    let amb = crate::Error::query_execution(format!("{}c\" is ambiguous", scope::AMBIGUOUS_COLUMN_REFERENCE));
    assert_eq!(super::handler::sqlstate_for_error(&amb), "42702");
    let mv = crate::Error::query_execution(format!(
        "{} (\"s\".\"id\") when another FROM entry also carries \"id\"",
        scope::MATERIALIZED_VIEW_DERIVED_ALIAS_UNSUPPORTED
    ));
    assert_eq!(super::handler::sqlstate_for_error(&mv), "0A000");
    let col = crate::Error::query_execution("Column \"t1\".\"nope\" does not exist");
    assert_eq!(super::handler::sqlstate_for_error(&col), "42703");
    let rel = crate::Error::query_execution(
        "relation \"bogus\" does not exist (missing FROM-clause entry for table \"bogus\")",
    );
    assert_eq!(super::handler::sqlstate_for_error(&rel), "42P01");
    let unrelated = crate::Error::query_execution("Table 'ambiguous' does not exist");
    assert_eq!(super::handler::sqlstate_for_error(&unrelated), "42P01");
}

// ---- GH#29 (candidate 2) ----
//
// The candidate-1 review's fix list on the wire. (1) `UPDATE` / `DELETE`
// refuse an unknown column on an EMPTY table like `SELECT` does (42703).
// (2) A sub-select's / view's alias resolves AT RUNTIME
// (`LogicalPlan::Project::source_alias` + `SourceAliasOperator`), so the
// SQLAlchemy `anon_1` / Prisma `_count` join shapes that candidate 1 refused
// with 42702 return rows — the RIGHT rows — and a column-alias list
// `AS s(x)` / `(VALUES …) AS v(id, name)` is honoured (a list longer than the
// output is 42P10). `UPDATE … FROM` / `DELETE … USING` are refused (0A000).
// (4b) `ORDER BY total` finds `AS Total` without folding the RowDescription.
// (4c) The 42712 classifier arm needs both halves of its message, so the
// CTAS `column "x" specified more than once` is no longer reclassified.
// Plus the stated MV residual: a materialized view over an alias-qualified
// sub-select is refused (0A000) with the workaround named, because its
// stored plan cannot carry the stamp.

/// Simple protocol: DML on an EMPTY table refuses an unknown column in a SET
/// value or a WHERE clause (candidate 1 closed this for SELECT only), the
/// legal shapes still plan, and `UPDATE … FROM` / `DELETE … USING`, which the
/// engine has no join for, are refused.
#[tokio::test]
async fn gh29_c2_simple_dml_unknown_column_on_empty_table_is_42703() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE s (id INT PRIMARY KEY, v TEXT)").await;

    // FIX 1: the root, closed for DML.
    assert_wire_sqlstate(&mut h, &mut c, "UPDATE t SET v = nosuch", "42703").await;
    assert_wire_sqlstate(&mut h, &mut c, "UPDATE t SET v = 'x' WHERE nosuch = 1", "42703").await;
    assert_wire_sqlstate(&mut h, &mut c, "DELETE FROM t WHERE nosuch = 1", "42703").await;
    assert_wire_sqlstate(&mut h, &mut c, "DELETE FROM t AS x WHERE x.nosuch = 1", "42703").await;
    assert_wire_sqlstate(&mut h, &mut c, "UPDATE t SET v = s.v FROM s WHERE s.id = t.id", "0A000").await;
    assert_wire_sqlstate(&mut h, &mut c, "DELETE FROM t USING s WHERE s.id = t.id", "0A000").await;

    // Positive controls on the same empty tables.
    for (sql, tag) in [
        ("UPDATE t SET v = 'x' WHERE id = 1", "UPDATE 0"),
        ("UPDATE t AS x SET v = x.v WHERE x.id = 1", "UPDATE 0"),
        ("DELETE FROM t WHERE id = 1", "DELETE 0"),
    ] {
        let out = wire_query(&mut h, &mut c, sql).await;
        assert!(
            sqlstates(&out).is_empty(),
            "`{sql}` must plan on the simple protocol, got {:?}",
            sqlstates(&out)
        );
        assert_eq!(command_tags(&out), vec![tag.to_string()], "`{sql}`");
    }
}

/// Simple protocol: the derived-table join shapes an ORM emits return the
/// sub-select's rows (candidate 1: 42702), `s.*` describes exactly the
/// sub-select's columns, a column-alias list renames the output, a list
/// longer than the output is 42P10, `ORDER BY total` finds `AS Total` with
/// the RowDescription unchanged, and a materialized view that would need
/// the stamp is refused up front with 0A000.
#[tokio::test]
async fn gh29_c2_simple_derived_alias_resolves_in_join_shapes() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").await;

    // FIX 2: the shape candidate 1 refused. The values come from the
    // sub-select (its own WHERE keeps only id = 2).
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT s.id, s.v FROM t JOIN (SELECT id, v FROM t WHERE v = 'b') s ON s.id = t.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(row_description_names(&out), vec!["id".to_string(), "v".to_string()]);
    assert_eq!(
        data_rows(&out),
        vec![vec![Some(b"2".to_vec()), Some(b"b".to_vec())]],
        "the sub-select's row, resolved through its alias"
    );

    // `s.*` over the join: exactly the sub-select's two columns, both rows.
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT s.* FROM (SELECT id, v FROM t) s JOIN t ON t.id = s.id ORDER BY s.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(row_description_names(&out), vec!["id".to_string(), "v".to_string()]);
    assert_eq!(data_rows(&out).len(), 2);
    assert_eq!(data_rows(&out)[0].len(), 2, "…and the rows are that wide");

    // The column-alias list is honoured (candidate 1: 0A000; v4.31.1: ignored).
    let out = wire_query(&mut h, &mut c, "SELECT * FROM (SELECT id FROM t) s(x) ORDER BY s.x").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(row_description_names(&out), vec!["x".to_string()]);
    assert_eq!(data_rows(&out).len(), 2);
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT v.id, v.name FROM (VALUES (1, 'one')) AS v(id, name)",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(row_description_names(&out), vec!["id".to_string(), "name".to_string()]);
    assert_eq!(data_rows(&out), vec![vec![Some(b"1".to_vec()), Some(b"one".to_vec())]]);
    assert_wire_sqlstate(&mut h, &mut c, "SELECT * FROM (SELECT id FROM t) s(x, y)", "42P10").await;

    // FIX 4b: the key folds up to the alias; the RowDescription keeps `Total`.
    let out = wire_query(&mut h, &mut c, "SELECT count(*) AS Total FROM t ORDER BY total").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(row_description_names(&out), vec!["Total".to_string()]);
    assert_eq!(data_rows(&out), vec![vec![Some(b"2".to_vec())]]);

    // The stated MV residual: refused at CREATE, never materialized-then-broken.
    assert_wire_sqlstate(
        &mut h,
        &mut c,
        "CREATE MATERIALIZED VIEW m AS SELECT s.id FROM t JOIN (SELECT id FROM t) s ON s.id = t.id",
        "0A000",
    )
    .await;
}

/// Extended protocol (node-pg / Prisma / SQLAlchemy): the join shape with a
/// bound parameter returns the sub-select's row, resolved through its alias.
#[tokio::test]
async fn gh29_c2_extended_derived_alias_join_with_bound_parameter() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").await;

    let sql = "SELECT anon_1.v FROM (SELECT t.id AS id, t.v AS v FROM t) AS anon_1 \
               JOIN t ON t.id = anon_1.id WHERE t.id = $1";
    let out = wire_extended(&mut h, &mut c, "gh29_c2_join", sql, vec![23], vec![Some(b"2".to_vec())]).await;
    assert_extended_ok(&out, sql);
    assert_eq!(data_rows(&out), vec![vec![Some(b"b".to_vec())]]);

    // FIX 1 over the extended protocol: refused at Parse / Bind, exactly one
    // SQLSTATE, on the empty table `u`.
    wire_setup(&mut h, &mut c, "CREATE TABLE u (id INT PRIMARY KEY, v TEXT)").await;
    use super::messages::FrontendMessage;
    fn dispatch<'a>(
        h: &'a mut PgConnectionHandler<DuplexStream>,
        msg: FrontendMessage,
    ) -> std::pin::Pin<Box<dyn std::future::Future<Output = crate::Result<()>> + 'a>> {
        Box::pin(h.dispatch_message(msg))
    }
    let sql = "UPDATE u SET v = nosuch WHERE id = $1";
    let mut all = Vec::new();
    dispatch(
        &mut h,
        FrontendMessage::Parse {
            statement_name: "gh29_c2_dml".into(),
            query: sql.into(),
            param_types: vec![23],
        },
    )
    .await
    .unwrap_or_else(|e| panic!("parse `{sql}`: {e}"));
    all.extend(drain(&mut c).await);
    if sqlstates(&all).is_empty() {
        dispatch(
            &mut h,
            FrontendMessage::Bind {
                portal_name: "gh29_c2_dml_portal".into(),
                statement_name: "gh29_c2_dml".into(),
                param_formats: vec![0],
                params: vec![Some(b"1".to_vec())],
                result_formats: vec![],
            },
        )
        .await
        .unwrap_or_else(|e| panic!("bind `{sql}`: {e}"));
        all.extend(drain(&mut c).await);
    }
    if sqlstates(&all).is_empty() {
        dispatch(
            &mut h,
            FrontendMessage::Execute {
                portal_name: "gh29_c2_dml_portal".into(),
                max_rows: 0,
            },
        )
        .await
        .unwrap_or_else(|e| panic!("execute `{sql}`: {e}"));
        all.extend(drain(&mut c).await);
    }
    dispatch(&mut h, FrontendMessage::Sync)
        .await
        .unwrap_or_else(|e| panic!("sync `{sql}`: {e}"));
    all.extend(drain(&mut c).await);
    assert_eq!(
        sqlstates(&all),
        vec!["42703".to_string()],
        "`{sql}` must be refused with 42703 exactly once over the extended protocol"
    );
}

/// FIX 4c and the two new refusal classes classify by their emitter consts:
/// the duplicate-alias arm needs both halves of its message, so the CTAS
/// duplicate-column refusal (which shares the trailing phrase) is NOT 42712;
/// a too-long column-alias list is 42P10; the shadowed MV residual is 0A000
/// (c3: the column-alias-list-over-duplicates refusal is gone — the list is
/// applied positionally).
#[test]
fn gh29_c2_scope_refusals_classify_by_marker_const() {
    use crate::sql::scope;
    let dup = scope::duplicate_range_entry("a");
    assert_eq!(super::handler::sqlstate_for_error(&dup), "42712");
    let ctas = crate::Error::query_execution("column \"x\" specified more than once");
    assert_ne!(
        super::handler::sqlstate_for_error(&ctas),
        "42712",
        "the CTAS duplicate-column refusal must not be taken for a duplicate alias"
    );
    let long = scope::derived_column_list_too_long("s", 1, 2);
    assert_eq!(super::handler::sqlstate_for_error(&long), "42P10");
    let mv = scope::materialized_view_derived_alias_shadowed("s", "id");
    assert_eq!(super::handler::sqlstate_for_error(&mv), "0A000");
}

// ---- GH#29 (candidate 3) ----
//
// The candidate-2 review's fix list on the wire. (M1) A derived alias equal
// to the REAL name of an earlier aliased base table resolves to the derived
// table (alias match beats real-name match at runtime). (M2+M3) A
// materialized view rewrites every unshadowed alias-qualified reference to
// the bare name before storing its plan — aggregate arguments included — and
// refuses (0A000, workaround named) only the shadowed shape. (m1) `SET col =
// DEFAULT` applies the declared default. (m2) `GROUP BY <output alias>`
// groups by the item's expression; `HAVING <output alias>` is 42703. (m3/m4)
// A sub-select with a repeated output name refuses only that name and takes
// a positional column-alias list. (m5) The row_number pagination idiom
// filters on the window result.

/// Simple protocol, value assertions throughout.
#[tokio::test]
async fn gh29_c3_simple_alias_first_resolution_mv_destamp_and_minors() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE u (id INT PRIMARY KEY, tid INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO u VALUES (11, 1), (12, 2)").await;

    // M1: `u` names the DERIVED table (u's real name is hidden by `a`).
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT a.id, u.id FROM u AS a JOIN (SELECT id FROM t) u ON u.id = a.tid ORDER BY a.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        data_rows(&out),
        vec![
            vec![Some(b"11".to_vec()), Some(b"1".to_vec())],
            vec![Some(b"12".to_vec()), Some(b"2".to_vec())],
        ],
        "(a-value, derived-value) per row"
    );
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT u.id FROM u AS a JOIN (SELECT id FROM t) u ON u.id + 10 = a.id WHERE u.id = 2",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![Some(b"2".to_vec())]]);

    // M2+M3: unshadowed references in an MV body are accepted — inside an
    // aggregate argument too — and REFRESH re-executes the stored plan.
    wire_setup(
        &mut h,
        &mut c,
        "CREATE MATERIALIZED VIEW m_sum AS SELECT sum(s.id) AS total FROM (SELECT id FROM t) s",
    )
    .await;
    wire_setup(&mut h, &mut c, "CREATE VIEW myview AS SELECT id, v FROM t").await;
    wire_setup(
        &mut h,
        &mut c,
        "CREATE MATERIALIZED VIEW m_view AS SELECT v.id FROM myview v",
    )
    .await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (3, 'c')").await;
    wire_setup(&mut h, &mut c, "REFRESH MATERIALIZED VIEW m_sum").await;
    wire_setup(&mut h, &mut c, "REFRESH MATERIALIZED VIEW m_view").await;
    let out = wire_query(&mut h, &mut c, "SELECT total FROM m_sum").await;
    assert_eq!(data_rows(&out), vec![vec![Some(b"6".to_vec())]]);
    let out = wire_query(&mut h, &mut c, "SELECT count(*) FROM m_view").await;
    assert_eq!(data_rows(&out), vec![vec![Some(b"3".to_vec())]]);
    // …and only the shadowed shape is refused, with the workaround named.
    let out = wire_query(
        &mut h,
        &mut c,
        "CREATE MATERIALIZED VIEW m_bad AS SELECT s.id FROM t JOIN (SELECT id FROM t) s ON s.id = t.id",
    )
    .await;
    assert_eq!(sqlstates(&out), vec!["0A000".to_string()]);
    let payload = String::from_utf8_lossy(&out);
    assert!(payload.contains("alias the column inside the sub-select"), "{payload}");
    assert_wire_sqlstate(
        &mut h,
        &mut c,
        "CREATE MATERIALIZED VIEW m_bad AS SELECT count(s.id) FROM t JOIN (SELECT id FROM t) s ON s.id = t.id",
        "0A000",
    )
    .await;

    // m1: SET col = DEFAULT.
    wire_setup(
        &mut h,
        &mut c,
        "CREATE TABLE d (id INT PRIMARY KEY, v INT DEFAULT 7, w INT)",
    )
    .await;
    wire_setup(&mut h, &mut c, "INSERT INTO d VALUES (1, 1, 1)").await;
    let out = wire_query(&mut h, &mut c, "UPDATE d SET v = DEFAULT, w = DEFAULT WHERE id = 1").await;
    assert_eq!(command_tags(&out), vec!["UPDATE 1".to_string()]);
    let out = wire_query(&mut h, &mut c, "SELECT v, w FROM d WHERE id = 1").await;
    assert_eq!(data_rows(&out), vec![vec![Some(b"7".to_vec()), None]]);

    // m2: GROUP BY folds the alias to its expression; HAVING refuses it.
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT v AS Grp, count(*) AS n FROM t GROUP BY grp ORDER BY grp",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(row_description_names(&out), vec!["Grp".to_string(), "n".to_string()]);
    assert_eq!(data_rows(&out).len(), 3);
    assert_eq!(data_rows(&out)[0], vec![Some(b"a".to_vec()), Some(b"1".to_vec())]);
    assert_wire_sqlstate(
        &mut h,
        &mut c,
        "SELECT v, count(*) AS n FROM t GROUP BY v HAVING n > 1",
        "42703",
    )
    .await;

    // m3 / m4: only the duplicated name is refused; the list is positional.
    let dup = "(SELECT t.id, t.v, u.id, u.tid FROM t JOIN u ON u.tid = t.id)";
    let out = wire_query(&mut h, &mut c, &format!("SELECT s.tid FROM {dup} s ORDER BY s.tid")).await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        data_rows(&out),
        vec![vec![Some(b"1".to_vec())], vec![Some(b"2".to_vec())]]
    );
    assert_wire_sqlstate(&mut h, &mut c, &format!("SELECT s.id FROM {dup} s"), "42702").await;
    let out = wire_query(
        &mut h,
        &mut c,
        &format!("SELECT s.w, s.y FROM {dup} AS s(w, x, y, z) ORDER BY s.w"),
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(row_description_names(&out), vec!["w".to_string(), "y".to_string()]);
    assert_eq!(
        data_rows(&out),
        vec![
            vec![Some(b"1".to_vec()), Some(b"11".to_vec())],
            vec![Some(b"2".to_vec()), Some(b"12".to_vec())],
        ],
        "w = t.id, y = u.id: renamed positionally"
    );

    // m5: the pagination idiom filters on the window result (t has 3 rows).
    let idiom = "(SELECT id, row_number() OVER (ORDER BY id DESC) AS rn FROM t) s";
    let out = wire_query(&mut h, &mut c, &format!("SELECT s.id FROM {idiom} WHERE s.rn = 1")).await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![Some(b"3".to_vec())]]);
    let out = wire_query(&mut h, &mut c, &format!("SELECT id FROM {idiom} WHERE rn = 1")).await;
    assert_eq!(data_rows(&out), vec![vec![Some(b"3".to_vec())]]);
    let out = wire_query(
        &mut h,
        &mut c,
        &format!("SELECT s.id FROM {idiom} WHERE s.rn BETWEEN 2 AND 3 ORDER BY s.id"),
    )
    .await;
    assert_eq!(
        data_rows(&out),
        vec![vec![Some(b"1".to_vec())], vec![Some(b"2".to_vec())]]
    );
}

/// Extended protocol (node-pg / Prisma / SQLAlchemy): the M1 shape with a
/// bound parameter returns the derived table's value, and `SET col =
/// DEFAULT` with a bound key applies the declared default.
#[tokio::test]
async fn gh29_c3_extended_alias_first_join_and_set_default_with_bound_parameters() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE u (id INT PRIMARY KEY, tid INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO u VALUES (11, 1), (12, 2)").await;

    let sql = "SELECT a.id, u.id FROM u AS a JOIN (SELECT id FROM t) u ON u.id = a.tid WHERE a.id = $1";
    let out = wire_extended(
        &mut h,
        &mut c,
        "gh29_c3_join",
        sql,
        vec![23],
        vec![Some(b"12".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);
    assert_eq!(
        data_rows(&out),
        vec![vec![Some(b"12".to_vec()), Some(b"2".to_vec())]],
        "(a-value, derived-value)"
    );

    wire_setup(&mut h, &mut c, "CREATE TABLE d (id INT PRIMARY KEY, v INT DEFAULT 7)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO d VALUES (1, 1)").await;
    let sql = "UPDATE d SET v = DEFAULT WHERE id = $1";
    let out = wire_extended(
        &mut h,
        &mut c,
        "gh29_c3_default",
        sql,
        vec![23],
        vec![Some(b"1".to_vec())],
    )
    .await;
    assert_extended_ok(&out, sql);
    assert_eq!(command_tags(&out), vec!["UPDATE 1".to_string()]);
    let out = wire_query(&mut h, &mut c, "SELECT v FROM d WHERE id = 1").await;
    assert_eq!(data_rows(&out), vec![vec![Some(b"7".to_vec())]]);
}
// ---- GH#29 (candidate 4) ----
//
// The c3 proof run's two residual engine defects, on the wire. (F1) A hash
// join whose ON operands are EXPRESSIONS decides each operand's side once,
// at construction (alias tier first), so `ON u.id + 10 = a.id` next to
// `u AS a` returns the rows instead of none. (F2) An UPDATE that takes the
// PK point-update fast path, and `INSERT … ON CONFLICT DO UPDATE`, refuse an
// unknown column at plan time — on an empty table, for a missing key, and
// before any row is touched.

/// Simple protocol, value assertions throughout.
#[tokio::test]
async fn gh29_c4_simple_hash_join_expression_keys_and_update_fast_path_resolution() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE u (id INT PRIMARY KEY, tid INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO u VALUES (11, 1), (12, 2)").await;

    // F1: every spelling keys the derived table's `u.id`, never a's column.
    let both = vec![
        vec![Some(b"11".to_vec()), Some(b"1".to_vec())],
        vec![Some(b"12".to_vec()), Some(b"2".to_vec())],
    ];
    for sql in [
        "SELECT a.id, u.id FROM u AS a JOIN (SELECT id FROM t) u ON u.id + 10 = a.id ORDER BY a.id",
        "SELECT a.id, u.id FROM u AS a JOIN (SELECT id FROM t) u ON a.id = u.id + 10 ORDER BY a.id",
        "SELECT a.id, u.id FROM u AS a JOIN (SELECT id FROM t) u ON u.id = a.tid AND u.id + 10 = a.id ORDER BY a.id",
        "SELECT a.id, u.id FROM (SELECT id FROM t) u JOIN u AS a ON u.id + 10 = a.id ORDER BY a.id",
    ] {
        let out = wire_query(&mut h, &mut c, sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(data_rows(&out), both, "(a-value, derived-value) per row for `{sql}`");
    }
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT u.id FROM u AS a JOIN (SELECT id FROM t) u ON u.id + 10 = a.id WHERE u.id = 2",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![Some(b"2".to_vec())]]);
    let out = wire_query(&mut h, &mut c, "SELECT x.id, y.id FROM t x JOIN t y ON x.id + 1 = y.id").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![Some(b"1".to_vec()), Some(b"2".to_vec())]]);

    // F2: refused at plan time, rows untouched.
    for sql in [
        "UPDATE t SET v = t.nosuch WHERE id = 1",
        "UPDATE t SET v = nosuch WHERE id = 1",
        "UPDATE t SET v = nosuch WHERE id = 99",
        "UPDATE t SET v = 'x' WHERE id = 1 AND nosuch = 1",
        "INSERT INTO t VALUES (1, 'z') ON CONFLICT (id) DO UPDATE SET v = t.nosuch",
        "INSERT INTO t VALUES (1, 'z') ON CONFLICT (id) DO UPDATE SET v = excluded.nosuch",
        "INSERT INTO t VALUES (9, 'z') ON CONFLICT (id) DO UPDATE SET v = nosuch",
    ] {
        assert_wire_sqlstate(&mut h, &mut c, sql, "42703").await;
    }
    let out = wire_query(&mut h, &mut c, "SELECT id, v FROM t ORDER BY id").await;
    assert_eq!(
        data_rows(&out),
        vec![
            vec![Some(b"1".to_vec()), Some(b"a".to_vec())],
            vec![Some(b"2".to_vec()), Some(b"b".to_vec())],
        ],
        "no refused statement touched a row (and the id 9 INSERT was not applied)"
    );
    // …and the legal spellings keep working: the fast path, a missing key,
    // and the upsert idiom.
    let out = wire_query(&mut h, &mut c, "UPDATE t SET v = 'x' WHERE id = 1").await;
    assert_eq!(command_tags(&out), vec!["UPDATE 1".to_string()]);
    let out = wire_query(&mut h, &mut c, "UPDATE t SET v = 'x' WHERE id = 99").await;
    assert_eq!(command_tags(&out), vec!["UPDATE 0".to_string()]);
    let out = wire_query(
        &mut h,
        &mut c,
        "INSERT INTO t VALUES (2, 'z') ON CONFLICT (id) DO UPDATE SET v = excluded.v",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    let out = wire_query(&mut h, &mut c, "SELECT v FROM t ORDER BY id").await;
    assert_eq!(
        data_rows(&out),
        vec![vec![Some(b"x".to_vec())], vec![Some(b"z".to_vec())]]
    );
}
// ---- GH#29 (candidate 5) ----
//
// The c4 review's MAJOR and minors, on the wire. (MAJOR) A hash join keyed
// on an expression resolves case-distinct quoted aliases EXACTLY before the
// case-folded fallback and declines a term whose operands fit both sides,
// so `FROM t AS "A" JOIN t AS "a" ON "a".id = "A".id + 1` answers (1, 2),
// not (2, 1). (m1) A declined term under RIGHT / FULL takes a nested-loop
// join: build rows that fail it are NULL-extended, not dropped. (m2) A
// subquery term is materialized before the join is built and an evaluation
// error is the statement's error. (m3) A literal-keyed term is left to the
// coercing evaluator. (m5) A missing target table is 42P01 whatever the SET
// spelling. (m6) Arithmetic on a TEXT column is 42883 at plan time, for a
// missing row too. A bare name a derived entry carries twice is 42702.

/// Simple protocol, value assertions throughout.
#[tokio::test]
async fn gh29_c5_simple_hash_join_exact_case_aliases_declined_terms_and_update_type_gate() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    let b = |s: &str| Some(s.as_bytes().to_vec());
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'a'), (2, 'b')").await;

    // MAJOR: the exact alias, both spellings, and the unquoted twin.
    let one_two = vec![vec![b("1"), b("2")]];
    for sql in [
        r#"SELECT "A".id, "a".id FROM t AS "A" JOIN t AS "a" ON "a".id = "A".id + 1"#,
        r#"SELECT "A".id, "a".id FROM t AS "A" JOIN t AS "a" ON "A".id + 1 = "a".id"#,
        "SELECT a.id, b.id FROM t AS a JOIN t AS b ON b.id = a.id + 1",
    ] {
        let out = wire_query(&mut h, &mut c, sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(data_rows(&out), one_two, "`{sql}`");
    }

    // m1: `jb.x = jb.y` (both operands on one side) is declined; the build
    // rows that fail it survive RIGHT and FULL as NULL-extended rows.
    wire_setup(&mut h, &mut c, "CREATE TABLE ja (id INT PRIMARY KEY)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO ja VALUES (1), (3)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE jb (id INT, x INT, y INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO jb VALUES (1, 1, 1), (1, 1, 2), (2, 5, 5)").await;
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT ja.id, jb.id, jb.x, jb.y FROM ja RIGHT JOIN jb ON ja.id = jb.id AND jb.x = jb.y",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    let mut rows = data_rows(&out);
    rows.sort();
    assert_eq!(
        rows,
        vec![
            vec![None, b("1"), b("1"), b("2")],
            vec![None, b("2"), b("5"), b("5")],
            vec![b("1"), b("1"), b("1"), b("1")],
        ],
        "RIGHT JOIN: (ja.id, jb.id, jb.x, jb.y)"
    );
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT ja.id, jb.id, jb.x, jb.y FROM ja FULL JOIN jb ON ja.id = jb.id AND jb.x = jb.y",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    let mut rows = data_rows(&out);
    rows.sort();
    assert_eq!(
        rows,
        vec![
            vec![None, b("1"), b("1"), b("2")],
            vec![None, b("2"), b("5"), b("5")],
            vec![b("1"), b("1"), b("1"), b("1")],
            vec![b("3"), None, None, None],
        ],
        "FULL JOIN: (ja.id, jb.id, jb.x, jb.y)"
    );

    // m2: the subquery term is materialized; a LEFT join keeps the left-side
    // term in the ON clause, so it is declined and re-evaluated per pair.
    wire_setup(&mut h, &mut c, "CREATE TABLE sa (id INT PRIMARY KEY, x INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO sa VALUES (1, 10), (2, 20)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE sb (id INT PRIMARY KEY, x INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO sb VALUES (1, 20), (2, 10)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE sc (x INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO sc VALUES (20)").await;
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT sa.id, sb.id FROM sa JOIN sb ON sa.id = sb.id AND sa.x = (SELECT max(x) FROM sc)",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("2"), b("2")]]);
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT sa.id, sb.id FROM sa LEFT JOIN sb ON sa.id = sb.id AND sa.x = (SELECT max(x) FROM sc) ORDER BY sa.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("1"), None], vec![b("2"), b("2")]]);

    // m3: an integer literal against NUMERIC / DOUBLE PRECISION, either
    // side of `=`, INNER and LEFT (the LEFT keeps the term in the ON).
    wire_setup(
        &mut h,
        &mut c,
        "CREATE TABLE pa (id INT PRIMARY KEY, pn NUMERIC(10, 2), pd DOUBLE PRECISION)",
    )
    .await;
    wire_setup(&mut h, &mut c, "INSERT INTO pa VALUES (1, 5.00, 5.0), (2, 7.50, 7.5)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE pb (id INT PRIMARY KEY)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO pb VALUES (1), (2)").await;
    for term in ["5 = pa.pn", "pa.pn = 5", "5 = pa.pd", "pa.pd = 5"] {
        let sql = format!("SELECT pa.id, pb.id FROM pa JOIN pb ON pa.id = pb.id AND {term}");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(data_rows(&out), vec![vec![b("1"), b("1")]], "`{sql}`");
        let sql = format!("SELECT pa.id, pb.id FROM pa LEFT JOIN pb ON pa.id = pb.id AND {term} ORDER BY pa.id");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(
            data_rows(&out),
            vec![vec![b("1"), b("1")], vec![b("2"), None]],
            "`{sql}`"
        );
    }

    // m5: a missing target table is the table's error, whatever the SET
    // spelling — never an unknown column.
    for sql in [
        "INSERT INTO nosuch VALUES (1, 'z') ON CONFLICT (id) DO UPDATE SET v = v + 1",
        "INSERT INTO nosuch VALUES (1, 'z') ON CONFLICT (id) DO UPDATE SET v = nosuch.v + 1",
        "UPDATE nosuch SET v = v + 1 WHERE id = 1",
        "UPDATE nosuch SET v = nosuch.v + 1 WHERE id = 1",
    ] {
        assert_wire_sqlstate(&mut h, &mut c, sql, "42P01").await;
    }

    // m6: arithmetic on a TEXT column is 42883 at plan time — for a missing
    // row too — and the numeric fast path keeps answering.
    assert_wire_sqlstate(&mut h, &mut c, "UPDATE t SET v = v + 1 WHERE id = 99", "42883").await;
    assert_wire_sqlstate(&mut h, &mut c, "UPDATE t SET v = v + 1 WHERE id = 1", "42883").await;
    let out = wire_query(&mut h, &mut c, "SELECT v FROM t ORDER BY id").await;
    assert_eq!(data_rows(&out), vec![vec![b("a")], vec![b("b")]], "rows untouched");
    wire_setup(&mut h, &mut c, "CREATE TABLE n (id INT PRIMARY KEY, k INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO n VALUES (1, 5)").await;
    let out = wire_query(&mut h, &mut c, "UPDATE n SET k = k + 1 WHERE id = 99").await;
    assert_eq!(command_tags(&out), vec!["UPDATE 0".to_string()]);
    let out = wire_query(&mut h, &mut c, "UPDATE n SET k = k + 1 WHERE id = 1").await;
    assert_eq!(command_tags(&out), vec!["UPDATE 1".to_string()]);
    let out = wire_query(&mut h, &mut c, "SELECT k FROM n").await;
    assert_eq!(data_rows(&out), vec![vec![b("6")]]);

    // A bare name one derived entry carries twice is ambiguous.
    assert_wire_sqlstate(
        &mut h,
        &mut c,
        "SELECT id FROM (SELECT a.id, b.id FROM t a JOIN t b ON a.id = b.id) s",
        "42702",
    )
    .await;
}

// ---- GH#29 (candidate 6) ----
//
// (BLOCKER) `NATURAL JOIN` — INNER, LEFT, RIGHT, FULL — and `JOIN … USING (c)`
// are equi-joins over the wire, not cartesian products. (m4) An `=` ON term no
// key binder can bind is re-evaluated, never swallowed — including by the index
// nested loop, which used to take the FIRST equality of an `AND` chain and drop
// the rest. (m5) A residual ON term under an OUTER join is evaluated inside the
// join, so the NULL-extended rows survive. (m1) A CORRELATED scalar subquery in
// an ON term is 0A000, never a silent NULL.

/// Simple protocol, value assertions throughout.
#[tokio::test]
async fn gh29_c6_natural_and_using_joins_declined_terms_and_outer_residuals() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    let b = |s: &str| Some(s.as_bytes().to_vec());

    // Two inputs whose ids overlap in exactly ONE row: a cartesian product is
    // 4 rows, the join is 1.
    wire_setup(&mut h, &mut c, "CREATE TABLE na (id INT PRIMARY KEY, a INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO na VALUES (1, 10), (2, 20)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE nb (id INT PRIMARY KEY, b INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO nb VALUES (1, 100), (3, 300)").await;

    for join in ["NATURAL JOIN nb", "JOIN nb USING (id)"] {
        let sql = format!("SELECT na.id, na.a, nb.b FROM na {join}");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(data_rows(&out), vec![vec![b("1"), b("10"), b("100")]], "`{sql}`");
    }
    for join in ["NATURAL LEFT JOIN nb", "LEFT JOIN nb USING (id)"] {
        let sql = format!("SELECT na.id, na.a, nb.b FROM na {join}");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        let mut rows = data_rows(&out);
        rows.sort();
        assert_eq!(
            rows,
            vec![vec![b("1"), b("10"), b("100")], vec![b("2"), b("20"), None]],
            "`{sql}`"
        );
    }
    for join in ["NATURAL RIGHT JOIN nb", "RIGHT JOIN nb USING (id)"] {
        let sql = format!("SELECT na.id, na.a, nb.b FROM na {join}");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        let mut rows = data_rows(&out);
        rows.sort();
        assert_eq!(
            rows,
            vec![vec![None, None, b("300")], vec![b("1"), b("10"), b("100")]],
            "`{sql}`"
        );
    }
    for join in ["NATURAL FULL JOIN nb", "FULL JOIN nb USING (id)"] {
        let sql = format!("SELECT na.id, na.a, nb.b FROM na {join}");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        let mut rows = data_rows(&out);
        rows.sort();
        assert_eq!(
            rows,
            vec![
                vec![None, None, b("300")],
                vec![b("1"), b("10"), b("100")],
                vec![b("2"), b("20"), None],
            ],
            "`{sql}`"
        );
    }
    // `SELECT *` still emits the join column once per side (PostgreSQL merges
    // it — pre-existing and orthogonal), so pin the ROW COUNT, which is what
    // the cartesian product got wrong.
    let out = wire_query(&mut h, &mut c, "SELECT * FROM na NATURAL JOIN nb").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out).len(), 1, "SELECT * FROM na NATURAL JOIN nb");
    let out = wire_query(&mut h, &mut c, "SELECT * FROM na JOIN nb USING (id)").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out).len(), 1, "SELECT * FROM na JOIN nb USING (id)");
    // A USING column a side does not carry is 42703, never a silent cross join.
    assert_wire_sqlstate(&mut h, &mut c, "SELECT * FROM na JOIN nb USING (nosuch)", "42703").await;
    assert_wire_sqlstate(&mut h, &mut c, "SELECT * FROM na JOIN nb USING (a)", "42703").await;

    // m5: the residual is checked INSIDE the outer join. A post-join filter
    // dropped every NULL-extended row — this LEFT JOIN returned nothing.
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT na.id, nb.id FROM na LEFT JOIN nb ON na.id = nb.id AND nb.b > 1000 ORDER BY na.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("1"), None], vec![b("2"), None]]);
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT na.id, nb.id FROM na LEFT JOIN nb ON na.id = nb.id AND nb.b > 10 ORDER BY na.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("1"), b("1")], vec![b("2"), None]]);
    // INNER keeps the post-join filter, and it is still exactly equivalent.
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT na.id, nb.id FROM na JOIN nb ON na.id = nb.id AND nb.b > 1000",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert!(data_rows(&out).is_empty());

    // m4: a term the index nested loop used to drop.
    wire_setup(&mut h, &mut c, "CREATE TABLE sa (id INT PRIMARY KEY, x INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO sa VALUES (1, 10), (2, 20)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE sb (id INT PRIMARY KEY, x INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO sb VALUES (1, 20), (2, 10)").await;
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT sa.id, sb.id FROM sa JOIN sb ON sa.id = sb.id AND sa.x = 20",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("2"), b("2")]]);
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT sa.id, sb.id FROM sa LEFT JOIN sb ON sa.id = sb.id AND sa.x = 20 ORDER BY sa.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("1"), None], vec![b("2"), b("2")]]);
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT sa.id, sb.id FROM sa JOIN sb ON sa.id = sb.id AND sa.x = sb.x",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert!(data_rows(&out).is_empty(), "the second equality must not be dropped");

    // m1: a CORRELATED scalar subquery in an ON term is 0A000, never NULL.
    wire_setup(&mut h, &mut c, "CREATE TABLE cc (k INT, x INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO cc VALUES (1, 10), (2, 99)").await;
    assert_wire_sqlstate(
        &mut h,
        &mut c,
        "SELECT sa.id, sb.id FROM sa LEFT JOIN sb ON sa.id = sb.id AND sa.x = (SELECT max(x) FROM cc WHERE cc.k = sa.id)",
        "0A000",
    )
    .await;
    // …while the UNCORRELATED spelling still answers.
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT sa.id, sb.id FROM sa LEFT JOIN sb ON sa.id = sb.id AND sa.x = (SELECT min(x) FROM cc) ORDER BY sa.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("1"), b("1")], vec![b("2"), None]]);
}

// ---- GH#29 (candidate 7) ----
//
// (M1) A `$n` inside a join's ON residual EVALUATES over the wire's EXTENDED
// protocol — Parse / Bind with a real value / Execute — instead of failing
// with `Parameter $1 not provided`. (M2) CHAINED `NATURAL JOIN` and
// `JOIN … USING` (three and four tables) are equi joins, not cartesian
// products, over the wire too. (M5) Only a genuinely CORRELATED scalar
// subquery in an ON clause is 0A000; every other subquery failure keeps its
// own message and SQLSTATE. (n4 is pinned as a unit test on the MySQL
// classifier, which is where that mapping lives.)

/// Extended protocol, real bind values, value assertions.
#[tokio::test]
async fn gh29_c7_a_parameter_in_a_join_residual_evaluates_over_the_extended_protocol() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    db.execute("CREATE TABLE pa (id INT PRIMARY KEY, a INT)").expect("pa");
    db.execute("INSERT INTO pa VALUES (1, 10), (2, 20)").expect("seed pa");
    db.execute("CREATE TABLE pb (id INT PRIMARY KEY, k INT)").expect("pb");
    db.execute("INSERT INTO pb VALUES (1, 7), (2, 9)").expect("seed pb");

    let b = |s: &str| Some(s.as_bytes().to_vec());
    let mut portal = 0;
    // (sql, expected rows SORTED) — each with ONE int4 parameter bound to 7.
    // Sorted rather than ORDER BY: the NULL-extended rows would otherwise pin
    // this engine's NULLS FIRST/LAST choice, which is not what is under test.
    let cases: Vec<(&str, Vec<Vec<Option<Vec<u8>>>>)> = vec![
        (
            "SELECT pa.id, pb.id FROM pa JOIN pb ON pa.id = pb.id AND pb.k = $1",
            vec![vec![b("1"), b("1")]],
        ),
        (
            "SELECT pa.id, pb.id FROM pa LEFT JOIN pb ON pa.id = pb.id AND pb.k = $1",
            vec![vec![b("1"), b("1")], vec![b("2"), None]],
        ),
        (
            "SELECT pa.id, pb.id FROM pa RIGHT JOIN pb ON pa.id = pb.id AND pb.k = $1",
            vec![vec![None, b("2")], vec![b("1"), b("1")]],
        ),
        (
            "SELECT pa.id, pb.id FROM pa FULL JOIN pb ON pa.id = pb.id AND pb.k = $1",
            vec![vec![None, b("2")], vec![b("1"), b("1")], vec![b("2"), None]],
        ),
        (
            "SELECT pa.id, pa.a FROM pa NATURAL JOIN pb WHERE pb.k = $1",
            vec![vec![b("1"), b("10")]],
        ),
        (
            "SELECT pa.id, pa.a FROM pa JOIN pb USING (id) WHERE pb.k = $1",
            vec![vec![b("1"), b("10")]],
        ),
    ];
    for (sql, expected) in cases {
        portal += 1;
        let statement = format!("c7s{portal}");
        let name = format!("c7p{portal}");
        handler
            .handle_parse_extended(statement.clone(), sql.to_string(), vec![23])
            .await
            .unwrap_or_else(|e| panic!("parse `{sql}`: {e}"));
        handler
            .handle_bind_extended(name.clone(), statement, vec![0], vec![Some(b"7".to_vec())], vec![])
            .await
            .unwrap_or_else(|e| panic!("bind `{sql}`: {e}"));
        handler
            .handle_execute_extended(name, 0)
            .await
            .unwrap_or_else(|e| panic!("`{sql}` must EVALUATE the bound `$1`, not refuse it: {e}"));
        let out = drain(&mut client).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        let mut rows = data_rows(&out);
        rows.sort();
        assert_eq!(rows, expected, "`{sql}`");
    }

    // Simple-protocol control: the same statements with the literal spelled
    // out answer identically.
    let out = wire_query(
        &mut handler,
        &mut client,
        "SELECT pa.id, pb.id FROM pa LEFT JOIN pb ON pa.id = pb.id AND pb.k = 7 ORDER BY pa.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("1"), b("1")], vec![b("2"), None]]);
}

/// Chained NATURAL / USING joins over the wire, and the diagnostics.
#[tokio::test]
async fn gh29_c7_chained_natural_and_using_joins_and_the_subquery_diagnostics() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    let b = |s: &str| Some(s.as_bytes().to_vec());

    wire_setup(&mut h, &mut c, "CREATE TABLE c1 (id INT PRIMARY KEY, a INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO c1 VALUES (1, 10), (2, 20)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE c2 (id INT PRIMARY KEY, bb INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO c2 VALUES (1, 100), (3, 300)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE c3 (id INT PRIMARY KEY, cc INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO c3 VALUES (1, 1000), (2, 2000)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE c4 (id INT PRIMARY KEY, dd INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO c4 VALUES (1, 10000), (2, 20000)").await;

    // Three tables, INNER: a cartesian product is 8 rows, the join is 1.
    for join in [
        "c1 NATURAL JOIN c2 NATURAL JOIN c3",
        "c1 JOIN c2 USING (id) JOIN c3 USING (id)",
    ] {
        let sql = format!("SELECT c1.id, c1.a, c2.bb, c3.cc FROM {join}");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(
            data_rows(&out),
            vec![vec![b("1"), b("10"), b("100"), b("1000")]],
            "`{sql}`"
        );
    }
    // Three tables, LEFT.
    for join in [
        "c1 NATURAL LEFT JOIN c2 NATURAL LEFT JOIN c3",
        "c1 LEFT JOIN c2 USING (id) LEFT JOIN c3 USING (id)",
    ] {
        let sql = format!("SELECT c1.id, c1.a, c2.bb, c3.cc FROM {join} ORDER BY c1.id");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(
            data_rows(&out),
            vec![
                vec![b("1"), b("10"), b("100"), b("1000")],
                vec![b("2"), b("20"), None, b("2000")],
            ],
            "`{sql}`"
        );
    }
    // Four tables.
    for join in [
        "c1 NATURAL JOIN c2 NATURAL JOIN c3 NATURAL JOIN c4",
        "c1 JOIN c2 USING (id) JOIN c3 USING (id) JOIN c4 USING (id)",
    ] {
        let sql = format!("SELECT c1.id, c2.bb, c3.cc, c4.dd FROM {join}");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(
            data_rows(&out),
            vec![vec![b("1"), b("100"), b("1000"), b("10000")]],
            "`{sql}`"
        );
    }
    // `SELECT *` keeps the un-merged arity out of the contract: ROW COUNT only.
    let out = wire_query(&mut h, &mut c, "SELECT * FROM c1 NATURAL JOIN c2 NATURAL JOIN c3").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out).len(), 1, "three-table chain is not a cartesian product");

    // M2b: a half-qualified ON term is never pushed out of the join.
    let out = wire_query(&mut h, &mut c, "SELECT c1.id, c3.cc FROM c1 JOIN c3 ON a = c3.cc").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert!(
        data_rows(&out).is_empty(),
        "c1.a is 10/20 and c3.cc is 1000/2000: the term must still be applied"
    );

    // M5: only a genuine correlation is 0A000.
    wire_setup(&mut h, &mut c, "CREATE TABLE mc (k INT, x INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO mc VALUES (1, 10), (2, 99)").await;
    assert_wire_sqlstate(
        &mut h,
        &mut c,
        "SELECT c1.id, c3.id FROM c1 LEFT JOIN c3 ON c1.id = c3.id AND c1.a = (SELECT max(x) FROM mc WHERE mc.k = c1.id)",
        "0A000",
    )
    .await;
    // …while an UNCORRELATED subquery that fails keeps its own diagnostic.
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT c1.id, c3.id FROM c1 LEFT JOIN c3 ON c1.id = c3.id AND c1.a = (SELECT max(x) / 0 FROM mc)",
    )
    .await;
    assert!(
        !sqlstates(&out).is_empty() && !sqlstates(&out).contains(&"0A000".to_string()),
        "a division by zero is not a missing feature: {:?}",
        sqlstates(&out)
    );
    // …and the UNCORRELATED spelling still answers.
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT c1.id, c3.id FROM c1 LEFT JOIN c3 ON c1.id = c3.id AND c1.a = (SELECT min(x) FROM mc) ORDER BY c1.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("1"), b("1")], vec![b("2"), None]]);
}

// ---- GH#29 (candidate 8) ----
//
// (m2) A `$n` really inside the ON clause of a join whose left input is a
// NATURAL / USING lowering is evaluated over the EXTENDED protocol (Parse /
// Bind with a real value / Execute); a parameter in a WHERE clause never
// reached the join evaluator. (m4) A self-contained subquery over a
// SCHEMA-QUALIFIED relation keeps its own SQLSTATE instead of being reported
// as correlated.
//
// Candidate 10 removed this block's M1 pin with the qualification design it
// tested: the generated operands are bare again, so a chain keys on the
// LEFTMOST contributor.

/// m2 over the wire: a bound `$1` inside the ON clause of a join stacked on a
/// NATURAL / USING lowering, through Parse / Bind / Execute.
#[tokio::test]
async fn gh29_c8_a_parameter_in_the_on_clause_above_a_natural_join_evaluates_over_the_extended_protocol() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    db.execute("CREATE TABLE c1 (id INT PRIMARY KEY, a INT)").expect("c1");
    db.execute("INSERT INTO c1 VALUES (1, 10), (2, 20)").expect("seed c1");
    db.execute("CREATE TABLE c2 (id INT PRIMARY KEY, bb INT)").expect("c2");
    db.execute("INSERT INTO c2 VALUES (1, 100), (3, 300)").expect("seed c2");
    db.execute("CREATE TABLE c3 (id INT PRIMARY KEY, cc INT)").expect("c3");
    db.execute("INSERT INTO c3 VALUES (1, 1000), (2, 2000)")
        .expect("seed c3");

    let b = |s: &str| Some(s.as_bytes().to_vec());
    let mut portal = 0;
    // (sql, bound value, expected rows SORTED). `c1 NATURAL JOIN c2` is ONE
    // row (id = 1); the parameter then decides rows INSIDE the third join, so
    // the two bound values must give different answers.
    let mut cases: Vec<(String, &str, Vec<Vec<Option<Vec<u8>>>>)> = Vec::new();
    for chain in ["c1 NATURAL JOIN c2", "c1 JOIN c2 USING (id)"] {
        cases.push((
            format!("SELECT c1.id, c3.cc FROM {chain} JOIN c3 ON c3.id = c1.id AND c3.cc = $1"),
            "1000",
            vec![vec![b("1"), b("1000")]],
        ));
        cases.push((
            format!("SELECT c1.id, c3.cc FROM {chain} JOIN c3 ON c3.id = c1.id AND c3.cc = $1"),
            "2000",
            vec![],
        ));
        cases.push((
            format!("SELECT c1.id, c3.cc FROM {chain} LEFT JOIN c3 ON c3.id = c1.id AND c3.cc = $1"),
            "1000",
            vec![vec![b("1"), b("1000")]],
        ));
        cases.push((
            format!("SELECT c1.id, c3.cc FROM {chain} LEFT JOIN c3 ON c3.id = c1.id AND c3.cc = $1"),
            "2000",
            vec![vec![b("1"), None]],
        ));
        cases.push((
            format!("SELECT c1.id, c3.cc FROM {chain} RIGHT JOIN c3 ON c3.id = c1.id AND c3.cc = $1"),
            "1000",
            vec![vec![None, b("2000")], vec![b("1"), b("1000")]],
        ));
        cases.push((
            format!("SELECT c1.id, c3.cc FROM {chain} FULL JOIN c3 ON c3.id = c1.id AND c3.cc = $1"),
            "2000",
            vec![vec![None, b("1000")], vec![None, b("2000")], vec![b("1"), None]],
        ));
    }
    for (sql, bound, expected) in cases {
        portal += 1;
        let statement = format!("c8s{portal}");
        let name = format!("c8p{portal}");
        handler
            .handle_parse_extended(statement.clone(), sql.clone(), vec![23])
            .await
            .unwrap_or_else(|e| panic!("parse `{sql}`: {e}"));
        handler
            .handle_bind_extended(
                name.clone(),
                statement,
                vec![0],
                vec![Some(bound.as_bytes().to_vec())],
                vec![],
            )
            .await
            .unwrap_or_else(|e| panic!("bind `{sql}`: {e}"));
        handler
            .handle_execute_extended(name, 0)
            .await
            .unwrap_or_else(|e| panic!("`{sql}` (${{1}} = {bound}) must EVALUATE the bound value: {e}"));
        let out = drain(&mut client).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        let mut rows = data_rows(&out);
        rows.sort();
        assert_eq!(rows, expected, "`{sql}` with $1 = {bound}");
    }

    // Simple-protocol control: the literal spelling answers identically.
    let out = wire_query(
        &mut handler,
        &mut client,
        "SELECT c1.id, c3.cc FROM c1 NATURAL JOIN c2 LEFT JOIN c3 ON c3.id = c1.id AND c3.cc = 2000",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("1"), None]]);
}

/// m4 over the wire: a self-contained subquery over a schema-qualified
/// relation is not a correlation, and a real one still is.
#[tokio::test]
async fn gh29_c8_a_subquery_over_a_schema_qualified_relation_keeps_its_own_sqlstate() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    let b = |s: &str| Some(s.as_bytes().to_vec());

    wire_setup(&mut h, &mut c, "CREATE SCHEMA an").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE qa (id INT PRIMARY KEY, x INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO qa VALUES (1, 10), (2, 20)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE qb (id INT PRIMARY KEY)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO qb VALUES (1), (2)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE an.mc (k INT, x INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO an.mc VALUES (1, 10), (2, 99)").await;

    // The scan's key is `an.mc`; the qualifier inside the subquery is `mc`.
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT qa.id, qb.id FROM qa LEFT JOIN qb ON qa.id = qb.id \
         AND qa.x = (SELECT min(x) FROM an.mc WHERE mc.k = 1) ORDER BY qa.id",
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("1"), b("1")], vec![b("2"), None]]);

    // A failure inside it keeps its own diagnostic, never the 0A000.
    let out = wire_query(
        &mut h,
        &mut c,
        "SELECT qa.id, qb.id FROM qa LEFT JOIN qb ON qa.id = qb.id \
         AND qa.x = (SELECT max(x) / 0 FROM an.mc WHERE mc.k = 1)",
    )
    .await;
    assert!(
        !sqlstates(&out).is_empty() && !sqlstates(&out).contains(&"0A000".to_string()),
        "a division by zero in a self-contained subquery is not a missing feature: {:?}",
        sqlstates(&out)
    );

    // …and a genuine correlation over the SAME relation is still 0A000.
    assert_wire_sqlstate(
        &mut h,
        &mut c,
        "SELECT qa.id, qb.id FROM qa LEFT JOIN qb ON qa.id = qb.id \
         AND qa.x = (SELECT max(x) FROM an.mc WHERE mc.k = qa.id)",
        "0A000",
    )
    .await;
}

// ---- GH#29 (candidate 10) ----
//
// The planner emits BOTH operands of a `NATURAL` / `USING` term UNQUALIFIED
// again; the equi join comes from the key binder's natural-order rule for an
// all-unqualified `=` term, not from a qualifier. (P3) A `NATURAL` / `USING`
// join whose SIDE is a CTE, view or derived table over another one RETURNS
// ROWS over the wire, including the `SELECT *` spelling — the one shape the
// removed design answered `42702` for. Candidate 11 (M1) took the WRITTEN
// `j.id`; candidate 12 (M1) took `j.*` as well — v4.31.1 answers both, so
// refusing either was a regression against the shipped release.

/// P3 over the wire, simple protocol, value-asserted.
#[tokio::test]
async fn gh29_c10_a_natural_join_over_a_cte_view_or_derived_table_returns_rows() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    let b = |s: &str| Some(s.as_bytes().to_vec());

    // z1 ⋈ z2 = {2, 4}; z3 = {1, 2, 3}. One row INNER, two LEFT, three RIGHT,
    // four FULL — and six for a cartesian product.
    wire_setup(&mut h, &mut c, "CREATE TABLE z1 (id INT PRIMARY KEY, aa INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO z1 VALUES (1, 11), (2, 22), (4, 44)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE z2 (id INT PRIMARY KEY, bb INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO z2 VALUES (2, 222), (3, 333), (4, 444)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE z3 (id INT PRIMARY KEY, cc INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO z3 VALUES (1, 1111), (2, 2222), (3, 3333)").await;
    wire_setup(&mut h, &mut c, "CREATE VIEW zn AS SELECT * FROM z1 NATURAL JOIN z2").await;
    wire_setup(&mut h, &mut c, "CREATE VIEW zu AS SELECT * FROM z1 JOIN z2 USING (id)").await;

    let sides: [(&str, &str, &str); 6] = [
        ("derived/NATURAL", "", "(SELECT * FROM z1 NATURAL JOIN z2) j"),
        ("derived/USING", "", "(SELECT * FROM z1 JOIN z2 USING (id)) j"),
        ("view/NATURAL", "", "zn j"),
        ("view/USING", "", "zu j"),
        ("cte/NATURAL", "WITH j AS (SELECT * FROM z1 NATURAL JOIN z2) ", "j"),
        ("cte/USING", "WITH j AS (SELECT * FROM z1 JOIN z2 USING (id)) ", "j"),
    ];
    let inner = vec![vec![b("22"), b("222"), b("2"), b("2222")]];
    let left = vec![
        vec![b("22"), b("222"), b("2"), b("2222")],
        vec![b("44"), b("444"), None, None],
    ];
    // In SORTED order (the assertion sorts the wire rows rather than relying on
    // an ORDER BY over a column the outer joins NULL-extend).
    let right = vec![
        vec![None, None, b("1"), b("1111")],
        vec![None, None, b("3"), b("3333")],
        vec![b("22"), b("222"), b("2"), b("2222")],
    ];
    let full = vec![
        vec![None, None, b("1"), b("1111")],
        vec![None, None, b("3"), b("3333")],
        vec![b("22"), b("222"), b("2"), b("2222")],
        vec![b("44"), b("444"), None, None],
    ];

    for (label, prefix, side) in sides {
        for (kind, expected) in [("", &inner), ("LEFT ", &left), ("RIGHT ", &right), ("FULL ", &full)] {
            for join in [format!("NATURAL {kind}JOIN z3"), format!("{kind}JOIN z3 USING (id)")] {
                let sql = format!("{prefix}SELECT j.aa, j.bb, z3.id, z3.cc FROM {side} {join}");
                let out = wire_query(&mut h, &mut c, &sql).await;
                assert!(sqlstates(&out).is_empty(), "[{label}] `{sql}`: {:?}", sqlstates(&out));
                let mut got = data_rows(&out);
                got.sort();
                assert_eq!(&got, expected, "[{label}] `{sql}`");
            }
        }
        // The `SELECT *` spelling: ROW COUNT only, so the un-merged output
        // arity is never frozen as a contract.
        for join in ["NATURAL JOIN z3", "JOIN z3 USING (id)"] {
            let sql = format!("{prefix}SELECT * FROM {side} {join}");
            let out = wire_query(&mut h, &mut c, &sql).await;
            assert!(sqlstates(&out).is_empty(), "[{label}] `{sql}`: {:?}", sqlstates(&out));
            assert_eq!(data_rows(&out).len(), 1, "[{label}] `{sql}` is not a cartesian product");
        }
    }

    // `j.*` over such a side RESOLVES (candidate 12, M1): it expands to the
    // entry's own columns, duplicates included, exactly as the bare `*` does.
    // Candidates 10 and 11 refused it 42702; v4.31.1 answers it with the
    // un-merged pair, which is the same arity the bare `*` gives here.
    // PostgreSQL returns THREE columns rather than four, because it merges the
    // shared output column and we do not (sprinter 781f55ba534d) — that
    // deviation is stated, not closed.
    let sql = "SELECT j.* FROM (SELECT * FROM z1 NATURAL JOIN z2) j ORDER BY j.aa";
    let out = wire_query(&mut h, &mut c, sql).await;
    assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
    assert_eq!(
        data_rows(&out),
        vec![
            vec![b("2"), b("22"), b("2"), b("222")],
            vec![b("4"), b("44"), b("4"), b("444")],
        ],
        "`{sql}`"
    );
    assert_eq!(
        row_description_names(&out),
        vec!["id".to_string(), "aa".to_string(), "id".to_string(), "bb".to_string()],
        "`{sql}`"
    );
}

// ---- GH#29 (candidate 11) ----
//
// (M1) A QUALIFIED reference to a `NATURAL`/`USING` side that carries the
// shared name twice returns the row over the wire, exactly as v4.31.1 does.
// Candidate 10 refused it `42702` — a REGRESSION against the shipped release,
// because the duplicate is an artifact of OUR un-merged output (sprinter
// 781f55ba534d), not two columns the author named. The refusal now turns on
// the sub-select's select LIST: written out, it stays `42702`.
// (M2) A reference QUALIFIED by a relation the FROM chain names TWICE is
// `42712`, PostgreSQL's own message for that FROM clause.

/// M1 over the wire, simple protocol, value-asserted: `j.id` over a CTE, a
/// view and a derived table whose body is a `NATURAL` / `USING` join, with and
/// without a further join — plus the WRITTEN-OUT control that still refuses.
#[tokio::test]
async fn gh29_c11_a_qualified_reference_to_a_wildcard_expanded_join_side_returns_the_row() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    let b = |s: &str| Some(s.as_bytes().to_vec());

    // q1 ⋈ q2 = {2, 4}; q3 = {1, 2, 3}, so the further join keeps id = 2 only.
    wire_setup(&mut h, &mut c, "CREATE TABLE q1 (id INT PRIMARY KEY, aa INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO q1 VALUES (1, 11), (2, 22), (4, 44)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE q2 (id INT PRIMARY KEY, bb INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO q2 VALUES (2, 222), (3, 333), (4, 444)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE q3 (id INT PRIMARY KEY, cc INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO q3 VALUES (1, 1111), (2, 2222), (3, 3333)").await;
    wire_setup(&mut h, &mut c, "CREATE VIEW qn AS SELECT * FROM q1 NATURAL JOIN q2").await;
    wire_setup(&mut h, &mut c, "CREATE VIEW qu AS SELECT * FROM q1 JOIN q2 USING (id)").await;

    // (label, WITH prefix, FROM side, qualifier written)
    let sides: [(&str, &str, &str, &str); 8] = [
        ("derived/NATURAL", "", "(SELECT * FROM q1 NATURAL JOIN q2) j", "j"),
        ("derived/USING", "", "(SELECT * FROM q1 JOIN q2 USING (id)) j", "j"),
        ("view/NATURAL aliased", "", "qn v", "v"),
        ("view/USING aliased", "", "qu v", "v"),
        ("view/NATURAL bare", "", "qn", "qn"),
        ("view/USING bare", "", "qu", "qu"),
        ("cte/NATURAL", "WITH j AS (SELECT * FROM q1 NATURAL JOIN q2) ", "j", "j"),
        (
            "cte/USING",
            "WITH j AS (SELECT * FROM q1 JOIN q2 USING (id)) ",
            "j",
            "j",
        ),
    ];

    for (label, prefix, side, q) in sides {
        // No further join: the plainest spelling of the regression.
        let sql = format!("{prefix}SELECT {q}.id, {q}.aa, {q}.bb FROM {side} ORDER BY {q}.aa");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "[{label}] `{sql}`: {:?}", sqlstates(&out));
        assert_eq!(
            data_rows(&out),
            vec![vec![b("2"), b("22"), b("222")], vec![b("4"), b("44"), b("444")],],
            "[{label}] `{sql}`"
        );
        assert_eq!(
            row_description_names(&out),
            vec!["id".to_string(), "aa".to_string(), "bb".to_string()],
            "[{label}] `{sql}`"
        );

        // …the BARE spelling of the same doubled name…
        let sql = format!("{prefix}SELECT id, aa, bb FROM {side} ORDER BY aa");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "[{label}] `{sql}`: {:?}", sqlstates(&out));
        assert_eq!(
            data_rows(&out),
            vec![vec![b("2"), b("22"), b("222")], vec![b("4"), b("44"), b("444")],],
            "[{label}] `{sql}`"
        );

        // …and with a further join, the evidence statement's own shape.
        for join in ["NATURAL JOIN q3", "JOIN q3 USING (id)"] {
            let sql = format!("{prefix}SELECT {q}.id, {q}.aa, q3.cc FROM {side} {join}");
            let out = wire_query(&mut h, &mut c, &sql).await;
            assert!(sqlstates(&out).is_empty(), "[{label}] `{sql}`: {:?}", sqlstates(&out));
            assert_eq!(
                data_rows(&out),
                vec![vec![b("2"), b("22"), b("2222")]],
                "[{label}] `{sql}`"
            );
        }
    }

    // CONTROL: a WRITTEN-OUT duplicate select list really does name two
    // different columns, and PostgreSQL refuses a reference to it too.
    let explicit = "(SELECT q1.id, q2.id, q1.aa, q2.bb FROM q1 JOIN q2 ON q1.id = q2.id) s";
    for sql in [
        format!("SELECT s.id FROM {explicit}"),
        format!("SELECT id FROM {explicit}"),
    ] {
        assert_wire_sqlstate(&mut h, &mut c, &sql, "42702").await;
    }
    // …and a name that list carries ONCE still resolves.
    let sql = format!("SELECT s.aa, s.bb FROM {explicit} ORDER BY s.aa");
    let out = wire_query(&mut h, &mut c, &sql).await;
    assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
    assert_eq!(data_rows(&out), vec![vec![b("22"), b("222")], vec![b("44"), b("444")]]);
}

/// M2 over the wire. A reference QUALIFIED by a relation the FROM chain names
/// TWICE is `42712 table name "q1" specified more than once` — PostgreSQL's
/// own message. v4.31.1 resolved it against the first `q1`. PostgreSQL refuses
/// the FROM clause itself whether or not anything names the repeated relation;
/// we refuse only the reference, so the unqualified statement still plans, and
/// it must still be the join rather than the tautology.
#[tokio::test]
async fn gh29_c11_a_reference_qualified_by_a_relation_named_twice_is_refused() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    let b = |s: &str| Some(s.as_bytes().to_vec());

    wire_setup(&mut h, &mut c, "CREATE TABLE p1 (id INT PRIMARY KEY, aa INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO p1 VALUES (1, 10), (2, 20)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE p2 (id INT PRIMARY KEY, bb INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO p2 VALUES (1, 100), (3, 300)").await;

    for sql in [
        "SELECT p1.id FROM p1 NATURAL JOIN p2 NATURAL JOIN p1",
        "SELECT p1.aa FROM p1 JOIN p2 USING (id) JOIN p1 USING (id)",
    ] {
        assert_wire_sqlstate(&mut h, &mut c, sql, "42712").await;
    }

    let out = wire_query(&mut h, &mut c, "SELECT p2.bb FROM p1 NATURAL JOIN p2 NATURAL JOIN p1").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(
        data_rows(&out),
        vec![vec![b("100")]],
        "naming neither `p1` still plans, and it is the join, not a tautology"
    );
}

// ---- GH#29 (candidate 12) ----
//
// (M1) `j.*` / `v.*` over a CTE, view or derived table whose body is a
// wildcard over a `NATURAL` / `USING` join RETURNS THE ROW over the wire, and
// (M2) so does every reference to a name a MATERIALIZED VIEW's stored schema
// repeats. Candidates 10 and 11 answered `42702` for these; v4.31.1 answers
// them, so the refusal was a REGRESSION against the shipped release.
// (M3) A select list MIXING a wildcard with written items keeps its `42702`:
// there the author really did name two different columns, and v4.31.1 errored
// too — turning that into a silent answer is the one direction that is never
// acceptable.

/// M1 over the wire, simple protocol, value- AND arity-asserted.
#[tokio::test]
async fn gh29_c12_a_qualified_wildcard_over_a_wildcard_expanded_side_returns_its_columns() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    let b = |s: &str| Some(s.as_bytes().to_vec());

    // w1 ⋈ w2 = {2, 4}: the entry is (id, aa, id, bb), the doubled name read
    // from the first slot.
    wire_setup(&mut h, &mut c, "CREATE TABLE w1 (id INT PRIMARY KEY, aa INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO w1 VALUES (1, 11), (2, 22), (4, 44)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE w2 (id INT PRIMARY KEY, bb INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO w2 VALUES (2, 222), (3, 333), (4, 444)").await;
    wire_setup(&mut h, &mut c, "CREATE VIEW wn AS SELECT * FROM w1 NATURAL JOIN w2").await;
    wire_setup(&mut h, &mut c, "CREATE VIEW wu AS SELECT * FROM w1 JOIN w2 USING (id)").await;

    // (label, WITH prefix, FROM side, qualifier written)
    let sides: [(&str, &str, &str, &str); 8] = [
        ("derived/NATURAL", "", "(SELECT * FROM w1 NATURAL JOIN w2) j", "j"),
        ("derived/USING", "", "(SELECT * FROM w1 JOIN w2 USING (id)) j", "j"),
        ("view/NATURAL aliased", "", "wn v", "v"),
        ("view/USING aliased", "", "wu v", "v"),
        ("view/NATURAL bare", "", "wn", "wn"),
        ("view/USING bare", "", "wu", "wu"),
        ("cte/NATURAL", "WITH j AS (SELECT * FROM w1 NATURAL JOIN w2) ", "j", "j"),
        (
            "cte/USING",
            "WITH j AS (SELECT * FROM w1 JOIN w2 USING (id)) ",
            "j",
            "j",
        ),
    ];

    for (label, prefix, side, q) in sides {
        let sql = format!("{prefix}SELECT {q}.* FROM {side} ORDER BY {q}.aa");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "[{label}] `{sql}`: {:?}", sqlstates(&out));
        assert_eq!(
            data_rows(&out),
            vec![
                vec![b("2"), b("22"), b("2"), b("222")],
                vec![b("4"), b("44"), b("4"), b("444")],
            ],
            "[{label}] `{sql}`"
        );
        assert_eq!(
            row_description_names(&out),
            vec!["id".to_string(), "aa".to_string(), "id".to_string(), "bb".to_string()],
            "[{label}] `{sql}` emits the entry's columns, duplicates included"
        );
    }

    // CONTROL: `s.*` over an AUTHOR-WRITTEN duplicate select list is still
    // 42702 over the wire.
    assert_wire_sqlstate(
        &mut h,
        &mut c,
        "SELECT s.* FROM (SELECT w1.id, w2.id, w1.aa, w2.bb FROM w1 JOIN w2 ON w1.id = w2.id) s",
        "42702",
    )
    .await;
}

/// M2 over the wire. A MATERIALIZED VIEW whose stored schema repeats a name —
/// because its body is a wildcard over a `NATURAL` / `USING` join — answers
/// `SELECT id`, `SELECT m.id`, `SELECT *` and `SELECT m.*`, as v4.31.1 does.
/// The duplicate is in the CATALOG: nothing at the reference site wrote it.
#[tokio::test]
async fn gh29_c12_a_materialized_view_with_a_doubled_stored_column_resolves_it() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    let b = |s: &str| Some(s.as_bytes().to_vec());

    wire_setup(&mut h, &mut c, "CREATE TABLE n1 (id INT PRIMARY KEY, aa INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO n1 VALUES (1, 11), (2, 22), (4, 44)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE n2 (id INT PRIMARY KEY, bb INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO n2 VALUES (2, 222), (3, 333), (4, 444)").await;
    wire_setup(
        &mut h,
        &mut c,
        "CREATE MATERIALIZED VIEW mvn AS SELECT * FROM n1 NATURAL JOIN n2",
    )
    .await;
    wire_setup(
        &mut h,
        &mut c,
        "CREATE MATERIALIZED VIEW mvu AS SELECT * FROM n1 JOIN n2 USING (id)",
    )
    .await;

    for mv in ["mvn", "mvu"] {
        for sql in [
            format!("SELECT id, bb FROM {mv} ORDER BY bb"),
            format!("SELECT {mv}.id, {mv}.bb FROM {mv} ORDER BY {mv}.bb"),
        ] {
            let out = wire_query(&mut h, &mut c, &sql).await;
            assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
            assert_eq!(
                data_rows(&out),
                vec![vec![b("2"), b("222")], vec![b("4"), b("444")]],
                "`{sql}`"
            );
        }
        // …and both wildcard spellings, which carry the stored arity.
        for sql in [
            format!("SELECT * FROM {mv} ORDER BY bb"),
            format!("SELECT {mv}.* FROM {mv} ORDER BY {mv}.bb"),
        ] {
            let out = wire_query(&mut h, &mut c, &sql).await;
            assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
            assert_eq!(
                data_rows(&out),
                vec![
                    vec![b("2"), b("22"), b("2"), b("222")],
                    vec![b("4"), b("44"), b("4"), b("444")],
                ],
                "`{sql}`"
            );
            assert_eq!(
                row_description_names(&out),
                vec!["id".to_string(), "aa".to_string(), "id".to_string(), "bb".to_string()],
                "`{sql}`"
            );
        }
        // A REFRESH still re-executes the stored plan.
        wire_setup(&mut h, &mut c, &format!("REFRESH MATERIALIZED VIEW {mv}")).await;
        let sql = format!("SELECT {mv}.id, {mv}.bb FROM {mv} ORDER BY {mv}.bb");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(
            data_rows(&out),
            vec![vec![b("2"), b("222")], vec![b("4"), b("444")]],
            "`{sql}` after REFRESH"
        );
    }
}

/// M3 over the wire. A select list that MIXES a wildcard with written items
/// keeps its `42702` for `s.id`, for the bare `id` and for `s.*`; a list that
/// is ENTIRELY wildcards resolves.
#[tokio::test]
async fn gh29_c12_a_select_list_mixing_a_wildcard_with_written_items_stays_ambiguous() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    let b = |s: &str| Some(s.as_bytes().to_vec());

    wire_setup(&mut h, &mut c, "CREATE TABLE x1 (id INT PRIMARY KEY, aa INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO x1 VALUES (1, 11), (2, 22), (4, 44)").await;
    wire_setup(&mut h, &mut c, "CREATE TABLE x2 (id INT PRIMARY KEY, bb INT)").await;
    wire_setup(&mut h, &mut c, "INSERT INTO x2 VALUES (2, 222), (3, 333), (4, 444)").await;

    let on = "FROM x1 JOIN x2 ON x1.id = x2.id";
    for body in [
        format!("SELECT *, x2.id {on}"),
        format!("SELECT x1.id, x2.id, * {on}"),
        format!("SELECT x1.*, x2.bb, x2.id {on}"),
    ] {
        for sql in [
            format!("SELECT s.id FROM ({body}) s"),
            format!("SELECT id FROM ({body}) s"),
            format!("SELECT s.* FROM ({body}) s"),
            format!("WITH s AS ({body}) SELECT s.id FROM s"),
        ] {
            assert_wire_sqlstate(&mut h, &mut c, &sql, "42702").await;
        }
        // A name the list carries ONCE still resolves.
        let sql = format!("SELECT s.aa, s.bb FROM ({body}) s ORDER BY s.aa");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(
            data_rows(&out),
            vec![vec![b("22"), b("222")], vec![b("44"), b("444")]],
            "`{sql}`"
        );
    }

    // CONTROL: entirely wildcards — one bare `*`, and two qualified ones.
    for side in [
        "(SELECT * FROM x1 NATURAL JOIN x2) s".to_string(),
        format!("(SELECT x1.*, x2.* {on}) s"),
    ] {
        let sql = format!("SELECT s.id, s.aa, s.bb FROM {side} ORDER BY s.aa");
        let out = wire_query(&mut h, &mut c, &sql).await;
        assert!(sqlstates(&out).is_empty(), "`{sql}`: {:?}", sqlstates(&out));
        assert_eq!(
            data_rows(&out),
            vec![vec![b("2"), b("22"), b("222")], vec![b("4"), b("44"), b("444")]],
            "`{sql}`"
        );
    }
}

// ---------------------------------------------------------------------------
// sprinter afed6c8e8d1d + 37a5968e7698 — the savepoint family over the wire.
// ---------------------------------------------------------------------------

/// `handle_execute_extended` must let the whole savepoint family through to the
/// engine, with PostgreSQL's command tags.
///
/// Before the fix the extended path forwarded these to
/// `EmbeddedDatabase::execute_params_for_session`, which refused them at
/// `src/lib.rs:18010` ("transaction control statements must go through the
/// session API") for every statement sent inside an open session transaction —
/// i.e. every savepoint a driver that binds server-side (Prisma nested
/// transactions, JDBC `Connection::setSavepoint`) has ever sent.
#[tokio::test]
async fn wire_extended_savepoint_family_is_reachable_inside_a_transaction() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;
    wire_setup(&mut h, &mut c, "INSERT INTO t VALUES (1, 'keep')").await;

    let out = wire_extended(&mut h, &mut c, "sp", "SAVEPOINT sp1", vec![], vec![]).await;
    assert_extended_ok(&out, "SAVEPOINT sp1");
    assert_eq!(
        command_tags(&out),
        vec!["SAVEPOINT".to_string()],
        "PostgreSQL tags a savepoint `SAVEPOINT`"
    );

    // A bound-parameter write after the savepoint, then undo it from the same
    // protocol.
    let ins = "INSERT INTO t (id, v) VALUES ($1, $2)";
    let out = wire_extended(
        &mut h,
        &mut c,
        "ins",
        ins,
        vec![23, 25],
        vec![Some(b"2".to_vec()), Some(b"discard".to_vec())],
    )
    .await;
    assert_extended_ok(&out, ins);

    let out = wire_extended(&mut h, &mut c, "rb", "ROLLBACK TO SAVEPOINT sp1", vec![], vec![]).await;
    assert_extended_ok(&out, "ROLLBACK TO SAVEPOINT sp1");
    assert_eq!(
        command_tags(&out),
        vec!["ROLLBACK".to_string()],
        "PostgreSQL tags `ROLLBACK TO SAVEPOINT n` as `ROLLBACK`"
    );

    let out = wire_extended(&mut h, &mut c, "rel", "RELEASE SAVEPOINT sp1", vec![], vec![]).await;
    assert_extended_ok(&out, "RELEASE SAVEPOINT sp1");
    assert_eq!(
        command_tags(&out),
        vec!["RELEASE".to_string()],
        "PostgreSQL tags a release `RELEASE`"
    );

    wire_setup(&mut h, &mut c, "COMMIT").await;
    assert_eq!(
        wire_ids(&mut h, &mut c).await,
        ids(&["1"]),
        "the post-savepoint bound-parameter insert must have been undone"
    );
}

/// A savepoint name that does not exist in the CURRENT transaction is
/// `3B001 invalid_savepoint_specification`, on both protocols.
///
/// Before the fix the message was `Savepoint 'nope' does not exist`, which
/// `sqlstate_for_query_execution_message` read as a generic "does not exist"
/// and reported as an undefined TABLE.
#[tokio::test]
async fn wire_unknown_savepoint_name_is_3b001() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut h, mut c) = test_handler(db);
    wire_setup(&mut h, &mut c, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;

    assert_wire_sqlstate(&mut h, &mut c, "ROLLBACK TO SAVEPOINT nope", "3B001").await;
    // The failed statement aborts the block (HDB-008), so reopen it before the
    // RELEASE half.
    wire_setup(&mut h, &mut c, "ROLLBACK").await;
    wire_setup(&mut h, &mut c, "BEGIN").await;
    assert_wire_sqlstate(&mut h, &mut c, "RELEASE SAVEPOINT nope", "3B001").await;
    wire_setup(&mut h, &mut c, "ROLLBACK").await;
}

/// A savepoint established on one connection must be invisible to another,
/// over the wire, with `3B001` rather than someone else's snapshot.
#[tokio::test]
async fn wire_savepoints_do_not_leak_between_connections() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut a, mut ca) = test_handler(Arc::clone(&db));
    let (mut b, mut cb) = test_handler(Arc::clone(&db));
    wire_setup(&mut a, &mut ca, "CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").await;

    wire_setup(&mut a, &mut ca, "BEGIN").await;
    wire_setup(&mut a, &mut ca, "INSERT INTO t VALUES (1, 'a')").await;
    wire_setup(&mut a, &mut ca, "SAVEPOINT sp_a").await;

    wire_setup(&mut b, &mut cb, "BEGIN").await;
    wire_setup(&mut b, &mut cb, "INSERT INTO t VALUES (2, 'b')").await;
    assert_wire_sqlstate(&mut b, &mut cb, "ROLLBACK TO SAVEPOINT sp_a", "3B001").await;
    wire_setup(&mut b, &mut cb, "ROLLBACK").await;

    wire_setup(&mut a, &mut ca, "COMMIT").await;
    assert_eq!(
        wire_ids(&mut a, &mut ca).await,
        ids(&["1"]),
        "A's row committed; B's was rolled back and never reachable from A's savepoint"
    );
}

// ---------------------------------------------------------------------------
// Spec R5.2: rows narrower than their schema, on the wire
// ---------------------------------------------------------------------------

/// [`drain`], with its buffer on the heap: `drain`'s 64 KiB array makes every
/// future that awaits it a large one.
async fn drain_on_heap(client: &mut DuplexStream) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 65536];
    loop {
        match tokio::time::timeout(std::time::Duration::from_millis(50), client.read(&mut buf)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => out.extend_from_slice(&buf[..n]),
            _ => break,
        }
    }
    out
}

/// `t` (id, v) and two rows, then a column with a missing value: no row holds it.
fn narrow_rows_db() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)")
        .expect("create");
    db.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')").expect("insert");
    db.execute("ALTER TABLE t ADD COLUMN x INT DEFAULT 5").expect("alter");
    db.execute("ALTER TABLE t ADD COLUMN y TEXT").expect("alter");
    db
}

fn narrow_row(id: &str, v: &str) -> Vec<Option<Vec<u8>>> {
    vec![
        Some(id.as_bytes().to_vec()),
        Some(v.as_bytes().to_vec()),
        Some(b"5".to_vec()),
        None,
    ]
}

/// The bounded point read used to send a DataRow of fewer fields than its
/// RowDescription, and the client lost the connection. Simple, extended and COPY.
#[tokio::test]
async fn a_row_older_than_a_column_reaches_every_wire_path_whole() {
    let db = narrow_rows_db();

    for sql in ["SELECT * FROM t WHERE id = 2", "SELECT id, v, x, y FROM t WHERE id = 2"] {
        let (mut handler, mut client) = test_handler(Arc::clone(&db));
        let out = wire_query(&mut handler, &mut client, sql).await;
        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
        assert_eq!(data_rows(&out), vec![narrow_row("2", "b")], "{sql}");

        let (mut handler, mut client) = test_handler(Arc::clone(&db));
        handler
            .handle_parse_extended("s1".into(), sql.into(), vec![])
            .await
            .expect("parse");
        handler
            .handle_bind_extended("p1".into(), "s1".into(), vec![], vec![], vec![])
            .await
            .expect("bind");
        handler.handle_execute_extended("p1".into(), 0).await.expect("execute");
        assert_eq!(
            data_rows(&drain_on_heap(&mut client).await),
            vec![narrow_row("2", "b")],
            "{sql}"
        );
    }

    // The scan, on both protocols.
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    let out = wire_query(&mut handler, &mut client, "SELECT * FROM t ORDER BY id").await;
    assert_eq!(data_rows(&out), vec![narrow_row("1", "a"), narrow_row("2", "b")]);

    // COPY TO: every field of the line, the missing value and the NULL marker.
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    let out = wire_query(&mut handler, &mut client, "COPY t TO STDOUT").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    let lines: Vec<String> = parse_messages(&out)
        .into_iter()
        .filter(|(ty, _)| *ty == b'd')
        .map(|(_, payload)| String::from_utf8(payload).expect("text"))
        .collect();
    assert_eq!(lines, vec!["1\ta\t5\t\\N\n".to_string(), "2\tb\t5\t\\N\n".to_string()]);

    // RETURNING, over a row read narrow.
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    let out = wire_query(
        &mut handler,
        &mut client,
        "UPDATE t SET v = 'u' WHERE id = 1 RETURNING *",
    )
    .await;
    assert_eq!(data_rows(&out), vec![narrow_row("1", "u")]);
}

/// A row whose field count differs from the row description is an error to the
/// client, never a DataRow of another width, on both encoders. The rows before it
/// stand, the session answers the next statement, and the refusal is counted.
#[tokio::test]
#[allow(clippy::expect_used)] // Test code: `expect` documents the failing step.
async fn a_datarow_never_disagrees_with_its_row_description() {
    use crate::{Column, DataType, Schema, Tuple, Value};
    let schema = Schema::new(vec![Column::new("a", DataType::Int4), Column::new("b", DataType::Int4)]);
    let fits = Tuple::new(vec![Value::Int4(1), Value::Int4(2)]);
    let narrow = Tuple::new(vec![Value::Int4(3)]);
    let wide = Tuple::new(vec![Value::Int4(4), Value::Int4(5), Value::Int4(6)]);
    let before = crate::storage::data_row_arity_refusals();

    for bad in [narrow, wide] {
        // Text: the direct encoder.
        let (mut handler, mut client) = test_handler(narrow_rows_db());
        let plan = super::codec::wire_plan(&schema, &[]);
        let refused = handler
            .send_data_rows_direct(&[fits.clone(), bad.clone(), fits.clone()], &plan)
            .await
            .expect_err("the mismatched row");
        assert_eq!(super::handler::sqlstate_for_error(&refused), "0A000", "{refused}");
        assert!(
            refused
                .to_string()
                .contains(crate::error::ROW_DESCRIPTION_MISMATCH_MARKER),
            "{refused}"
        );
        let sent = data_rows(&drain_on_heap(&mut client).await);
        assert_eq!(sent.len(), 1, "the row before it, and nothing else");
        assert_eq!(sent[0].len(), 2);

        // Binary: the per-row conversion path.
        let binary = super::codec::wire_plan(&schema, &[1]);
        assert!(!super::codec::all_text(&binary), "vacuity: a binary plan");
        let refused = handler
            .send_data_rows_with_formats(std::slice::from_ref(&bad), &binary)
            .await
            .expect_err("the mismatched row");
        assert_eq!(super::handler::sqlstate_for_error(&refused), "0A000", "{refused}");
        assert!(data_rows(&drain_on_heap(&mut client).await).is_empty());

        // The session goes on.
        let out = wire_query(&mut handler, &mut client, "SELECT x FROM t WHERE id = 1").await;
        assert_eq!(data_rows(&out), vec![vec![Some(b"5".to_vec())]]);
    }
    assert!(crate::storage::data_row_arity_refusals() >= before + 4);
}

#[tokio::test]
async fn add_column_refusals_carry_their_sqlstates() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE r (id INT PRIMARY KEY, mid TEXT, v INT)",
    )
    .await;
    wire_setup(&mut handler, &mut client, "INSERT INTO r VALUES (1, 'm', 2)").await;
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE r ADD COLUMN c INT NOT NULL",
        "23502",
    )
    .await;

    // Own staged rows, under a savepoint: 0A000.
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    wire_setup(&mut handler, &mut client, "INSERT INTO r VALUES (2, 'n', 3)").await;
    wire_setup(&mut handler, &mut client, "SAVEPOINT sp").await;
    assert_wire_sqlstate(&mut handler, &mut client, "ALTER TABLE r DROP COLUMN mid", "0A000").await;
    let _ = wire_query(&mut handler, &mut client, "ROLLBACK").await;

    // Above the cap: 54000.
    let mut config = crate::Config::in_memory();
    config.storage.max_atomic_rewrite_bytes = 1024 * 1024;
    let db = Arc::new(EmbeddedDatabase::with_config(config).expect("db"));
    db.execute("CREATE TABLE big (id INT PRIMARY KEY, body TEXT)")
        .expect("create");
    let body = "b".repeat(2000);
    for start in (0..1000).step_by(100) {
        let rows: Vec<String> = (start..start + 100).map(|id| format!("({id}, '{body}')")).collect();
        db.execute(&format!("INSERT INTO big VALUES {}", rows.join(", ")))
            .expect("insert");
    }
    let (mut handler, mut client) = test_handler(db);
    assert_wire_sqlstate(
        &mut handler,
        &mut client,
        "ALTER TABLE big ADD COLUMN u UUID DEFAULT gen_random_uuid()",
        "54000",
    )
    .await;
}

// ---------------------------------------------------------------------------
// Decision 2(h): a prepared statement's rows match what it was Described as
// ---------------------------------------------------------------------------

/// Parse + Describe(Statement), and the row description the client was sent.
async fn parse_and_describe(
    handler: &mut PgConnectionHandler<tokio::io::DuplexStream>,
    client: &mut tokio::io::DuplexStream,
    name: &str,
    sql: &str,
) -> Vec<(String, i32)> {
    handler
        .handle_parse_extended(name.into(), sql.into(), vec![])
        .await
        .expect("parse");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, name.into())
        .await
        .expect("describe");
    row_description(&drain_on_heap(client).await)
}

/// Bind + Execute, expecting the 0A000 of a statement whose shape moved, and that
/// the client was sent nothing.
#[allow(clippy::expect_used)] // Test code: `expect` documents the failing step.
async fn assert_refused_before_it_ran(
    handler: &mut PgConnectionHandler<tokio::io::DuplexStream>,
    client: &mut tokio::io::DuplexStream,
    name: &str,
) {
    let portal = format!("{name}_p");
    handler
        .handle_bind_extended(portal.clone(), name.into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    let refused = handler
        .handle_execute_extended(portal, 0)
        .await
        .expect_err("the shape moved after Describe");
    assert_eq!(super::handler::sqlstate_for_error(&refused), "0A000", "{refused}");
    let message = refused.to_string();
    assert!(
        message.contains(crate::error::ROW_DESCRIPTION_MISMATCH_MARKER),
        "{message}"
    );
    assert!(message.contains("did not run"), "{message}");
    assert!(message.contains("Prepare it again"), "{message}");
    assert!(!message.contains("run the statement again"), "{message}");
    assert!(
        data_rows(&drain_on_heap(client).await).is_empty(),
        "{name}: no row was sent"
    );
}

/// The guard used to fire on the rows, so a DML with RETURNING had already
/// committed when its client was told to run it again. Refused at Execute, nothing
/// has happened, for every kind of statement that returns rows.
#[tokio::test]
async fn a_described_statement_whose_shape_moved_is_refused_before_it_runs() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE g (id INT PRIMARY KEY, v INT)")
        .expect("create");
    db.execute("INSERT INTO g VALUES (1, 1), (2, 2)").expect("insert");
    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    let statements = [
        ("sel", "SELECT * FROM g ORDER BY id"),
        ("upd", "UPDATE g SET v = v + 1 WHERE id = 1 RETURNING *"),
        ("del", "DELETE FROM g WHERE id = 2 RETURNING *"),
        ("ins", "INSERT INTO g VALUES (3, 3) RETURNING *"),
    ];
    for (name, sql) in statements {
        let described = parse_and_describe(&mut handler, &mut client, name, sql).await;
        assert_eq!(described, vec![("id".to_string(), 23), ("v".to_string(), 23)], "{sql}");
    }

    db.execute("ALTER TABLE g ADD COLUMN x INT DEFAULT 7").expect("alter");

    for (name, _) in statements {
        assert_refused_before_it_ran(&mut handler, &mut client, name).await;
    }

    // The UPDATE did not apply, the DELETE deleted nothing, the INSERT added nothing.
    let out = wire_query(&mut handler, &mut client, "SELECT id, v FROM g ORDER BY id").await;
    assert_eq!(
        data_rows(&out),
        vec![
            vec![Some(b"1".to_vec()), Some(b"1".to_vec())],
            vec![Some(b"2".to_vec()), Some(b"2".to_vec())],
        ]
    );

    // Prepared again, it runs, once, under the new shape.
    let described = parse_and_describe(
        &mut handler,
        &mut client,
        "upd",
        "UPDATE g SET v = v + 1 WHERE id = 1 RETURNING *",
    )
    .await;
    assert_eq!(described.len(), 3);
    handler
        .handle_bind_extended("upd_again".into(), "upd".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler
        .handle_execute_extended("upd_again".into(), 0)
        .await
        .expect("execute");
    assert_eq!(
        data_rows(&drain_on_heap(&mut client).await),
        vec![vec![Some(b"1".to_vec()), Some(b"2".to_vec()), Some(b"7".to_vec())]]
    );
}

/// The guard used to count fields, so a change of the same width sent another
/// column's bytes under the described name and type.
#[tokio::test]
async fn a_shape_change_of_the_same_width_is_refused() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE g (id INT PRIMARY KEY, x INT, c INT)")
        .expect("create");
    db.execute("INSERT INTO g VALUES (1, 1, 1)").expect("insert");
    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    // Another name, another type.
    parse_and_describe(&mut handler, &mut client, "named", "SELECT * FROM g").await;
    db.execute("ALTER TABLE g DROP COLUMN x").expect("drop");
    db.execute("ALTER TABLE g ADD COLUMN y TEXT DEFAULT 'abc'")
        .expect("add");
    assert_refused_before_it_ran(&mut handler, &mut client, "named").await;

    // The same name, another type.
    parse_and_describe(&mut handler, &mut client, "typed", "SELECT c FROM g").await;
    db.execute("ALTER TABLE g DROP COLUMN c").expect("drop");
    db.execute("ALTER TABLE g ADD COLUMN c TEXT DEFAULT 'abc'")
        .expect("add");
    assert_refused_before_it_ran(&mut handler, &mut client, "typed").await;
}

/// A client that received no row description has nothing to contradict, and one
/// that asks again has adopted the change.
#[tokio::test]
async fn only_a_description_the_client_still_holds_is_binding() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE g (id INT PRIMARY KEY, v INT)")
        .expect("create");
    db.execute("INSERT INTO g VALUES (1, 1)").expect("insert");
    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    // Never Described, a row-returning DML: it runs, under the new shape.
    handler
        .handle_parse_extended(
            "never".into(),
            "UPDATE g SET v = v + 1 WHERE id = 1 RETURNING *".into(),
            vec![],
        )
        .await
        .expect("parse");
    db.execute("ALTER TABLE g ADD COLUMN x INT DEFAULT 7").expect("alter");
    handler
        .handle_bind_extended("never_p".into(), "never".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler
        .handle_execute_extended("never_p".into(), 0)
        .await
        .expect("execute");
    assert_eq!(
        data_rows(&drain_on_heap(&mut client).await),
        vec![vec![Some(b"1".to_vec()), Some(b"2".to_vec()), Some(b"7".to_vec())]]
    );

    // Described, changed, Described again (the portal): the new shape stands.
    let first = parse_and_describe(&mut handler, &mut client, "again", "SELECT * FROM g").await;
    assert_eq!(first.len(), 3);
    db.execute("ALTER TABLE g ADD COLUMN y TEXT DEFAULT 'abc'")
        .expect("alter");
    handler
        .handle_bind_extended("again_p".into(), "again".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Portal, "again_p".into())
        .await
        .expect("describe");
    assert_eq!(row_description(&drain_on_heap(&mut client).await).len(), 4);
    handler
        .handle_execute_extended("again_p".into(), 0)
        .await
        .expect("execute");
    let rows = data_rows(&drain_on_heap(&mut client).await);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].len(), 4);

    // Described again (the statement): the same.
    db.execute("ALTER TABLE g ADD COLUMN z INT").expect("alter");
    let third = parse_and_describe(&mut handler, &mut client, "third", "SELECT * FROM g").await;
    assert_eq!(third.len(), 5);
    db.execute("ALTER TABLE g ADD COLUMN w INT").expect("alter");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "third".into())
        .await
        .expect("describe");
    assert_eq!(row_description(&drain_on_heap(&mut client).await).len(), 6);
    handler
        .handle_bind_extended("third_p".into(), "third".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler
        .handle_execute_extended("third_p".into(), 0)
        .await
        .expect("execute");
    assert_eq!(data_rows(&drain_on_heap(&mut client).await)[0].len(), 6);
}

/// A schema change that leaves the shape alone refuses nothing, and one that makes
/// the statement unplannable reports what is really wrong.
#[tokio::test]
#[allow(clippy::expect_used)] // Test code: `expect` documents the failing step.
async fn a_described_statement_is_refused_only_for_its_own_shape() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE g (id INT PRIMARY KEY, v INT)")
        .expect("create");
    db.execute("INSERT INTO g VALUES (1, 1)").expect("insert");
    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    parse_and_describe(&mut handler, &mut client, "same", "SELECT id, v FROM g").await;
    db.execute("CREATE TABLE other (id INT)").expect("create");
    db.execute("ALTER TABLE g ADD COLUMN x INT DEFAULT 7").expect("alter");
    handler
        .handle_bind_extended("same_p".into(), "same".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler
        .handle_execute_extended("same_p".into(), 0)
        .await
        .expect("the same two columns, under an unrelated schema change");
    assert_eq!(
        data_rows(&drain_on_heap(&mut client).await),
        vec![vec![Some(b"1".to_vec()), Some(b"1".to_vec())]]
    );

    parse_and_describe(&mut handler, &mut client, "gone", "SELECT id FROM g").await;
    db.execute("DROP TABLE g").expect("drop");
    handler
        .handle_bind_extended("gone_p".into(), "gone".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    let refused = handler
        .handle_execute_extended("gone_p".into(), 0)
        .await
        .expect_err("the table is gone");
    assert_ne!(super::handler::sqlstate_for_error(&refused), "0A000", "{refused}");
}

/// Every field of every ErrorResponse in `bytes`, by its type byte.
fn error_fields(bytes: &[u8]) -> Vec<std::collections::HashMap<u8, String>> {
    let mut out = Vec::new();
    for (ty, payload) in parse_messages(bytes) {
        if ty != b'E' {
            continue;
        }
        let mut fields = std::collections::HashMap::new();
        let mut pos = 0;
        while pos < payload.len() && payload[pos] != 0 {
            let field = payload[pos];
            pos += 1;
            let start = pos;
            while pos < payload.len() && payload[pos] != 0 {
                pos += 1;
            }
            fields.insert(field, String::from_utf8_lossy(&payload[start..pos]).to_string());
            pos += 1;
        }
        out.push(fields);
    }
    out
}

/// asyncpg and pgjdbc prepare again and retry on this error only when `R` names
/// PostgreSQL's `RevalidateCachedQuery`; the message was Nano's, with a prefix,
/// and had no `R`. The wire writers' last resort, after which the statement may
/// have taken effect, must not invite that retry.
#[tokio::test]
async fn the_refusal_carries_what_drivers_prepare_again_on() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE g (id INT PRIMARY KEY, v INT)")
        .expect("create");
    db.execute("INSERT INTO g VALUES (1, 1)").expect("insert");
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    parse_and_describe(&mut handler, &mut client, "upd", "UPDATE g SET v = v + 1 RETURNING *").await;
    db.execute("ALTER TABLE g ADD COLUMN x INT DEFAULT 7").expect("alter");
    handler
        .handle_bind_extended("upd_p".into(), "upd".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    let _ = drain_on_heap(&mut client).await;
    handler
        .dispatch_message(FrontendMessage::Execute {
            portal_name: "upd_p".into(),
            max_rows: 0,
        })
        .await
        .expect("the error is the client's, not the connection's");
    let errors = error_fields(&drain_on_heap(&mut client).await);
    assert_eq!(errors.len(), 1, "{errors:?}");
    let error = &errors[0];
    assert_eq!(error.get(&b'C').map(String::as_str), Some("0A000"), "{error:?}");
    assert_eq!(
        error.get(&b'M').map(String::as_str),
        Some("cached plan must not change result type"),
        "{error:?}"
    );
    assert_eq!(
        error.get(&b'R').map(String::as_str),
        Some("RevalidateCachedQuery"),
        "{error:?}"
    );
    assert_eq!(error.get(&b'F').map(String::as_str), Some("plancache.c"), "{error:?}");
    assert!(
        error.get(&b'D').is_some_and(|detail| detail.contains("did not run")),
        "{error:?}"
    );

    let last_resort = crate::storage::row_shape::refuse_mismatched_row(3, 2).to_string();
    let fields = super::handler::cached_plan_error_fields(&last_resort).expect("the same error");
    assert_eq!(fields.message, crate::error::ROW_DESCRIPTION_MISMATCH_MARKER);
    assert!(fields.source.is_none(), "no retry after a statement that may have run");
}

/// What binds a portal is its own Describe, else its statement's, as in
/// PostgreSQL. A re-Describe through another portal used to adopt the new shape
/// for every portal of the statement.
#[tokio::test]
#[allow(clippy::expect_used)] // Test code: `expect` documents the failing step.
async fn a_portal_is_bound_by_its_own_description() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE g (id INT PRIMARY KEY, v INT)")
        .expect("create");
    db.execute("INSERT INTO g VALUES (1, 1)").expect("insert");
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    handler
        .handle_parse_extended("s".into(), "SELECT * FROM g".into(), vec![])
        .await
        .expect("parse");
    for portal in ["p1", "p2"] {
        handler
            .handle_bind_extended(portal.into(), "s".into(), vec![], vec![], vec![])
            .await
            .expect("bind");
    }
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Portal, "p1".into())
        .await
        .expect("describe p1");
    assert_eq!(row_description(&drain_on_heap(&mut client).await).len(), 2);

    db.execute("ALTER TABLE g ADD COLUMN x INT DEFAULT 7").expect("alter");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Portal, "p2".into())
        .await
        .expect("describe p2");
    assert_eq!(row_description(&drain_on_heap(&mut client).await).len(), 3);

    handler
        .handle_execute_extended("p2".into(), 0)
        .await
        .expect("p2 holds 3");
    assert_eq!(data_rows(&drain_on_heap(&mut client).await)[0].len(), 3);
    let refused = handler
        .handle_execute_extended("p1".into(), 0)
        .await
        .expect_err("p1 was described with 2");
    assert_eq!(super::handler::sqlstate_for_error(&refused), "0A000", "{refused}");
    assert!(data_rows(&drain_on_heap(&mut client).await).is_empty());

    // A portal never Described is bound by its statement's Describe.
    parse_and_describe(&mut handler, &mut client, "t", "SELECT * FROM g").await;
    handler
        .handle_bind_extended("t1".into(), "t".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    handler
        .handle_bind_extended("t2".into(), "t".into(), vec![], vec![], vec![])
        .await
        .expect("bind");
    db.execute("ALTER TABLE g ADD COLUMN y INT DEFAULT 8").expect("alter");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Portal, "t2".into())
        .await
        .expect("describe t2");
    let _ = drain_on_heap(&mut client).await;
    handler
        .handle_execute_extended("t2".into(), 0)
        .await
        .expect("t2 holds 4");
    let _ = drain_on_heap(&mut client).await;
    assert!(handler.handle_execute_extended("t1".into(), 0).await.is_err());
}

/// A Bind that fixed one result format per column holds the width it was given:
/// the new column used to go out in text after two binary ones. One code for
/// all, or none, still fits any width.
#[tokio::test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::large_futures,
    clippy::assert_is_empty
)] // Test code.
async fn result_formats_fixed_per_column_at_bind_hold_their_width() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE g (id INT PRIMARY KEY, v INT)")
        .expect("create");
    db.execute("INSERT INTO g VALUES (1, 1)").expect("insert");
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    handler
        .handle_parse_extended("s".into(), "SELECT * FROM g".into(), vec![])
        .await
        .expect("parse");
    for (portal, formats) in [("each", vec![1i16, 1]), ("one", vec![1i16]), ("none", vec![])] {
        handler
            .handle_bind_extended(portal.into(), "s".into(), vec![], vec![], formats)
            .await
            .expect("bind");
    }
    let _ = drain_on_heap(&mut client).await;
    db.execute("ALTER TABLE g ADD COLUMN x INT DEFAULT 7").expect("alter");

    let refused = handler
        .handle_execute_extended("each".into(), 0)
        .await
        .expect_err("two formats for three columns");
    assert_eq!(super::handler::sqlstate_for_error(&refused), "0A000", "{refused}");
    assert!(data_rows(&drain_on_heap(&mut client).await).is_empty());
    for portal in ["one", "none"] {
        handler
            .handle_execute_extended(portal.into(), 0)
            .await
            .unwrap_or_else(|e| panic!("{portal}: {e}"));
        assert_eq!(data_rows(&drain_on_heap(&mut client).await)[0].len(), 3, "{portal}");
    }
}

/// Decision 2(h)'s last look. A schema statement landing between the handler's
/// check at Execute and the statement's table locks used to reach the client as
/// the wire writers' last-resort 0A000, after the DML had committed. The RETURNING
/// arm now asks again under the locks, before its first write. Here the schema
/// statement lands exactly there: after the generation the handler checked under,
/// before the arm. Every DML kind, autocommit and in a transaction.
#[test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::large_futures,
    clippy::assert_is_empty
)] // Test code.
fn a_shape_change_after_the_handlers_check_is_refused_by_the_arm_before_it_writes() {
    use crate::session::IsolationLevel;
    use crate::{Column, DataType, Schema, Value};
    let statements = [
        "UPDATE g SET v = v + 1 WHERE id = 1 RETURNING *",
        "DELETE FROM g WHERE id = 1 RETURNING *",
        "INSERT INTO g (id, v) VALUES (2, 2) RETURNING *",
    ];
    for in_transaction in [false, true] {
        for (step, sql) in statements.iter().enumerate() {
            let db = EmbeddedDatabase::new_in_memory().expect("db");
            db.execute("CREATE TABLE g (id INT PRIMARY KEY, v INT)")
                .expect("create");
            db.execute("INSERT INTO g VALUES (1, 1)").expect("insert");
            let described = Schema::new(vec![
                Column::new("id", DataType::Int4),
                Column::new("v", DataType::Int4),
            ]);
            let session = db.create_session("n2", IsolationLevel::ReadCommitted).expect("session");
            let checked_under = db.storage.schema_generation();
            db.execute(&format!("ALTER TABLE g ADD COLUMN x{step} INT DEFAULT 7"))
                .expect("alter");
            if in_transaction {
                db.begin_transaction_for_session(session).expect("begin");
            }
            let refused = db
                .execute_params_returning_for_session_expecting(
                    session,
                    sql,
                    &[],
                    Some(crate::ExpectedResultShape {
                        schema: &described,
                        generation: checked_under,
                    }),
                )
                .expect_err("the shape moved after the handler's check");
            assert_eq!(
                super::handler::sqlstate_for_error(&refused),
                "0A000",
                "{sql}: {refused}"
            );
            assert!(
                refused
                    .to_string()
                    .contains(crate::error::RESULT_TYPE_REFUSED_BEFORE_RUN_MARKER),
                "{sql}: {refused}"
            );
            if in_transaction {
                db.rollback_transaction_for_session(session).expect("rollback");
            }
            let rows = db.query("SELECT id, v FROM g ORDER BY id", &[]).expect("read");
            assert_eq!(rows.len(), 1, "{sql}: nothing was written");
            assert_eq!(rows[0].values, vec![Value::Int4(1), Value::Int4(1)], "{sql}");

            // With nothing moved since the check, the same call runs.
            let now = db.storage.catalog().get_table_schema("g").expect("schema");
            let (affected, returned) = db
                .execute_params_returning_for_session_expecting(
                    session,
                    sql,
                    &[],
                    Some(crate::ExpectedResultShape {
                        schema: &now,
                        generation: db.storage.schema_generation(),
                    }),
                )
                .expect("unchanged");
            assert_eq!(affected, 1, "{sql}");
            assert_eq!(returned.len(), 1, "{sql}");
        }
    }
}

/// Spec R5.3 (review F17): a sequence parameter out of range is 22023
/// (invalid_parameter_value), as in PostgreSQL, on both executor families — it
/// was XX000. Classified by the emitter's marker
/// (`Error::sequence_parameter_invalid`).
#[test]
fn sequence_parameters_out_of_range_classify_as_22023() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE SEQUENCE sq MINVALUE 1 MAXVALUE 10")?;
    for sql in [
        "ALTER SEQUENCE sq RESTART WITH 50",
        "ALTER SEQUENCE sq MAXVALUE 20 RESTART WITH 50",
        "ALTER SEQUENCE sq INCREMENT BY 0",
        "ALTER SEQUENCE sq MINVALUE 20",
        "CREATE SEQUENCE sq2 MINVALUE 10 MAXVALUE 1",
        "CREATE SEQUENCE sq3 START WITH 50 MAXVALUE 10",
    ] {
        for params in [false, true] {
            let Err(refused) = (if params {
                db.execute_params(sql, &[])
            } else {
                db.execute(sql)
            }) else {
                return Err(format!("invalid sequence parameters unexpectedly succeeded: {sql}").into());
            };
            assert!(
                refused
                    .to_string()
                    .contains(crate::error::SEQUENCE_PARAMETER_INVALID_MARKER),
                "{sql} (params: {params}): {refused}"
            );
            assert_eq!(
                super::handler::sqlstate_for_error(&refused),
                "22023",
                "{sql} (params: {params}): {refused}"
            );
        }
    }
    Ok(())
}

/// Sprinter 0a67a0637345: missing sequence `nextval`/`setval` classify as 42P01
/// and duplicate `CREATE SEQUENCE` classifies as 42P07 on both executor
/// families, including names containing keywords like `role` and `index`.
#[test]
fn sequence_missing_and_duplicate_classify_as_42p01_and_42p07() -> std::result::Result<(), Box<dyn std::error::Error>> {
    let db = EmbeddedDatabase::new_in_memory()?;
    for name in ["missing_seq", "role_index_seq"] {
        for sql in [
            format!("SELECT nextval('{name}')"),
            format!("SELECT setval('{name}', 10)"),
        ] {
            for params in [false, true] {
                let Err(refused) = (if params {
                    db.query_params(&sql, &[])
                } else {
                    db.query(&sql, &[])
                }) else {
                    return Err(format!("missing sequence unexpectedly succeeded: {sql}").into());
                };
                assert_eq!(
                    super::handler::sqlstate_for_error(&refused),
                    "42P01",
                    "{sql} (params: {params}): {refused}"
                );
            }
        }
    }
    for name in ["dup_seq", "role_index_dup_seq"] {
        db.execute(&format!("CREATE SEQUENCE {name}"))?;
        let sql = format!("CREATE SEQUENCE {name} START WITH 500");
        for params in [false, true] {
            let Err(refused) = (if params {
                db.execute_params(&sql, &[])
            } else {
                db.execute(&sql)
            }) else {
                return Err(format!("duplicate CREATE SEQUENCE unexpectedly succeeded: {sql}").into());
            };
            assert_eq!(
                super::handler::sqlstate_for_error(&refused),
                "42P07",
                "{sql} (params: {params}): {refused}"
            );
        }
    }
    Ok(())
}

/// GitHub #33: a pgvector client binds the embedding as text, either
/// `'[1,2,3]'` or a client array `'{1,2,3}'`, and casts it with `::vector` or
/// `::vector(3)`. Both forms must reach the evaluator and come back as the
/// pgvector text form; a wrong dimension is an error, not a stored value.
#[tokio::test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::large_futures,
    clippy::assert_is_empty
)] // Test code.
async fn extended_bound_parameter_casts_to_vector() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    for (sql, param) in [
        ("SELECT $1::vector", "[1,2,3]"),
        ("SELECT $1::vector", "{1,2,3}"),
        ("SELECT $1::vector(3)", "[1,2,3]"),
        ("SELECT $1::vector(3)", "{1,2,3}"),
    ] {
        let (mut handler, mut client) = test_handler(Arc::clone(&db));
        handler
            .handle_parse_extended("s".into(), sql.into(), vec![0])
            .await
            .expect("parse");
        handler
            .handle_bind_extended(
                "p".into(),
                "s".into(),
                vec![0],
                vec![Some(param.as_bytes().to_vec())],
                vec![],
            )
            .await
            .expect("bind");
        handler.handle_execute_extended("p".into(), 0).await.expect("execute");
        let rows = data_rows(&drain(&mut client).await);
        assert_eq!(rows.len(), 1, "{sql} {param}");
        let text = String::from_utf8(rows[0][0].clone().expect("value")).expect("utf8");
        let parsed = crate::types::parse_vector_text(&text).expect("vector text");
        assert_eq!(parsed, vec![1.0, 2.0, 3.0], "{sql} {param}: {text}");
    }
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    handler
        .handle_parse_extended("s".into(), "SELECT $1::vector(4)".into(), vec![0])
        .await
        .expect("parse");
    handler
        .handle_bind_extended("p".into(), "s".into(), vec![0], vec![Some(b"[1,2,3]".to_vec())], vec![])
        .await
        .expect("bind");
    let err = handler
        .handle_execute_extended("p".into(), 0)
        .await
        .expect_err("a wrong dimension must be an error");
    assert!(err.to_string().contains("dimension"), "{err}");
    let _ = drain(&mut client).await;
}

// ====================================================================// v01.1: a leading comment does not change the answer, on either protocol
// ===========================================================================

/// One statement over the extended protocol, Describe(Portal) included and
/// closed by Sync, so the reply carries RowDescription/NoData, the rows, the
/// tag and the ReadyForQuery status. A handler error is rendered as text so two
/// spellings of a statement can be compared even where both are refused.
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::large_futures,
    clippy::assert_is_empty
)] // Test code.
fn lc_extended<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<(u8, Vec<u8>)>> + 'a>> {
    use super::messages::{DescribeTarget, FrontendMessage};
    Box::pin(async move {
        let mut out = Vec::new();
        for msg in [
            FrontendMessage::Parse {
                statement_name: "lc".into(),
                query: sql.into(),
                param_types: vec![],
            },
            FrontendMessage::Bind {
                portal_name: "lc_portal".into(),
                statement_name: "lc".into(),
                param_formats: vec![],
                params: vec![],
                result_formats: vec![],
            },
            FrontendMessage::Describe {
                target: DescribeTarget::Portal,
                name: "lc_portal".into(),
            },
            FrontendMessage::Execute {
                portal_name: "lc_portal".into(),
                max_rows: 0,
            },
        ] {
            if let Err(e) = handler.dispatch_message(msg).await {
                out.push((b'!', e.to_string().into_bytes()));
                break;
            }
        }
        let _ = handler.dispatch_message(FrontendMessage::Sync).await;
        out.extend(parse_messages(&drain(client).await));
        out
    })
}

#[allow(clippy::expect_used)] // Test code.
fn lc_fresh() -> (PgConnectionHandler<DuplexStream>, DuplexStream) {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    test_handler(db)
}

/// Run `setup` then `sql` on a fresh database, simple protocol.
fn lc_simple_run<'a>(
    setup: &'a [&'a str],
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<(u8, Vec<u8>)>> + 'a>> {
    Box::pin(async move {
        let (mut handler, mut client) = lc_fresh();
        for s in setup {
            wire_setup(&mut handler, &mut client, s).await;
        }
        parse_messages(&wire_query(&mut handler, &mut client, sql).await)
    })
}

/// Run `setup` then `sql` on a fresh database, extended protocol.
fn lc_extended_run<'a>(
    setup: &'a [&'a str],
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<(u8, Vec<u8>)>> + 'a>> {
    Box::pin(async move {
        let (mut handler, mut client) = lc_fresh();
        for s in setup {
            wire_setup(&mut handler, &mut client, s).await;
        }
        lc_extended(&mut handler, &mut client, sql).await
    })
}

fn lc_tags(msgs: &[(u8, Vec<u8>)]) -> Vec<String> {
    msgs.iter()
        .filter(|(t, _)| *t == b'C')
        .map(|(_, p)| String::from_utf8_lossy(p.split(|&b| b == 0).next().unwrap_or(&[])).to_string())
        .collect()
}

fn lc_rows(msgs: &[(u8, Vec<u8>)]) -> Vec<Vec<Option<String>>> {
    msgs.iter()
        .filter(|(t, _)| *t == b'D')
        .map(|(_, p)| {
            decode_data_row(p)
                .into_iter()
                .map(|c| c.map(|b| String::from_utf8_lossy(&b).to_string()))
                .collect()
        })
        .collect()
}

const LC_PREFIXES: [&str; 4] = [
    "/* route=primary */ ",
    "-- c\n",
    "/* a /* b */ c */ ",
    "/* x */ -- y\n  /* z */\n",
];

/// The same statement with and without a leading comment gives byte-identical
/// replies (rows, RowDescription, command tag, ReadyForQuery status) on both
/// protocol families.
#[tokio::test]
#[allow(clippy::expect_used, clippy::large_futures)]
async fn leading_comment_gives_the_uncommented_answer_on_both_protocols() {
    let setup: &[&str] = &[
        "CREATE TABLE lc (id INT PRIMARY KEY, v INT)",
        "INSERT INTO lc VALUES (1, 10), (2, 20)",
        "CREATE SCHEMA s",
    ];
    // (statement, must the plain form succeed on both protocols)
    let cases: &[(&str, bool)] = &[
        ("SELECT 2 AS n", true),
        ("WITH x AS (SELECT 1 AS a) SELECT * FROM x", true),
        ("INSERT INTO lc VALUES (3, 30)", true),
        ("UPDATE lc SET v = 11 WHERE id = 1", true),
        ("DELETE FROM lc WHERE id = 1", true),
        ("UPDATE lc SET v = 12 WHERE id = 1 RETURNING id", true),
        ("SET search_path TO s", true),
        ("SHOW server_version", true),
        ("DISCARD ALL", false),
        ("DO $$ BEGIN INSERT INTO lc VALUES (4, 40); END $$", false),
        ("BEGIN", true),
    ];
    for (plain, must_succeed) in cases {
        let simple_plain = lc_simple_run(setup, plain).await;
        let ext_plain = lc_extended_run(setup, plain).await;
        if *must_succeed {
            assert!(
                !simple_plain.iter().any(|(t, _)| *t == b'E'),
                "plain simple `{plain}` errored: {simple_plain:?}"
            );
            assert!(
                !ext_plain.iter().any(|(t, _)| *t == b'E' || *t == b'!'),
                "plain extended `{plain}` errored: {ext_plain:?}"
            );
        }
        for prefix in LC_PREFIXES {
            let commented = format!("{prefix}{plain}");
            let simple = lc_simple_run(setup, &commented).await;
            assert_eq!(simple, simple_plain, "simple: {commented:?}");
            let ext = lc_extended_run(setup, &commented).await;
            assert_eq!(ext, ext_plain, "extended: {commented:?}");
        }
    }

    // The pins the brief names, spelled out.
    let out = lc_simple_run(setup, "/* route=primary */ SELECT 2 AS n").await;
    assert_eq!(lc_rows(&out), vec![vec![Some("2".to_string())]]);
    assert_eq!(lc_tags(&out), vec!["SELECT 1".to_string()]);
    let out = lc_extended_run(setup, "/* route=primary */ SELECT 2 AS n").await;
    assert_eq!(lc_rows(&out), vec![vec![Some("2".to_string())]]);
    assert_eq!(lc_tags(&out), vec!["SELECT 1".to_string()]);
    let out = lc_simple_run(setup, "/* c */ INSERT INTO lc VALUES (3, 30)").await;
    assert_eq!(lc_tags(&out), vec!["INSERT 0 1".to_string()]);
    let out = lc_extended_run(setup, "/* c */ UPDATE lc SET v = 12 WHERE id = 1 RETURNING id").await;
    assert_eq!(lc_rows(&out), vec![vec![Some("1".to_string())]]);
    assert_eq!(lc_tags(&out), vec!["UPDATE 1".to_string()]);
}

/// `/* c */ BEGIN` opens the CLIENT's transaction (ReadyForQuery 'T'), the
/// INSERT inside it is undone by `/* c */ ROLLBACK`, and a second connection
/// can still BEGIN — i.e. the comment did not open the engine's global block
/// behind the connection's back.
#[tokio::test]
#[allow(clippy::expect_used, clippy::large_futures)]
async fn commented_begin_and_rollback_drive_the_connection_transaction() {
    for extended in [false, true] {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        let (mut h1, mut c1) = test_handler(Arc::clone(&db));
        let (mut h2, mut c2) = test_handler(Arc::clone(&db));
        wire_setup(&mut h1, &mut c1, "CREATE TABLE lt (id INT PRIMARY KEY)").await;

        let begin = "/* c */ BEGIN";
        let out = if extended {
            lc_extended(&mut h1, &mut c1, begin).await
        } else {
            parse_messages(&wire_query(&mut h1, &mut c1, begin).await)
        };
        let status: Vec<u8> = out
            .iter()
            .filter(|(t, _)| *t == b'Z')
            .filter_map(|(_, p)| p.first().copied())
            .collect();
        assert_eq!(status, vec![b'T'], "extended={extended}: {out:?}");

        let out = if extended {
            lc_extended(&mut h1, &mut c1, "-- c\nINSERT INTO lt VALUES (1)").await
        } else {
            parse_messages(&wire_query(&mut h1, &mut c1, "-- c\nINSERT INTO lt VALUES (1)").await)
        };
        assert_eq!(lc_tags(&out), vec!["INSERT 0 1".to_string()], "extended={extended}");

        // A second connection is not blocked by a global block the comment opened.
        let out = parse_messages(&wire_query(&mut h2, &mut c2, "BEGIN").await);
        assert!(!out.iter().any(|(t, _)| *t == b'E'), "second BEGIN failed: {out:?}");
        let _ = wire_query(&mut h2, &mut c2, "ROLLBACK").await;

        let out = if extended {
            lc_extended(&mut h1, &mut c1, "/* c */ ROLLBACK").await
        } else {
            parse_messages(&wire_query(&mut h1, &mut c1, "/* c */ ROLLBACK").await)
        };
        let status: Vec<u8> = out
            .iter()
            .filter(|(t, _)| *t == b'Z')
            .filter_map(|(_, p)| p.first().copied())
            .collect();
        assert_eq!(status, vec![b'I'], "extended={extended}: {out:?}");

        let out = parse_messages(&wire_query(&mut h1, &mut c1, "SELECT id FROM lt").await);
        assert!(
            lc_rows(&out).is_empty(),
            "the rolled-back row must be absent (extended={extended})"
        );
    }
}

/// A statement that is only comments is an empty query: EmptyQueryResponse on
/// the simple protocol; ParseComplete, BindComplete, NoData,
/// EmptyQueryResponse on the extended one.
#[tokio::test]
#[allow(clippy::expect_used, clippy::large_futures)]
async fn comment_only_statement_is_an_empty_query_on_both_protocols() {
    for sql in ["-- only a comment", "/* only */", "/* a /* nested */ b */ -- x\n"] {
        let out = lc_simple_run(&[], sql).await;
        let types: Vec<u8> = out.iter().map(|(t, _)| *t).collect();
        assert_eq!(types, vec![b'I', b'Z'], "simple {sql:?}: {out:?}");
        let out = lc_extended_run(&[], sql).await;
        let types: Vec<u8> = out.iter().map(|(t, _)| *t).collect();
        assert_eq!(types, vec![b'1', b'2', b'n', b'I', b'Z'], "extended {sql:?}: {out:?}");
    }
}

/// The PG wire's comment skipper and statement splitter nest block comments as
/// PostgreSQL does; an unterminated comment leaves nothing.
#[test]
fn pg_comment_scanners_nest_block_comments() {
    use super::handler::{pg_skip_leading_comments, pg_split_sql_respecting_quotes};
    assert_eq!(pg_skip_leading_comments("/* a /* b */ c */ SELECT 1"), "SELECT 1");
    assert_eq!(pg_skip_leading_comments("/* a /* b */ c"), "");
    assert_eq!(pg_skip_leading_comments("-- x\n/* y */SELECT 1"), "SELECT 1");
    assert_eq!(pg_skip_leading_comments("SELECT 1"), "SELECT 1");
    assert_eq!(
        pg_split_sql_respecting_quotes("/* a /* ; */ ; */ SELECT 1; SELECT 2"),
        vec!["/* a /* ; */ ; */ SELECT 1".to_string(), "SELECT 2".to_string()]
    );
}

/// GH#40: two connections over the in-module helpers — A LISTENs, B NOTIFYs.
/// The NotificationResponse (`A`: sender pid, channel, payload) reaches A
/// right before its next ReadyForQuery, only once B's transaction committed;
/// a rolled-back NOTIFY never arrives. (The idle push and the extended
/// protocol are covered against a real server in `tests/listen_notify.rs`.)
#[test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::indexing_slicing,
    clippy::large_futures,
    clippy::assert_is_empty
)]
fn listen_notify_between_two_wire_connections() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async move {
                    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
                    let (mut a, mut ca) = test_handler(db.clone());
                    let (mut b, mut cb) = test_handler(db.clone());
                    let notifications = |bytes: &[u8]| -> Vec<(i32, String, String)> {
                        parse_messages(bytes)
                            .into_iter()
                            .filter(|(ty, _)| *ty == b'A')
                            .map(|(_, body)| {
                                let pid = i32::from_be_bytes([body[0], body[1], body[2], body[3]]);
                                let mut parts = body[4..].split(|b| *b == 0);
                                let channel = String::from_utf8(parts.next().unwrap().to_vec()).unwrap();
                                let payload = String::from_utf8(parts.next().unwrap().to_vec()).unwrap();
                                (pid, channel, payload)
                            })
                            .collect()
                    };

                    a.handle_single_query("LISTEN gh40").await.expect("listen");
                    assert_eq!(command_tags(&drain(&mut ca).await), vec!["LISTEN".to_string()]);

                    // Inside B's block nothing is delivered; COMMIT releases it.
                    b.handle_single_query("BEGIN").await.expect("begin");
                    b.handle_single_query("NOTIFY gh40, 'committed'").await.expect("notify");
                    assert_eq!(command_tags(&drain(&mut cb).await), vec!["BEGIN", "NOTIFY"]);
                    a.handle_single_query("SELECT 1").await.expect("poll");
                    assert!(notifications(&drain(&mut ca).await).is_empty());
                    b.handle_single_query("COMMIT").await.expect("commit");
                    let _ = drain(&mut cb).await;

                    a.handle_single_query("SELECT 1").await.expect("poll");
                    let bytes = drain(&mut ca).await;
                    let b_pid = db.session_backend_pid(b.session_id).unwrap();
                    assert_eq!(
                        notifications(&bytes),
                        vec![(b_pid, "gh40".to_string(), "committed".to_string())]
                    );
                    // PostgreSQL's order: the notification, then ReadyForQuery.
                    let types: Vec<u8> = parse_messages(&bytes).into_iter().map(|(t, _)| t).collect();
                    let a_at = types.iter().position(|t| *t == b'A').unwrap();
                    assert_eq!(types.last(), Some(&b'Z'));
                    assert!(a_at < types.len() - 1);

                    // A rolled-back NOTIFY / pg_notify is never delivered.
                    b.handle_single_query("BEGIN").await.expect("begin");
                    b.handle_single_query("NOTIFY gh40, 'rolled back'")
                        .await
                        .expect("notify");
                    b.handle_single_query("SELECT pg_notify('gh40', 'also rolled back')")
                        .await
                        .expect("pg_notify");
                    b.handle_single_query("ROLLBACK").await.expect("rollback");
                    let _ = drain(&mut cb).await;
                    a.handle_single_query("SELECT 1").await.expect("poll");
                    assert!(notifications(&drain(&mut ca).await).is_empty());

                    // Autocommit pg_notify arrives.
                    b.handle_single_query("SELECT pg_notify('gh40', 'auto')")
                        .await
                        .expect("pg_notify");
                    let _ = drain(&mut cb).await;
                    a.handle_single_query("SELECT 1").await.expect("poll");
                    assert_eq!(notifications(&drain(&mut ca).await).len(), 1);
                });
        })
        .expect("spawn")
        .join()
        .expect("test thread");
}

// ---------------------------------------------------------------------------
// row_security, SHOW ALL and the one parameter registry (v07.1 / v07.2)
// ---------------------------------------------------------------------------

/// Simple-query one-row answer of `sql`, or the ErrorResponse's SQLSTATE.
///
/// The future is boxed, so a test that awaits this many times keeps a pointer
/// per call in its own stack frame, not a copy of the handler's future. In a
/// debug build those copies made `server_version_is_one_value_on_every_surface`
/// a 1.3 MB frame, which with the query under it filled the 2 MB stack of a
/// test thread.
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
fn rs_scalar<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = String> + 'a>> {
    Box::pin(async move {
        handler.handle_single_query(sql).await.unwrap();
        let out = drain(client).await;
        if let Some(code) = error_sqlstate(&out) {
            return format!("ERROR {code}");
        }
        first_data_row_text(&out).unwrap_or_else(|| panic!("no row for {sql}"))
    })
}

/// The SQLSTATE of the first ErrorResponse in `bytes`, if any.
fn error_sqlstate(bytes: &[u8]) -> Option<String> {
    parse_messages(bytes)
        .into_iter()
        .find(|(t, _)| *t == b'E')
        .and_then(|(_, p)| {
            p.split(|&b| b == 0)
                .find(|field| field.first() == Some(&b'C'))
                .map(|field| String::from_utf8_lossy(field.get(1..).unwrap_or(&[])).to_string())
        })
}

/// pg_dump's preamble: `SET row_security = off` takes effect on THIS session,
/// SHOW / current_setting / pg_settings report it, and RESET restores on.
#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn row_security_set_show_reset_over_the_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    let (mut other, mut other_client) = test_handler(db);
    assert_eq!(rs_scalar(&mut handler, &mut client, "SHOW row_security").await, "on");
    handler.handle_single_query("SET row_security = off;").await.unwrap();
    assert!(error_sqlstate(&drain(&mut client).await).is_none());
    assert_eq!(rs_scalar(&mut handler, &mut client, "SHOW row_security").await, "off");
    assert_eq!(
        rs_scalar(&mut handler, &mut client, "SELECT current_setting('row_security')").await,
        "off"
    );
    assert_eq!(
        rs_scalar(
            &mut handler,
            &mut client,
            "SELECT setting FROM pg_settings WHERE name = 'row_security'"
        )
        .await,
        "off"
    );
    // Another connection is untouched.
    assert_eq!(
        rs_scalar(&mut other, &mut other_client, "SHOW row_security").await,
        "on"
    );
    handler.handle_single_query("RESET row_security").await.unwrap();
    let _ = drain(&mut client).await;
    assert_eq!(rs_scalar(&mut handler, &mut client, "SHOW row_security").await, "on");
    // A non-boolean value is refused.
    handler.handle_single_query("SET row_security = banana").await.unwrap();
    assert!(error_sqlstate(&drain(&mut client).await).is_some());
}

/// `row_security = off` for a role without BYPASSRLS: 42501, never rows.
#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn row_security_off_is_42501_for_a_role_without_bypassrls_over_the_wire() {
    use crate::tenant::{IsolationMode, RLSCommand, TenantContext};
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE rso (id INT PRIMARY KEY, owner TEXT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO rso VALUES (1, 'alice'), (2, 'bob')").unwrap();
    db.execute("CREATE ROLE plain LOGIN").unwrap();
    // 5.0: privileges are enforced, so the role is granted what the test reads.
    db.execute("GRANT SELECT ON rso TO plain").unwrap();
    let tenant = db
        .tenant_manager
        .register_tenant("rso".to_string(), IsolationMode::SharedSchema);
    db.tenant_manager.set_current_context(TenantContext {
        tenant_id: tenant.id,
        user_id: "alice".to_string(),
        roles: vec![],
        isolation_mode: IsolationMode::SharedSchema,
    });
    db.tenant_manager.create_rls_policy(
        "rso".to_string(),
        "own".to_string(),
        String::new(),
        RLSCommand::Select,
        "owner = 'alice'".to_string(),
        None,
    );
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    db.set_session_login_user(handler.session_id, Some("plain".to_string()))
        .unwrap();
    assert_eq!(
        rs_scalar(&mut handler, &mut client, "SELECT count(*) FROM rso").await,
        "1"
    );
    handler.handle_single_query("SET row_security = off").await.unwrap();
    let _ = drain(&mut client).await;
    assert_eq!(
        rs_scalar(&mut handler, &mut client, "SELECT count(*) FROM rso").await,
        "ERROR 42501"
    );
    // Extended protocol too.
    handler
        .handle_parse_extended("rs1".into(), "SELECT id FROM rso".into(), vec![])
        .await
        .unwrap();
    handler
        .handle_bind_extended("rp1".into(), "rs1".into(), vec![], vec![], vec![])
        .await
        .unwrap();
    let _ = handler.handle_execute_extended("rp1".into(), 0).await;
    let out = drain(&mut client).await;
    assert!(data_rows(&out).is_empty(), "no rows may be served");
    // A superuser bypasses.
    let (mut admin, mut admin_client) = test_handler(Arc::clone(&db));
    db.set_session_login_user(admin.session_id, Some("postgres".to_string()))
        .unwrap();
    admin.handle_single_query("SET row_security = off").await.unwrap();
    let _ = drain(&mut admin_client).await;
    assert_eq!(
        rs_scalar(&mut admin, &mut admin_client, "SELECT count(*) FROM rso").await,
        "2"
    );
}

/// SHOW ALL: name, setting, description; each setting equals SHOW <name> on
/// the same connection, on the simple and the extended protocol.
#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn show_all_lists_every_registered_parameter_over_the_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    handler.handle_single_query("SET work_mem = 8192").await.unwrap();
    let _ = drain(&mut client).await;
    handler.handle_single_query("SHOW ALL").await.unwrap();
    let out = drain(&mut client).await;
    assert_eq!(row_description_names(&out), vec!["name", "setting", "description"]);
    let rows = data_rows(&out);
    assert_eq!(rows.len(), crate::sql::params::PARAMS.len());
    let cell = |row: &Vec<Option<Vec<u8>>>, i: usize| String::from_utf8_lossy(row[i].as_ref().unwrap()).to_string();
    for row in &rows {
        let name = cell(row, 0);
        let shown = rs_scalar(&mut handler, &mut client, &format!("SHOW {name}")).await;
        assert_eq!(shown, cell(row, 1), "SHOW ALL vs SHOW {name}");
        assert!(!cell(row, 2).is_empty());
    }
    assert!(rows.iter().any(|r| cell(r, 0) == "work_mem" && cell(r, 1) == "8192"));

    handler
        .handle_parse_extended("sa".into(), "SHOW ALL".into(), vec![])
        .await
        .unwrap();
    handler
        .handle_bind_extended("sap".into(), "sa".into(), vec![], vec![], vec![])
        .await
        .unwrap();
    handler.handle_execute_extended("sap".into(), 0).await.unwrap();
    assert_eq!(data_rows(&drain(&mut client).await).len(), rows.len());
}

/// v07.1 / v07.2: one server_version on every surface, server_version_num,
/// and SHOW == current_setting == pg_settings (max_connections included).
#[test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
fn server_version_is_one_value_on_every_surface() {
    // A 16 MiB thread, like the other wire tests that await many statements in
    // one body: in a debug build the 2 MiB default thread is too small for the
    // statement dispatcher's frames.
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(server_version_is_one_value_on_every_surface_body());
        })
        .expect("spawn")
        .join()
        .expect("the test body panicked");
}

#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn server_version_is_one_value_on_every_surface_body() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    let expected = crate::sql::params::pg_server_version_string();
    assert_eq!(
        rs_scalar(&mut handler, &mut client, "SHOW server_version").await,
        expected
    );
    assert_eq!(
        rs_scalar(&mut handler, &mut client, "SELECT current_setting('server_version')").await,
        expected
    );
    assert_eq!(
        rs_scalar(
            &mut handler,
            &mut client,
            "SELECT setting FROM pg_settings WHERE name = 'server_version'"
        )
        .await,
        expected
    );
    assert!(rs_scalar(&mut handler, &mut client, "SELECT version()")
        .await
        .contains(&expected));
    assert_eq!(
        rs_scalar(&mut handler, &mut client, "SHOW server_version_num").await,
        "180000"
    );
    assert_eq!(
        rs_scalar(
            &mut handler,
            &mut client,
            "SELECT current_setting('server_version_num')"
        )
        .await,
        "180000"
    );
    for (name, listed) in [
        ("max_connections", "max_connections"),
        ("shared_buffers", "shared_buffers"),
        ("statement_timeout", "statement_timeout"),
        ("timezone", "TimeZone"),
    ] {
        let shown = rs_scalar(&mut handler, &mut client, &format!("SHOW {name}")).await;
        assert!(!shown.starts_with("ERROR"), "SHOW {name}: {shown}");
        assert_eq!(
            rs_scalar(&mut handler, &mut client, &format!("SELECT current_setting('{name}')")).await,
            shown,
            "current_setting('{name}')"
        );
        assert_eq!(
            rs_scalar(
                &mut handler,
                &mut client,
                &format!("SELECT setting FROM pg_settings WHERE name = '{listed}'")
            )
            .await,
            shown,
            "pg_settings {name}"
        );
    }
    handler
        .handle_single_query("SELECT name, setting, unit, category, short_desc, context, vartype, source, min_val, max_val, enumvals, boot_val, reset_val, sourcefile, pending_restart FROM pg_settings")
        .await
        .unwrap();
    let out = drain(&mut client).await;
    assert!(error_sqlstate(&out).is_none());
    assert_eq!(data_rows(&out).len(), crate::sql::params::PARAMS.len());
}

/// The `NoticeResponse` messages in `bytes`, as (severity, message).
fn notices(bytes: &[u8]) -> Vec<(String, String)> {
    parse_messages(bytes)
        .into_iter()
        .filter(|(t, _)| *t == b'N')
        .map(|(_, p)| {
            let field = |code: u8| {
                p.split(|&b| b == 0)
                    .find(|f| f.first() == Some(&code))
                    .map(|f| String::from_utf8_lossy(f.get(1..).unwrap_or(&[])).to_string())
                    .unwrap_or_default()
            };
            (field(b'S'), field(b'M'))
        })
        .collect()
}

/// Partitioning DDL does what it says now, so it warns of nothing (it used to
/// deliver a "schema only" WARNING with every statement). `DETACH PARTITION …
/// CONCURRENTLY` now runs the real 2-phase concurrent detach without a shim notice.
#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn partition_ddl_delivers_no_warning_and_detach_concurrently_a_notice() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    for sql in [
        "CREATE TABLE pn_plain (a INT)",
        "CREATE TABLE pn_parent (a INT) PARTITION BY RANGE (a)",
        "CREATE TABLE pn_child PARTITION OF pn_parent FOR VALUES FROM (0) TO (10)",
        "ALTER TABLE pn_parent DETACH PARTITION pn_child",
        "ALTER TABLE pn_parent ATTACH PARTITION pn_child FOR VALUES FROM (0) TO (10)",
        "ALTER INDEX pn_idx ATTACH PARTITION pn_idx2",
    ] {
        handler.handle_single_query(sql).await.unwrap();
        let out = drain(&mut client).await;
        assert!(notices(&out).is_empty(), "{sql}: {:?}", notices(&out));
        assert!(error_fields(&out).is_empty(), "{sql}: {:?}", error_fields(&out));
    }
    handler
        .handle_single_query("ALTER TABLE pn_parent DETACH PARTITION pn_child CONCURRENTLY")
        .await
        .unwrap();
    let out = drain(&mut client).await;
    assert!(notices(&out).is_empty(), "{:?}", notices(&out));
    assert!(error_fields(&out).is_empty(), "{:?}", error_fields(&out));
    // Extended protocol: no notice either.
    handler
        .handle_parse_extended(
            "pn".into(),
            "CREATE TABLE pn_ext (a INT) PARTITION BY LIST (a)".into(),
            vec![],
        )
        .await
        .unwrap();
    handler
        .handle_bind_extended("pnp".into(), "pn".into(), vec![], vec![], vec![])
        .await
        .unwrap();
    handler.handle_execute_extended("pnp".into(), 0).await.unwrap();
    assert!(notices(&drain(&mut client).await).is_empty());
}

/// The HeliosProxy contract: `SHOW ALL` is one text row per setting
/// (`name, setting, description`) holding the seven names a proxy tracks,
/// spelled as PostgreSQL spells them (`DateStyle`, `TimeZone`; the proxy
/// compares names case-sensitively), each value equal to `SHOW <name>`, and it
/// follows SET, RESET and DISCARD ALL on the same connection.
#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn show_all_follows_set_reset_and_discard_all() {
    const TRACKED: [&str; 7] = [
        "search_path",
        "row_security",
        "DateStyle",
        "TimeZone",
        "client_encoding",
        "standard_conforming_strings",
        "server_version",
    ];
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    async fn show_all(
        handler: &mut PgConnectionHandler<DuplexStream>,
        client: &mut DuplexStream,
    ) -> std::collections::HashMap<String, String> {
        handler.handle_single_query("SHOW ALL").await.unwrap();
        let out = drain(client).await;
        let fields = row_description(&out);
        assert_eq!(
            fields,
            vec![
                ("name".to_string(), 25),
                ("setting".to_string(), 25),
                ("description".to_string(), 25)
            ],
            "three text columns"
        );
        data_rows(&out)
            .into_iter()
            .map(|row| {
                let text = |i: usize| String::from_utf8_lossy(row[i].as_ref().unwrap()).to_string();
                (text(0), text(1))
            })
            .collect()
    }
    let check = |all: &std::collections::HashMap<String, String>, stage: &str| {
        for name in TRACKED {
            assert!(all.contains_key(name), "{stage}: SHOW ALL lacks {name}");
        }
    };
    let all = show_all(&mut handler, &mut client).await;
    check(&all, "start");
    for name in TRACKED {
        let shown = rs_scalar(&mut handler, &mut client, &format!("SHOW {name}")).await;
        assert_eq!(all[name], shown, "start: SHOW ALL vs SHOW {name}");
    }
    assert_eq!(all["row_security"], "on");
    let start = all;

    for sql in ["SET row_security = off", "SET search_path = app, public"] {
        handler.handle_single_query(sql).await.unwrap();
        assert!(error_sqlstate(&drain(&mut client).await).is_none(), "{sql}");
    }
    let all = show_all(&mut handler, &mut client).await;
    assert_eq!(all["row_security"], "off");
    assert_eq!(
        all["search_path"],
        rs_scalar(&mut handler, &mut client, "SHOW search_path").await
    );
    assert_ne!(all["search_path"], start["search_path"]);

    handler.handle_single_query("RESET row_security").await.unwrap();
    let _ = drain(&mut client).await;
    let all = show_all(&mut handler, &mut client).await;
    assert_eq!(all["row_security"], "on", "after RESET");
    assert_ne!(
        all["search_path"], start["search_path"],
        "RESET of one name leaves the other"
    );

    handler.handle_single_query("SET row_security = off").await.unwrap();
    let _ = drain(&mut client).await;
    handler.handle_single_query("DISCARD ALL").await.unwrap();
    assert!(error_sqlstate(&drain(&mut client).await).is_none());
    let all = show_all(&mut handler, &mut client).await;
    for name in TRACKED {
        assert_eq!(all[name], start[name], "after DISCARD ALL: {name}");
        let shown = rs_scalar(&mut handler, &mut client, &format!("SHOW {name}")).await;
        assert_eq!(all[name], shown, "after DISCARD ALL: SHOW ALL vs SHOW {name}");
    }
}

/// The HeliosProxy contract, continued: the CommandComplete tag of `SHOW ALL`
/// and `SHOW <name>` is exactly `SHOW`, as PostgreSQL sends, on the simple and
/// the extended protocol (4.42.0 sent `SELECT n` on the simple protocol).
#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn show_command_tag_is_show_on_both_protocols() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (mut handler, mut client) = test_handler(db);
    let statements = [
        "SHOW ALL",
        "show all;",
        "SHOW TimeZone",
        "SHOW search_path",
        "SHOW row_security",
        "SHOW work_mem",
        "SHOW server_version",
        "SHOW idle_session_timeout",
    ];
    for sql in statements {
        handler.handle_single_query(sql).await.unwrap();
        let out = drain(&mut client).await;
        assert!(error_sqlstate(&out).is_none(), "simple {sql}");
        assert_eq!(command_tags(&out), vec!["SHOW".to_string()], "simple {sql}");
    }
    for (i, sql) in statements.iter().enumerate() {
        let stmt = format!("s_tag{i}");
        let portal = format!("p_tag{i}");
        handler
            .handle_parse_extended(stmt.clone(), (*sql).to_string(), vec![])
            .await
            .unwrap();
        handler
            .handle_bind_extended(portal.clone(), stmt, vec![], vec![], vec![])
            .await
            .unwrap();
        handler.handle_execute_extended(portal, 0).await.unwrap();
        let out = drain(&mut client).await;
        assert!(error_sqlstate(&out).is_none(), "extended {sql}");
        assert_eq!(command_tags(&out), vec!["SHOW".to_string()], "extended {sql}");
    }
}

// ---------------------------------------------------------------------------
// v01.4 (GitHub #54 part 2): DEALLOCATE reaches protocol-level prepared
// statements; an unknown statement name is SQLSTATE 26000.
// ---------------------------------------------------------------------------

/// Parse one named statement through the dispatcher and Sync.
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::large_futures
)]
fn v014_parse<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    name: &'a str,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = ()> + 'a>> {
    use super::messages::FrontendMessage;
    Box::pin(async move {
        handler
            .dispatch_message(FrontendMessage::Parse {
                statement_name: name.into(),
                query: sql.into(),
                param_types: vec![],
            })
            .await
            .expect("parse");
        handler.dispatch_message(FrontendMessage::Sync).await.expect("sync");
        let out = drain(client).await;
        assert!(sqlstates(&out).is_empty(), "parse `{sql}`: {:?}", sqlstates(&out));
    })
}

/// Bind + Execute + Sync of a stored statement; the wire bytes.
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::large_futures
)]
fn v014_bind_execute<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    name: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + 'a>> {
    use super::messages::FrontendMessage;
    Box::pin(async move {
        handler
            .dispatch_message(FrontendMessage::Bind {
                portal_name: String::new(),
                statement_name: name.into(),
                param_formats: vec![],
                params: vec![],
                result_formats: vec![],
            })
            .await
            .expect("bind dispatch");
        handler
            .dispatch_message(FrontendMessage::Execute {
                portal_name: String::new(),
                max_rows: 0,
            })
            .await
            .expect("execute dispatch");
        handler.dispatch_message(FrontendMessage::Sync).await.expect("sync");
        drain(client).await
    })
}

#[tokio::test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::large_futures
)]
async fn v014_deallocate_drops_a_protocol_level_statement() {
    for (spelling, name) in [
        ("DEALLOCATE s1", "s1"),
        ("DEALLOCATE \"s1\"", "s1"),
        ("DEALLOCATE PREPARE s1", "s1"),
        ("deallocate prepare \"S_1\";", "S_1"),
        ("DEALLOCATE _pg3_0", "_pg3_0"),
        ("DEALLOCATE S_1", "S_1"),
    ] {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
        let (mut handler, mut client) = test_handler(db);
        v014_parse(&mut handler, &mut client, name, "SELECT 1").await;
        let out = v014_bind_execute(&mut handler, &mut client, name).await;
        assert!(sqlstates(&out).is_empty(), "{spelling}: before: {:?}", sqlstates(&out));

        let out = wire_query(&mut handler, &mut client, spelling).await;
        assert_eq!(command_tags(&out), vec!["DEALLOCATE".to_string()], "{spelling}");
        assert!(sqlstates(&out).is_empty(), "{spelling}: {:?}", sqlstates(&out));

        let out = v014_bind_execute(&mut handler, &mut client, name).await;
        assert_eq!(
            sqlstates(&out).first().map(String::as_str),
            Some("26000"),
            "{spelling}: Bind after DEALLOCATE"
        );
    }
}

#[tokio::test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::large_futures
)]
async fn v014_unknown_statement_is_26000_everywhere() {
    use super::messages::{DescribeTarget, FrontendMessage};
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);
    assert_wire_sqlstate(&mut handler, &mut client, "DEALLOCATE nosuch", "26000").await;
    assert_wire_sqlstate(&mut handler, &mut client, "DEALLOCATE \"NoSuch\"", "26000").await;
    // Bind to a statement that was never parsed.
    let out = v014_bind_execute(&mut handler, &mut client, "never").await;
    assert_eq!(sqlstates(&out).first().map(String::as_str), Some("26000"), "Bind");
    // Describe of one.
    handler
        .dispatch_message(FrontendMessage::Describe {
            target: DescribeTarget::Statement,
            name: "never".into(),
        })
        .await
        .expect("describe dispatch");
    handler.dispatch_message(FrontendMessage::Sync).await.expect("sync");
    let out = drain(&mut client).await;
    assert_eq!(sqlstates(&out), vec!["26000".to_string()], "Describe");
    // SQL EXECUTE of an unknown name.
    assert_wire_sqlstate(&mut handler, &mut client, "EXECUTE nosuch", "26000").await;
}

#[tokio::test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::large_futures
)]
async fn v014_deallocate_all_through_the_extended_protocol_keeps_its_portal() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);
    v014_parse(&mut handler, &mut client, "_pg3_0", "SELECT 1").await;
    v014_parse(&mut handler, &mut client, "_pg3_1", "SELECT 2").await;
    wire_setup(&mut handler, &mut client, "PREPARE sqlp AS SELECT 3").await;

    // psycopg 3 sends DEALLOCATE ALL on the unnamed statement.
    Box::pin(handler.dispatch_message(FrontendMessage::Parse {
        statement_name: String::new(),
        query: "DEALLOCATE ALL".into(),
        param_types: vec![],
    }))
    .await
    .expect("parse");
    let out = v014_bind_execute(&mut handler, &mut client, "").await;
    assert!(sqlstates(&out).is_empty(), "DEALLOCATE ALL: {:?}", sqlstates(&out));
    assert_eq!(command_tags(&out), vec!["DEALLOCATE ALL".to_string()]);
    assert_eq!(
        parse_messages(&out).iter().filter(|(ty, _)| *ty == b'Z').count(),
        1,
        "exactly one ReadyForQuery (the Sync's)"
    );

    for name in ["_pg3_0", "_pg3_1"] {
        let out = v014_bind_execute(&mut handler, &mut client, name).await;
        assert_eq!(
            sqlstates(&out).first().map(String::as_str),
            Some("26000"),
            "{name} must be gone"
        );
    }
    assert_wire_sqlstate(&mut handler, &mut client, "EXECUTE sqlp", "26000").await;
    // The same name can be parsed again.
    v014_parse(&mut handler, &mut client, "_pg3_0", "SELECT 7").await;
    let out = v014_bind_execute(&mut handler, &mut client, "_pg3_0").await;
    assert_eq!(first_data_row_text(&out).as_deref(), Some("7"));
}

#[tokio::test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::large_futures
)]
async fn v014_sql_prepare_deallocate_and_failed_block_recovery() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db);
    wire_setup(&mut handler, &mut client, "PREPARE p AS SELECT 1").await;
    let out = wire_query(&mut handler, &mut client, "DEALLOCATE p").await;
    assert_eq!(command_tags(&out), vec!["DEALLOCATE".to_string()]);
    assert_wire_sqlstate(&mut handler, &mut client, "DEALLOCATE p", "26000").await;

    // Inside a failed block DEALLOCATE is refused (25P02), after ROLLBACK it works.
    v014_parse(&mut handler, &mut client, "s9", "SELECT 1").await;
    wire_setup(&mut handler, &mut client, "BEGIN").await;
    let out = wire_query(&mut handler, &mut client, "SELECT * FROM missing_table").await;
    assert_eq!(sqlstates(&out).len(), 1);
    assert_wire_sqlstate(&mut handler, &mut client, "DEALLOCATE ALL", "25P02").await;
    wire_setup(&mut handler, &mut client, "ROLLBACK").await;
    let out = wire_query(&mut handler, &mut client, "DEALLOCATE ALL").await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(command_tags(&out), vec!["DEALLOCATE ALL".to_string()]);
    let out = v014_bind_execute(&mut handler, &mut client, "s9").await;
    assert_eq!(sqlstates(&out).first().map(String::as_str), Some("26000"));
}

// ---------------------------------------------------------------------------
// GitHub #54 part 1: binary-format parameters are decoded by the parameter's
// declared or inferred type; GitHub #52: a boolean result stays boolean when
// an argument is a bound parameter.
// ---------------------------------------------------------------------------

/// Parse (declared types) / Bind (per-parameter formats) / Describe(portal) /
/// Execute / Sync through the dispatcher; the wire bytes after Parse.
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::large_futures
)]
async fn gh54_extended(
    handler: &mut PgConnectionHandler<DuplexStream>,
    client: &mut DuplexStream,
    sql: &str,
    param_types: Vec<i32>,
    param_formats: Vec<i16>,
    params: Vec<Option<Vec<u8>>>,
) -> Vec<u8> {
    use super::messages::{DescribeTarget, FrontendMessage};
    for msg in [
        FrontendMessage::Parse {
            statement_name: String::new(),
            query: sql.into(),
            param_types,
        },
        FrontendMessage::Bind {
            portal_name: String::new(),
            statement_name: String::new(),
            param_formats,
            params,
            result_formats: vec![],
        },
        FrontendMessage::Describe {
            target: DescribeTarget::Portal,
            name: String::new(),
        },
        FrontendMessage::Execute {
            portal_name: String::new(),
            max_rows: 0,
        },
        FrontendMessage::Sync,
    ] {
        handler.dispatch_message(msg).await.expect("dispatch");
    }
    drain(client).await
}

fn gh54_numeric(ndigits: i16, weight: i16, sign: u16, dscale: i16, groups: &[u16]) -> Vec<u8> {
    let mut out = Vec::new();
    out.extend_from_slice(&ndigits.to_be_bytes());
    out.extend_from_slice(&weight.to_be_bytes());
    out.extend_from_slice(&sign.to_be_bytes());
    out.extend_from_slice(&dscale.to_be_bytes());
    for g in groups {
        out.extend_from_slice(&g.to_be_bytes());
    }
    out
}

#[tokio::test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::large_futures
)]
async fn gh54_binary_date_and_friends_are_decoded_by_their_type() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute(
        "CREATE TABLE gh54 (id INT PRIMARY KEY, d DATE, t TIME, ts TIMESTAMP, tz TIMESTAMPTZ, \
         b BOOLEAN, f DOUBLE PRECISION, n NUMERIC(12,4))",
    )
    .expect("create");
    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    // 2024-06-01 is 8918 days after 2000-01-01; [0, 0, 35, 80] (9040) is the
    // value from the report: 2024-10-01.
    let date_days: i32 = 9040;
    let time_micros: i64 = (13 * 3600 + 14 * 60 + 15) * 1_000_000 + 250_000;
    let ts_micros: i64 = 9040 * 86_400_000_000 + 3_600_000_000;
    let insert = "INSERT INTO gh54 VALUES ($1, $2, $3, $4, $5, $6, $7, $8)";
    let params = vec![
        Some(1i32.to_be_bytes().to_vec()),
        Some(date_days.to_be_bytes().to_vec()),
        Some(time_micros.to_be_bytes().to_vec()),
        Some(ts_micros.to_be_bytes().to_vec()),
        Some(ts_micros.to_be_bytes().to_vec()),
        Some(vec![1u8]),
        Some(2.5f64.to_be_bytes().to_vec()),
        // -12345.6789: groups 1, 2345 . 6789, weight 1, dscale 4
        Some(gh54_numeric(3, 1, 0x4000, 4, &[1, 2345, 6789])),
    ];
    // Declared types (psycopg 3 declares them) …
    let out = gh54_extended(
        &mut handler,
        &mut client,
        insert,
        vec![23, 1082, 1083, 1114, 1184, 16, 701, 1700],
        vec![1; 8],
        params.clone(),
    )
    .await;
    assert!(
        sqlstates(&out).is_empty(),
        "declared binary insert: {:?}",
        sqlstates(&out)
    );
    // … and left to the server (OID 0, inferred from the target columns).
    let mut params2 = params;
    params2[0] = Some(2i32.to_be_bytes().to_vec());
    let out = gh54_extended(&mut handler, &mut client, insert, vec![0; 8], vec![1; 8], params2).await;
    assert!(
        sqlstates(&out).is_empty(),
        "inferred binary insert: {:?}",
        sqlstates(&out)
    );

    let rows = db
        .query("SELECT id, d::text, t::text, b, f, n::text FROM gh54 ORDER BY id", &[])
        .expect("select");
    assert_eq!(rows.len(), 2);
    for row in &rows {
        assert_eq!(row.values[1], crate::Value::String("2024-10-01".into()), "{row:?}");
        assert_eq!(row.values[2], crate::Value::String("13:14:15.250000".into()), "{row:?}");
        assert_eq!(row.values[3], crate::Value::Boolean(true), "{row:?}");
        assert_eq!(row.values[4], crate::Value::Float8(2.5), "{row:?}");
        assert_eq!(row.values[5], crate::Value::String("-12345.6789".into()), "{row:?}");
    }

    // A binary DATE in a WHERE clause (the report's shape).
    let out = gh54_extended(
        &mut handler,
        &mut client,
        "SELECT id FROM gh54 WHERE d = $1 ORDER BY id",
        vec![1082],
        vec![1],
        vec![Some(date_days.to_be_bytes().to_vec())],
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(data_rows(&out).len(), 2);
}

/// GH#40: LISTEN / UNLISTEN inside a transaction block take effect at COMMIT
/// and are undone by ROLLBACK (and by ROLLBACK TO SAVEPOINT), as in
/// PostgreSQL; `pg_listening_channels()` lists the committed channels.
#[test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::large_futures
)]
fn gh54_binary_decoders() {
    use super::prepared::decode_parameter;
    use crate::Value;
    let date = decode_parameter(&[0, 0, 35, 80], 1, 1082).expect("date");
    assert_eq!(
        date,
        Value::Date(chrono::NaiveDate::from_ymd_opt(2024, 10, 1).expect("d"))
    );
    let before = decode_parameter(&(-1i32).to_be_bytes(), 1, 1082).expect("date");
    assert_eq!(
        before,
        Value::Date(chrono::NaiveDate::from_ymd_opt(1999, 12, 31).expect("d"))
    );
    assert!(decode_parameter(&[0, 0, 35], 1, 1082).is_err());
    assert!(
        decode_parameter(&i32::MAX.to_be_bytes(), 1, 1082).is_err(),
        "infinity is refused, not guessed"
    );
    let midnight = decode_parameter(&0i64.to_be_bytes(), 1, 1083).expect("time");
    assert_eq!(
        midnight,
        Value::Time(chrono::NaiveTime::from_hms_opt(0, 0, 0).expect("t"))
    );
    for (bytes, want) in [
        (gh54_numeric(0, 0, 0, 0, &[]), "0"),
        (gh54_numeric(0, 0, 0, 2, &[]), "0.00"),
        (gh54_numeric(1, 0, 0, 0, &[42]), "42"),
        (gh54_numeric(1, -1, 0, 2, &[500]), "0.05"),
        (gh54_numeric(2, 0, 0, 2, &[1, 5000]), "1.50"),
        (gh54_numeric(1, 2, 0, 0, &[1]), "100000000"),
        (gh54_numeric(3, 1, 0x4000, 4, &[1, 2345, 6789]), "-12345.6789"),
        (gh54_numeric(1, -2, 0, 6, &[1200]), "0.000012"),
        (gh54_numeric(0, 0, 0xC000, 0, &[]), "NaN"),
    ] {
        assert_eq!(
            decode_parameter(&bytes, 1, 1700).expect("numeric"),
            Value::Numeric(want.into()),
            "{want}"
        );
    }
    assert!(
        decode_parameter(&gh54_numeric(2, 0, 0, 0, &[1]), 1, 1700).is_err(),
        "short payload"
    );
}

#[tokio::test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::large_futures
)]
async fn gh52_boolean_results_are_boolean_with_bound_parameters() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE gh52 (id INT PRIMARY KEY, data TEXT)")
        .expect("create");
    db.execute("INSERT INTO gh52 VALUES (1, 'x')").expect("insert");
    let (mut handler, mut client) = test_handler(db);
    for (sql, types, param) in [
        ("SELECT pg_try_advisory_lock($1)", vec![20], 72707390i64.to_string()),
        (
            "SELECT pg_try_advisory_lock($1) AS got",
            vec![0],
            72707391i64.to_string(),
        ),
        ("SELECT $1::int = 1", vec![0], "1".to_string()),
        ("SELECT data = $1 FROM gh52", vec![0], "x".to_string()),
        ("SELECT data = $1 FROM gh52", vec![25], "x".to_string()),
        ("SELECT NOT ($1::int = 2)", vec![0], "1".to_string()),
        ("SELECT data LIKE $1 FROM gh52", vec![0], "x%".to_string()),
    ] {
        let out = gh54_extended(
            &mut handler,
            &mut client,
            sql,
            types,
            vec![0],
            vec![Some(param.into_bytes())],
        )
        .await;
        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
        let rd = row_description(&out);
        assert_eq!(rd.len(), 1, "{sql}");
        let oid = rd.first().map(|(_, oid)| *oid);
        assert_eq!(oid, Some(16), "{sql}: the result is boolean (OID 16), not {oid:?}");
        assert_eq!(first_data_row_text(&out).as_deref(), Some("t"), "{sql}");
    }
    let out = gh54_extended(
        &mut handler,
        &mut client,
        "SELECT pg_advisory_unlock($1)",
        vec![20],
        vec![1],
        vec![Some(72707390i64.to_be_bytes().to_vec())],
    )
    .await;
    assert!(sqlstates(&out).is_empty(), "{:?}", sqlstates(&out));
    assert_eq!(row_description(&out).first().map(|(_, oid)| *oid), Some(16));
}

/// GH#40: LISTEN / UNLISTEN inside a transaction block take effect at COMMIT
/// and are undone by ROLLBACK (and by ROLLBACK TO SAVEPOINT), as in
/// PostgreSQL; `pg_listening_channels()` lists the committed channels.
#[test]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::large_futures,
    clippy::assert_is_empty
)]
fn listen_and_unlisten_in_a_block_wait_for_commit() {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async move {
                    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
                    let (mut a, mut ca) = test_handler(db.clone());
                    let (mut b, mut cb) = test_handler(db.clone());
                    let heard = |bytes: &[u8]| parse_messages(bytes).iter().filter(|(ty, _)| *ty == b'A').count();
                    let channels = |bytes: &[u8]| -> Vec<String> {
                        data_rows(bytes)
                            .into_iter()
                            .map(|row| String::from_utf8(row[0].clone().unwrap()).unwrap())
                            .collect()
                    };
                    macro_rules! run {
                        ($h:expr, $c:expr, $sql:expr) => {{
                            $h.handle_single_query($sql).await.expect($sql);
                            drain(&mut $c).await
                        }};
                    }

                    // ROLLBACK undoes a LISTEN; inside the block it is not yet in effect.
                    run!(a, ca, "BEGIN");
                    run!(a, ca, "LISTEN c1");
                    let listed = run!(a, ca, "SELECT * FROM pg_listening_channels()");
                    assert!(channels(&listed).is_empty());
                    run!(a, ca, "ROLLBACK");
                    run!(b, cb, "NOTIFY c1, 'x'");
                    assert_eq!(heard(&run!(a, ca, "SELECT 1")), 0);
                    assert!(channels(&run!(a, ca, "SELECT * FROM pg_listening_channels()")).is_empty());

                    // COMMIT makes it real; ROLLBACK TO SAVEPOINT drops a later one.
                    run!(a, ca, "BEGIN");
                    run!(a, ca, "LISTEN c1");
                    run!(a, ca, "SAVEPOINT s");
                    run!(a, ca, "LISTEN c2");
                    run!(a, ca, "ROLLBACK TO SAVEPOINT s");
                    run!(a, ca, "COMMIT");
                    let listed = run!(a, ca, "SELECT * FROM pg_catalog.pg_listening_channels()");
                    assert_eq!(channels(&listed), vec!["c1".to_string()]);
                    run!(b, cb, "NOTIFY c1, 'y'");
                    assert_eq!(heard(&run!(a, ca, "SELECT 1")), 1);

                    // A rolled-back UNLISTEN * leaves the listen in place.
                    run!(a, ca, "BEGIN");
                    run!(a, ca, "UNLISTEN *");
                    run!(a, ca, "ROLLBACK");
                    run!(b, cb, "NOTIFY c1, 'z'");
                    assert_eq!(heard(&run!(a, ca, "SELECT 1")), 1);

                    // A committed UNLISTEN ends it.
                    run!(a, ca, "BEGIN");
                    run!(a, ca, "UNLISTEN c1");
                    run!(a, ca, "COMMIT");
                    assert!(channels(&run!(a, ca, "SELECT * FROM pg_listening_channels()")).is_empty());
                    run!(b, cb, "NOTIFY c1, 'w'");
                    assert_eq!(heard(&run!(a, ca, "SELECT 1")), 0);
                });
        })
        .expect("spawn")
        .join()
        .expect("test thread");
}

/// v04.5: a PL/pgSQL procedure's IF takes the branch its condition selects
/// when CALLed over the wire, on the simple and the extended protocol (where
/// the argument arrives as a bound parameter).
#[tokio::test]
#[allow(
    clippy::expect_used,
    clippy::unwrap_used,
    clippy::indexing_slicing,
    clippy::large_futures
)]
async fn wire_call_plpgsql_if_takes_the_selected_branch_on_both_protocols() {
    use super::messages::FrontendMessage;
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let (mut handler, mut client) = test_handler(db.clone());
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE TABLE wire_branch (n INT, branch TEXT)",
    )
    .await;
    wire_setup(
        &mut handler,
        &mut client,
        "CREATE PROCEDURE wire_branch_p(n INT) LANGUAGE plpgsql AS $$ BEGIN \
         IF $n > 0 THEN INSERT INTO wire_branch VALUES ($n, 'positive'); \
         ELSIF $n = 0 THEN INSERT INTO wire_branch VALUES ($n, 'zero'); \
         ELSE INSERT INTO wire_branch VALUES ($n, 'negative'); END IF; END $$",
    )
    .await;

    let simple = wire_query(&mut handler, &mut client, "CALL wire_branch_p(5)").await;
    assert!(
        sqlstates(&simple).is_empty(),
        "simple CALL failed: {:?}",
        sqlstates(&simple)
    );

    handler
        .dispatch_message(FrontendMessage::Parse {
            statement_name: "s_branch".into(),
            query: "CALL wire_branch_p($1)".into(),
            param_types: vec![23],
        })
        .await
        .expect("parse");
    handler
        .dispatch_message(FrontendMessage::Bind {
            portal_name: "p_branch".into(),
            statement_name: "s_branch".into(),
            param_formats: vec![0],
            params: vec![Some(b"-3".to_vec())],
            result_formats: vec![],
        })
        .await
        .expect("bind");
    handler
        .dispatch_message(FrontendMessage::Execute {
            portal_name: "p_branch".into(),
            max_rows: 0,
        })
        .await
        .expect("execute");
    let extended = drain(&mut client).await;
    assert!(
        sqlstates(&extended).is_empty(),
        "extended CALL failed: {:?}",
        sqlstates(&extended)
    );

    let rows = db.query("SELECT n, branch FROM wire_branch ORDER BY n", &[]).unwrap();
    let got: Vec<(String, String)> = rows
        .iter()
        .map(|r| (r.values[0].to_string(), r.values[1].to_string()))
        .collect();
    assert_eq!(rows.len(), 2, "one row per CALL, got {got:?}");
    assert_eq!(rows[0].values[0], crate::Value::Int4(-3));
    assert_eq!(rows[0].values[1], crate::Value::String("negative".into()));
    assert_eq!(rows[1].values[0], crate::Value::Int4(5));
    assert_eq!(rows[1].values[1], crate::Value::String("positive".into()));
}

/// Run one statement through Parse / Bind / Execute with text parameters.
/// Boxed so multi-statement tests on 2 MiB threads do not accumulate inline
/// handler future frames on the stack.
#[allow(clippy::unwrap_used, clippy::expect_used)]
fn extended_run<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    sql: &'a str,
    params: &[&str],
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + 'a>> {
    let values: Vec<Option<Vec<u8>>> = params.iter().map(|p| Some(p.as_bytes().to_vec())).collect();
    Box::pin(async move {
        Box::pin(handler.handle_parse_extended("x".into(), sql.into(), vec![]))
            .await
            .expect("parse");
        Box::pin(handler.handle_bind_extended(
            "xp".into(),
            "x".into(),
            vec![0; values.len()],
            values,
            vec![],
        ))
        .await
        .expect("bind");
        let mut out = Vec::new();
        let mut buf = vec![0u8; 65536];
        let mut exec_fut = Box::pin(handler.handle_execute_extended("xp".into(), 0));
        let mut client_open = true;
        loop {
            if client_open {
                tokio::select! {
                    res = &mut exec_fut => {
                        res.expect("execute");
                        break;
                    }
                    read_res = client.read(&mut buf) => {
                        match read_res {
                            Ok(0) | Err(_) => client_open = false,
                            Ok(n) => out.extend_from_slice(&buf[..n]),
                        }
                    }
                }
            } else {
                exec_fut.await.expect("execute");
                break;
            }
        }
        out.extend_from_slice(&drain(client).await);
        out
    })
}

#[allow(clippy::expect_used)]
fn extended_parse_expect_err<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    name: &'a str,
    sql: &'a str,
    msg: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = crate::Error> + 'a>> {
    Box::pin(async move {
        Box::pin(handler.handle_parse_extended(name.into(), sql.into(), vec![]))
            .await
            .expect_err(msg)
    })
}

/// v06.1: a bound `UPDATE … WHERE id = $1` inside BEGIN, after an INSERT of
/// that id, changes the staged row (UPDATE 1), also while another connection
/// holds a transaction open.
#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn bound_pk_update_in_a_transaction_finds_the_staged_row() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE w (id INT PRIMARY KEY, v INT)")
        .expect("create");
    db.execute("INSERT INTO w VALUES (1, 0)").expect("seed");
    let (mut other, mut other_client) = test_handler(Arc::clone(&db));
    let (mut handler, mut client) = test_handler(Arc::clone(&db));
    for (round, hold_other) in [false, true].into_iter().enumerate() {
        if hold_other {
            extended_run(&mut other, &mut other_client, "BEGIN", &[]).await;
            extended_run(&mut other, &mut other_client, "SELECT v FROM w WHERE id = 1", &[]).await;
        }
        let id = (10 + round).to_string();
        extended_run(&mut handler, &mut client, "BEGIN", &[]).await;
        extended_run(&mut handler, &mut client, "INSERT INTO w VALUES ($1, 0)", &[&id]).await;
        let out = extended_run(&mut handler, &mut client, "UPDATE w SET v = 7 WHERE id = $1", &[&id]).await;
        assert!(
            command_tags(&out).iter().any(|t| t == "UPDATE 1"),
            "{:?}",
            command_tags(&out)
        );
        let out = extended_run(&mut handler, &mut client, "UPDATE w SET v = 8 WHERE id = $1", &["1"]).await;
        assert!(
            command_tags(&out).iter().any(|t| t == "UPDATE 1"),
            "{:?}",
            command_tags(&out)
        );
        extended_run(&mut handler, &mut client, "COMMIT", &[]).await;
        if hold_other {
            extended_run(&mut other, &mut other_client, "COMMIT", &[]).await;
        }
    }
    let rows = db.query("SELECT id, v FROM w ORDER BY id", &[]).expect("rows");
    assert_eq!(rows.len(), 3);
}

/// v05.8: `AS OF TIMESTAMP $1` is described as timestamptz (1184).
#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn as_of_timestamp_parameter_is_described_as_timestamptz() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE h (id INT PRIMARY KEY, v INT)")
        .expect("create");
    let (mut handler, mut client) = test_handler(db);
    handler
        .handle_parse_extended(
            "d".into(),
            "SELECT v FROM h AS OF TIMESTAMP $1 WHERE id = $2".into(),
            vec![],
        )
        .await
        .expect("parse");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "d".into())
        .await
        .expect("describe");
    let bytes = drain(&mut client).await;
    let (_, payload) = parse_messages(&bytes)
        .into_iter()
        .find(|(kind, _)| *kind == b't')
        .expect("ParameterDescription");
    let count = i16::from_be_bytes([payload[0], payload[1]]) as usize;
    let oids: Vec<i32> = (0..count)
        .map(|i| {
            let at = 2 + i * 4;
            i32::from_be_bytes([payload[at], payload[at + 1], payload[at + 2], payload[at + 3]])
        })
        .collect();
    assert_eq!(oids, vec![1184, 23]);
}

/// Adversarial fix (Slice 10A/10B): literal-normalized SELECT queries have 0 client
/// parameters and must reject non-empty Bind parameter arrays instead of silently discarding them.
#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn normalized_select_bind_rejects_unexpected_parameters() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE norm_bind_t (id INT PRIMARY KEY, v INT)")
        .expect("create");
    db.execute("INSERT INTO norm_bind_t VALUES (42, 7)").expect("insert");
    let (mut handler, _client) = test_handler(db);
    handler
        .handle_parse_extended("nb".into(), "SELECT v FROM norm_bind_t WHERE id = 42".into(), vec![])
        .await
        .expect("parse normalized select");
    let err = handler
        .handle_bind_extended("".into(), "nb".into(), vec![0], vec![Some(b"99".to_vec())], vec![])
        .await
        .expect_err("binding 1 param to 0-param normalized query must error");
    assert!(
        err.to_string().contains("Parameter count mismatch: expected 0, got 1"),
        "unexpected error message: {err}"
    );
}

#[test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
fn extended_query_deep_set_ops_and_54001_on_2mib_stack() {
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio current_thread runtime");
            rt.block_on(async {
                let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
                let (mut handler, mut client) = test_handler(db);

                // 1. 64-way EXCEPT (literal, at MAX_LEXICAL_SET_OPS) via Extended Query
                let sql_64_except = (0..64_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");
                let out = extended_run(&mut handler, &mut client, &sql_64_except, &[]).await;
                assert!(sqlstates(&out).is_empty(), "sqlstates={:?}", sqlstates(&out));
                let rows = data_rows(&out);
                assert_eq!(rows.len(), 1);
                assert_eq!(rows[0][0].as_deref(), Some(b"0".as_slice()));

                // 2. 64-way EXCEPT with $1 parameter
                let mut parts = Vec::with_capacity(64);
                parts.push("SELECT $1::int AS v".to_string());
                for i in 1..64_i32 {
                    parts.push(format!("SELECT {i} AS v"));
                }
                let sql_64_param = parts.join(" EXCEPT ");
                let out0 = extended_run(&mut handler, &mut client, &sql_64_param, &["0"]).await;
                assert!(sqlstates(&out0).is_empty(), "sqlstates={:?}", sqlstates(&out0));
                assert_eq!(data_rows(&out0).len(), 1);
                assert_eq!(data_rows(&out0)[0][0].as_deref(), Some(b"0".as_slice()));
                let out1 = extended_run(&mut handler, &mut client, &sql_64_param, &["1"]).await;
                assert!(sqlstates(&out1).is_empty(), "sqlstates={:?}", sqlstates(&out1));
                assert!(data_rows(&out1).is_empty());

                // 3. 64-way UNION ALL (63 set ops) via Extended Query
                let sql_64_union = (0..64_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ");
                let out_u = extended_run(&mut handler, &mut client, &sql_64_union, &[]).await;
                assert!(sqlstates(&out_u).is_empty(), "sqlstates={:?}", sqlstates(&out_u));
                assert_eq!(data_rows(&out_u).len(), 64);

                // 4. EXPLAIN & FROM-subquery over 64-way EXCEPT
                let explain_sql = format!("EXPLAIN {sql_64_except}");
                let out_exp = extended_run(&mut handler, &mut client, &explain_sql, &[]).await;
                assert!(sqlstates(&out_exp).is_empty(), "sqlstates={:?}", sqlstates(&out_exp));
                assert!(!data_rows(&out_exp).is_empty());

                let sub_sql = format!("SELECT * FROM ({sql_64_except}) AS sub");
                let out_sub = extended_run(&mut handler, &mut client, &sub_sql, &[]).await;
                assert!(sqlstates(&out_sub).is_empty(), "sqlstates={:?}", sqlstates(&out_sub));
                assert_eq!(data_rows(&out_sub).len(), 1);
                assert_eq!(data_rows(&out_sub)[0][0].as_deref(), Some(b"0".as_slice()));

                // 5. Non-public search_path
                let _ = extended_run(&mut handler, &mut client, "CREATE SCHEMA custom_ns", &[]).await;
                let _ = extended_run(&mut handler, &mut client, "SET search_path = custom_ns", &[]).await;
                let out_ns = extended_run(&mut handler, &mut client, &sql_64_except, &[]).await;
                assert!(sqlstates(&out_ns).is_empty(), "sqlstates={:?}", sqlstates(&out_ns));
                assert_eq!(data_rows(&out_ns).len(), 1);

                // 6. Deep subquery inside COALESCE in FROM subquery via Extended Query
                let coalesce_sub_sql = format!(
                    "SELECT * FROM (SELECT COALESCE(({sql_64_except}), 0) AS v) AS sub"
                );
                let out_coal = extended_run(&mut handler, &mut client, &coalesce_sub_sql, &[]).await;
                assert!(sqlstates(&out_coal).is_empty(), "sqlstates={:?}", sqlstates(&out_coal));
                assert_eq!(data_rows(&out_coal).len(), 1);
                assert_eq!(data_rows(&out_coal)[0][0].as_deref(), Some(b"0".as_slice()));

                // 7. 66-way (65 set ops) and 4098-way EXCEPT/UNION ALL reject with 54001
                let sql_66_except = (0..66_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");
                let err_66 = extended_parse_expect_err(
                    &mut handler,
                    "too_deep_66",
                    &sql_66_except,
                    "66-way EXCEPT must return 54001",
                )
                .await;
                assert_eq!(super::handler::sqlstate_for_error(&err_66), "54001", "got {err_66}");

                let sql_66_union = (0..66_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" UNION ALL ");
                let err_u66 = extended_parse_expect_err(
                    &mut handler,
                    "too_deep_u66",
                    &sql_66_union,
                    "66-way UNION ALL must return 54001",
                )
                .await;
                assert_eq!(super::handler::sqlstate_for_error(&err_u66), "54001", "got {err_u66}");

                let sql_4098_except = (0..4098_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");
                let err = extended_parse_expect_err(
                    &mut handler,
                    "too_deep",
                    &sql_4098_except,
                    "4098-way EXCEPT must return 54001",
                )
                .await;
                assert_eq!(super::handler::sqlstate_for_error(&err), "54001", "got {err}");

                let win_sql = format!("SELECT count(*) OVER (PARTITION BY ({sql_4098_except}))");
                let win_err = extended_parse_expect_err(
                    &mut handler,
                    "too_deep_win",
                    &win_sql,
                    "4098-way window PARTITION BY must return 54001",
                )
                .await;
                assert_eq!(super::handler::sqlstate_for_error(&win_err), "54001", "got {win_err}");

                let _ = extended_run(
                    &mut handler,
                    &mut client,
                    "CREATE TABLE pg_conf_t (id INT PRIMARY KEY, v INT)",
                    &[],
                )
                .await;
                let upsert_sql = format!(
                    "INSERT INTO pg_conf_t VALUES (1, 10) ON CONFLICT (id) \
                     DO UPDATE SET v = ({sql_4098_except})"
                );
                let upsert_err = extended_parse_expect_err(
                    &mut handler,
                    "too_deep_upsert",
                    &upsert_sql,
                    "4098-way ON CONFLICT DO UPDATE must return 54001",
                )
                .await;
                assert_eq!(
                    super::handler::sqlstate_for_error(&upsert_err),
                    "54001",
                    "got {upsert_err}"
                );

                let ok_after = extended_run(&mut handler, &mut client, "SELECT 42 AS v", &[]).await;
                assert!(sqlstates(&ok_after).is_empty());
                assert_eq!(data_rows(&ok_after)[0][0].as_deref(), Some(b"42".as_slice()));
            });
        })
        .expect("spawn 2 MiB thread");
    handle.join().expect("2 MiB thread finished without overflow");
}

#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn pg_extended_and_simple_explain_analyze_parity() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE ea_t (id INT PRIMARY KEY, v INT)")
        .expect("create");
    db.execute("INSERT INTO ea_t VALUES (1, 10), (2, 20), (3, 30)")
        .expect("seed");
    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    // Helper: Describe(Statement) + Execute via extended_run, verifying RowDescription + EXPLAIN tag.
    let join_rows = |out: &[u8]| -> String {
        data_rows(out)
            .into_iter()
            .filter_map(|r| r.into_iter().next().flatten())
            .map(|b| String::from_utf8_lossy(&b).into_owned())
            .collect::<Vec<_>>()
            .join("\n")
    };

    // 1. Extended Describe(Statement) + Execute: EXPLAIN ANALYZE SELECT 1 AS v
    handler
        .handle_parse_extended("ea1".into(), "EXPLAIN ANALYZE SELECT 1 AS v".into(), vec![])
        .await
        .expect("parse");
    handler
        .handle_describe_extended(super::messages::DescribeTarget::Statement, "ea1".into())
        .await
        .expect("describe");
    let desc_bytes = drain(&mut client).await;
    assert_eq!(row_description(&desc_bytes), vec![("QUERY PLAN".to_string(), 25)]);
    assert!(!parse_messages(&desc_bytes).iter().any(|(ty, _)| *ty == b'n'));

    let out_ea1 = extended_run(&mut handler, &mut client, "EXPLAIN ANALYZE SELECT 1 AS v", &[]).await;
    assert!(sqlstates(&out_ea1).is_empty(), "sqlstates={:?}", sqlstates(&out_ea1));
    assert_eq!(command_tags(&out_ea1), vec!["EXPLAIN"]);
    let body_ea1 = join_rows(&out_ea1);
    assert!(body_ea1.contains("Execution Time"), "{body_ea1}");
    assert!(body_ea1.contains("Actual Rows    : 1"), "{body_ea1}");

    // 2. Extended parameterized EXPLAIN ANALYZE + wire result cache bypass verification
    let param_sql = "EXPLAIN ANALYZE SELECT id FROM ea_t WHERE id > $1";
    let out_p1 = extended_run(&mut handler, &mut client, param_sql, &["1"]).await;
    assert_eq!(command_tags(&out_p1), vec!["EXPLAIN"]);
    let body_p1 = join_rows(&out_p1);
    assert!(body_p1.contains("Actual Rows    : 2"), "{body_p1}");

    let out_p2 = extended_run(&mut handler, &mut client, param_sql, &["999"]).await;
    assert_eq!(command_tags(&out_p2), vec!["EXPLAIN"]);
    let body_p2 = join_rows(&out_p2);
    assert!(
        body_p2.contains("Actual Rows    : 0"),
        "expected cache bypass with Actual Rows 0, got: {body_p2}"
    );

    // 3. Variants: (ANALYZE), (ANALYZE, FORMAT JSON), (ANALYZE FALSE), SELECT 1 AS analyze
    for sql in [
        "EXPLAIN (ANALYZE) SELECT 1 AS v",
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT 1 AS v",
        "EXPLAIN (ANALYZE FALSE) SELECT 1 AS v",
        "EXPLAIN SELECT 1 AS analyze",
    ] {
        handler
            .handle_parse_extended("v".into(), sql.into(), vec![])
            .await
            .expect("parse variant");
        handler
            .handle_describe_extended(super::messages::DescribeTarget::Statement, "v".into())
            .await
            .expect("describe variant");
        let desc = drain(&mut client).await;
        assert_eq!(row_description(&desc), vec![("QUERY PLAN".to_string(), 25)], "{sql}");

        let out = extended_run(&mut handler, &mut client, sql, &[]).await;
        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
        assert_eq!(command_tags(&out), vec!["EXPLAIN"], "{sql}");
        assert!(!data_rows(&out).is_empty(), "{sql} returned 0 DataRows");
    }

    // 4. Simple Query parity (including DML EXPLAIN ANALYZE INSERT without mutation)
    for sql in [
        "EXPLAIN ANALYZE SELECT 1 AS v",
        "EXPLAIN (ANALYZE, FORMAT JSON) SELECT 1 AS v",
        "EXPLAIN ANALYZE INSERT INTO ea_t VALUES (99, 99)",
    ] {
        handler.handle_single_query(sql).await.expect("simple explain");
        let out = drain(&mut client).await;
        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
        assert_eq!(row_description(&out), vec![("QUERY PLAN".to_string(), 25)], "{sql}");
        assert_eq!(command_tags(&out), vec!["EXPLAIN"], "{sql}");
        assert!(!data_rows(&out).is_empty(), "{sql} returned 0 DataRows");
    }

    // 5. Extended EXPLAIN ANALYZE INSERT with bound params
    let out_dml = extended_run(
        &mut handler,
        &mut client,
        "EXPLAIN ANALYZE INSERT INTO ea_t VALUES ($1, $2)",
        &["99", "99"],
    )
    .await;
    assert_eq!(command_tags(&out_dml), vec!["EXPLAIN"]);
    let body_dml = join_rows(&out_dml);
    assert!(
        body_dml.contains("Execution Error:") && body_dml.contains("Operator not yet implemented"),
        "{body_dml}"
    );
    assert_eq!(db.query("SELECT id FROM ea_t", &[]).unwrap().len(), 3);
}

async fn simple_run(
    handler: &mut PgConnectionHandler<DuplexStream>,
    client: &mut DuplexStream,
    sql: &str,
) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 65536];
    let mut query_fut = Box::pin(handler.handle_single_query(sql));
    let mut client_open = true;
    loop {
        if client_open {
            tokio::select! {
                res = &mut query_fut => {
                    res.expect("simple query");
                    break;
                }
                read_res = client.read(&mut buf) => {
                    match read_res {
                        Ok(0) | Err(_) => client_open = false,
                        Ok(n) => out.extend_from_slice(&buf[..n]),
                    }
                }
            }
        } else {
            query_fut.await.expect("simple query");
            break;
        }
    }
    out.extend_from_slice(&drain(client).await);
    out
}

#[tokio::test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
async fn simple_and_extended_dml_with_column_named_returning_wires_cleanly() {
    use super::messages::{DescribeTarget, FrontendMessage};

    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    db.execute("CREATE TABLE ret_col_t (id INT PRIMARY KEY, v INT, returning INT)")
        .expect("create");
    db.execute("INSERT INTO ret_col_t VALUES (1, 10, 20)").expect("seed");

    let (mut handler, mut client) = test_handler(Arc::clone(&db));

    // SimpleQuery DML touching column `returning` without a RETURNING clause must NOT emit 'T' (RowDescription).
    for (sql, expected_tag) in [
        ("UPDATE ret_col_t SET returning = 88 WHERE id = 1", "UPDATE 1"),
        (
            "INSERT INTO ret_col_t (id, v, returning) VALUES (2, 30, 40)",
            "INSERT 0 1",
        ),
        ("DELETE FROM ret_col_t WHERE returning = 40", "DELETE 1"),
    ] {
        handler
            .dispatch_message(FrontendMessage::Query { query: sql.into() })
            .await
            .expect("simple query");
        let out = drain(&mut client).await;
        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
        let tags: Vec<u8> = parse_messages(&out).into_iter().map(|(ty, _)| ty).collect();
        assert!(!tags.contains(&b'T'), "{sql} emitted spurious RowDescription: {tags:?}");
        assert_eq!(command_tags(&out), vec![expected_tag.to_string()], "{sql}");
    }

    // SimpleQuery DML with a real RETURNING clause (including `RETURNING returning`) emits 'T', 'D', 'C', 'Z'.
    for (sql, expected_col, expected_cell, expected_tag) in [
        (
            "UPDATE ret_col_t SET returning = 99 WHERE id = 1 RETURNING id",
            "id",
            b"1".as_slice(),
            "UPDATE 1",
        ),
        (
            "UPDATE ret_col_t SET v = 55 WHERE id = 1 RETURNING returning",
            "returning",
            b"99".as_slice(),
            "UPDATE 1",
        ),
    ] {
        handler
            .dispatch_message(FrontendMessage::Query { query: sql.into() })
            .await
            .expect("simple query returning");
        let out = drain(&mut client).await;
        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
        assert_eq!(row_description_names(&out), vec![expected_col.to_string()], "{sql}");
        assert_eq!(data_rows(&out), vec![vec![Some(expected_cell.to_vec())]], "{sql}");
        assert_eq!(command_tags(&out), vec![expected_tag.to_string()], "{sql}");
    }

    // Extended protocol: Parse/Describe/Bind/Execute for `UPDATE ... SET returning = $1 WHERE id = $2` emits NoData ('n').
    handler
        .handle_parse_extended(
            "u_ret".into(),
            "UPDATE ret_col_t SET returning = $1 WHERE id = $2".into(),
            vec![],
        )
        .await
        .expect("parse");
    handler
        .handle_describe_extended(DescribeTarget::Statement, "u_ret".into())
        .await
        .expect("describe");
    let desc_out = drain(&mut client).await;
    let desc_tags: Vec<u8> = parse_messages(&desc_out).into_iter().map(|(ty, _)| ty).collect();
    assert!(
        desc_tags.contains(&b't'),
        "expected ParameterDescription: {desc_tags:?}"
    );
    assert!(desc_tags.contains(&b'n'), "expected NoData ('n'): {desc_tags:?}");
    assert!(
        !desc_tags.contains(&b'T'),
        "must not emit RowDescription: {desc_tags:?}"
    );

    handler
        .handle_bind_extended(
            "p_ret".into(),
            "u_ret".into(),
            vec![0, 0],
            vec![Some(b"123".to_vec()), Some(b"1".to_vec())],
            vec![],
        )
        .await
        .expect("bind");
    handler
        .handle_execute_extended("p_ret".into(), 0)
        .await
        .expect("execute");
    let exec_out = drain(&mut client).await;
    assert_eq!(command_tags(&exec_out), vec!["UPDATE 1".to_string()]);
}

#[test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
fn explain_analyze_and_json_yaml_3000_except_on_2mib_stack() {
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("tokio current_thread runtime");
            rt.block_on(async {
                let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
                let (mut handler, mut client) = test_handler(db);
                let sql_64_except = (0..64_i32)
                    .map(|i| format!("SELECT {i} AS v"))
                    .collect::<Vec<_>>()
                    .join(" EXCEPT ");

                // Extended EXPLAIN ANALYZE 64-way EXCEPT (at MAX_LEXICAL_SET_OPS)
                let ea_sql = format!("EXPLAIN ANALYZE {sql_64_except}");
                let out_ext = extended_run(&mut handler, &mut client, &ea_sql, &[]).await;
                assert!(sqlstates(&out_ext).is_empty(), "{:?}", sqlstates(&out_ext));
                assert_eq!(command_tags(&out_ext), vec!["EXPLAIN"]);
                let rows_ext = data_rows(&out_ext);
                assert!(!rows_ext.is_empty());
                let body_ext = rows_ext
                    .into_iter()
                    .filter_map(|r| r.into_iter().next().flatten())
                    .map(|b| String::from_utf8_lossy(&b).into_owned())
                    .collect::<Vec<_>>()
                    .join("\n");
                assert!(body_ext.contains("Actual Rows    : 1"), "{body_ext}");

                // Simple EXPLAIN ANALYZE 64-way EXCEPT
                let out_simple = simple_run(&mut handler, &mut client, &ea_sql).await;
                assert!(sqlstates(&out_simple).is_empty(), "{:?}", sqlstates(&out_simple));
                assert_eq!(command_tags(&out_simple), vec!["EXPLAIN"]);
                assert!(!data_rows(&out_simple).is_empty());

                // Extended EXPLAIN (FORMAT JSON) & (FORMAT YAML) 64-way EXCEPT on 2 MiB stack
                let out_json = extended_run(
                    &mut handler,
                    &mut client,
                    &format!("EXPLAIN (FORMAT JSON) {sql_64_except}"),
                    &[],
                )
                .await;
                assert!(sqlstates(&out_json).is_empty(), "{:?}", sqlstates(&out_json));
                assert_eq!(command_tags(&out_json), vec!["EXPLAIN"]);
                assert!(!data_rows(&out_json).is_empty());

                let out_yaml = extended_run(
                    &mut handler,
                    &mut client,
                    &format!("EXPLAIN (FORMAT YAML) {sql_64_except}"),
                    &[],
                )
                .await;
                assert!(sqlstates(&out_yaml).is_empty(), "{:?}", sqlstates(&out_yaml));
                assert_eq!(command_tags(&out_yaml), vec!["EXPLAIN"]);
                assert!(!data_rows(&out_yaml).is_empty());
            });
        })
        .expect("spawn 2 MiB thread");
    handle.join().expect("2 MiB thread finished without overflow");
}

#[test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
fn simple_query_returning_arithmetic_and_json_qmark_wire_cleanly() {
    use super::messages::FrontendMessage;

    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async move {
                    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
                    db.execute("CREATE TABLE ret_expr_t (id INT PRIMARY KEY, v INT, returning INT)")
                        .expect("create");
                    db.execute("INSERT INTO ret_expr_t VALUES (1, 10, 20), (3, 10, 500)")
                        .expect("seed");
                    db.execute("CREATE TABLE ret_json_t (id INT PRIMARY KEY, v INT, returning TEXT, payload JSONB)")
                        .expect("create json");
                    db.execute(r#"INSERT INTO ret_json_t VALUES (1, 10, 'k', '{"k": 1, "kx": 2}'::jsonb)"#)
                        .expect("seed json");
                    db.execute("CREATE TABLE ret_nopk_t (v INT)").expect("create nopk");
                    db.execute("CREATE TABLE ret_str_t (id INT PRIMARY KEY, name TEXT)")
                        .expect("create str");
                    db.execute("INSERT INTO ret_str_t VALUES (1, 'init1'), (2, 'init2')")
                        .expect("seed str");
                    db.execute("CREATE TABLE ret_h4_t (id INT PRIMARY KEY, name TEXT)")
                        .expect("create h4");
                    db.execute("INSERT INTO ret_h4_t VALUES (1, 'alpha')")
                        .expect("seed h4");

                    let (mut handler, mut client) = test_handler(Arc::clone(&db));

                    for (sql, expected_tag) in [
                        ("UPDATE ret_expr_t SET v = 2 * returning + 1 WHERE id = 1", "UPDATE 1"),
                        ("UPDATE ret_expr_t SET v = 2 * returning * 3 WHERE id = 1", "UPDATE 1"),
                        ("DELETE FROM ret_expr_t WHERE 2 * returning - 1 = 999", "DELETE 1"),
                        (
                            "INSERT INTO ret_expr_t (id, v, returning) SELECT id + 200, 2 * returning + 1, returning FROM ret_expr_t WHERE id = 1",
                            "INSERT 0 1",
                        ),
                        (
                            "INSERT INTO ret_nopk_t (v) SELECT ALL returning + 1 FROM ret_expr_t WHERE id = 1",
                            "INSERT 0 1",
                        ),
                        (
                            "INSERT INTO ret_nopk_t (v) SELECT id FROM ret_expr_t returning WINDOW w AS (ORDER BY id)",
                            "INSERT 0 2",
                        ),
                    ] {
                        handler
                            .dispatch_message(FrontendMessage::Query { query: sql.into() })
                            .await
                            .expect("simple query");
                        let out = drain(&mut client).await;
                        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
                        let tags: Vec<u8> = parse_messages(&out).into_iter().map(|(ty, _)| ty).collect();
                        assert!(!tags.contains(&b'T'), "{sql} emitted spurious RowDescription: {tags:?}");
                        assert_eq!(command_tags(&out), vec![expected_tag.to_string()], "{sql}");
                    }

                    // BETWEEN [A]SYMMETRIC is rejected by parser (42601), and must NOT be
                    // misclassified as RETURNING (no spurious RowDescription 'T').
                    for sql in [
                        "DELETE FROM ret_expr_t WHERE 5 BETWEEN SYMMETRIC returning + 1 AND 1",
                        "DELETE FROM ret_expr_t WHERE 5 BETWEEN ASYMMETRIC returning + 1 AND 1",
                    ] {
                        handler
                            .dispatch_message(FrontendMessage::Query { query: sql.into() })
                            .await
                            .expect("simple query symmetric");
                        let out = drain(&mut client).await;
                        let tags: Vec<u8> = parse_messages(&out).into_iter().map(|(ty, _)| ty).collect();
                        assert!(!tags.contains(&b'T'), "{sql} emitted spurious RowDescription: {tags:?}");
                        assert_eq!(sqlstates(&out), vec!["42601".to_string()], "{sql}");
                    }

                    // SimpleQuery RETURNING left/right, ||/, .5, and table alias `returning` before `RETURNING *`
                    for (sql, expected_cell, expected_tag) in [
                        (
                            "UPDATE ret_str_t SET name = 'hello' WHERE id = 1 RETURNING left(name, 2)",
                            b"he".as_slice(),
                            "UPDATE 1",
                        ),
                        (
                            "UPDATE ret_str_t SET name = 'world' WHERE id = 2 RETURNING right(name, 2)",
                            b"ld".as_slice(),
                            "UPDATE 1",
                        ),
                        (
                            "UPDATE ret_str_t SET name = 'hello' WHERE id = 1 RETURNING ||/ 27",
                            b"3.0".as_slice(),
                            "UPDATE 1",
                        ),
                        (
                            "UPDATE ret_str_t SET name = 'hello' WHERE id = 1 RETURNING .5",
                            b"0.5".as_slice(),
                            "UPDATE 1",
                        ),
                        (
                            "DELETE FROM ret_str_t returning WHERE returning.id = 2 RETURNING returning.id",
                            b"2".as_slice(),
                            "DELETE 1",
                        ),
                    ] {
                        handler
                            .dispatch_message(FrontendMessage::Query { query: sql.into() })
                            .await
                            .expect("simple query returning expr");
                        let out = drain(&mut client).await;
                        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
                        let tags: Vec<u8> = parse_messages(&out).into_iter().map(|(ty, _)| ty).collect();
                        assert!(tags.contains(&b'T'), "{sql} missing RowDescription: {tags:?}");
                        assert!(tags.contains(&b'D'), "{sql} missing DataRow: {tags:?}");
                        assert_eq!(data_rows(&out), vec![vec![Some(expected_cell.to_vec())]], "{sql}");
                        assert_eq!(command_tags(&out), vec![expected_tag.to_string()], "{sql}");
                    }

                    // H4: `DELETE FROM t returning RETURNING *` (bare alias `returning` immediately before `RETURNING *`)
                    handler
                        .dispatch_message(FrontendMessage::Query {
                            query: "DELETE FROM ret_h4_t returning RETURNING *".into(),
                        })
                        .await
                        .expect("simple query h4");
                    let h4_out = drain(&mut client).await;
                    assert!(sqlstates(&h4_out).is_empty(), "h4: {:?}", sqlstates(&h4_out));
                    let h4_tags: Vec<u8> = parse_messages(&h4_out).into_iter().map(|(ty, _)| ty).collect();
                    assert!(h4_tags.contains(&b'T'), "h4 missing RowDescription: {h4_tags:?}");
                    assert!(h4_tags.contains(&b'D'), "h4 missing DataRow: {h4_tags:?}");
                    assert_eq!(row_description_names(&h4_out), vec!["id", "name"]);
                    assert_eq!(
                        data_rows(&h4_out),
                        vec![vec![Some(b"1".to_vec()), Some(b"alpha".to_vec())]]
                    );
                    assert_eq!(command_tags(&h4_out), vec!["DELETE 1".to_string()]);

                    // Extended Parse/Describe/Bind/Execute for `RETURNING left(name, 2)` and `RETURNING right(name, 2)`
                    for (stmt_name, portal_name, sql, param_id, expected_cell) in [
                        (
                            "ext_ret_left",
                            "p_left",
                            "UPDATE ret_str_t SET name = 'hello' WHERE id = $1 RETURNING left(name, 2)",
                            b"1".as_slice(),
                            b"he".as_slice(),
                        ),
                        (
                            "ext_ret_right",
                            "p_right",
                            "INSERT INTO ret_str_t (id, name) VALUES ($1, 'world') RETURNING right(name, 2)",
                            b"10".as_slice(),
                            b"ld".as_slice(),
                        ),
                    ] {
                        handler
                            .handle_parse_extended(stmt_name.into(), sql.into(), vec![])
                            .await
                            .expect("parse ext returning");
                        handler
                            .handle_describe_extended(
                                super::messages::DescribeTarget::Statement,
                                stmt_name.into(),
                            )
                            .await
                            .expect("describe ext returning");
                        let desc_out = drain(&mut client).await;
                        assert!(sqlstates(&desc_out).is_empty(), "{sql}: {:?}", sqlstates(&desc_out));
                        let desc_tags: Vec<u8> = parse_messages(&desc_out).into_iter().map(|(ty, _)| ty).collect();
                        assert!(desc_tags.contains(&b'T'), "{sql} describe missing RowDescription: {desc_tags:?}");
                        assert!(!desc_tags.contains(&b'n'), "{sql} describe emitted NoData: {desc_tags:?}");

                        handler
                            .handle_bind_extended(
                                portal_name.into(),
                                stmt_name.into(),
                                vec![0],
                                vec![Some(param_id.to_vec())],
                                vec![],
                            )
                            .await
                            .expect("bind ext returning");
                        handler
                            .handle_execute_extended(portal_name.into(), 0)
                            .await
                            .expect("execute ext returning");
                        let exec_out = drain(&mut client).await;
                        assert!(sqlstates(&exec_out).is_empty(), "{sql}: {:?}", sqlstates(&exec_out));
                        assert_eq!(data_rows(&exec_out), vec![vec![Some(expected_cell.to_vec())]], "{sql}");
                    }

                    handler
                        .dispatch_message(FrontendMessage::Query {
                            query: "SET sql_dialect = 'postgres'".into(),
                        })
                        .await
                        .expect("set dialect");
                    let _ = drain(&mut client).await;
                    for (sql, expected_tag) in [
                        ("UPDATE ret_json_t SET v = 99 WHERE payload ? returning::text", "UPDATE 1"),
                        ("UPDATE ret_json_t SET v = 99 WHERE payload ? (returning || 'x')", "UPDATE 1"),
                        ("UPDATE ret_json_t SET v = 99 WHERE payload ? returning || 'x'", "UPDATE 0"),
                    ] {
                        handler
                            .dispatch_message(FrontendMessage::Query { query: sql.into() })
                            .await
                            .expect("simple query json");
                        let out = drain(&mut client).await;
                        let tags: Vec<u8> = parse_messages(&out).into_iter().map(|(ty, _)| ty).collect();
                        assert!(!tags.contains(&b'T'), "{sql} emitted spurious RowDescription: {tags:?}");
                        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
                        assert_eq!(command_tags(&out), vec![expected_tag.to_string()], "{sql}");
                    }
                });
        })
        .expect("spawn")
        .join()
        .expect("join");
}

#[test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
fn wire_delete_returning_alias_and_qualify_comments_regressions() {
    use super::messages::FrontendMessage;

    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async move {
                    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
                    db.execute("CREATE SCHEMA h4_s").expect("create schema");
                    db.execute("CREATE TABLE ret_h4_t (id INT PRIMARY KEY, name TEXT, returning INT)")
                        .expect("create h4");
                    db.execute("INSERT INTO ret_h4_t VALUES (6, 'f', 10)")
                        .expect("seed h4");
                    db.execute("CREATE TABLE h4_s.ret_t (id INT PRIMARY KEY, name TEXT, returning INT)")
                        .expect("create h4_s");
                    db.execute("INSERT INTO h4_s.ret_t VALUES (1, 's', 10)")
                        .expect("seed h4_s");
                    db.execute("CREATE TABLE ret_kw_t (id INT PRIMARY KEY, sort INT, qualify INT, prewhere INT)")
                        .expect("create kw");
                    db.execute("INSERT INTO ret_kw_t VALUES (1, 1, 4, 7)")
                        .expect("seed kw");
                    db.execute("CREATE TABLE ret_nopk_t (v INT)").expect("create nopk");
                    db.execute("CREATE TABLE no_ret_t (id INT PRIMARY KEY)")
                        .expect("create no_ret_t");
                    db.execute("INSERT INTO no_ret_t VALUES (1)").expect("seed no_ret_t");

                    let (mut handler, mut client) = test_handler(Arc::clone(&db));

                    // Challenge 1: bare `DELETE FROM <table> RETURNING ...` must NOT bind `RETURNING` as alias
                    for (sql, expected_cell) in [
                        ("DELETE FROM ret_h4_t WHERE id = 6 RETURNING returning + 1", b"11".as_slice()),
                        ("DELETE FROM h4_s.ret_t RETURNING returning + 1", b"11".as_slice()),
                    ] {
                        handler
                            .dispatch_message(FrontendMessage::Query { query: sql.into() })
                            .await
                            .expect("simple query delete returning");
                        let out = drain(&mut client).await;
                        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
                        assert_eq!(data_rows(&out), vec![vec![Some(expected_cell.to_vec())]], "{sql}");
                        assert_eq!(command_tags(&out), vec!["DELETE 1".to_string()], "{sql}");
                    }

                    // Single-row bare DELETEs without WHERE (re-seed 1 row per query; table is empty after each DELETE)
                    for (seed_sql, del_sql, expected_cell) in [
                        (
                            "INSERT INTO ret_h4_t VALUES (1, 'a', 10)",
                            "DELETE FROM ret_h4_t RETURNING returning + 1",
                            b"11".as_slice(),
                        ),
                        (
                            "INSERT INTO ret_h4_t VALUES (2, 'b', 10)",
                            "DELETE FROM ret_h4_t RETURNING returning - 1",
                            b"9".as_slice(),
                        ),
                        (
                            "INSERT INTO ret_h4_t VALUES (3, 'c', 10)",
                            "DELETE FROM ret_h4_t RETURNING (returning)",
                            b"10".as_slice(),
                        ),
                        (
                            "INSERT INTO ret_h4_t VALUES (4, 'd', 10)",
                            "DELETE FROM ret_h4_t RETURNING (id)",
                            b"4".as_slice(),
                        ),
                        (
                            "INSERT INTO ret_h4_t VALUES (5, 'e', 10)",
                            "DELETE FROM ONLY ret_h4_t RETURNING returning + 1",
                            b"11".as_slice(),
                        ),
                        (
                            "INSERT INTO ret_h4_t VALUES (10, 'j', 10)",
                            "DELETE FROM ret_h4_t RETURNING returning AS r",
                            b"10".as_slice(),
                        ),
                    ] {
                        db.execute(seed_sql).expect("reseed");
                        handler
                            .dispatch_message(FrontendMessage::Query { query: del_sql.into() })
                            .await
                            .expect("simple query bare delete returning");
                        let out = drain(&mut client).await;
                        assert!(sqlstates(&out).is_empty(), "{del_sql}: {:?}", sqlstates(&out));
                        let tags: Vec<u8> = parse_messages(&out).into_iter().map(|(ty, _)| ty).collect();
                        assert!(tags.contains(&b'T'), "{del_sql} missing RowDescription: {tags:?}");
                        assert!(tags.contains(&b'D'), "{del_sql} missing DataRow: {tags:?}");
                        if del_sql.ends_with("AS r") {
                            assert_eq!(row_description_names(&out), vec!["r"], "{del_sql}");
                        }
                        assert_eq!(data_rows(&out), vec![vec![Some(expected_cell.to_vec())]], "{del_sql}");
                        assert_eq!(command_tags(&out), vec!["DELETE 1".to_string()], "{del_sql}");
                    }

                    // Extended `$1`: `DELETE FROM ret_h4_t RETURNING returning + $1`
                    db.execute("INSERT INTO ret_h4_t VALUES (7, 'g', 10)")
                        .expect("seed ext h4");
                    handler
                        .handle_parse_extended(
                            "ext_del_ret".into(),
                            "DELETE FROM ret_h4_t RETURNING returning + $1".into(),
                            vec![],
                        )
                        .await
                        .expect("parse ext del");
                    handler
                        .handle_describe_extended(
                            super::messages::DescribeTarget::Statement,
                            "ext_del_ret".into(),
                        )
                        .await
                        .expect("describe ext del");
                    let desc_out = drain(&mut client).await;
                    let desc_tags: Vec<u8> = parse_messages(&desc_out).into_iter().map(|(ty, _)| ty).collect();
                    assert!(desc_tags.contains(&b'T'), "describe missing RowDescription: {desc_tags:?}");
                    assert!(!desc_tags.contains(&b'n'), "describe emitted NoData: {desc_tags:?}");
                    handler
                        .handle_bind_extended(
                            "p_del_ret".into(),
                            "ext_del_ret".into(),
                            vec![0],
                            vec![Some(b"1".to_vec())],
                            vec![],
                        )
                        .await
                        .expect("bind ext del");
                    handler
                        .handle_execute_extended("p_del_ret".into(), 0)
                        .await
                        .expect("execute ext del");
                    let exec_out = drain(&mut client).await;
                    assert!(sqlstates(&exec_out).is_empty(), "{:?}", sqlstates(&exec_out));
                    assert_eq!(data_rows(&exec_out), vec![vec![Some(b"11".to_vec())]]);

                    // Preserved bare table alias `returning` forms
                    for (idx, (sql, expected_cols, expected_row)) in [
                        (
                            "DELETE FROM ret_h4_t returning RETURNING *",
                            vec!["id", "name", "returning"],
                            vec![Some(b"8".to_vec()), Some(b"h".to_vec()), Some(b"10".to_vec())],
                        ),
                        (
                            "DELETE FROM ret_h4_t AS returning RETURNING *",
                            vec!["id", "name", "returning"],
                            vec![Some(b"8".to_vec()), Some(b"h".to_vec()), Some(b"10".to_vec())],
                        ),
                        (
                            "DELETE FROM ret_h4_t returning RETURNING returning",
                            vec!["returning"],
                            vec![Some(b"10".to_vec())],
                        ),
                        (
                            "DELETE FROM ret_h4_t returning RETURNING returning + 1",
                            vec!["+"],
                            vec![Some(b"11".to_vec())],
                        ),
                        (
                            "DELETE FROM ret_h4_t returning RETURNING (id)",
                            vec!["id"],
                            vec![Some(b"8".to_vec())],
                        ),
                        (
                            "DELETE FROM ret_h4_t AS returning RETURNING -1",
                            vec!["-1"],
                            vec![Some(b"-1".to_vec())],
                        ),
                        (
                            "DELETE FROM ret_h4_t \"returning\" RETURNING -1",
                            vec!["-1"],
                            vec![Some(b"-1".to_vec())],
                        ),
                        (
                            "DELETE FROM ret_h4_t returning RETURNING |/ 9",
                            vec!["+"],
                            vec![Some(b"3.0".to_vec())],
                        ),
                        (
                            "DELETE FROM ret_h4_t returning RETURNING returning - 1",
                            vec!["returning - 1"],
                            vec![Some(b"9".to_vec())],
                        ),
                        (
                            "DELETE FROM ret_h4_t returning RETURNING returning AS r",
                            vec!["r"],
                            vec![Some(b"10".to_vec())],
                        ),
                    ]
                    .into_iter()
                    .enumerate()
                    {
                        db.execute("INSERT INTO ret_h4_t VALUES (8, 'h', 10)")
                            .expect("reseed alias");
                        handler
                            .dispatch_message(FrontendMessage::Query { query: sql.into() })
                            .await
                            .expect("simple query alias returning");
                        let out = drain(&mut client).await;
                        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
                        if expected_cols[0] != "+" {
                            assert_eq!(row_description_names(&out), expected_cols, "{sql}");
                        }
                        assert_eq!(data_rows(&out), vec![expected_row.clone()], "{sql}");
                        assert_eq!(command_tags(&out), vec!["DELETE 1".to_string()], "{sql}");

                        // Extended protocol (`Parse`/`Bind`/`Describe`/`Execute`/`Sync`) parity check
                        db.execute("INSERT INTO ret_h4_t VALUES (8, 'h', 10)")
                            .expect("reseed ext alias");
                        let stmt_name = format!("ext_alias_{idx}");
                        let (fields, ext_out) = gh23_c2_extended(
                            &mut handler,
                            &mut client,
                            &stmt_name,
                            sql,
                            vec![],
                            vec![],
                            vec![],
                            vec![0],
                        )
                        .await;
                        assert!(sqlstates(&ext_out).is_empty(), "ext {sql}: {:?}", sqlstates(&ext_out));
                        if expected_cols[0] != "+" {
                            assert_eq!(
                                fields.iter().map(|(n, _, _)| n.as_str()).collect::<Vec<_>>(),
                                expected_cols,
                                "ext {sql}"
                            );
                        }
                        assert_eq!(data_rows(&ext_out), vec![expected_row], "ext {sql}");
                        assert_eq!(command_tags(&ext_out), vec!["DELETE 1".to_string()], "ext {sql}");
                    }

                    // Fail-closed 42703 on a table without column `returning` (SimpleQuery + Extended)
                    let fail_sql = "DELETE FROM no_ret_t RETURNING returning - 1";
                    handler
                        .dispatch_message(FrontendMessage::Query { query: fail_sql.into() })
                        .await
                        .expect("simple query no_ret_t");
                    let fail_simple = drain(&mut client).await;
                    assert_eq!(sqlstates(&fail_simple), vec!["42703".to_string()], "simple {fail_sql}");
                    assert!(command_tags(&fail_simple).is_empty(), "simple {fail_sql}");
                    let (_fields, fail_ext) = gh23_c2_extended(
                        &mut handler,
                        &mut client,
                        "ext_fail_no_ret",
                        fail_sql,
                        vec![],
                        vec![],
                        vec![],
                        vec![0],
                    )
                    .await;
                    assert_eq!(sqlstates(&fail_ext), vec!["42703".to_string()], "ext {fail_sql}");
                    assert!(command_tags(&fail_ext).is_empty(), "ext {fail_sql}");

                    for sql in [
                        "DELETE FROM ret_h4_t returning WHERE id = 9",
                        "DELETE FROM ret_h4_t returning",
                    ] {
                        db.execute("INSERT INTO ret_h4_t VALUES (9, 'i', 10)")
                            .expect("seed non-ret");
                        handler
                            .dispatch_message(FrontendMessage::Query { query: sql.into() })
                            .await
                            .expect("simple query alias non-ret");
                        let out = drain(&mut client).await;
                        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
                        let tags: Vec<u8> = parse_messages(&out).into_iter().map(|(ty, _)| ty).collect();
                        assert!(!tags.contains(&b'T'), "{sql} emitted spurious RowDescription: {tags:?}");
                        assert_eq!(command_tags(&out), vec!["DELETE 1".to_string()], "{sql}");
                    }

                    // Challenge 2 & leading comments: SimpleQuery + Extended
                    for (sql, expected_cell, expected_tag) in [
                        (
                            "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify IS NOT NULL",
                            b"t".as_slice(),
                            "UPDATE 1",
                        ),
                        (
                            "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify NOT IN (0)",
                            b"t".as_slice(),
                            "UPDATE 1",
                        ),
                        (
                            "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING qualify::text",
                            b"4".as_slice(),
                            "UPDATE 1",
                        ),
                        (
                            "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING prewhere IS NOT NULL",
                            b"t".as_slice(),
                            "UPDATE 1",
                        ),
                        (
                            "/* c */ UPDATE ret_kw_t SET sort = sort + 1 WHERE id = 1 RETURNING id",
                            b"1".as_slice(),
                            "UPDATE 1",
                        ),
                    ] {
                        handler
                            .dispatch_message(FrontendMessage::Query { query: sql.into() })
                            .await
                            .expect("simple query kw/comment");
                        let out = drain(&mut client).await;
                        assert!(sqlstates(&out).is_empty(), "{sql}: {:?}", sqlstates(&out));
                        let tags: Vec<u8> = parse_messages(&out).into_iter().map(|(ty, _)| ty).collect();
                        assert!(tags.contains(&b'T'), "{sql} missing RowDescription: {tags:?}");
                        assert!(tags.contains(&b'D'), "{sql} missing DataRow: {tags:?}");
                        assert_eq!(data_rows(&out), vec![vec![Some(expected_cell.to_vec())]], "{sql}");
                        assert_eq!(command_tags(&out), vec![expected_tag.to_string()], "{sql}");
                    }

                    for (stmt_name, portal_name, sql, expected_cell) in [
                        (
                            "ext_kw_qualify",
                            "p_kw_q",
                            "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = $1 RETURNING qualify IS NOT NULL",
                            b"t".as_slice(),
                        ),
                        (
                            "ext_kw_prewhere",
                            "p_kw_p",
                            "UPDATE ret_kw_t SET sort = sort + 1 WHERE id = $1 RETURNING prewhere IS NOT NULL",
                            b"t".as_slice(),
                        ),
                        (
                            "ext_comment_ret",
                            "p_cmt",
                            "/* c */ UPDATE ret_kw_t SET sort = sort + 1 WHERE id = $1 RETURNING id",
                            b"1".as_slice(),
                        ),
                    ] {
                        handler
                            .handle_parse_extended(stmt_name.into(), sql.into(), vec![])
                            .await
                            .expect("parse ext kw");
                        handler
                            .handle_describe_extended(
                                super::messages::DescribeTarget::Statement,
                                stmt_name.into(),
                            )
                            .await
                            .expect("describe ext kw");
                        let desc_out = drain(&mut client).await;
                        let desc_tags: Vec<u8> = parse_messages(&desc_out).into_iter().map(|(ty, _)| ty).collect();
                        assert!(desc_tags.contains(&b'T'), "{sql} describe missing RowDescription");
                        handler
                            .handle_bind_extended(
                                portal_name.into(),
                                stmt_name.into(),
                                vec![0],
                                vec![Some(b"1".to_vec())],
                                vec![],
                            )
                            .await
                            .expect("bind ext kw");
                        handler
                            .handle_execute_extended(portal_name.into(), 0)
                            .await
                            .expect("execute ext kw");
                        let exec_out = drain(&mut client).await;
                        assert!(sqlstates(&exec_out).is_empty(), "{sql}: {:?}", sqlstates(&exec_out));
                        assert_eq!(data_rows(&exec_out), vec![vec![Some(expected_cell.to_vec())]], "{sql}");
                        assert_eq!(command_tags(&exec_out), vec!["UPDATE 1".to_string()], "{sql}");
                    }

                    // Preserved negative: `returning QUALIFY row_number() OVER () = 1` must NOT emit 'T'
                    handler
                        .dispatch_message(FrontendMessage::Query {
                            query: "INSERT INTO ret_nopk_t (v) SELECT id FROM ret_kw_t returning QUALIFY row_number() OVER () = 1".into(),
                        })
                        .await
                        .expect("simple query qualify negative");
                    let q_out = drain(&mut client).await;
                    let q_tags: Vec<u8> = parse_messages(&q_out).into_iter().map(|(ty, _)| ty).collect();
                    assert!(!q_tags.contains(&b'T'), "qualify emitted spurious RowDescription: {q_tags:?}");
                    assert_eq!(sqlstates(&q_out), vec!["0A000".to_string()]);
                });
        })
        .expect("spawn")
        .join()
        .expect("join");
}

#[test]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
fn deep_bypass_expressions_reject_54001_over_pg_simple_and_extended_on_2mib_stack() {
    let handle = std::thread::Builder::new()
        .stack_size(2 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(async move {
                    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
                    let (mut handler, mut client) = test_handler(Arc::clone(&db));

                    for payload in [
                        format!("SELECT 1{}", " + t.on".repeat(50_000)),
                        format!("SELECT ARRAY[1]{}", "[1]".repeat(50_000)),
                        format!("SELECT 1{}", " UNION ALL SELECT 1".repeat(50_000)),
                        format!("SELECT 1{}", " EXCEPT SELECT 1".repeat(50_000)),
                    ] {
                        let simple = wire_query(&mut handler, &mut client, &payload).await;
                        assert_eq!(sqlstates(&simple), vec!["54001".to_string()], "simple payload failed");

                        let ext_res = handler
                            .handle_parse_extended("s_deep".into(), payload, vec![])
                            .await;
                        let ext_err = ext_res.expect_err("extended Parse must reject deep payload");
                        assert_eq!(ext_err.raised_sqlstate(), Some("54001"), "unexpected ext err: {ext_err}");
                    }

                    let ping = wire_query(&mut handler, &mut client, "SELECT 1").await;
                    assert!(sqlstates(&ping).is_empty());
                    let rows = data_rows(&ping);
                    assert_eq!(rows.len(), 1);
                    assert_eq!(rows[0][0].as_deref(), Some(b"1".as_slice()));
                });
        })
        .expect("spawn 2MiB PG wire test thread");
    handle.join().expect("2MiB PG wire thread completed without stack overflow");
}
