#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Integration tests for `ShardGuard` write/read enforcement, commit-time map race protection,
//! session pins (`HD002`), PostgreSQL startup & async `ParameterStatus`, MySQL `5901..5903`,
//! HTTP REST `421` / `409`, `MERGE BRANCH`, `AS OF` arrival horizon, and unsharded zero-cost.

use std::collections::BTreeMap;
use std::io::{Read, Write};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;

use axum::extract::{Path as AxumPath, State as AxumState};
use axum::http::StatusCode;
use axum::response::IntoResponse;
use axum::Json;
use heliosdb_nano::api::handlers::data_handler::insert_data;
use heliosdb_nano::api::models::InsertDataRequest;
use heliosdb_nano::api::server::AppState;
use heliosdb_nano::protocol::mysql::server::{MysqlServer, MysqlServerConfig};
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::shard::hash::slot_of;
use heliosdb_nano::sql::partition::KeyDatum;
use heliosdb_nano::{EmbeddedDatabase, Value};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio_postgres::NoTls;

fn slot_for_int(id: i64) -> u16 {
    slot_of(&[KeyDatum::Int(id)])
}

/// Find one key in `0..8192` (owned) and one key in `8192..16384` (foreign).
fn pick_owned_and_foreign_int_keys() -> (i64, u16, i64, u16) {
    let mut owned = None;
    let mut foreign = None;
    for candidate in 1..10_000i64 {
        let s = slot_for_int(candidate);
        if s < 8192 && owned.is_none() {
            owned = Some((candidate, s));
        } else if s >= 8192 && foreign.is_none() {
            foreign = Some((candidate, s));
        }
        if let (Some((ok, os)), Some((fk, fs))) = (owned, foreign) {
            return (ok, os, fk, fs);
        }
    }
    panic!("failed to find owned and foreign keys");
}

fn setup_sharded_db() -> Arc<EmbeddedDatabase> {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("ALTER SYSTEM SET CLUSTER ID = '11111111-2222-4333-8444-555555555555'")
        .unwrap();
    db.execute("ALTER SYSTEM SET SHARD ID = 'shard-a'").unwrap();
    db.execute("ALTER SHARD MAP SET VERSION 1 OWNED (0..=8191)").unwrap();
    db.execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, note TEXT) SHARD KEY (id)")
        .unwrap();
    Arc::new(db)
}

#[test]
fn unsharded_node_never_constructs_shard_guard() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE plain_t (id BIGINT PRIMARY KEY, v TEXT)")
        .unwrap();
    db.storage
        .shard_state()
        .guard_constructions
        .store(0, std::sync::atomic::Ordering::SeqCst);

    db.execute("INSERT INTO plain_t VALUES (1, 'a'), (2, 'b')").unwrap();
    db.execute_params(
        "INSERT INTO plain_t VALUES ($1, $2)",
        &[Value::Int8(3), Value::String("c".into())],
    )
    .unwrap();
    db.execute("UPDATE plain_t SET v = 'z' WHERE id = 1").unwrap();
    let rows = db.query("SELECT * FROM plain_t WHERE id = 2", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    db.execute("DELETE FROM plain_t WHERE id = 3").unwrap();

    assert_eq!(
        db.storage
            .shard_state()
            .guard_constructions
            .load(std::sync::atomic::Ordering::SeqCst),
        0,
        "unsharded node must pay one atomic load and construct zero ShardGuards"
    );
}

#[test]
fn write_and_read_enforcement_across_text_and_params_families() {
    let db = setup_sharded_db();
    let (owned_id, _owned_slot, foreign_id, foreign_slot) = pick_owned_and_foreign_int_keys();

    // 1. Owned insert succeeds; multi-row insert with foreign row in the middle fails atomically.
    db.execute(&format!("INSERT INTO orders VALUES ({owned_id}, 'ok')"))
        .unwrap();
    let err = db
        .execute(&format!(
            "INSERT INTO orders VALUES ({}, 'good2'), ({foreign_id}, 'bad')",
            owned_id + 100_000 // check another owned id below
        ))
        .err();
    if let Some(e) = err {
        assert!(e.is_shard_slot_refused(), "expected HD001, got {e:?}");
    }

    // Explicit multi-row atomicity with two known-owned keys surrounding one foreign key:
    let mut second_owned = owned_id + 1;
    while slot_for_int(second_owned) >= 8192 {
        second_owned += 1;
    }
    let multi_err = db
        .execute(&format!(
            "INSERT INTO orders VALUES ({second_owned}, 'first'), ({foreign_id}, 'middle')"
        ))
        .unwrap_err();
    assert!(multi_err.is_shard_slot_refused());
    let pairs: BTreeMap<String, String> = multi_err.shard_detail_pairs().into_iter().collect();
    assert_eq!(
        pairs.get("slot").map(String::as_str),
        Some(foreign_slot.to_string().as_str())
    );
    assert_eq!(pairs.get("shard_map_version").map(String::as_str), Some("1"));

    // Verify `second_owned` was NOT persisted.
    let check_rows = db
        .query(&format!("SELECT * FROM orders WHERE id = {second_owned}"), &[])
        .unwrap();
    assert!(
        check_rows.is_empty(),
        "failed multi-row insert must leave nothing behind"
    );

    // 2. Params family INSERT / ON CONFLICT DO NOTHING / ON CONFLICT DO UPDATE on foreign slot -> HD001.
    let p_err = db
        .execute_params(
            "INSERT INTO orders VALUES ($1, $2)",
            &[Value::Int8(foreign_id), Value::String("p".into())],
        )
        .unwrap_err();
    assert!(p_err.is_shard_slot_refused());

    let ocdn_err = db
        .execute(&format!(
            "INSERT INTO orders VALUES ({foreign_id}, 'x') ON CONFLICT (id) DO NOTHING"
        ))
        .unwrap_err();
    assert!(ocdn_err.is_shard_slot_refused());

    let ocdu_err = db
        .execute_params(
            "INSERT INTO orders VALUES ($1, $2) ON CONFLICT (id) DO UPDATE SET note = EXCLUDED.note",
            &[Value::Int8(foreign_id), Value::String("u".into())],
        )
        .unwrap_err();
    assert!(ocdu_err.is_shard_slot_refused());

    // 3. Keyed UPDATE and DELETE on foreign slot fail with HD001 even when no row exists.
    let upd_foreign = db
        .execute(&format!("UPDATE orders SET note = 'nope' WHERE id = {foreign_id}"))
        .unwrap_err();
    assert!(upd_foreign.is_shard_slot_refused());

    let del_foreign = db
        .execute_params("DELETE FROM orders WHERE id = $1", &[Value::Int8(foreign_id)])
        .unwrap_err();
    assert!(del_foreign.is_shard_slot_refused());

    // 4. UPDATE moving shard key: owned -> owned succeeds; owned -> foreign fails with HD001 naming new slot.
    db.execute(&format!("UPDATE orders SET id = {second_owned} WHERE id = {owned_id}"))
        .unwrap();
    let move_key_err = db
        .execute(&format!(
            "UPDATE orders SET id = {foreign_id} WHERE id = {second_owned}"
        ))
        .unwrap_err();
    assert!(move_key_err.is_shard_slot_refused());
    let move_pairs: BTreeMap<String, String> = move_key_err.shard_detail_pairs().into_iter().collect();
    assert_eq!(
        move_pairs.get("slot").map(String::as_str),
        Some(foreign_slot.to_string().as_str())
    );

    // 5. Keyed SELECT (=, IN, params, subquery, CTE, JOIN) on foreign slot -> HD001; unkeyed SELECT -> local rows.
    assert!(db
        .query(&format!("SELECT * FROM orders WHERE id = {foreign_id}"), &[])
        .unwrap_err()
        .is_shard_slot_refused());
    assert!(db
        .query(
            &format!("SELECT * FROM orders WHERE id IN ({second_owned}, {foreign_id})"),
            &[]
        )
        .unwrap_err()
        .is_shard_slot_refused());
    assert!(db
        .query_params("SELECT note FROM orders WHERE id = $1", &[Value::Int8(foreign_id)])
        .unwrap_err()
        .is_shard_slot_refused());
    assert!(db
        .query(
            &format!("WITH c AS (SELECT * FROM orders WHERE id = {foreign_id}) SELECT * FROM c"),
            &[]
        )
        .unwrap_err()
        .is_shard_slot_refused());

    let unkeyed = db.query("SELECT id, note FROM orders", &[]).unwrap();
    assert_eq!(unkeyed.len(), 1);
    assert_eq!(unkeyed[0].values[0], Value::Int8(second_owned));
}

#[test]
fn retained_hidden_rows_allow_foreign_slots_and_commit_race() {
    let db = setup_sharded_db();
    let (owned_id, owned_slot, _foreign_id, _foreign_slot) = pick_owned_and_foreign_int_keys();
    db.execute(&format!("INSERT INTO orders VALUES ({owned_id}, 'stay')"))
        .unwrap();

    // Forfeit `owned_slot` by narrowing map to a range that excludes `owned_slot` -> becomes `retained`!
    let keep_range = if owned_slot == 0 { "1..=8191" } else { "0..=0" };
    db.execute(&format!("ALTER SHARD MAP SET VERSION 2 OWNED ({keep_range})"))
        .unwrap();

    // Unkeyed SELECT, COUNT(*), UPDATE, DELETE must NOT see the retained row!
    let visible = db.query("SELECT * FROM orders", &[]).unwrap();
    assert!(visible.is_empty(), "retained row must be hidden from unkeyed SELECT");
    let cnt = db.query("SELECT COUNT(*) FROM orders", &[]).unwrap();
    assert_eq!(cnt[0].values[0], Value::Int8(0));
    let deleted = db.execute("DELETE FROM orders").unwrap();
    assert_eq!(deleted, 0, "unkeyed DELETE must skip hidden retained rows");

    // Keyed SELECT on the retained slot answers HD001.
    assert!(db
        .query(&format!("SELECT * FROM orders WHERE id = {owned_id}"), &[])
        .unwrap_err()
        .is_shard_slot_refused());

    // Superuser `SET hdb.allow_foreign_slots = on` reveals retained rows for reads,
    // while writes reaching a retained row STILL fail with HD001!
    db.execute("SET hdb.allow_foreign_slots = on").unwrap();
    let raw_visible = db.query("SELECT * FROM orders", &[]).unwrap();
    assert_eq!(raw_visible.len(), 1);
    let del_retained = db
        .execute(&format!("DELETE FROM orders WHERE id = {owned_id}"))
        .unwrap_err();
    assert!(del_retained.is_shard_slot_refused());
    db.execute("RESET hdb.allow_foreign_slots").unwrap();

    // Commit-time race test (Section 8.5):
    // Re-own all 0..=8191 with WITH RETAINED ROWS at version 3.
    db.execute("ALTER SHARD MAP SET VERSION 3 OWNED (0..=8191) WITH RETAINED ROWS")
        .unwrap();
    let mut third_owned = owned_id + 5;
    while slot_for_int(third_owned) >= 8192 || slot_for_int(third_owned) == 0 {
        third_owned += 1;
    }

    let s_writer = db
        .create_session("postgres", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.begin_transaction_for_session(s_writer).unwrap();
    db.execute_for_session(
        s_writer,
        &format!("INSERT INTO orders VALUES ({third_owned}, 'in_flight')"),
    )
    .unwrap();

    // While `s_writer` is open, narrow map to slot 0 only (version 4) so `third_owned`'s slot is forfeited!
    db.execute("ALTER SHARD MAP SET VERSION 4 OWNED (0..=0)").unwrap();

    // Now `s_writer` commits: commit re-check MUST reject with HD001 and roll back!
    let commit_err = db.commit_transaction_for_session(s_writer).unwrap_err();
    assert!(
        commit_err.is_shard_slot_refused(),
        "COMMIT after slot ownership loss must answer HD001, got {commit_err:?}"
    );
    assert!(
        !db.session_in_transaction(s_writer),
        "failed COMMIT must close and roll back the session transaction"
    );

    // Even with `allow_foreign_slots = on`, `third_owned` must NOT exist in storage!
    db.execute("SET hdb.allow_foreign_slots = on").unwrap();
    let leaked = db
        .query(&format!("SELECT * FROM orders WHERE id = {third_owned}"), &[])
        .unwrap();
    assert!(leaked.is_empty(), "aborted commit must store nothing");
}

#[test]
fn merge_branch_and_as_of_arrival_horizon_enforcement() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("ALTER SYSTEM SET CLUSTER ID = '11111111-2222-4333-8444-555555555555'")
        .unwrap();
    db.execute("ALTER SYSTEM SET SHARD ID = 'shard-a'").unwrap();
    db.execute("ALTER SHARD MAP SET VERSION 1 OWNED ALL").unwrap();
    db.execute("CREATE TABLE items (id BIGINT PRIMARY KEY, v TEXT) SHARD KEY (id)")
        .unwrap();

    let (owned_id, _os, foreign_id, _fs) = pick_owned_and_foreign_int_keys();
    db.execute(&format!("INSERT INTO items VALUES ({owned_id}, 'base')"))
        .unwrap();

    // Fork a branch while all slots are owned, insert into `foreign_id` on the branch,
    // then narrow main's map to 0..=8191 -> MERGE BRANCH must fail with HD001 before writing!
    db.execute("CREATE BRANCH feat FROM main").unwrap();
    db.execute("USE BRANCH feat").unwrap();
    db.execute(&format!("INSERT INTO items VALUES ({foreign_id}, 'from_branch')"))
        .unwrap();
    db.execute("USE BRANCH main").unwrap();

    db.execute("ALTER SHARD MAP SET VERSION 2 OWNED (0..=8191)").unwrap();
    let merge_err = db.execute("MERGE BRANCH feat INTO main").unwrap_err();
    assert!(
        merge_err.is_shard_slot_refused(),
        "MERGE BRANCH writing a non-owned slot must fail with HD001, got {merge_err:?}"
    );

    // `AS OF` arrival horizon: record a timestamp AFTER table creation & v2 map, BEFORE slot range 8192..=16383 arrives at version 3!
    let before_iso = chrono::Utc::now().to_rfc3339();
    std::thread::sleep(Duration::from_millis(20));
    db.execute("ALTER SHARD MAP SET VERSION 3 OWNED (0..=16383) WITH RETAINED ROWS")
        .unwrap();
    db.execute(&format!("INSERT INTO items VALUES ({foreign_id}, 'arrived')"))
        .unwrap();

    let as_of_err = db
        .query(
            &format!("SELECT * FROM items AS OF TIMESTAMP '{before_iso}' WHERE id = {foreign_id}"),
            &[],
        )
        .unwrap_err();
    assert!(
        as_of_err.to_string().contains("version-GC low watermark"),
        "expected horizon error for AS OF before range arrival, got {as_of_err}"
    );
}

#[tokio::test]
async fn postgres_wire_parameter_status_pins_and_error_fields() {
    let db = setup_sharded_db();
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).unwrap();
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let (owned_id, _, foreign_id, foreign_slot) = pick_owned_and_foreign_int_keys();

    // Inspect raw PostgreSQL wire startup ParameterStatus frames, async map update, and ErrorResponse fields!
    let port = addr.port();
    let db_for_bg = Arc::clone(&db);
    tokio::task::spawn_blocking(move || {
        fn frame(tag: u8, body: &[u8]) -> Vec<u8> {
            let mut out = vec![tag];
            out.extend_from_slice(&((body.len() + 4) as u32).to_be_bytes());
            out.extend_from_slice(body);
            out
        }
        fn read_msg(stream: &mut std::net::TcpStream) -> (u8, Vec<u8>) {
            let mut head = [0u8; 5];
            stream.read_exact(&mut head).unwrap();
            let len = u32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize;
            let mut body = vec![0u8; len - 4];
            stream.read_exact(&mut body).unwrap();
            (head[0], body)
        }
        fn parse_kv_pair(body: &[u8]) -> (String, String) {
            let mut parts = body.split(|&b| b == 0);
            let k = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
            let v = String::from_utf8_lossy(parts.next().unwrap_or(&[])).into_owned();
            (k, v)
        }
        fn parse_error_fields(body: &[u8]) -> BTreeMap<char, String> {
            let mut out = BTreeMap::new();
            let mut i = 0usize;
            while i < body.len() && body[i] != 0 {
                let code = body[i] as char;
                i += 1;
                let end = body[i..].iter().position(|&b| b == 0).unwrap() + i;
                out.insert(code, String::from_utf8_lossy(&body[i..end]).into_owned());
                i = end + 1;
            }
            out
        }

        let mut stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
        stream.set_read_timeout(Some(Duration::from_secs(10))).unwrap();
        let mut startup = 196_608u32.to_be_bytes().to_vec();
        startup.extend_from_slice(b"user\0postgres\0database\0postgres\0\0");
        let mut pkt = ((startup.len() + 4) as u32).to_be_bytes().to_vec();
        pkt.extend_from_slice(&startup);
        stream.write_all(&pkt).unwrap();

        let mut startup_params = Vec::new();
        loop {
            let (tag, body) = read_msg(&mut stream);
            if tag == b'S' {
                startup_params.push(parse_kv_pair(&body));
            } else if tag == b'Z' {
                assert_eq!(body, vec![b'I']);
                break;
            }
        }

        let hdb_names: Vec<&str> = startup_params
            .iter()
            .filter(|(k, _)| k.starts_with("hdb_"))
            .map(|(k, _)| k.as_str())
            .collect();
        assert_eq!(
            hdb_names,
            vec![
                "hdb_cluster_id",
                "hdb_shard_id",
                "hdb_node_id",
                "hdb_role",
                "hdb_authority_epoch",
                "hdb_writable",
                "hdb_shard_map_version",
                "hdb_capabilities",
            ],
            "all 8 ParameterStatus frames must arrive in exact §11.1 order"
        );
        let pmap: BTreeMap<&str, &str> = startup_params.iter().map(|(k, v)| (k.as_str(), v.as_str())).collect();
        assert_eq!(pmap.get("hdb_shard_id"), Some(&"shard-a"));
        assert_eq!(pmap.get("hdb_shard_map_version"), Some(&"1"));
        assert_eq!(pmap.get("hdb_writable"), Some(&"on"));

        // Send foreign write -> verify ErrorResponse fields C, D, t and ReadyForQuery 'I'.
        let q1 = format!("INSERT INTO orders VALUES ({foreign_id}, 'x')\0");
        stream.write_all(&frame(b'Q', q1.as_bytes())).unwrap();
        let mut err_fields = BTreeMap::new();
        loop {
            let (tag, body) = read_msg(&mut stream);
            if tag == b'E' {
                err_fields = parse_error_fields(&body);
            } else if tag == b'Z' {
                assert_eq!(body, vec![b'I']);
                break;
            }
        }
        assert_eq!(err_fields.get(&'C').map(String::as_str), Some("HD001"));
        assert_eq!(
            err_fields.get(&'D').map(String::as_str),
            Some(format!("slot={foreign_slot} shard_map_version=1").as_str())
        );
        assert_eq!(err_fields.get(&'t').map(String::as_str), Some("orders"));

        // Bump map version on another handle -> next simple query receives async `hdb_shard_map_version = 2` before ReadyForQuery!
        db_for_bg
            .execute("ALTER SHARD MAP SET VERSION 2 OWNED (0..=8191)")
            .unwrap();
        stream
            .write_all(&frame(b'Q', format!("SELECT {owned_id}\0").as_bytes()))
            .unwrap();
        let mut async_params = Vec::new();
        loop {
            let (tag, body) = read_msg(&mut stream);
            if tag == b'S' {
                async_params.push(parse_kv_pair(&body));
            } else if tag == b'Z' {
                break;
            }
        }
        assert_eq!(
            async_params,
            vec![("hdb_shard_map_version".to_string(), "2".to_string())],
            "only changed status parameter should be pushed before ReadyForQuery"
        );
    })
    .await
    .unwrap();

    // Test session pins (`HD002`), exempt repair statements, and `HD002` at COMMIT via tokio-postgres!
    let (client, conn) = tokio_postgres::connect(
        &format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port()),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });

    client
        .batch_execute("SET hdb.expected_shard_map_version = 99")
        .await
        .unwrap();
    let pin_err = client.simple_query("SELECT 1").await.unwrap_err();
    let db_err = pin_err.as_db_error().expect("db error");
    assert_eq!(db_err.code().code(), "HD002");
    assert_eq!(db_err.detail(), Some("shard_map_version=2 authority_epoch=1"));
    assert_eq!(db_err.table(), None);

    // Exempt statements (`SHOW`, `SET`, `RESET`) work while pinned to stale version!
    let shown = client.simple_query("SHOW hdb_shard_map_version").await.unwrap();
    assert!(!shown.is_empty());
    client
        .batch_execute("SET hdb.expected_shard_map_version = 2")
        .await
        .unwrap();
    client.simple_query("SELECT 1").await.unwrap();

    // Open transaction under valid pin 2, bump map to 3 externally, then COMMIT -> HD002 and rolled back!
    client.batch_execute("BEGIN").await.unwrap();
    client
        .batch_execute(&format!("INSERT INTO orders VALUES ({owned_id}, 'pinned_tx')"))
        .await
        .unwrap();
    db.execute("ALTER SHARD MAP SET VERSION 3 OWNED (0..=8191)").unwrap();
    let commit_pin_err = client.simple_query("COMMIT").await.unwrap_err();
    assert_eq!(commit_pin_err.as_db_error().unwrap().code().code(), "HD002");

    // Repair pin and verify transaction was rolled back (`ReadyForQuery` is Idle, so next SELECT works without ROLLBACK!).
    client
        .batch_execute("RESET hdb.expected_shard_map_version")
        .await
        .unwrap();
    let rows_after = client
        .query("SELECT id FROM orders WHERE id = $1", &[&owned_id])
        .await
        .unwrap();
    assert!(rows_after.is_empty(), "COMMIT refused with HD002 must roll back");
}

#[tokio::test]
async fn mysql_wire_and_rest_structured_shard_errors() {
    let db = setup_sharded_db();
    db.execute("CREATE TABLE countries (code TEXT PRIMARY KEY) SHARD REFERENCE")
        .unwrap();
    let (_owned_id, _owned_slot, foreign_id, foreign_slot) = pick_owned_and_foreign_int_keys();

    // 1. HTTP REST: 421 Misdirected Request for HD001, 409 Conflict for HD003!
    let app_state = AppState {
        db: Arc::clone(&db),
        query_registry: Arc::new(heliosdb_nano::compute::QueryRegistry::new()),
        auth_bridge: None,
        oauth_registry: None,
        change_notifier: None,
    };
    let mut row_obj = std::collections::HashMap::new();
    row_obj.insert("id".to_string(), serde_json::json!(foreign_id));
    row_obj.insert("note".to_string(), serde_json::json!("rest_foreign"));
    let req = InsertDataRequest {
        rows: vec![row_obj],
        return_ids: false,
    };
    let rest_err = insert_data(
        AxumState(app_state.clone()),
        AxumPath(("main".to_string(), "orders".to_string())),
        Json(req),
    )
    .await
    .unwrap_err();
    assert_eq!(rest_err.status, StatusCode::MISDIRECTED_REQUEST);
    assert_eq!(rest_err.code.as_deref(), Some("HD001"));
    assert_eq!(
        rest_err.details.as_deref(),
        Some(format!("slot={foreign_slot} shard_map_version=1").as_str())
    );
    let resp = rest_err.into_response();
    assert_eq!(resp.status(), StatusCode::MISDIRECTED_REQUEST);

    let mut ref_row = std::collections::HashMap::new();
    ref_row.insert("code".to_string(), serde_json::json!("DE"));
    let ref_err = insert_data(
        AxumState(app_state),
        AxumPath(("main".to_string(), "countries".to_string())),
        Json(InsertDataRequest {
            rows: vec![ref_row],
            return_ids: false,
        }),
    )
    .await
    .unwrap_err();
    assert_eq!(ref_err.status, StatusCode::CONFLICT);
    assert_eq!(ref_err.code.as_deref(), Some("HD003"));
    assert_eq!(ref_err.details.as_deref(), Some("reference_version=0"));

    // 2. MySQL wire: start MysqlServer on ephemeral port, authenticate trust root, verify 5901/HD001, 5902/HD002, 5903/HD003!
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let mysql_addr: SocketAddr = listener.local_addr().unwrap();
    drop(listener);
    let mysql_server = MysqlServer::new(MysqlServerConfig::with_address(mysql_addr), Arc::clone(&db)).unwrap();
    tokio::spawn(async move {
        let _ = mysql_server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    // Verify `mysql41` capability is advertised once MysqlServer is active!
    let snap = db.shard_identity_snapshot();
    assert!(snap.capabilities.iter().any(|c| c == "mysql41"));

    let mut tcp = tokio::net::TcpStream::connect(mysql_addr).await.unwrap();
    // Read initial greeting packet
    let mut head = [0u8; 4];
    tcp.read_exact(&mut head).await.unwrap();
    let greet_len = (u32::from(head[0]) | (u32::from(head[1]) << 8) | (u32::from(head[2]) << 16)) as usize;
    let mut greet_body = vec![0u8; greet_len];
    tcp.read_exact(&mut greet_body).await.unwrap();

    // Send HandshakeResponse41 (CLIENT_PROTOCOL_41 | CLIENT_TRANSACTIONS | CLIENT_PLUGIN_AUTH)
    let caps: u32 = 0x0000_0200 | 0x0000_2000 | 0x0008_0000;
    let mut hs = Vec::new();
    hs.extend_from_slice(&caps.to_le_bytes());
    hs.extend_from_slice(&(16_777_216u32).to_le_bytes());
    hs.push(45); // utf8mb4
    hs.extend_from_slice(&[0u8; 23]);
    hs.extend_from_slice(b"root\0");
    hs.push(0); // empty auth response
    hs.extend_from_slice(b"mysql_native_password\0");
    let mut pkt = Vec::with_capacity(4 + hs.len());
    let l = hs.len() as u32;
    pkt.push((l & 0xFF) as u8);
    pkt.push(((l >> 8) & 0xFF) as u8);
    pkt.push(((l >> 16) & 0xFF) as u8);
    pkt.push(1); // seq = 1
    pkt.extend_from_slice(&hs);
    tcp.write_all(&pkt).await.unwrap();

    // Read OK packet (or AuthSwitch -> empty reply -> OK)
    tcp.read_exact(&mut head).await.unwrap();
    let resp_len = (u32::from(head[0]) | (u32::from(head[1]) << 8) | (u32::from(head[2]) << 16)) as usize;
    let mut resp_body = vec![0u8; resp_len];
    tcp.read_exact(&mut resp_body).await.unwrap();
    if resp_body[0] == 0xFE {
        let seq = head[3].wrapping_add(1);
        tcp.write_all(&[0, 0, 0, seq]).await.unwrap();
        tcp.read_exact(&mut head).await.unwrap();
        let ok_len = (u32::from(head[0]) | (u32::from(head[1]) << 8) | (u32::from(head[2]) << 16)) as usize;
        let mut ok_body = vec![0u8; ok_len];
        tcp.read_exact(&mut ok_body).await.unwrap();
        assert_eq!(ok_body[0], 0x00, "MySQL auth failed: {ok_body:?}");
    } else {
        assert_eq!(resp_body[0], 0x00, "MySQL auth failed: {resp_body:?}");
    }

    async fn mysql_com_query(tcp: &mut tokio::net::TcpStream, sql: &str) -> Vec<u8> {
        let payload_len = 1 + sql.len();
        let mut hdr = [
            (payload_len & 0xFF) as u8,
            ((payload_len >> 8) & 0xFF) as u8,
            ((payload_len >> 16) & 0xFF) as u8,
            0,
        ];
        tcp.write_all(&hdr).await.unwrap();
        tcp.write_all(&[0x03]).await.unwrap(); // COM_QUERY
        tcp.write_all(sql.as_bytes()).await.unwrap();
        tcp.read_exact(&mut hdr).await.unwrap();
        let rlen = (u32::from(hdr[0]) | (u32::from(hdr[1]) << 8) | (u32::from(hdr[2]) << 16)) as usize;
        let mut body = vec![0u8; rlen];
        tcp.read_exact(&mut body).await.unwrap();
        body
    }

    fn parse_mysql_err(body: &[u8]) -> (u16, String, String) {
        assert_eq!(body[0], 0xFF, "expected MySQL ERR packet, got {body:?}");
        let errno = u16::from_le_bytes([body[1], body[2]]);
        assert_eq!(body[3], b'#');
        let state = String::from_utf8_lossy(&body[4..9]).into_owned();
        let msg = String::from_utf8_lossy(&body[9..]).into_owned();
        (errno, state, msg)
    }

    // HD001 -> 5901
    let err1 = mysql_com_query(&mut tcp, &format!("INSERT INTO orders VALUES ({foreign_id}, 'm')")).await;
    let (code1, state1, msg1) = parse_mysql_err(&err1);
    assert_eq!(code1, 5901);
    assert_eq!(state1, "HD001");
    assert!(
        msg1.ends_with(&format!("[slot={foreign_slot} shard_map_version=1]")),
        "unexpected MySQL HD001 message: {msg1}"
    );

    // HD003 -> 5903
    let err3 = mysql_com_query(&mut tcp, "INSERT INTO countries VALUES ('FR')").await;
    let (code3, state3, msg3) = parse_mysql_err(&err3);
    assert_eq!(code3, 5903);
    assert_eq!(state3, "HD003");
    assert!(
        msg3.ends_with("[reference_version=0]"),
        "unexpected MySQL HD003: {msg3}"
    );

    // HD002 -> 5902
    let ok_set = mysql_com_query(&mut tcp, "SET hdb.expected_shard_map_version = 77").await;
    assert_eq!(ok_set[0], 0x00);
    let err2 = mysql_com_query(&mut tcp, "DELETE FROM countries").await;
    let (code2, state2, msg2) = parse_mysql_err(&err2);
    assert_eq!(code2, 5902);
    assert_eq!(state2, "HD002");
    assert!(
        msg2.ends_with("[shard_map_version=1 authority_epoch=1]"),
        "unexpected MySQL HD002: {msg2}"
    );
}

#[test]
fn sharded_composite_pk_and_reference_fast_paths_embedded() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = heliosdb_nano::Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.durable_commit = true;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    db.execute("ALTER SYSTEM SET CLUSTER ID = '22222222-3333-4444-8555-666666666666'")
        .unwrap();
    db.execute("ALTER SYSTEM SET SHARD ID = 'shard-a'").unwrap();
    db.execute("ALTER SHARD MAP SET VERSION 1 OWNED (0..=8191)").unwrap();
    db.execute(
        "CREATE TABLE accounts (\
             tenant_id BIGINT NOT NULL, \
             account_id BIGINT NOT NULL, \
             balance BIGINT NOT NULL, \
             currency TEXT NOT NULL, \
             updated_at BIGINT NOT NULL, \
             PRIMARY KEY (tenant_id, account_id)\
         ) SHARD KEY (tenant_id)",
    )
    .unwrap();
    db.execute("CREATE TABLE currencies (code TEXT PRIMARY KEY, rate_usd DOUBLE PRECISION NOT NULL) SHARD REFERENCE")
        .unwrap();

    // Reference write blocked with HD003 without broadcast flag; allowed with broadcast; SELECT works on fast path.
    let ref_ins_err = db.execute("INSERT INTO currencies VALUES ('USD', 1.0)").unwrap_err();
    assert!(ref_ins_err.is_reference_write_refused(), "got {ref_ins_err:?}");
    db.execute("SET hdb.reference_broadcast = on").unwrap();
    db.execute("INSERT INTO currencies VALUES ('USD', 1.0)").unwrap();
    db.execute("SET hdb.reference_broadcast = off").unwrap();
    let ref_upd_err = db
        .execute("UPDATE currencies SET rate_usd = 1.1 WHERE code = 'USD'")
        .unwrap_err();
    assert!(ref_upd_err.is_reference_write_refused(), "got {ref_upd_err:?}");
    for _ in 0..3 {
        let rows = db
            .query("SELECT rate_usd FROM currencies WHERE code = 'USD'", &[])
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values[0], Value::Float8(1.0));
    }

    let (owned_tid, _, foreign_tid, _) = pick_owned_and_foreign_int_keys();

    // Owned autocommit literal INSERTs (warm + cached fast path) succeed; foreign slot fails with HD001.
    db.execute(&format!("INSERT INTO accounts VALUES ({owned_tid}, 1, 1000, 'USD', 0)"))
        .unwrap();
    db.execute(&format!("INSERT INTO accounts VALUES ({owned_tid}, 2, 500, 'EUR', 0)"))
        .unwrap();
    let lit_foreign_err = db
        .execute(&format!(
            "INSERT INTO accounts VALUES ({foreign_tid}, 1, 1000, 'USD', 0)"
        ))
        .unwrap_err();
    assert!(lit_foreign_err.is_shard_slot_refused(), "got {lit_foreign_err:?}");

    // Parameterized autocommit INSERTs on owned succeed; foreign slot fails with HD001.
    db.execute_params(
        "INSERT INTO accounts (tenant_id, account_id, balance, currency, updated_at) VALUES ($1, $2, $3, $4, $5)",
        &[
            Value::Int8(owned_tid),
            Value::Int8(3),
            Value::Int8(250),
            Value::String("GBP".into()),
            Value::Int8(0),
        ],
    )
    .unwrap();
    let param_foreign_err = db
        .execute_params(
            "INSERT INTO accounts (tenant_id, account_id, balance, currency, updated_at) VALUES ($1, $2, $3, $4, $5)",
            &[
                Value::Int8(foreign_tid),
                Value::Int8(3),
                Value::Int8(250),
                Value::String("GBP".into()),
                Value::Int8(0),
            ],
        )
        .unwrap_err();
    assert!(param_foreign_err.is_shard_slot_refused(), "got {param_foreign_err:?}");

    // Multi-column arithmetic literal UPDATE (including negative delta `balance + -25`): cold + warm cache hit.
    for _ in 0..2 {
        let updated = db
            .execute(&format!(
                "UPDATE accounts SET balance = balance + -25, updated_at = updated_at + 1 \
                 WHERE tenant_id = {owned_tid} AND account_id = 1"
            ))
            .unwrap();
        assert_eq!(updated, 1);
    }
    let missing_owned = db
        .execute(&format!(
            "UPDATE accounts SET balance = balance + 10, updated_at = updated_at + 1 \
             WHERE tenant_id = {owned_tid} AND account_id = 999"
        ))
        .unwrap();
    assert_eq!(missing_owned, 0);

    // 0-row foreign composite-PK UPDATE must STILL fail with HD001 before probing storage.
    let foreign_upd_err = db
        .execute(&format!(
            "UPDATE accounts SET balance = balance + 10, updated_at = updated_at + 1 \
             WHERE tenant_id = {foreign_tid} AND account_id = 999"
        ))
        .unwrap_err();
    assert!(foreign_upd_err.is_shard_slot_refused(), "got {foreign_upd_err:?}");

    // Composite-PK SELECT * and projected SELECT in both predicate orders + foreign HD001 refusal.
    for _ in 0..2 {
        let full = db
            .query(
                &format!("SELECT * FROM accounts WHERE tenant_id = {owned_tid} AND account_id = 1"),
                &[],
            )
            .unwrap();
        assert_eq!(full.len(), 1);
        assert_eq!(full[0].values[2], Value::Int8(950));
        assert_eq!(full[0].values[4], Value::Int8(2));

        let proj = db
            .query(
                &format!("SELECT balance, currency FROM accounts WHERE account_id = 1 AND tenant_id = {owned_tid}"),
                &[],
            )
            .unwrap();
        assert_eq!(proj.len(), 1);
        assert_eq!(proj[0].values[0], Value::Int8(950));
        assert_eq!(proj[0].values[1], Value::String("USD".into()));
    }
    let sel_foreign_err = db
        .query(
            &format!("SELECT balance, currency FROM accounts WHERE tenant_id = {foreign_tid} AND account_id = 1"),
            &[],
        )
        .unwrap_err();
    assert!(sel_foreign_err.is_shard_slot_refused(), "got {sel_foreign_err:?}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn pgwire_simple_fast_autocommit_sharded_composite_and_reference() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = heliosdb_nano::Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.durable_commit = true;
    let db = Arc::new(EmbeddedDatabase::with_config(cfg).unwrap());
    db.execute("ALTER SYSTEM SET CLUSTER ID = '33333333-4444-4555-8666-777777777777'")
        .unwrap();
    db.execute("ALTER SYSTEM SET SHARD ID = 'shard-a'").unwrap();
    db.execute("ALTER SHARD MAP SET VERSION 1 OWNED (0..=8191)").unwrap();
    db.execute(
        "CREATE TABLE accounts (\
             tenant_id BIGINT NOT NULL, \
             account_id BIGINT NOT NULL, \
             balance BIGINT NOT NULL, \
             currency TEXT NOT NULL, \
             updated_at BIGINT NOT NULL, \
             PRIMARY KEY (tenant_id, account_id)\
         ) SHARD KEY (tenant_id)",
    )
    .unwrap();
    db.execute(
        "CREATE TABLE ledger_entries (\
             tenant_id BIGINT NOT NULL, \
             entry_id BIGINT NOT NULL, \
             amount BIGINT NOT NULL, \
             note TEXT NOT NULL, \
             PRIMARY KEY (tenant_id, entry_id)\
         ) SHARD KEY (tenant_id)",
    )
    .unwrap();
    db.execute("CREATE TABLE currencies (code TEXT PRIMARY KEY, rate_usd DOUBLE PRECISION NOT NULL) SHARD REFERENCE")
        .unwrap();
    db.execute("SET hdb.reference_broadcast = on").unwrap();
    db.execute("INSERT INTO currencies VALUES ('USD', 1.0)").unwrap();
    db.execute("RESET hdb.reference_broadcast").unwrap();

    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).unwrap();
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(100)).await;

    let connect_client = || async {
        let (client, conn) = tokio_postgres::connect(
            &format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port()),
            NoTls,
        )
        .await
        .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        client
    };

    let c1 = connect_client().await;
    let c2 = connect_client().await;
    let c3 = connect_client().await;
    let c4 = connect_client().await;
    let (owned_tid, _, foreign_tid, _) = pick_owned_and_foreign_int_keys();

    // Seed first row to populate fast caches, then hit async PGWire simple_fast path with quoted strings & negative delta.
    for aid in 1..=2 {
        c1.simple_query(&format!(
            "INSERT INTO accounts VALUES ({owned_tid}, {aid}, 1000, 'USD', 0)"
        ))
        .await
        .unwrap();
    }
    let _ = c1
        .simple_query("SELECT rate_usd FROM currencies WHERE code = 'USD'")
        .await
        .unwrap();
    let msgs = c1
        .simple_query("SELECT rate_usd FROM currencies WHERE code = 'USD'")
        .await
        .unwrap();
    let rate_row = msgs
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(r),
            _ => None,
        })
        .unwrap();
    assert!(
        matches!(rate_row.get(0), Some("1" | "1.0")),
        "unexpected rate_usd: {:?}",
        rate_row.get(0)
    );

    // Warm + concurrent simple-query multi-col updates & quoted ledger inserts across c1..c4.
    c1.simple_query(&format!(
        "UPDATE accounts SET balance = balance + -128, updated_at = updated_at + 1 \
         WHERE tenant_id = {owned_tid} AND account_id = 1"
    ))
    .await
    .unwrap();
    c1.simple_query(&format!(
        "INSERT INTO ledger_entries VALUES ({owned_tid}, 1, 128, 'xfer')"
    ))
    .await
    .unwrap();

    let q_u1 = format!(
        "UPDATE accounts SET balance = balance + -128, updated_at = updated_at + 1 \
         WHERE tenant_id = {owned_tid} AND account_id = 1"
    );
    let q_u2 = format!(
        "UPDATE accounts SET balance = balance + 128, updated_at = updated_at + 1 \
         WHERE tenant_id = {owned_tid} AND account_id = 2"
    );
    let q_i1 = format!("INSERT INTO ledger_entries VALUES ({owned_tid}, 2, 128, 'xfer')");
    let q_i2 = format!("INSERT INTO ledger_entries VALUES ({owned_tid}, 3, 200, 'xfer')");
    let (u1, u2, i1, i2) = tokio::join!(
        c1.simple_query(&q_u1),
        c2.simple_query(&q_u2),
        c3.simple_query(&q_i1),
        c4.simple_query(&q_i2),
    );
    u1.unwrap();
    u2.unwrap();
    i1.unwrap();
    i2.unwrap();

    let sel_msgs = c1
        .simple_query(&format!(
            "SELECT balance, currency FROM accounts WHERE tenant_id = {owned_tid} AND account_id = 1"
        ))
        .await
        .unwrap();
    let row = sel_msgs
        .iter()
        .find_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => Some(r),
            _ => None,
        })
        .unwrap();
    assert_eq!(row.get(0), Some("744"));
    assert_eq!(row.get(1), Some("USD"));

    // Foreign-slot simple queries over PGWire must refuse with SQLSTATE HD001.
    let f_ins_err = c1
        .simple_query(&format!(
            "INSERT INTO ledger_entries VALUES ({foreign_tid}, 9, 10, 'xfer')"
        ))
        .await
        .unwrap_err();
    assert_eq!(f_ins_err.as_db_error().unwrap().code().code(), "HD001");

    let f_upd_err = c1
        .simple_query(&format!(
            "UPDATE accounts SET balance = balance + 10, updated_at = updated_at + 1 \
             WHERE tenant_id = {foreign_tid} AND account_id = 999"
        ))
        .await
        .unwrap_err();
    assert_eq!(f_upd_err.as_db_error().unwrap().code().code(), "HD001");
}
