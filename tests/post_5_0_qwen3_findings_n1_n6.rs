#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

//! End-to-end verification tests for all 6 post-v5.0.0 findings (`N1`–`N6`):
//! - N1: `uuidv7()` / `uuidv4()` are not cached across sessions or calls by PG-wire result cache.
//! - N2: Standard `$` JSONPath (`$.x`, `$.a[*].b`, `$.x == 1`, `vars`, `silent`, and dollar-less legacy)
//!   across scalar functions (`jsonb_path_exists`, `jsonb_path_match`, `jsonb_path_query_array`,
//!   `jsonb_path_query_first`) and SRF (`SELECT jsonb_path_query(...)`, `FROM jsonb_path_query(...)`).
//! - N3: `JSON_TABLE` double-quoted `PATH "..."` + `NESTED PATH`, correlated `JSON_TABLE` inside
//!   `SELECT`/`EXISTS`/`=`/`IN` subqueries, subquery argument `JSON_TABLE((SELECT ...), ...)`,
//!   and SQLSTATE `21000` when a scalar subquery returns more than one row.
//! - N4: `admin::commands::find("shard", "slot")` routes through `hdb_shard_slot_for` (slot `13124`).
//! - N5: Pipe SQL (`FROM ... |> ...`) returns rows across `EmbeddedDatabase::run_statement`,
//!   PG-wire Simple Query, and PG-wire Extended Query.
//! - N6: `Interval` multiply, divide, unary negation, `22012`/`22003` edge errors, and OID `1186` inference.

use std::sync::Arc;
use std::time::Duration;

use heliosdb_nano::{
    admin,
    protocol::postgres::server::{PgServer, PgServerConfig},
    sql::Parser,
    DataType, EmbeddedDatabase, StatementOutcome, Value,
};
use tempfile::TempDir;
use tokio_postgres::{NoTls, SimpleQueryMessage};

async fn spawn_pg_server(db: Arc<EmbeddedDatabase>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind");
    let addr = listener.local_addr().expect("local_addr");
    drop(listener);
    let config = PgServerConfig::with_address(addr);
    let server = PgServer::new(config, db).expect("PgServer::new");
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(120)).await;
    (
        format!("host=127.0.0.1 port={} user=postgres dbname=heliosdb", addr.port()),
        handle,
    )
}

async fn pg_connect(cs: &str) -> tokio_postgres::Client {
    let (client, conn) = tokio_postgres::connect(cs, NoTls).await.expect("connect");
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

fn simple_rows(msgs: &[SimpleQueryMessage]) -> Vec<Vec<Option<String>>> {
    msgs.iter()
        .filter_map(|m| match m {
            SimpleQueryMessage::Row(r) => {
                let mut cols = Vec::with_capacity(r.len());
                for i in 0..r.len() {
                    cols.push(r.get(i).map(str::to_string));
                }
                Some(cols)
            }
            _ => None,
        })
        .collect()
}

#[tokio::test]
async fn n1_uuidv7_and_uuidv4_not_cached_across_sessions() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let (cs, _srv) = spawn_pg_server(db).await;

    let c1 = pg_connect(&cs).await;
    let c2 = pg_connect(&cs).await;

    let r1 = simple_rows(&c1.simple_query("SELECT uuidv7()::text;").await.unwrap());
    let r2 = simple_rows(&c2.simple_query("SELECT uuidv7()::text;").await.unwrap());
    let r3 = simple_rows(&c1.simple_query("SELECT uuidv7()::text;").await.unwrap());
    assert_ne!(r1[0][0], r2[0][0], "cross-session uuidv7() must differ");
    assert_ne!(r1[0][0], r3[0][0], "repeated same-session uuidv7() must differ");

    let v4_1 = simple_rows(&c1.simple_query("SELECT uuidv4()::text;").await.unwrap());
    let v4_2 = simple_rows(&c2.simple_query("SELECT uuidv4()::text;").await.unwrap());
    assert_ne!(v4_1[0][0], v4_2[0][0], "cross-session uuidv4() must differ");
}

#[test]
fn n2_standard_jsonpath_and_legacy_dollarless_paths() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // Standard $.x path
    let r = db
        .query(
            r#"SELECT jsonb_path_exists('{"x":1}', '$.x'), jsonb_path_match('{"x":1}', '$.x == 1'), jsonb_path_match('{"x":2}', '$.x == 1')"#,
            &[],
        )
        .unwrap();
    assert_eq!(
        r[0].values,
        vec![Value::Boolean(true), Value::Boolean(true), Value::Boolean(false)]
    );

    // Wildcard array expansion in SELECT (SRF) and FROM (table function)
    let q_sel = db
        .query(r#"SELECT jsonb_path_query('{"a":[{"b":1},{"b":2}]}', '$.a[*].b')"#, &[])
        .unwrap();
    assert_eq!(q_sel.len(), 2);
    assert_eq!(q_sel[0].values[0], Value::Json("1".to_string()));
    assert_eq!(q_sel[1].values[0], Value::Json("2".to_string()));

    let q_from = db
        .query(
            r#"SELECT val FROM jsonb_path_query('{"a":[{"b":10},{"b":20}]}', '$.a[*].b') AS t(val)"#,
            &[],
        )
        .unwrap();
    assert_eq!(q_from.len(), 2);
    assert_eq!(q_from[0].values[0], Value::Json("10".to_string()));
    assert_eq!(q_from[1].values[0], Value::Json("20".to_string()));

    // Non-matching jsonb_path_query returns 0 rows (not 1 NULL row)
    let q_empty = db
        .query(r#"SELECT jsonb_path_query('{"x":1}', '$.missing')"#, &[])
        .unwrap();
    assert_eq!(q_empty.len(), 0);

    // Query array, query first, vars object, and strict/silent handling
    let q_vars = db
        .query(
            r#"SELECT jsonb_path_query_first('{"x":42}', '$target', '{"target": 42}'::jsonb), jsonb_path_query_array('{"a":[1,2,3]}', '$.a[*] ? (@ >= $min)', '{"min": 2}'::jsonb)"#,
            &[],
        )
        .unwrap();
    assert_eq!(q_vars[0].values[0], Value::Json("42".to_string()));
    assert_eq!(
        q_vars[0].values[1],
        Value::Array(vec![Value::Json("2".to_string()), Value::Json("3".to_string())])
    );

    // Strict mode raises error unless silent = true
    assert!(db
        .query(r#"SELECT jsonb_path_exists('{"x":1}', 'strict $.missing')"#, &[])
        .is_err());
    let silent_ok = db
        .query(
            r#"SELECT jsonb_path_exists('{"x":1}', 'strict $.missing', '{}'::jsonb, true)"#,
            &[],
        )
        .unwrap();
    assert_eq!(silent_ok[0].values[0], Value::Null);

    // Legacy dollar-less paths remain supported
    let legacy = db
        .query(
            r#"SELECT jsonb_path_exists('{"x":1}', 'x'), jsonb_path_query('{"a":[{"b":7}]}', 'a.[0].b')"#,
            &[],
        )
        .unwrap();
    assert_eq!(legacy[0].values[0], Value::Boolean(true));
    assert_eq!(legacy[0].values[1], Value::Json("7".to_string()));
}

#[test]
fn n3_json_table_double_quoted_paths_subqueries_and_21000() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // Double-quoted PATH "..." and root path
    let dq = db
        .query(
            r#"SELECT * FROM JSON_TABLE('[{"id":1,"tags":["alpha","beta"]}]', "$[*]" COLUMNS (id INT PATH "$.id", t0 TEXT PATH "$.tags[0]", NESTED PATH "$.tags[*]" COLUMNS (tag TEXT PATH "$"))) AS jt"#,
            &[],
        )
        .unwrap();
    assert_eq!(dq.len(), 2);
    assert_eq!(
        dq[0].values,
        vec![
            Value::Int4(1),
            Value::String("alpha".to_string()),
            Value::String("alpha".to_string())
        ]
    );
    assert_eq!(
        dq[1].values,
        vec![
            Value::Int4(1),
            Value::String("alpha".to_string()),
            Value::String("beta".to_string())
        ]
    );

    // Subquery argument inside JSON_TABLE((SELECT ...), ...)
    let sub_arg = db
        .query(
            r#"SELECT * FROM JSON_TABLE((SELECT '[{"id":9}]'::jsonb), '$[*]' COLUMNS (id INT PATH '$.id')) AS jt"#,
            &[],
        )
        .unwrap();
    assert_eq!(sub_arg.len(), 1);
    assert_eq!(sub_arg[0].values[0], Value::Int4(9));

    // Correlated JSON_TABLE(doc, ...) inside SELECT / EXISTS / = / IN subqueries
    db.execute("CREATE TABLE n3_docs (id INT PRIMARY KEY, doc JSONB)")
        .unwrap();
    db.execute(r#"INSERT INTO n3_docs VALUES (1, '[{"k":1}]'), (2, '[{"k":9}]')"#)
        .unwrap();

    let sel_unaliased = db
        .query(
            r#"SELECT (SELECT k FROM JSON_TABLE(doc, '$[*]' COLUMNS (k INT PATH '$.k'))) FROM n3_docs ORDER BY id"#,
            &[],
        )
        .unwrap();
    assert_eq!(sel_unaliased[0].values[0], Value::Int4(1));
    assert_eq!(sel_unaliased[1].values[0], Value::Int4(9));

    let where_eq = db
        .query(
            r#"SELECT id FROM n3_docs WHERE 1 = (SELECT k FROM JSON_TABLE(doc, '$[*]' COLUMNS (k INT PATH '$.k')))"#,
            &[],
        )
        .unwrap();
    assert_eq!(where_eq.len(), 1);
    assert_eq!(where_eq[0].values[0], Value::Int4(1));

    let where_in = db
        .query(
            r#"SELECT id FROM n3_docs WHERE 9 IN (SELECT k FROM JSON_TABLE(doc, '$[*]' COLUMNS (k INT PATH '$.k')))"#,
            &[],
        )
        .unwrap();
    assert_eq!(where_in.len(), 1);
    assert_eq!(where_in[0].values[0], Value::Int4(2));

    let where_exists = db
        .query(
            r#"SELECT id FROM n3_docs WHERE EXISTS (SELECT 1 FROM JSON_TABLE(doc, '$[*]' COLUMNS (k INT PATH '$.k'))) ORDER BY id"#,
            &[],
        )
        .unwrap();
    assert_eq!(where_exists.len(), 2);

    // Multi-row scalar subquery must raise SQLSTATE 21000
    let multi_err = db
        .query("SELECT (SELECT id FROM n3_docs ORDER BY id)", &[])
        .unwrap_err();
    assert_eq!(
        multi_err.raised_sqlstate(),
        Some("21000"),
        "unexpected error: {multi_err}"
    );

    let multi_where = db
        .query("SELECT 1 WHERE 1 = (SELECT id FROM n3_docs ORDER BY id)", &[])
        .unwrap_err();
    assert_eq!(
        multi_where.raised_sqlstate(),
        Some("21000"),
        "unexpected error: {multi_where}"
    );
}

#[test]
fn n4_shard_slot_cli_routes_to_hdb_shard_slot_for() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    db.execute("CREATE TABLE sh_t (tenant INT PRIMARY KEY) SHARD KEY (tenant)")
        .unwrap();

    let cmd = admin::commands::find("shard", "slot").unwrap();
    let rendered = cmd.render(&[Some("sh_t".to_string()), Some("4".to_string())]).unwrap();
    assert_eq!(rendered, "SELECT hdb_shard_slot_for('sh_t', '4') AS slot");

    let rows = db.query(&rendered, &[]).unwrap();
    assert_eq!(rows[0].values[0], Value::Int4(13124));
}

#[tokio::test]
async fn n5_pipe_sql_returns_rows_over_pgwire_and_run_statement() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE t_pipe (id INT PRIMARY KEY, x INT)").unwrap();
    db.execute("INSERT INTO t_pipe VALUES (1, 10), (2, 20), (3, 5)")
        .unwrap();

    // EmbeddedDatabase::run_statement (CLI `repl -c` path)
    let outcome = db
        .run_statement("FROM t_pipe |> WHERE x > 8 |> SELECT id, x |> ORDER BY id")
        .unwrap();
    match outcome {
        StatementOutcome::Rows { columns, rows } => {
            assert_eq!(columns, vec!["id", "x"]);
            assert_eq!(rows.len(), 2);
            assert_eq!(rows[0].values, vec![Value::Int4(1), Value::Int4(10)]);
            assert_eq!(rows[1].values, vec![Value::Int4(2), Value::Int4(20)]);
        }
        StatementOutcome::Affected(n) => panic!("expected rows, got Affected({n})"),
    }

    // PG-wire Simple Query & Extended Query
    let (cs, _srv) = spawn_pg_server(db).await;
    let client = pg_connect(&cs).await;

    let simple = simple_rows(
        &client
            .simple_query("FROM t_pipe |> WHERE x > 8 |> SELECT id, x |> ORDER BY id;")
            .await
            .unwrap(),
    );
    assert_eq!(
        simple,
        vec![
            vec![Some("1".to_string()), Some("10".to_string())],
            vec![Some("2".to_string()), Some("20".to_string())],
        ]
    );

    let ext = client
        .query("FROM t_pipe |> WHERE x > $1 |> SELECT id |> ORDER BY id", &[&8_i32])
        .await
        .unwrap();
    let ext_ids: Vec<i32> = ext.iter().map(|r| r.get::<_, i32>(0)).collect();
    assert_eq!(ext_ids, vec![1, 2]);
}

#[tokio::test]
async fn n6_interval_multiply_divide_sign_and_oid_inference() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());

    let r = db
        .query(
            "SELECT INTERVAL '10 seconds' * 2.5, 2.5 * INTERVAL '10 seconds', INTERVAL '10 seconds' / 2.0, -INTERVAL '5 seconds', +INTERVAL '5 seconds', (NOW() + (INTERVAL '60 seconds' * 0.5)) > NOW()",
            &[],
        )
        .unwrap();
    assert_eq!(r[0].values[0], Value::Interval(25_000_000));
    assert_eq!(r[0].values[1], Value::Interval(25_000_000));
    assert_eq!(r[0].values[2], Value::Interval(5_000_000));
    assert_eq!(r[0].values[3], Value::Interval(-5_000_000));
    assert_eq!(r[0].values[4], Value::Interval(5_000_000));
    assert_eq!(r[0].values[5], Value::Boolean(true));

    let div_zero = db.query("SELECT INTERVAL '10 seconds' / 0", &[]).unwrap_err();
    assert_eq!(
        heliosdb_nano::protocol::postgres::handler::sqlstate_for_error(&div_zero),
        "22012"
    );

    let nan_err = db
        .query("SELECT INTERVAL '10 seconds' * 'NaN'::float8", &[])
        .unwrap_err();
    assert_eq!(nan_err.raised_sqlstate(), Some("22003"));

    // Verify logical type inference maps Interval * float8 to DataType::Interval (PG OID 1186)
    let parser = Parser::new();
    let stmt = parser.parse_one("SELECT INTERVAL '10 seconds' * 2.5").unwrap();
    let planner = heliosdb_nano::sql::Planner::new();
    let plan = planner.statement_to_plan(stmt).unwrap();
    assert_eq!(plan.schema().columns[0].data_type, DataType::Interval);

    let (cs, _srv) = spawn_pg_server(db).await;
    let client = pg_connect(&cs).await;
    let prepared = client.prepare("SELECT INTERVAL '10 seconds' * 2.5").await.unwrap();
    assert_eq!(prepared.columns()[0].type_().oid(), 1186);
    let wire_div_zero = client
        .simple_query("SELECT INTERVAL '10 seconds' / 0")
        .await
        .unwrap_err();
    assert_eq!(wire_div_zero.code().map(|c| c.code()), Some("22012"));
}
