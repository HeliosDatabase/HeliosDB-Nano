#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Set-returning functions (`RETURNS TABLE`, `RETURNS SETOF`), `FROM srf()`,
//! `JOIN LATERAL`, `LEFT JOIN LATERAL`, `WITH ORDINALITY`, SRF-in-SELECT,
//! multi-statement `LANGUAGE sql` SRFs, `EXECUTE` privileges, `SECURITY DEFINER`
//! + RLS enforcement, `SET search_path`, and PostgreSQL wire coverage.

use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::session::{IsolationLevel, SessionId};
use heliosdb_nano::{EmbeddedDatabase, Error, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory db")
}

fn session(db: &EmbeddedDatabase, user: &str) -> SessionId {
    db.create_session(user, IsolationLevel::ReadCommitted).unwrap()
}

fn as_i64(v: &Value) -> i64 {
    match v {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn as_str(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => panic!("expected string, got {other:?}"),
    }
}

#[test]
fn srf_sql_returns_table_and_multi_statement_body() {
    let d = db();
    d.execute("CREATE TABLE srf_emp (id INT PRIMARY KEY, dept TEXT, salary INT)")
        .unwrap();
    d.execute("INSERT INTO srf_emp VALUES (1, 'eng', 120), (2, 'eng', 150), (3, 'sales', 110)")
        .unwrap();

    d.execute(
        "CREATE FUNCTION srf_by_dept(p_dept TEXT) \
         RETURNS TABLE (emp_id INT, emp_salary INT) \
         LANGUAGE sql AS $$ \
           SELECT id, salary FROM srf_emp WHERE dept = $1 ORDER BY id \
         $$",
    )
    .unwrap();

    let rows = d
        .query("SELECT emp_id, emp_salary FROM srf_by_dept('eng')", &[])
        .unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!((as_i64(&rows[0].values[0]), as_i64(&rows[0].values[1])), (1, 120));
    assert_eq!((as_i64(&rows[1].values[0]), as_i64(&rows[1].values[1])), (2, 150));

    // Multi-statement LANGUAGE sql SRF: side effect + final SELECT returning set.
    d.execute("CREATE TABLE srf_audit (tag TEXT)").unwrap();
    d.execute(
        "CREATE OR REPLACE FUNCTION srf_logged_dept(p_dept TEXT) \
         RETURNS TABLE (emp_id INT, emp_salary INT) \
         LANGUAGE sql AS $$ \
           INSERT INTO srf_audit VALUES ($1); \
           SELECT id, salary FROM srf_emp WHERE dept = $1 ORDER BY id \
         $$",
    )
    .unwrap();

    let rows2 = d
        .query_params(
            "SELECT a, b FROM srf_logged_dept($1) AS t(a, b)",
            &[Value::String("sales".into())],
        )
        .unwrap();
    assert_eq!(rows2.len(), 1);
    assert_eq!((as_i64(&rows2[0].values[0]), as_i64(&rows2[0].values[1])), (3, 110));
    let audit = d.query("SELECT tag FROM srf_audit", &[]).unwrap();
    assert_eq!(audit.len(), 1);
    assert_eq!(as_str(&audit[0].values[0]), "sales");
}

#[test]
fn srf_plpgsql_return_next_return_query_and_return_query_execute() {
    let d = db();
    d.execute("CREATE TABLE srf_items (id INT PRIMARY KEY, name TEXT, active BOOLEAN)")
        .unwrap();
    d.execute("INSERT INTO srf_items VALUES (1, 'alpha', true), (2, 'beta', false), (3, 'gamma', true)")
        .unwrap();

    // 1. RETURNS TABLE with output variables + bare `RETURN NEXT;` + `RETURN QUERY` + `RETURN QUERY EXECUTE ... USING`.
    d.execute(
        "CREATE FUNCTION srf_pl_mix(only_active BOOLEAN, extra_name TEXT DEFAULT 'omega') \
         RETURNS TABLE (out_id INT, out_name TEXT) \
         LANGUAGE plpgsql AS $$ \
         BEGIN \
           RETURN QUERY SELECT id, name FROM srf_items WHERE active = only_active ORDER BY id; \
           out_id := 99; \
           out_name := extra_name; \
           RETURN NEXT; \
           RETURN QUERY EXECUTE 'SELECT $1::INT, $2::TEXT' USING 100, 'dyn_' || extra_name; \
         END $$",
    )
    .unwrap();

    let rows = d.query("SELECT out_id, out_name FROM srf_pl_mix(true)", &[]).unwrap();
    let got: Vec<(i64, String)> = rows
        .iter()
        .map(|r| (as_i64(&r.values[0]), as_str(&r.values[1])))
        .collect();
    assert_eq!(
        got,
        vec![
            (1, "alpha".to_string()),
            (3, "gamma".to_string()),
            (99, "omega".to_string()),
            (100, "dyn_omega".to_string()),
        ]
    );

    // 2. Named argument notation (`=>` and `:=`) on SRF calls in FROM.
    let named_rows = d
        .query(
            "SELECT out_id, out_name FROM srf_pl_mix(extra_name => 'custom', only_active := false)",
            &[],
        )
        .unwrap();
    assert_eq!(named_rows.len(), 3);
    assert_eq!(as_i64(&named_rows[0].values[0]), 2);
    assert_eq!(as_str(&named_rows[1].values[1]), "custom");
    assert_eq!(as_str(&named_rows[2].values[1]), "dyn_custom");
}

#[test]
fn srf_setof_scalar_setof_table_and_setof_record() {
    let d = db();
    d.execute("CREATE TABLE srf_products (sku INT PRIMARY KEY, title TEXT)")
        .unwrap();
    d.execute("INSERT INTO srf_products VALUES (10, 'bolt'), (20, 'nut')")
        .unwrap();

    // RETURNS SETOF <scalar> with `RETURN NEXT <expr>`.
    d.execute(
        "CREATE FUNCTION srf_squares(n INT) RETURNS SETOF INT LANGUAGE plpgsql STRICT AS $$ \
         DECLARE i INT; \
         BEGIN \
           FOR i IN 1..n LOOP \
             RETURN NEXT i * i; \
           END LOOP; \
         END $$",
    )
    .unwrap();

    let sq: Vec<i64> = d
        .query("SELECT v FROM srf_squares(4) AS f(v)", &[])
        .unwrap()
        .iter()
        .map(|r| as_i64(&r.values[0]))
        .collect();
    assert_eq!(sq, vec![1, 4, 9, 16]);

    // STRICT SRF returns 0 rows on NULL input without running body.
    let null_rows = d.query("SELECT * FROM srf_squares(NULL)", &[]).unwrap();
    assert!(null_rows.is_empty());

    // RETURNS SETOF <table_name> resolves columns from table catalog.
    d.execute(
        "CREATE FUNCTION srf_all_products() RETURNS SETOF srf_products LANGUAGE sql AS $$ \
           SELECT sku, title FROM srf_products ORDER BY sku \
         $$",
    )
    .unwrap();
    let prods = d.query("SELECT sku, title FROM srf_all_products()", &[]).unwrap();
    assert_eq!(prods.len(), 2);
    assert_eq!(
        (as_i64(&prods[0].values[0]), as_str(&prods[0].values[1])),
        (10, "bolt".into())
    );

    // RETURNS SETOF RECORD requires column definition list unless OUT params exist.
    d.execute(
        "CREATE FUNCTION srf_anon_rec() RETURNS SETOF RECORD LANGUAGE sql AS $$ \
           SELECT 1, 'one' UNION ALL SELECT 2, 'two' \
         $$",
    )
    .unwrap();
    let missing_def = d.query("SELECT * FROM srf_anon_rec()", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&missing_def), "42601");

    let typed_rows = d
        .query(
            "SELECT k, label FROM srf_anon_rec() AS r(k INT, label TEXT) ORDER BY k",
            &[],
        )
        .unwrap();
    assert_eq!(typed_rows.len(), 2);
    assert_eq!(
        (as_i64(&typed_rows[0].values[0]), as_str(&typed_rows[0].values[1])),
        (1, "one".into())
    );
    assert_eq!(
        (as_i64(&typed_rows[1].values[0]), as_str(&typed_rows[1].values[1])),
        (2, "two".into())
    );
}

#[test]
fn srf_lateral_joins_with_ordinality_and_select_list_srf() {
    let d = db();
    d.execute("CREATE TABLE srf_groups (gid INT PRIMARY KEY, gname TEXT, cnt INT)")
        .unwrap();
    d.execute("INSERT INTO srf_groups VALUES (1, 'empty', 0), (2, 'pair', 2), (3, 'triple', 3)")
        .unwrap();

    d.execute(
        "CREATE FUNCTION srf_emit(prefix TEXT, n INT) \
         RETURNS TABLE (code TEXT, step_val INT) \
         LANGUAGE plpgsql AS $$ \
         DECLARE i INT; \
         BEGIN \
           FOR i IN 1..n LOOP \
             code := prefix || '_' || i::TEXT; \
             step_val := i * 10; \
             RETURN NEXT; \
           END LOOP; \
         END $$",
    )
    .unwrap();

    // 1. INNER JOIN LATERAL ... WITH ORDINALITY
    let inner_rows = d
        .query(
            "SELECT g.gid, s.code, s.step_val, s.ordinality \
             FROM srf_groups g \
             JOIN LATERAL srf_emit(g.gname, g.cnt) WITH ORDINALITY AS s ON true \
             ORDER BY g.gid, s.ordinality",
            &[],
        )
        .unwrap();
    let inner_got: Vec<(i64, String, i64, i64)> = inner_rows
        .iter()
        .map(|r| {
            (
                as_i64(&r.values[0]),
                as_str(&r.values[1]),
                as_i64(&r.values[2]),
                as_i64(&r.values[3]),
            )
        })
        .collect();
    assert_eq!(
        inner_got,
        vec![
            (2, "pair_1".into(), 10, 1),
            (2, "pair_2".into(), 20, 2),
            (3, "triple_1".into(), 10, 1),
            (3, "triple_2".into(), 20, 2),
            (3, "triple_3".into(), 30, 3),
        ]
    );

    // 2. LEFT JOIN LATERAL preserves unmatched outer row (`gid = 1` with `cnt = 0`).
    let left_rows = d
        .query(
            "SELECT g.gid, s.code, s.ordinality \
             FROM srf_groups g \
             LEFT JOIN LATERAL srf_emit(g.gname, g.cnt) WITH ORDINALITY AS s ON true \
             ORDER BY g.gid, s.ordinality",
            &[],
        )
        .unwrap();
    assert_eq!(left_rows.len(), 6);
    assert_eq!(as_i64(&left_rows[0].values[0]), 1);
    assert_eq!(left_rows[0].values[1], Value::Null);
    assert_eq!(left_rows[0].values[2], Value::Null);

    // 3. Implicit LATERAL on comma-join (`FROM g, srf_emit(g.gname, g.cnt) WITH ORDINALITY`).
    let comma_rows = d
        .query(
            "SELECT g.gid, e.ordinality \
             FROM srf_groups g, srf_emit(g.gname, g.cnt) WITH ORDINALITY AS e \
             WHERE g.gid = 2 ORDER BY e.ordinality",
            &[],
        )
        .unwrap();
    assert_eq!(comma_rows.len(), 2);
    assert_eq!(as_i64(&comma_rows[0].values[1]), 1);
    assert_eq!(as_i64(&comma_rows[1].values[1]), 2);

    // 4. Built-in UNNEST and generate_series WITH ORDINALITY.
    let unnest_ord = d
        .query(
            "SELECT val, ordinality FROM UNNEST(ARRAY['x', 'y', 'z']) WITH ORDINALITY AS u(val)",
            &[],
        )
        .unwrap();
    let unnest_got: Vec<(String, i64)> = unnest_ord
        .iter()
        .map(|r| (as_str(&r.values[0]), as_i64(&r.values[1])))
        .collect();
    assert_eq!(unnest_got, vec![("x".into(), 1), ("y".into(), 2), ("z".into(), 3)]);

    // 5. SRF in SELECT projection list (PostgreSQL 10+ semantics).
    d.execute(
        "CREATE FUNCTION srf_range1(n INT) RETURNS SETOF INT LANGUAGE plpgsql AS $$ \
         DECLARE i INT; BEGIN FOR i IN 1..n LOOP RETURN NEXT i; END LOOP; END $$",
    )
    .unwrap();
    let proj_rows = d
        .query(
            "SELECT gid, srf_range1(cnt) AS item FROM srf_groups ORDER BY gid, item",
            &[],
        )
        .unwrap();
    let proj_got: Vec<(i64, i64)> = proj_rows
        .iter()
        .map(|r| (as_i64(&r.values[0]), as_i64(&r.values[1])))
        .collect();
    assert_eq!(proj_got, vec![(2, 1), (2, 2), (3, 1), (3, 2), (3, 3)]);
}

#[test]
fn srf_execute_privilege_security_definer_rls_and_search_path() {
    let d = db();
    d.execute("CREATE ROLE srf_owner LOGIN").unwrap();
    d.execute("CREATE ROLE srf_caller LOGIN").unwrap();

    d.execute("CREATE TABLE srf_vault (id INT PRIMARY KEY, tenant TEXT, secret TEXT)")
        .unwrap();
    d.execute(
        "INSERT INTO srf_vault VALUES \
           (1, 'srf_owner', 'owner_doc_1'), \
           (2, 'srf_owner', 'owner_doc_2'), \
           (3, 'srf_caller', 'caller_doc_1')",
    )
    .unwrap();
    d.execute("ALTER TABLE srf_vault OWNER TO srf_owner").unwrap();
    d.execute("ALTER TABLE srf_vault ENABLE ROW LEVEL SECURITY").unwrap();
    d.execute("ALTER TABLE srf_vault FORCE ROW LEVEL SECURITY").unwrap();
    d.execute("CREATE POLICY vault_pol ON srf_vault USING (tenant = current_user)")
        .unwrap();

    // Invoker-rights SRF vs Definer-rights SRF, both owned by `srf_owner`.
    d.execute(
        "CREATE FUNCTION srf_read_invoker() RETURNS TABLE (id INT, secret TEXT) \
         LANGUAGE sql SECURITY INVOKER AS $$ \
           SELECT id, secret FROM srf_vault ORDER BY id \
         $$",
    )
    .unwrap();
    d.execute("ALTER FUNCTION srf_read_invoker OWNER TO srf_owner").unwrap();

    d.execute(
        "CREATE FUNCTION srf_read_definer() RETURNS TABLE (id INT, secret TEXT) \
         LANGUAGE sql SECURITY DEFINER AS $$ \
           SELECT id, secret FROM srf_vault ORDER BY id \
         $$",
    )
    .unwrap();
    d.execute("ALTER FUNCTION srf_read_definer OWNER TO srf_owner").unwrap();

    let caller = session(&d, "srf_caller");

    // Revoke EXECUTE from PUBLIC: caller must be denied with 42501 before body runs.
    d.execute("REVOKE EXECUTE ON FUNCTION srf_read_definer FROM PUBLIC")
        .unwrap();
    let denied: Error = d
        .query_params_for_session(caller, "SELECT * FROM srf_read_definer()", &[])
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&denied), "42501");
    assert!(denied.to_string().contains("permission denied for function"));

    // Grant EXECUTE on definer SRF (without granting table SELECT to srf_caller!):
    // SECURITY DEFINER runs as `srf_owner` and enforces `srf_owner`'s RLS policy (rows 1 & 2 only!).
    d.execute("GRANT EXECUTE ON FUNCTION srf_read_definer TO srf_caller")
        .unwrap();
    let definer_rows = d
        .query_params_for_session(caller, "SELECT id, secret FROM srf_read_definer()", &[])
        .unwrap();
    let definer_ids: Vec<i64> = definer_rows.iter().map(|r| as_i64(&r.values[0])).collect();
    assert_eq!(definer_ids, vec![1, 2]);

    // Meanwhile SECURITY INVOKER fails without table SELECT, and with table SELECT sees only caller's RLS row (3).
    let inv_denied = d
        .query_params_for_session(caller, "SELECT * FROM srf_read_invoker()", &[])
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&inv_denied), "42501");

    d.execute("GRANT SELECT ON srf_vault TO srf_caller").unwrap();
    let invoker_rows = d
        .query_params_for_session(caller, "SELECT id, secret FROM srf_read_invoker()", &[])
        .unwrap();
    let invoker_ids: Vec<i64> = invoker_rows.iter().map(|r| as_i64(&r.values[0])).collect();
    assert_eq!(invoker_ids, vec![3]);

    // Caller's session identity is restored after SECURITY DEFINER finishes.
    let who = d.query_params_for_session(caller, "SELECT current_user", &[]).unwrap();
    assert_eq!(as_str(&who[0].values[0]), "srf_caller");

    // Routine-level `SET search_path = custom_ns, public` resolves bare table inside SRF.
    d.execute("CREATE SCHEMA custom_ns").unwrap();
    d.execute("CREATE TABLE custom_ns.scoped_items (k INT PRIMARY KEY, v TEXT)")
        .unwrap();
    d.execute("INSERT INTO custom_ns.scoped_items VALUES (7, 'from_custom_ns')")
        .unwrap();
    d.execute(
        "CREATE FUNCTION srf_scoped_lookup() RETURNS TABLE (k INT, v TEXT) \
         LANGUAGE plpgsql SET search_path = custom_ns, public AS $$ \
         BEGIN \
           RETURN QUERY SELECT s.k, s.v FROM scoped_items s; \
         END $$",
    )
    .unwrap();
    let sp_rows = d.query("SELECT k, v FROM srf_scoped_lookup()", &[]).unwrap();
    assert_eq!(sp_rows.len(), 1);
    assert_eq!(
        (as_i64(&sp_rows[0].values[0]), as_str(&sp_rows[0].values[1])),
        (7, "from_custom_ns".into())
    );
}

async fn pg_wire_server() -> (String, Arc<EmbeddedDatabase>, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind test port");
    let addr = listener.local_addr().expect("test addr");
    drop(listener);
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).expect("server");
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    let conn = format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port());
    (conn, db, handle)
}

async fn connect_pg(conn_string: &str) -> Client {
    let (client, connection) = timeout(Duration::from_secs(10), tokio_postgres::connect(conn_string, NoTls))
        .await
        .expect("connect timeout")
        .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

#[tokio::test]
async fn srf_over_postgres_wire_simple_and_extended_protocol() {
    let (conn, _db, server) = pg_wire_server().await;
    let client = connect_pg(&conn).await;

    client
        .batch_execute(
            "CREATE TABLE pgw_parents (id INT PRIMARY KEY, n INT); \
             INSERT INTO pgw_parents VALUES (1, 2), (2, 1); \
             CREATE FUNCTION pgw_expand(cnt INT) RETURNS TABLE (val INT, label TEXT) \
             LANGUAGE plpgsql AS $$ \
             DECLARE i INT; \
             BEGIN \
               FOR i IN 1..cnt LOOP \
                 val := i * 100; \
                 label := 'row_' || i::TEXT; \
                 RETURN NEXT; \
               END LOOP; \
             END $$;",
        )
        .await
        .unwrap();

    // Extended protocol with bound $1 parameter + JOIN LATERAL + WITH ORDINALITY.
    let rows = client
        .query(
            "SELECT p.id, e.val, e.label, e.ordinality \
             FROM pgw_parents p \
             JOIN LATERAL pgw_expand(p.n) WITH ORDINALITY AS e ON p.id >= $1 \
             ORDER BY p.id, e.ordinality",
            &[&1_i32],
        )
        .await
        .unwrap();
    assert_eq!(rows.len(), 3);
    let first: (i32, i32, String, i64) = (rows[0].get(0), rows[0].get(1), rows[0].get(2), rows[0].get(3));
    let second: (i32, i32, String, i64) = (rows[1].get(0), rows[1].get(1), rows[1].get(2), rows[1].get(3));
    let third: (i32, i32, String, i64) = (rows[2].get(0), rows[2].get(1), rows[2].get(2), rows[2].get(3));
    assert_eq!(first, (1, 100, "row_1".into(), 1));
    assert_eq!(second, (1, 200, "row_2".into(), 2));
    assert_eq!(third, (2, 100, "row_1".into(), 1));

    // Simple query protocol.
    let simple_msgs = client
        .simple_query("SELECT val, label FROM pgw_expand(2) ORDER BY val")
        .await
        .unwrap();
    let data_rows: Vec<_> = simple_msgs
        .into_iter()
        .filter_map(|m| match m {
            tokio_postgres::SimpleQueryMessage::Row(r) => {
                Some((r.get(0).unwrap().to_string(), r.get(1).unwrap().to_string()))
            }
            _ => None,
        })
        .collect();
    assert_eq!(
        data_rows,
        vec![
            ("100".to_string(), "row_1".to_string()),
            ("200".to_string(), "row_2".to_string()),
        ]
    );

    server.abort();
}
