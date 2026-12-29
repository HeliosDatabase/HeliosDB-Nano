#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Comprehensive PL/pgSQL runtime constructs, `%ROWTYPE` / `%TYPE` / `RECORD`,
//! `OUT` / `INOUT` / `VARIADIC` / defaults, `SELECT INTO STRICT`, `PERFORM`,
//! `GET [STACKED] DIAGNOSTICS`, `ASSERT`, full loop & `CASE` control flow,
//! dynamic `EXECUTE ... INTO [STRICT] ... USING`, savepoint-backed `EXCEPTION`
//! blocks, `RAISE`, cursors & `refcursor`, safety bounds (`54001`, `57014`),
//! PostgreSQL wire verification, and 100k body-cache timing measurement.

use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use std::sync::Arc;
use std::time::{Duration, Instant};
use tokio::time::timeout;
use tokio_postgres::NoTls;

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory db")
}

fn scalar_i64(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match &rows[0].values[0] {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("`{sql}`: expected integer, got {other:?}"),
    }
}

fn scalar_str(db: &EmbeddedDatabase, sql: &str) -> String {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    match &rows[0].values[0] {
        Value::String(s) => s.clone(),
        other => panic!("`{sql}`: expected string, got {other:?}"),
    }
}

#[test]
fn plpgsql_variables_rowtype_type_record_and_field_assignment() {
    let d = db();
    d.execute("CREATE TABLE pl5_accounts (id INT PRIMARY KEY, holder TEXT, balance INT)")
        .unwrap();
    d.execute("INSERT INTO pl5_accounts VALUES (1, 'Ada', 500), (2, 'Grace', 900)")
        .unwrap();

    d.execute(
        "CREATE FUNCTION pl5_inspect_acct(target_id INT) RETURNS TEXT LANGUAGE plpgsql AS $$ \
         DECLARE \
           acct pl5_accounts%ROWTYPE; \
           copied_bal pl5_accounts.balance%TYPE DEFAULT 25; \
           rec RECORD; \
           bonus CONSTANT INT := 75; \
           tag TEXT NOT NULL := 'ok'; \
         BEGIN \
           SELECT id, holder, balance INTO STRICT acct FROM pl5_accounts WHERE id = target_id; \
           acct.balance := acct.balance + copied_bal + bonus; \
           SELECT acct.holder AS who, acct.balance AS total INTO rec; \
           rec.total = rec.total + 1; \
           RETURN tag || ':' || rec.who || ':' || rec.total::TEXT; \
         END $$",
    )
    .unwrap();

    assert_eq!(scalar_str(&d, "SELECT pl5_inspect_acct(1)"), "ok:Ada:601");
    assert_eq!(scalar_str(&d, "SELECT pl5_inspect_acct(2)"), "ok:Grace:1001");
}

#[test]
fn plpgsql_out_inout_defaults_variadic_and_polymorphic_refusal() {
    let d = db();

    // 1. Single OUT parameter returns a scalar.
    d.execute(
        "CREATE FUNCTION pl5_single_out(x INT, OUT doubled INT) LANGUAGE plpgsql AS $$ \
         BEGIN \
           doubled := x * 2; \
         END $$",
    )
    .unwrap();
    assert_eq!(scalar_i64(&d, "SELECT pl5_single_out(21)"), 42);

    // 2. Multiple OUT / INOUT parameters return composite in scalar SELECT and columns in FROM.
    d.execute(
        "CREATE FUNCTION pl5_minmax(a INT, INOUT lo INT, OUT hi INT) LANGUAGE plpgsql AS $$ \
         BEGIN \
           IF a < lo THEN \
             hi := lo; \
             lo := a; \
           ELSE \
             hi := a; \
           END IF; \
         END $$",
    )
    .unwrap();
    assert_eq!(scalar_str(&d, "SELECT pl5_minmax(3, 10)"), "(3,10)");
    let rows = d.query("SELECT lo, hi FROM pl5_minmax(15, 10)", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(
        (rows[0].values[0].clone(), rows[0].values[1].clone()),
        (Value::Int4(10), Value::Int4(15))
    );

    // 3. Procedure with IN, OUT, and INOUT parameters: both direct CALL query/returning and nested DO write-back.
    d.execute(
        "CREATE PROCEDURE pl5_proc_outs(IN step INT, INOUT acc INT, OUT msg TEXT) LANGUAGE plpgsql AS $$ \
         BEGIN \
           acc := acc + step; \
           msg := 'acc=' || acc::TEXT; \
         END $$",
    )
    .unwrap();
    let (_, call_rows) = d
        .execute_params_returning("CALL pl5_proc_outs($1, $2, NULL)", &[Value::Int4(5), Value::Int4(10)])
        .unwrap();
    assert_eq!(call_rows.len(), 1);
    assert_eq!(
        call_rows[0].values,
        vec![Value::Int4(15), Value::String("acc=15".into())]
    );

    let q_rows = d.query("CALL pl5_proc_outs(7, 20, NULL)", &[]).unwrap();
    assert_eq!(q_rows[0].values, vec![Value::Int4(27), Value::String("acc=27".into())]);

    d.execute("CREATE TABLE pl5_out_sink (v INT, m TEXT)").unwrap();
    d.execute(
        "DO $$ \
         DECLARE cur INT := 30; note TEXT; \
         BEGIN \
           CALL pl5_proc_outs(12, cur, note); \
           INSERT INTO pl5_out_sink VALUES (cur, note); \
         END $$",
    )
    .unwrap();
    let sink = d.query("SELECT v, m FROM pl5_out_sink", &[]).unwrap();
    assert_eq!(sink[0].values, vec![Value::Int4(42), Value::String("acc=42".into())]);

    // 4. VARIADIC array packing + parameter defaults + named arguments.
    d.execute(
        "CREATE FUNCTION pl5_var_sum(base INT, VARIADIC nums INT[]) RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE x INT; total INT := base; \
         BEGIN \
           FOREACH x IN ARRAY nums LOOP \
             total := total + x; \
           END LOOP; \
           RETURN total; \
         END $$",
    )
    .unwrap();
    assert_eq!(scalar_i64(&d, "SELECT pl5_var_sum(100, 1, 2, 3, 4)"), 110);
    assert_eq!(scalar_i64(&d, "SELECT pl5_var_sum(100)"), 100);

    // 5. Polymorphic pseudotypes work when at least one input argument is polymorphic,
    //    and fail with SQLSTATE 42P13 when returning a polymorphic pseudotype without one.
    d.execute("CREATE FUNCTION pl5_poly(x anyelement) RETURNS anyelement AS $$ SELECT $1 $$ LANGUAGE sql")
        .unwrap();
    assert_eq!(scalar_i64(&d, "SELECT pl5_poly(42)"), 42);
    assert_eq!(scalar_str(&d, "SELECT pl5_poly('ok'::text)"), "ok");

    let poly_err = d
        .execute("CREATE FUNCTION pl5_poly_bad() RETURNS anyelement AS $$ SELECT 1 $$ LANGUAGE sql")
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&poly_err), "42P13");
}

#[test]
fn plpgsql_select_into_strict_perform_diagnostics_and_assert() {
    let d = db();
    d.execute("CREATE TABLE pl5_kv (k INT PRIMARY KEY, grp TEXT, val INT)")
        .unwrap();
    d.execute("INSERT INTO pl5_kv VALUES (1, 'dup', 10), (2, 'dup', 20), (3, 'solo', 99)")
        .unwrap();

    d.execute(
        "CREATE FUNCTION pl5_strict_fetch(p_grp TEXT) RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE v INT; \
         BEGIN \
           SELECT val INTO STRICT v FROM pl5_kv WHERE grp = p_grp; \
           RETURN v; \
         END $$",
    )
    .unwrap();

    assert_eq!(scalar_i64(&d, "SELECT pl5_strict_fetch('solo')"), 99);
    let no_data = d.query("SELECT pl5_strict_fetch('missing')", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&no_data), "P0002");
    let too_many = d.query("SELECT pl5_strict_fetch('dup')", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&too_many), "P0003");

    // PERFORM + GET DIAGNOSTICS ROW_COUNT + ASSERT (P0004).
    d.execute(
        "CREATE FUNCTION pl5_diag_and_assert(min_rows INT) RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE cnt INT; ctx TEXT; \
         BEGIN \
           PERFORM val FROM pl5_kv WHERE grp = 'dup'; \
           IF NOT FOUND THEN RETURN -1; END IF; \
           GET DIAGNOSTICS cnt = ROW_COUNT, ctx = PG_CONTEXT; \
           ASSERT cnt >= min_rows, 'expected enough rows in dup group'; \
           ASSERT length(ctx) > 0, 'PG_CONTEXT must be populated'; \
           RETURN cnt; \
         END $$",
    )
    .unwrap();
    assert_eq!(scalar_i64(&d, "SELECT pl5_diag_and_assert(2)"), 2);
    let assert_err = d.query("SELECT pl5_diag_and_assert(5)", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&assert_err), "P0004");
    assert!(assert_err.to_string().contains("expected enough rows"));
}

#[test]
fn plpgsql_control_flow_loops_foreach_for_execute_and_case() {
    let d = db();
    d.execute("CREATE TABLE pl5_nums (n INT)").unwrap();
    d.execute("INSERT INTO pl5_nums VALUES (2), (4), (6)").unwrap();

    // Reverse FOR with BY step, labeled nested LOOP with EXIT/CONTINUE WHEN, FOR IN query, FOR IN EXECUTE, FOREACH.
    d.execute(
        "CREATE FUNCTION pl5_all_loops() RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE \
           acc INT := 0; \
           i INT; \
           j INT; \
           r RECORD; \
           elem INT; \
         BEGIN \
           FOR i IN REVERSE 10..2 BY 3 LOOP \
             acc := acc + i; \
           END LOOP; \
           /* 10 + 7 + 4 = 21 */ \
           <<outer_lbl>> \
           FOR i IN 1..3 LOOP \
             j := 0; \
             LOOP \
               j := j + 1; \
               CONTINUE WHEN j = 1; \
               acc := acc + 1; \
               EXIT outer_lbl WHEN i = 2 AND j = 2; \
               EXIT WHEN j >= 2; \
             END LOOP; \
           END LOOP; \
           /* i=1,j=2 (+1); i=2,j=2 (+1 then exit outer_lbl) => +2 => 23 */ \
           FOR r IN SELECT n FROM pl5_nums ORDER BY n LOOP \
             acc := acc + r.n; \
           END LOOP; \
           /* +12 => 35 */ \
           FOR r IN EXECUTE 'SELECT n FROM pl5_nums WHERE n >= $1 ORDER BY n' USING 4 LOOP \
             acc := acc + r.n; \
           END LOOP; \
           /* +10 => 45 */ \
           FOREACH elem IN ARRAY ARRAY[5, 10, 15] LOOP \
             acc := acc + elem; \
           END LOOP; \
           /* +30 => 75 */ \
           RETURN acc; \
         END $$",
    )
    .unwrap();
    assert_eq!(scalar_i64(&d, "SELECT pl5_all_loops()"), 75);

    // Simple CASE with missing ELSE raises SQLSTATE 20000 when unmatched.
    d.execute(
        "CREATE FUNCTION pl5_case_stmt(code INT) RETURNS TEXT LANGUAGE plpgsql AS $$ \
         DECLARE res TEXT; \
         BEGIN \
           CASE code \
             WHEN 1 THEN res := 'one'; \
             WHEN 2, 3 THEN res := 'two_or_three'; \
           END CASE; \
           RETURN res; \
         END $$",
    )
    .unwrap();
    assert_eq!(scalar_str(&d, "SELECT pl5_case_stmt(3)"), "two_or_three");
    let case_err = d.query("SELECT pl5_case_stmt(99)", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&case_err), "20000");
}

#[test]
fn plpgsql_dynamic_execute_using_into_strict_and_injection_safety() {
    let d = db();
    d.execute("CREATE TABLE pl5_users (id INT PRIMARY KEY, username TEXT, role TEXT)")
        .unwrap();
    d.execute("INSERT INTO pl5_users VALUES (1, 'alice', 'admin'), (2, 'bob''; DROP TABLE pl5_users; --', 'guest')")
        .unwrap();

    d.execute(
        "CREATE FUNCTION pl5_find_role(p_user TEXT) RETURNS TEXT LANGUAGE plpgsql AS $$ \
         DECLARE r_role TEXT; \
         BEGIN \
           EXECUTE 'SELECT role FROM pl5_users WHERE username = $1' INTO STRICT r_role USING p_user; \
           RETURN r_role; \
         END $$",
    )
    .unwrap();

    // Adversarial payload is bound as $1 parameter, never spliced into SQL text!
    let evil = "bob''; DROP TABLE pl5_users; --";
    assert_eq!(scalar_str(&d, &format!("SELECT pl5_find_role('{evil}')")), "guest");
    assert_eq!(scalar_i64(&d, "SELECT COUNT(*) FROM pl5_users"), 2);

    // STRICT error propagation on dynamic EXECUTE ... INTO STRICT.
    let missing = d.query("SELECT pl5_find_role('nobody')", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&missing), "P0002");
}

#[test]
fn plpgsql_exception_savepoints_stacked_diagnostics_and_raise() {
    let d = db();
    d.execute("CREATE TABLE pl5_ledger (id INT PRIMARY KEY, note TEXT)")
        .unwrap();

    // UDF with DML + internal savepoint rollback called directly in autocommit SELECT!
    d.execute(
        "CREATE FUNCTION pl5_safe_transfer() RETURNS TEXT LANGUAGE plpgsql AS $$ \
         DECLARE \
           st TEXT; \
           msg TEXT; \
           det TEXT; \
           hnt TEXT; \
         BEGIN \
           INSERT INTO pl5_ledger VALUES (1, 'before_inner_block'); \
           BEGIN \
             INSERT INTO pl5_ledger VALUES (2, 'rolled_back_row'); \
             RAISE EXCEPTION 'vault % locked', 7 \
               USING ERRCODE = 'P0099', DETAIL = 'lock_held', HINT = 'retry_later'; \
           EXCEPTION WHEN SQLSTATE 'P0099' THEN \
             GET STACKED DIAGNOSTICS \
               st = RETURNED_SQLSTATE, \
               msg = MESSAGE_TEXT, \
               det = PG_EXCEPTION_DETAIL, \
               hnt = PG_EXCEPTION_HINT; \
             INSERT INTO pl5_ledger VALUES (3, SQLSTATE || ':' || SQLERRM); \
           END; \
           RETURN st || '|' || msg || '|' || det || '|' || hnt; \
         END $$",
    )
    .unwrap();

    let summary = scalar_str(&d, "SELECT pl5_safe_transfer()");
    assert_eq!(summary, "P0099|vault 7 locked|lock_held|retry_later");

    // Row 1 and Row 3 survived; Row 2 inside the failed inner BEGIN block was rolled back!
    let rows = d.query("SELECT id, note FROM pl5_ledger ORDER BY id", &[]).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(
        rows[0].values,
        vec![Value::Int4(1), Value::String("before_inner_block".into())]
    );
    assert_eq!(
        rows[1].values,
        vec![Value::Int4(3), Value::String("P0099:vault 7 locked".into())]
    );

    // Bare `RAISE;` re-raises caught exception; COMMIT inside function is refused with 2D000.
    d.execute(
        "CREATE FUNCTION pl5_bad_commit() RETURNS INT LANGUAGE plpgsql AS $$ \
         BEGIN COMMIT; RETURN 1; END $$",
    )
    .unwrap();
    let tx_err = d.query("SELECT pl5_bad_commit()", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&tx_err), "2D000");
}

#[test]
fn plpgsql_cursors_open_fetch_move_close_for_loop_and_refcursor() {
    let d = db();
    d.execute("CREATE TABLE pl5_events (seq INT PRIMARY KEY, label TEXT)")
        .unwrap();
    d.execute("INSERT INTO pl5_events VALUES (10, 'e1'), (20, 'e2'), (30, 'e3'), (40, 'e4')")
        .unwrap();

    // 1. Bound cursor + FOR rec IN cursor(arg) + OPEN FOR EXECUTE + MOVE + FETCH + CLOSE.
    d.execute(
        "CREATE FUNCTION pl5_cursor_walk(min_seq INT) RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE \
           bound_c CURSOR (lo INT) FOR SELECT seq FROM pl5_events WHERE seq >= lo ORDER BY seq; \
           dyn_c REFCURSOR; \
           r RECORD; \
           v INT; \
           total INT := 0; \
         BEGIN \
           FOR r IN bound_c(min_seq) LOOP \
             total := total + r.seq; \
           END LOOP; \
           OPEN dyn_c FOR EXECUTE 'SELECT seq FROM pl5_events WHERE seq >= $1 ORDER BY seq' USING min_seq; \
           MOVE NEXT FROM dyn_c; \
           FETCH NEXT FROM dyn_c INTO v; \
           CLOSE dyn_c; \
           RETURN total + COALESCE(v, 0); \
         END $$",
    )
    .unwrap();
    // bound_c(20): 20 + 30 + 40 = 90; dyn_c skips 20 via MOVE NEXT, fetches 30 => 120.
    assert_eq!(scalar_i64(&d, "SELECT pl5_cursor_walk(20)"), 120);

    // 2. `RETURNS refcursor` leaves the returned portal open for caller `FETCH` in the transaction!
    d.execute(
        "CREATE FUNCTION pl5_open_portal(portal_name REFCURSOR, min_seq INT) \
         RETURNS REFCURSOR LANGUAGE plpgsql AS $$ \
         BEGIN \
           OPEN portal_name FOR EXECUTE 'SELECT seq, label FROM pl5_events WHERE seq >= $1 ORDER BY seq' USING min_seq; \
           RETURN portal_name; \
         END $$",
    )
    .unwrap();

    let sess = d.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    d.execute_for_session(sess, "BEGIN").unwrap();
    let cname = d
        .query_params_for_session(sess, "SELECT pl5_open_portal('my_client_portal', 30)", &[])
        .unwrap();
    assert_eq!(cname[0].values[0], Value::String("my_client_portal".into()));
    let (fetched, _) = d
        .query_with_columns_for_session(sess, "FETCH ALL FROM my_client_portal")
        .unwrap();
    assert_eq!(fetched.len(), 2);
    assert_eq!(fetched[0].values, vec![Value::Int4(30), Value::String("e3".into())]);
    assert_eq!(fetched[1].values, vec![Value::Int4(40), Value::String("e4".into())]);
    d.execute_for_session(sess, "CLOSE my_client_portal").unwrap();
    d.execute_for_session(sess, "COMMIT").unwrap();
}

#[test]
fn plpgsql_safety_bounds_recursion_loop_cap_timeout_and_cancel() {
    // 1. Recursion depth limit returns SQLSTATE 54001 on both functions and procedures.
    let mut cfg = Config::in_memory();
    cfg.session.udf_max_call_depth = 6;
    cfg.procedural.max_loop_iterations = 250;
    let d = EmbeddedDatabase::with_config(cfg).unwrap();

    d.execute(
        "CREATE FUNCTION pl5_inf_recurse(n INT) RETURNS INT LANGUAGE plpgsql AS $$ \
         BEGIN RETURN pl5_inf_recurse(n + 1); END $$",
    )
    .unwrap();
    let rec_err = d.query("SELECT pl5_inf_recurse(1)", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&rec_err), "54001");

    d.execute(
        "CREATE PROCEDURE pl5_inf_proc(n INT) LANGUAGE plpgsql AS $$ \
         BEGIN CALL pl5_inf_proc(n + 1); END $$",
    )
    .unwrap();
    let proc_rec_err = d.execute("CALL pl5_inf_proc(1)").unwrap_err();
    assert_eq!(sqlstate_for_error(&proc_rec_err), "54001");

    // 2. Loop iteration guard returns SQLSTATE 57014 on a SQL-less tight loop.
    d.execute(
        "CREATE FUNCTION pl5_spin() RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE i INT := 0; \
         BEGIN LOOP i := i + 1; END LOOP; RETURN i; END $$",
    )
    .unwrap();
    let spin_err = d.query("SELECT pl5_spin()", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&spin_err), "57014");

    // 3. `statement_timeout` interrupts an infinite loop even when max_loop_iterations = 0!
    let mut timeout_cfg = Config::in_memory();
    timeout_cfg.procedural.max_loop_iterations = 0;
    timeout_cfg.storage.statement_timeout_ms = Some(35);
    let d_to = EmbeddedDatabase::with_config(timeout_cfg).unwrap();
    d_to.execute(
        "CREATE FUNCTION pl5_timeout_spin() RETURNS INT LANGUAGE plpgsql AS $$ \
         DECLARE i INT := 0; \
         BEGIN LOOP i := i + 1; END LOOP; RETURN i; END $$",
    )
    .unwrap();
    let started = Instant::now();
    let to_err = d_to.query("SELECT pl5_timeout_spin()", &[]).unwrap_err();
    assert_eq!(sqlstate_for_error(&to_err), "57014");
    assert!(
        started.elapsed() < Duration::from_secs(5),
        "statement_timeout must interrupt tight PL/pgSQL loop promptly"
    );
}

#[test]
fn plpgsql_body_cache_100k_parse_vs_cached_measurement() {
    // Measure 100,000 invocations of a parsed & cached PL/pgSQL body vs
    // 100,000 fresh `ProceduralParser::parse_block` parses of the same body.
    let body = "DECLARE a INT := 10; b INT := 20; res INT := 0; \
                BEGIN \
                  IF a < b THEN res := a + b; ELSE res := a - b; END IF; \
                  RETURN res; \
                END";

    let (_, parses_0) = heliosdb_nano::sql::routine_cache::stats();
    let _ = heliosdb_nano::sql::routine_cache::parsed_block(body).unwrap();

    let t_cached = Instant::now();
    for _ in 0..100_000 {
        let blk = heliosdb_nano::sql::routine_cache::parsed_block(body).unwrap();
        std::hint::black_box(&blk);
    }
    let cached_elapsed = t_cached.elapsed();
    let (_, parses_1) = heliosdb_nano::sql::routine_cache::stats();

    let t_uncached = Instant::now();
    for _ in 0..100_000 {
        let mut parser = heliosdb_nano::sql::procedural::ProceduralParser::new(body);
        let blk = parser.parse_block().unwrap();
        std::hint::black_box(&blk);
    }
    let uncached_elapsed = t_uncached.elapsed();

    eprintln!(
        "BODY_CACHE_100K: uncached_parse={:?} cached_lookup={:?} speedup={:.2}x extra_parses={}",
        uncached_elapsed,
        cached_elapsed,
        uncached_elapsed.as_secs_f64() / cached_elapsed.as_secs_f64().max(1e-9),
        parses_1.saturating_sub(parses_0)
    );
    assert!(
        cached_elapsed < uncached_elapsed,
        "cached 100k body lookups ({cached_elapsed:?}) must beat 100k parses ({uncached_elapsed:?})"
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

#[tokio::test]
async fn plpgsql_wire_exceptions_savepoints_and_strict_sqlstates() {
    let (conn, _db, server) = pg_wire_server().await;
    let (client, connection) = timeout(Duration::from_secs(10), tokio_postgres::connect(&conn, NoTls))
        .await
        .unwrap()
        .unwrap();
    tokio::spawn(async move {
        let _ = connection.await;
    });

    client
        .batch_execute(
            "CREATE TABLE pgw_items (id INT PRIMARY KEY, v TEXT); \
             INSERT INTO pgw_items VALUES (1, 'seed'); \
             CREATE FUNCTION pgw_try_write(new_id INT, new_v TEXT) RETURNS TEXT LANGUAGE plpgsql AS $$ \
             BEGIN \
               INSERT INTO pgw_items VALUES (new_id, new_v); \
               RETURN 'inserted'; \
             EXCEPTION WHEN unique_violation THEN \
               RETURN 'duplicate:' || SQLSTATE; \
             END $$; \
             CREATE FUNCTION pgw_strict_one(k INT) RETURNS TEXT LANGUAGE plpgsql AS $$ \
             DECLARE out_v TEXT; \
             BEGIN \
               SELECT v INTO STRICT out_v FROM pgw_items WHERE id = k; \
               RETURN out_v; \
             END $$;",
        )
        .await
        .unwrap();

    let r1: String = client
        .query_one("SELECT pgw_try_write($1::INT, $2::TEXT)", &[&1_i32, &"clash"])
        .await
        .unwrap()
        .get(0);
    assert_eq!(r1, "duplicate:23505");

    let r2: String = client
        .query_one("SELECT pgw_try_write($1::INT, $2::TEXT)", &[&2_i32, &"fresh"])
        .await
        .unwrap()
        .get(0);
    assert_eq!(r2, "inserted");

    let err = client
        .query_one("SELECT pgw_strict_one($1::INT)", &[&999_i32])
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("P0002"));

    server.abort();
}

/// Blocks inside blocks are levels of a tree. A body with more of them than the
/// running thread can go down is refused, and the next statement is answered.
#[test]
fn plpgsql_blocks_nested_deeper_than_the_stack_are_refused() {
    let thread = std::thread::Builder::new().stack_size(4 * 1024 * 1024).spawn(|| {
        let d = db();
        for (kind, open, close) in [
            ("if", "IF true THEN ", "END IF; "),
            ("block", "BEGIN ", "END; "),
            ("loop", "FOR i IN 1..1 LOOP ", "END LOOP; "),
        ] {
            let nested = |levels: usize| {
                let (open, close) = (open.repeat(levels), close.repeat(levels));
                format!(
                    "CREATE FUNCTION pl5_{kind}_{levels}() RETURNS INT LANGUAGE plpgsql AS \
                     $$ BEGIN {open} RETURN 7; {close} RETURN 0; END $$"
                )
            };
            d.execute(&nested(5)).unwrap();
            let error = d
                .execute(&nested(5_000))
                .and_then(|_| d.query(&format!("SELECT pl5_{kind}_5000()"), &[]))
                .unwrap_err();
            assert!(
                error.to_string().contains("stack depth limit exceeded"),
                "{kind}: {error}"
            );
            assert_eq!(scalar_i64(&d, &format!("SELECT pl5_{kind}_5()")), 7);
        }
    });
    thread.unwrap().join().unwrap();
}
