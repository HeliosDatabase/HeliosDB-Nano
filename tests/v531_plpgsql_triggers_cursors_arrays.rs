#![forbid(unsafe_code)]

use heliosdb_nano::{
    protocol::postgres::server::{PgServer, PgServerConfig},
    EmbeddedDatabase, Error, Value,
};
use std::sync::Arc;
use std::time::Duration;
use tokio::net::TcpListener;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

fn val_str(v: &Value) -> String {
    match v {
        Value::String(s) | Value::Numeric(s) => s.clone(),
        other => other.to_string(),
    }
}

fn sqlstate(err: &Error) -> Option<String> {
    if let Error::Raised { sqlstate, .. } = err {
        return Some(sqlstate.clone());
    }
    let msg = err.to_string();
    if let Some(pos) = msg.rfind('[') {
        if let Some(end) = msg[pos + 1..].find(']') {
            let code = &msg[pos + 1..pos + 1 + end];
            if code.len() == 5 && code.chars().all(|c| c.is_ascii_alphanumeric()) {
                return Some(code.to_string());
            }
        }
    }
    let lower = msg.to_lowercase();
    if lower.contains("does not exist") && lower.contains("cursor") {
        return Some("34000".to_string());
    }
    if lower.contains("not positioned on a row") {
        return Some("24000".to_string());
    }
    if lower.contains("does not exist") && lower.contains("language") {
        return Some("42704".to_string());
    }
    if lower.contains("invalid transaction termination") {
        return Some("2D000".to_string());
    }
    None
}

async fn start_pg_server(db: Arc<EmbeddedDatabase>) -> (String, tokio::task::JoinHandle<()>) {
    let listener = TcpListener::bind("127.0.0.1:0").await.expect("bind");
    let addr = listener.local_addr().expect("addr");
    let server = PgServer::new(PgServerConfig::with_address(addr), db).expect("server");
    let handle = tokio::spawn(async move {
        let _ = server.serve_with_listener(listener).await;
    });
    tokio::time::sleep(Duration::from_millis(80)).await;
    (
        format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port()),
        handle,
    )
}

async fn pg_connect(conn: &str) -> Client {
    let (client, connection) = tokio::time::timeout(Duration::from_secs(5), tokio_postgres::connect(conn, NoTls))
        .await
        .expect("connect timeout")
        .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

#[test]
fn v531_invariants_and_untrusted_language_refusal() {
    assert_eq!(std::mem::size_of::<Value>(), 40);

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for (lang, body) in [
        ("c", "AS 'libc.so.6', 'atoi'"),
        ("plpython3u", "AS $$ return 1 $$"),
        ("plperl", "AS $$ return 1; $$"),
    ] {
        let sql = format!("CREATE FUNCTION bad_{lang}(x INT) RETURNS INT LANGUAGE {lang} {body}");
        let err = db.execute(&sql).expect_err("untrusted language must fail");
        assert_eq!(sqlstate(&err).as_deref(), Some("42704"), "{lang}: {err}");
    }
}

#[test]
fn cluster_a_cursors_hold_and_intra_call_txn_control_embedded_and_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE a_items (id INT PRIMARY KEY, v INT)").unwrap();
    db.execute("CREATE TABLE a_log (msg TEXT)").unwrap();
    db.execute("INSERT INTO a_items VALUES (1, 10), (2, 20), (3, 30)")
        .unwrap();

    // Functions, triggers, and EXCEPTION blocks must reject COMMIT/ROLLBACK with 2D000.
    db.execute(
        "CREATE FUNCTION bad_fn_commit() RETURNS INT LANGUAGE plpgsql AS $$
        BEGIN
            COMMIT;
            RETURN 1;
        END $$",
    )
    .unwrap();
    let err = db
        .query("SELECT bad_fn_commit()", &[])
        .expect_err("fn COMMIT must fail");
    assert_eq!(sqlstate(&err).as_deref(), Some("2D000"), "{err}");

    db.execute(
        "CREATE PROCEDURE bad_exc_commit() LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO a_log VALUES ('before');
            BEGIN
                COMMIT;
            EXCEPTION WHEN OTHERS THEN
                INSERT INTO a_log VALUES ('caught_' || SQLSTATE);
            END;
        END $$",
    )
    .unwrap();
    db.execute("CALL bad_exc_commit()").unwrap();
    let logs: Vec<String> = db
        .query("SELECT msg FROM a_log", &[])
        .unwrap()
        .into_iter()
        .map(|r| val_str(&r.values[0]))
        .collect();
    assert_eq!(logs, vec!["before".to_string(), "caught_2D000".to_string()]);

    // Procedure with WITH HOLD / WITHOUT HOLD cursors + multi-step COMMIT/ROLLBACK.
    db.execute(
        "CREATE PROCEDURE step_hold(p_min INT) LANGUAGE plpgsql AS $$
        DECLARE
            c_hold CURSOR (lo INT) WITH HOLD FOR SELECT id, v FROM a_items WHERE id >= lo ORDER BY id;
            c_nohold CURSOR WITHOUT HOLD FOR SELECT id FROM a_items ORDER BY id;
            r RECORD;
            id2 INT;
        BEGIN
            OPEN c_hold(p_min);
            OPEN c_nohold;
            FETCH c_hold INTO r;
            INSERT INTO a_log VALUES ('h1_' || r.id::text || '_' || r.v::text);
            COMMIT;
            -- c_hold survives COMMIT; c_nohold was closed at COMMIT.
            FETCH c_hold INTO r;
            INSERT INTO a_log VALUES ('h2_' || r.id::text);
            ROLLBACK;
            BEGIN
                FETCH c_nohold INTO id2;
                INSERT INTO a_log VALUES ('nohold_alive');
            EXCEPTION WHEN OTHERS THEN
                INSERT INTO a_log VALUES ('nohold_closed');
            END;
            CLOSE c_hold;
        END $$",
    )
    .unwrap();
    db.execute("CALL step_hold(1)").unwrap();
    let logs: Vec<String> = db
        .query("SELECT msg FROM a_log", &[])
        .unwrap()
        .into_iter()
        .map(|r| val_str(&r.values[0]))
        .collect();
    assert!(logs.contains(&"h1_1_10".to_string()), "{logs:?}");
    assert!(!logs.contains(&"h2_2".to_string()), "h2 should roll back: {logs:?}");
    assert!(logs.contains(&"nohold_closed".to_string()), "{logs:?}");

    // Streaming FOR r IN bound_cursor(arg) LOOP.
    db.execute(
        "CREATE FUNCTION sum_over_cursor(p_lo INT) RETURNS INT LANGUAGE plpgsql AS $$
        DECLARE
            c CURSOR (lo INT) FOR SELECT v FROM a_items WHERE id >= lo ORDER BY id;
            tot INT := 0;
        BEGIN
            FOR rec IN c(p_lo) LOOP
                tot := tot + rec.v;
            END LOOP;
            RETURN tot;
        END $$",
    )
    .unwrap();
    let s = db.query("SELECT sum_over_cursor(2)", &[]).unwrap();
    assert_eq!(s[0].values[0], Value::Int4(50));

    // Verify intra-CALL COMMIT/ROLLBACK over PG Wire TCP.
    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async move {
        let (conn, _srv) = start_pg_server(Arc::clone(&db)).await;
        let client = pg_connect(&conn).await;
        client.batch_execute("DELETE FROM a_log").await.unwrap();
        client.batch_execute("CALL step_hold(2)").await.unwrap();
        let rows = client.query("SELECT msg FROM a_log ORDER BY msg", &[]).await.unwrap();
        let msgs: Vec<String> = rows.iter().map(|r| r.get::<_, String>(0)).collect();
        assert_eq!(msgs, vec!["h1_2_20", "nohold_closed"]);
    });
}

#[test]
fn cluster_b_instead_of_referencing_constraint_and_event_triggers() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());

    // 1. INSTEAD OF view triggers (INSERT / UPDATE / DELETE + RETURNING + NULL skip)
    db.execute("CREATE TABLE v_base (id INT PRIMARY KEY, name TEXT, active BOOL)")
        .unwrap();
    db.execute("CREATE VIEW v_pub AS SELECT id, name FROM v_base WHERE active")
        .unwrap();
    db.execute(
        "CREATE FUNCTION v_pub_ins() RETURNS TRIGGER LANGUAGE plpgsql AS $$
        BEGIN
            IF NEW.id < 0 THEN
                RETURN NULL;
            END IF;
            NEW.name := upper(NEW.name);
            INSERT INTO v_base VALUES (NEW.id, NEW.name, true);
            RETURN NEW;
        END $$",
    )
    .unwrap();
    db.execute(
        "CREATE FUNCTION v_pub_upd() RETURNS TRIGGER LANGUAGE plpgsql AS $$
        BEGIN
            UPDATE v_base SET name = NEW.name WHERE id = OLD.id;
            RETURN NEW;
        END $$",
    )
    .unwrap();
    db.execute(
        "CREATE FUNCTION v_pub_del() RETURNS TRIGGER LANGUAGE plpgsql AS $$
        BEGIN
            UPDATE v_base SET active = false WHERE id = OLD.id;
            RETURN OLD;
        END $$",
    )
    .unwrap();
    db.execute("CREATE TRIGGER tr_v_ins INSTEAD OF INSERT ON v_pub FOR EACH ROW EXECUTE FUNCTION v_pub_ins()")
        .unwrap();
    db.execute("CREATE TRIGGER tr_v_upd INSTEAD OF UPDATE ON v_pub FOR EACH ROW EXECUTE FUNCTION v_pub_upd()")
        .unwrap();
    db.execute("CREATE TRIGGER tr_v_del INSTEAD OF DELETE ON v_pub FOR EACH ROW EXECUTE FUNCTION v_pub_del()")
        .unwrap();

    let (cnt, ret) = db
        .execute_returning("INSERT INTO v_pub VALUES (1, 'alice'), (-5, 'skip') RETURNING id, name")
        .unwrap();
    assert_eq!(cnt, 1);
    assert_eq!(ret.len(), 1);
    assert_eq!(ret[0].values, vec![Value::Int4(1), Value::String("ALICE".to_string())]);

    let upd_cnt = db.execute("UPDATE v_pub SET name = 'bob' WHERE id = 1").unwrap();
    assert_eq!(upd_cnt, 1);
    assert_eq!(
        db.query("SELECT name FROM v_pub WHERE id = 1", &[]).unwrap()[0].values[0],
        Value::String("bob".to_string())
    );

    let (del_cnt, del_ret) = db
        .execute_returning("DELETE FROM v_pub WHERE id = 1 RETURNING name")
        .unwrap();
    assert_eq!(del_cnt, 1);
    assert_eq!(del_ret[0].values[0], Value::String("bob".to_string()));
    assert!(db.query("SELECT * FROM v_pub", &[]).unwrap().is_empty());
    assert_eq!(
        db.query("SELECT active FROM v_base WHERE id = 1", &[]).unwrap()[0].values[0],
        Value::Boolean(false)
    );

    // 2. REFERENCING OLD/NEW TABLE statement-level triggers
    db.execute("CREATE TABLE tt_src (id INT PRIMARY KEY, amt INT)").unwrap();
    db.execute("CREATE TABLE tt_audit (kind TEXT, total INT)").unwrap();
    db.execute(
        "CREATE FUNCTION tt_ins_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$
        DECLARE s INT;
        BEGIN
            SELECT COALESCE(SUM(amt), 0) INTO s FROM new_rows;
            INSERT INTO tt_audit VALUES ('INS', s);
            RETURN NULL;
        END $$",
    )
    .unwrap();
    db.execute(
        "CREATE FUNCTION tt_upd_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$
        DECLARE o_s INT; n_s INT;
        BEGIN
            SELECT COALESCE(SUM(o.amt), 0), COALESCE(SUM(n.amt), 0)
            INTO o_s, n_s
            FROM old_rows o JOIN new_rows n ON o.id = n.id;
            INSERT INTO tt_audit VALUES ('UPD', n_s - o_s);
            RETURN NULL;
        END $$",
    )
    .unwrap();
    db.execute(
        "CREATE TRIGGER tr_tt_ins AFTER INSERT ON tt_src REFERENCING NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION tt_ins_fn()",
    )
    .unwrap();
    db.execute(
        "CREATE TRIGGER tr_tt_upd AFTER UPDATE ON tt_src REFERENCING OLD TABLE AS old_rows NEW TABLE AS new_rows FOR EACH STATEMENT EXECUTE FUNCTION tt_upd_fn()",
    )
    .unwrap();
    db.execute("INSERT INTO tt_src VALUES (1, 10), (2, 25)").unwrap();
    db.execute("UPDATE tt_src SET amt = amt + 5").unwrap();
    let audit = db.query("SELECT kind, total FROM tt_audit ORDER BY kind", &[]).unwrap();
    assert_eq!(audit[0].values, vec![Value::String("INS".into()), Value::Int4(35)]);
    assert_eq!(audit[1].values, vec![Value::String("UPD".into()), Value::Int4(10)]);

    // 3. DEFERRABLE INITIALLY DEFERRED CONSTRAINT TRIGGER + SET CONSTRAINTS + ROLLBACK
    db.execute("CREATE TABLE ct_parent (id INT PRIMARY KEY)").unwrap();
    db.execute("CREATE TABLE ct_child (id INT PRIMARY KEY, pid INT)")
        .unwrap();
    db.execute(
        "CREATE FUNCTION ct_check_fn() RETURNS TRIGGER LANGUAGE plpgsql AS $$
        DECLARE n INT;
        BEGIN
            SELECT count(*) INTO n FROM ct_parent WHERE id = NEW.pid;
            IF n = 0 THEN
                RAISE EXCEPTION 'missing parent %', NEW.pid;
            END IF;
            RETURN NULL;
        END $$",
    )
    .unwrap();
    db.execute(
        "CREATE CONSTRAINT TRIGGER ct_child_fk AFTER INSERT OR UPDATE ON ct_child DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ct_check_fn()",
    )
    .unwrap();

    // Child before parent succeeds when deferred until COMMIT.
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO ct_child VALUES (1, 100)").unwrap();
    db.execute("INSERT INTO ct_parent VALUES (100)").unwrap();
    db.execute("COMMIT").unwrap();

    // SET CONSTRAINTS IMMEDIATE fires mid-transaction when parent is missing.
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO ct_child VALUES (2, 999)").unwrap();
    let imm_err = db
        .execute("SET CONSTRAINTS ct_child_fk IMMEDIATE")
        .expect_err("missing parent must fail on IMMEDIATE");
    assert!(imm_err.to_string().contains("missing parent 999"), "{imm_err}");
    db.execute("ROLLBACK").unwrap();

    // Queue cleared on ROLLBACK so next COMMIT succeeds.
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO ct_parent VALUES (200)").unwrap();
    db.execute("INSERT INTO ct_child VALUES (3, 200)").unwrap();
    db.execute("COMMIT").unwrap();

    // 4. EVENT TRIGGER (ddl_command_start / ddl_command_end / sql_drop / ALTER / DROP)
    db.execute("CREATE TABLE ev_log (ev TEXT, tag TEXT)").unwrap();
    db.execute(
        "CREATE FUNCTION on_ddl_ev() RETURNS event_trigger LANGUAGE plpgsql AS $$
        BEGIN
            INSERT INTO ev_log VALUES (TG_EVENT, TG_TAG);
        END $$",
    )
    .unwrap();
    db.execute(
        "CREATE EVENT TRIGGER et_start ON ddl_command_start WHEN TAG IN ('CREATE TABLE') EXECUTE FUNCTION on_ddl_ev()",
    )
    .unwrap();
    db.execute("CREATE EVENT TRIGGER et_drop ON sql_drop EXECUTE FUNCTION on_ddl_ev()")
        .unwrap();
    db.execute(
        "CREATE EVENT TRIGGER et_end ON ddl_command_end WHEN TAG IN ('CREATE TABLE', 'DROP TABLE') EXECUTE FUNCTION on_ddl_ev()",
    )
    .unwrap();
    db.execute("CREATE TABLE ev_tmp (id INT)").unwrap();
    db.execute("DROP TABLE ev_tmp").unwrap();

    let ev_rows: Vec<(String, String)> = db
        .query("SELECT ev, tag FROM ev_log", &[])
        .unwrap()
        .into_iter()
        .map(|r| (val_str(&r.values[0]), val_str(&r.values[1])))
        .collect();
    assert_eq!(
        ev_rows,
        vec![
            ("ddl_command_start".to_string(), "CREATE TABLE".to_string()),
            ("ddl_command_end".to_string(), "CREATE TABLE".to_string()),
            ("sql_drop".to_string(), "DROP TABLE".to_string()),
            ("ddl_command_end".to_string(), "DROP TABLE".to_string()),
        ]
    );

    db.execute("ALTER EVENT TRIGGER et_start DISABLE").unwrap();
    db.execute("ALTER EVENT TRIGGER et_end RENAME TO et_end_renamed")
        .unwrap();
    db.execute("DELETE FROM ev_log").unwrap();
    db.execute("CREATE TABLE ev_tmp2 (id INT)").unwrap();
    let after_dis: Vec<(String, String)> = db
        .query("SELECT ev, tag FROM ev_log", &[])
        .unwrap()
        .into_iter()
        .map(|r| (val_str(&r.values[0]), val_str(&r.values[1])))
        .collect();
    assert_eq!(
        after_dis,
        vec![("ddl_command_end".to_string(), "CREATE TABLE".to_string())]
    );
    db.execute("DROP EVENT TRIGGER et_start").unwrap();
    db.execute("DROP EVENT TRIGGER et_drop").unwrap();
    db.execute("DROP EVENT TRIGGER et_end_renamed").unwrap();
}

#[test]
fn cluster_c_where_current_of_and_engine_stacked_diagnostics() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE c_items (id INT PRIMARY KEY, qty INT, label TEXT)")
        .unwrap();
    db.execute("INSERT INTO c_items VALUES (1, 10, 'a'), (2, 20, 'b'), (3, 30, 'c')")
        .unwrap();

    // Top-level SQL cursor WHERE CURRENT OF + error states 34000 / 24000.
    db.execute("BEGIN").unwrap();
    let err_missing = db
        .execute("UPDATE c_items SET qty = 0 WHERE CURRENT OF no_such_cur")
        .expect_err("unknown cursor");
    assert_eq!(sqlstate(&err_missing).as_deref(), Some("34000"), "{err_missing}");

    db.execute("DECLARE sql_cur CURSOR FOR SELECT id, qty FROM c_items ORDER BY id")
        .unwrap();
    let err_unpos = db
        .execute("UPDATE c_items SET qty = 0 WHERE CURRENT OF sql_cur")
        .expect_err("before first fetch");
    assert_eq!(sqlstate(&err_unpos).as_deref(), Some("24000"), "{err_unpos}");

    db.execute("FETCH NEXT FROM sql_cur").unwrap();
    assert_eq!(
        db.execute("UPDATE c_items SET qty = 111 WHERE CURRENT OF sql_cur")
            .unwrap(),
        1
    );
    db.execute("FETCH NEXT FROM sql_cur").unwrap();
    assert_eq!(db.execute("DELETE FROM c_items WHERE CURRENT OF sql_cur").unwrap(), 1);
    db.execute("CLOSE sql_cur").unwrap();
    db.execute("COMMIT").unwrap();

    let rows = db.query("SELECT id, qty FROM c_items ORDER BY id", &[]).unwrap();
    assert_eq!(rows.len(), 2);
    assert_eq!(rows[0].values, vec![Value::Int4(1), Value::Int4(111)]);
    assert_eq!(rows[1].values, vec![Value::Int4(3), Value::Int4(30)]);

    // PL/pgSQL cursor OPEN/FETCH WHERE CURRENT OF + FOR rec IN cur LOOP WHERE CURRENT OF.
    db.execute(
        "CREATE PROCEDURE pl_cur_upd() LANGUAGE plpgsql AS $$
        DECLARE
            c CURSOR FOR SELECT id, qty FROM c_items ORDER BY id;
        BEGIN
            FOR r IN c LOOP
                UPDATE c_items SET qty = r.qty + 1 WHERE CURRENT OF c;
            END LOOP;
        END $$",
    )
    .unwrap();
    db.execute("CALL pl_cur_upd()").unwrap();
    let rows2 = db.query("SELECT id, qty FROM c_items ORDER BY id", &[]).unwrap();
    assert_eq!(rows2[0].values, vec![Value::Int4(1), Value::Int4(112)]);
    assert_eq!(rows2[1].values, vec![Value::Int4(3), Value::Int4(31)]);

    // Engine GET STACKED DIAGNOSTICS metadata across 23505, 23503, 23502, 23514, 22P02.
    db.execute("CREATE TABLE diag_parent (pid INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO diag_parent VALUES (1)").unwrap();
    db.execute(
        "CREATE TABLE diag_child (
            id INT PRIMARY KEY,
            code INT NOT NULL,
            pid INT,
            u_email TEXT,
            CONSTRAINT uq_diag_email UNIQUE (u_email),
            CONSTRAINT chk_code_pos CHECK (code > 0),
            CONSTRAINT fk_diag_p FOREIGN KEY (pid) REFERENCES diag_parent(pid)
        )",
    )
    .unwrap();
    db.execute("INSERT INTO diag_child VALUES (1, 10, 1, 'a@x.com')")
        .unwrap();
    db.execute("CREATE TABLE diag_out (case_name TEXT, st TEXT, tbl TEXT, col TEXT, con TEXT, dt TEXT)")
        .unwrap();

    db.execute(
        "CREATE PROCEDURE capture_diags() LANGUAGE plpgsql AS $$
        DECLARE
            v_st TEXT; v_tbl TEXT; v_col TEXT; v_con TEXT; v_dt TEXT;
        BEGIN
            BEGIN
                INSERT INTO diag_child VALUES (2, 10, 1, 'a@x.com');
            EXCEPTION WHEN unique_violation THEN
                GET STACKED DIAGNOSTICS v_st = RETURNED_SQLSTATE, v_tbl = TABLE_NAME, v_col = COLUMN_NAME, v_con = CONSTRAINT_NAME, v_dt = PG_DATATYPE_NAME;
                INSERT INTO diag_out VALUES ('unique', v_st, v_tbl, v_col, v_con, v_dt);
            END;
            BEGIN
                INSERT INTO diag_child VALUES (3, 10, 999, 'b@x.com');
            EXCEPTION WHEN foreign_key_violation THEN
                GET STACKED DIAGNOSTICS v_st = RETURNED_SQLSTATE, v_tbl = TABLE_NAME, v_col = COLUMN_NAME, v_con = CONSTRAINT_NAME, v_dt = PG_DATATYPE_NAME;
                INSERT INTO diag_out VALUES ('fk', v_st, v_tbl, v_col, v_con, v_dt);
            END;
            BEGIN
                INSERT INTO diag_child (id, code, pid, u_email) VALUES (4, NULL, 1, 'c@x.com');
            EXCEPTION WHEN not_null_violation THEN
                GET STACKED DIAGNOSTICS v_st = RETURNED_SQLSTATE, v_tbl = TABLE_NAME, v_col = COLUMN_NAME, v_con = CONSTRAINT_NAME, v_dt = PG_DATATYPE_NAME;
                INSERT INTO diag_out VALUES ('notnull', v_st, v_tbl, v_col, v_con, v_dt);
            END;
            BEGIN
                INSERT INTO diag_child VALUES (5, -5, 1, 'd@x.com');
            EXCEPTION WHEN check_violation THEN
                GET STACKED DIAGNOSTICS v_st = RETURNED_SQLSTATE, v_tbl = TABLE_NAME, v_col = COLUMN_NAME, v_con = CONSTRAINT_NAME, v_dt = PG_DATATYPE_NAME;
                INSERT INTO diag_out VALUES ('check', v_st, v_tbl, v_col, v_con, v_dt);
            END;
            BEGIN
                PERFORM 'abc'::int4;
            EXCEPTION WHEN invalid_text_representation THEN
                GET STACKED DIAGNOSTICS v_st = RETURNED_SQLSTATE, v_tbl = TABLE_NAME, v_col = COLUMN_NAME, v_con = CONSTRAINT_NAME, v_dt = PG_DATATYPE_NAME;
                INSERT INTO diag_out VALUES ('datatype', v_st, v_tbl, v_col, v_con, v_dt);
            END;
        END $$",
    )
    .unwrap();
    db.execute("CALL capture_diags()").unwrap();

    let diags = db
        .query(
            "SELECT case_name, st, tbl, col, con, dt FROM diag_out ORDER BY case_name",
            &[],
        )
        .unwrap();
    let by_case = |k: &str| diags.iter().find(|r| val_str(&r.values[0]) == k).unwrap().clone();
    let uq = by_case("unique");
    assert_eq!(uq.values[1], Value::String("23505".into()));
    assert_eq!(uq.values[2], Value::String("diag_child".into()));
    let fk = by_case("fk");
    assert_eq!(fk.values[1], Value::String("23503".into()));
    assert_eq!(fk.values[2], Value::String("diag_child".into()));
    let nn = by_case("notnull");
    assert_eq!(nn.values[1], Value::String("23502".into()));
    assert_eq!(nn.values[3], Value::String("code".into()));
    let chk = by_case("check");
    assert_eq!(chk.values[1], Value::String("23514".into()));
    let dt = by_case("datatype");
    assert_eq!(dt.values[1], Value::String("22P02".into()));
    assert!(!val_str(&dt.values[5]).is_empty(), "expected datatype: {:?}", dt.values);
}

#[test]
fn cluster_d_composite_arrays_embedded_and_wire() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TYPE item_t AS (id INT, name TEXT, price NUMERIC)")
        .unwrap();
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, items item_t[])")
        .unwrap();
    db.execute(
        "INSERT INTO orders VALUES (1, ARRAY[ROW(10, 'widget', 9.50)::item_t, ROW(20, 'gadget', 19.75)::item_t])",
    )
    .unwrap();

    let row = db
        .query("SELECT (items[1]).name, (items[2]).price FROM orders WHERE id = 1", &[])
        .unwrap();
    assert_eq!(row[0].values[0], Value::String("widget".to_string()));
    assert_eq!(val_str(&row[0].values[1]), "19.75");

    db.execute(
        "CREATE FUNCTION summarize_items(in_items item_t[]) RETURNS TEXT LANGUAGE plpgsql AS $$
        DECLARE
            arr item_t[];
            rec item_t;
            extra item_t;
            out_txt TEXT := '';
        BEGIN
            arr := in_items;
            extra := ROW(30, 'cable', 4.25)::item_t;
            arr := array_append(arr, extra);
            out_txt := (arr[1]).name || ':';
            FOREACH rec IN ARRAY arr LOOP
                out_txt := out_txt || rec.name || '=' || rec.id::text || ';';
            END LOOP;
            RETURN out_txt;
        END $$",
    )
    .unwrap();

    let res = db
        .query("SELECT summarize_items(items) FROM orders WHERE id = 1", &[])
        .unwrap();
    assert_eq!(
        res[0].values[0],
        Value::String("widget:widget=10;gadget=20;cable=30;".to_string())
    );

    db.execute(
        "CREATE FUNCTION echo_items(in_items item_t[]) RETURNS item_t[] LANGUAGE plpgsql AS $$
        BEGIN
            RETURN in_items;
        END $$",
    )
    .unwrap();

    let rt = tokio::runtime::Runtime::new().unwrap();
    rt.block_on(async move {
        let (conn, _srv) = start_pg_server(Arc::clone(&db)).await;
        let client = pg_connect(&conn).await;
        let r = client
            .query_one("SELECT summarize_items(items) FROM orders WHERE id = 1", &[])
            .await
            .unwrap();
        assert_eq!(r.get::<_, String>(0), "widget:widget=10;gadget=20;cable=30;");
        let msgs = client
            .simple_query("SELECT (echo_items(items)[2]).name AS second_name FROM orders WHERE id = 1")
            .await
            .unwrap();
        let val = msgs.into_iter().find_map(|m| match m {
            SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
            _ => None,
        });
        assert_eq!(val.as_deref(), Some("gadget"));
    });
}
