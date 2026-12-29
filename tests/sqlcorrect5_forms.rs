#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Integration tests for SQL forms: multi-table TRUNCATE (IDENTITY/CASCADE/RESTRICT),
//! aliased parenthesized joins, named table-function arguments, UPDATE SET serial = DEFAULT,
//! quantified ANY/ALL forms (subqueries, LIKE/ILIKE, row constructors), window FILTER,
//! `FETCH FIRST n ROWS`, and the refusal of clauses the engine does not carry out.

use heliosdb_nano::{
    protocol::postgres::server::{PgServer, PgServerConfig},
    EmbeddedDatabase, Tuple, Value,
};
use std::sync::Arc;
use std::time::Duration;
use tokio_postgres::NoTls;

async fn pg_connect() -> tokio_postgres::Client {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let addr = listener.local_addr().unwrap();
    drop(listener);
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let server = PgServer::new(PgServerConfig::with_address(addr), db).unwrap();
    std::thread::Builder::new()
        .name("pg-sqlcorrect5".into())
        .stack_size(16 * 1024 * 1024)
        .spawn(move || {
            let rt = tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .unwrap();
            rt.block_on(async move {
                let _ = server.serve().await;
            });
        })
        .unwrap();
    tokio::time::sleep(Duration::from_millis(120)).await;
    let (client, conn) = tokio_postgres::connect(
        &format!(
            "host=127.0.0.1 port={addr_port} user=postgres dbname=postgres",
            addr_port = addr.port()
        ),
        NoTls,
    )
    .await
    .unwrap();
    tokio::spawn(async move {
        let _ = conn.await;
    });
    client
}

fn int_val(v: &Value) -> i64 {
    match v {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("expected integer, got {other:?}"),
    }
}

fn ints(rows: &[Tuple]) -> Vec<i64> {
    rows.iter().map(|r| int_val(&r.values[0])).collect()
}

// ---------------------------------------------------------------------------
// 1. Multi-table TRUNCATE with RESTART/CONTINUE IDENTITY and CASCADE/RESTRICT
// ---------------------------------------------------------------------------

#[test]
fn truncate_multi_table_basic_and_identity() {
    for params in [false, true] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t1 (id SERIAL PRIMARY KEY, v TEXT)").unwrap();
        db.execute("CREATE TABLE t2 (id SERIAL PRIMARY KEY, v TEXT)").unwrap();
        db.execute("CREATE SEQUENCE s_custom START 10").unwrap();
        db.execute("CREATE TABLE t3 (id INT PRIMARY KEY DEFAULT nextval('s_custom'), v TEXT)")
            .unwrap();
        db.execute("INSERT INTO t1 (v) VALUES ('a'), ('b')").unwrap();
        db.execute("INSERT INTO t2 (v) VALUES ('c'), ('d')").unwrap();
        db.execute("INSERT INTO t3 (v) VALUES ('e'), ('f')").unwrap();

        // Default is CONTINUE IDENTITY.
        if params {
            db.execute_params("TRUNCATE t1, t2", &[]).unwrap();
        } else {
            db.execute("TRUNCATE t1, t2").unwrap();
        }
        assert_eq!(ints(&db.query("SELECT COUNT(*) FROM t1", &[]).unwrap()), vec![0]);
        assert_eq!(ints(&db.query("SELECT COUNT(*) FROM t2", &[]).unwrap()), vec![0]);

        db.execute("INSERT INTO t1 (v) VALUES ('x')").unwrap();
        db.execute("INSERT INTO t2 (v) VALUES ('y')").unwrap();
        assert_eq!(ints(&db.query("SELECT id FROM t1", &[]).unwrap()), vec![3]);
        assert_eq!(ints(&db.query("SELECT id FROM t2", &[]).unwrap()), vec![3]);

        // RESTART IDENTITY resets both serial/identity counters and owned/default sequences.
        if params {
            db.execute_params("TRUNCATE TABLE t1, t2, t3 RESTART IDENTITY", &[])
                .unwrap();
        } else {
            db.execute("TRUNCATE TABLE t1, t2, t3 RESTART IDENTITY").unwrap();
        }
        db.execute("INSERT INTO t1 (v) VALUES ('r1')").unwrap();
        db.execute("INSERT INTO t2 (v) VALUES ('r2')").unwrap();
        db.execute("INSERT INTO t3 (v) VALUES ('r3')").unwrap();
        assert_eq!(ints(&db.query("SELECT id FROM t1", &[]).unwrap()), vec![1]);
        assert_eq!(ints(&db.query("SELECT id FROM t2", &[]).unwrap()), vec![1]);
        assert_eq!(ints(&db.query("SELECT id FROM t3", &[]).unwrap()), vec![10]);
    }
}

#[test]
fn truncate_cascade_and_restrict_foreign_keys() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE parent (id INT PRIMARY KEY)").unwrap();
    db.execute("CREATE TABLE child (id INT PRIMARY KEY, pid INT REFERENCES parent(id))")
        .unwrap();
    db.execute("CREATE TABLE grand (id INT PRIMARY KEY, cid INT REFERENCES child(id))")
        .unwrap();
    db.execute("INSERT INTO parent VALUES (1), (2)").unwrap();
    db.execute("INSERT INTO child VALUES (10, 1)").unwrap();
    db.execute("INSERT INTO grand VALUES (100, 10)").unwrap();

    // RESTRICT (explicit or default) refuses when a referencing table is omitted.
    assert!(db.execute("TRUNCATE parent").is_err());
    assert!(db.execute("TRUNCATE parent RESTRICT").is_err());
    assert_eq!(ints(&db.query("SELECT COUNT(*) FROM parent", &[]).unwrap()), vec![2]);

    // Naming all dependent tables in one TRUNCATE succeeds without CASCADE.
    db.execute("TRUNCATE parent, child, grand").unwrap();
    assert_eq!(ints(&db.query("SELECT COUNT(*) FROM parent", &[]).unwrap()), vec![0]);
    assert_eq!(ints(&db.query("SELECT COUNT(*) FROM child", &[]).unwrap()), vec![0]);
    assert_eq!(ints(&db.query("SELECT COUNT(*) FROM grand", &[]).unwrap()), vec![0]);

    // CASCADE truncates referencing dependents transitively.
    db.execute("INSERT INTO parent VALUES (1)").unwrap();
    db.execute("INSERT INTO child VALUES (10, 1)").unwrap();
    db.execute("INSERT INTO grand VALUES (100, 10)").unwrap();
    db.execute("TRUNCATE parent CASCADE").unwrap();
    assert_eq!(ints(&db.query("SELECT COUNT(*) FROM parent", &[]).unwrap()), vec![0]);
    assert_eq!(ints(&db.query("SELECT COUNT(*) FROM child", &[]).unwrap()), vec![0]);
    assert_eq!(ints(&db.query("SELECT COUNT(*) FROM grand", &[]).unwrap()), vec![0]);
}

#[test]
fn truncate_multi_table_rollback_in_transaction() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE a (id INT PRIMARY KEY)").unwrap();
    db.execute("CREATE TABLE b (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO a VALUES (1), (2)").unwrap();
    db.execute("INSERT INTO b VALUES (3), (4)").unwrap();

    db.execute("BEGIN").unwrap();
    db.execute("TRUNCATE a, b").unwrap();
    assert_eq!(ints(&db.query("SELECT COUNT(*) FROM a", &[]).unwrap()), vec![0]);
    assert_eq!(ints(&db.query("SELECT COUNT(*) FROM b", &[]).unwrap()), vec![0]);
    db.execute("ROLLBACK").unwrap();
    assert_eq!(
        ints(&db.query("SELECT id FROM a ORDER BY id", &[]).unwrap()),
        vec![1, 2]
    );
    assert_eq!(
        ints(&db.query("SELECT id FROM b ORDER BY id", &[]).unwrap()),
        vec![3, 4]
    );
}

// ---------------------------------------------------------------------------
// 2. Aliased parenthesized join FROM (a JOIN b ON ...) AS j [(c1, c2, ...)]
// ---------------------------------------------------------------------------

#[test]
fn aliased_parenthesized_join_works() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE a (id INT PRIMARY KEY, name TEXT)").unwrap();
    db.execute("CREATE TABLE b (id INT PRIMARY KEY, aid INT, score INT)")
        .unwrap();
    db.execute("CREATE TABLE c (id INT PRIMARY KEY, label TEXT)").unwrap();
    db.execute("INSERT INTO a VALUES (1, 'alice'), (2, 'bob')").unwrap();
    db.execute("INSERT INTO b VALUES (10, 1, 90), (20, 2, 80)").unwrap();
    db.execute("INSERT INTO c VALUES (1, 'first'), (2, 'second')").unwrap();

    let rows = db
        .query(
            "SELECT j.name, j.score FROM (a JOIN b ON a.id = b.aid) AS j ORDER BY j.name",
            &[],
        )
        .unwrap();
    assert_eq!(
        rows.iter().map(|r| r.values.clone()).collect::<Vec<_>>(),
        vec![
            vec![Value::String("alice".into()), Value::Int4(90)],
            vec![Value::String("bob".into()), Value::Int4(80)],
        ]
    );

    // Column alias list renames duplicate `id` columns cleanly.
    let rows = db
        .query(
            "SELECT j.a_id, j.b_id, j.pts FROM (a JOIN b ON a.id = b.aid) AS j(a_id, nm, b_id, aid, pts) ORDER BY j.a_id",
            &[],
        )
        .unwrap();
    assert_eq!(
        rows.iter().map(|r| r.values.clone()).collect::<Vec<_>>(),
        vec![
            vec![Value::Int4(1), Value::Int4(10), Value::Int4(90)],
            vec![Value::Int4(2), Value::Int4(20), Value::Int4(80)],
        ]
    );

    // Outer join referencing the aliased parenthesized join.
    let rows = db
        .query(
            "SELECT c.label, j.pts FROM c JOIN (a JOIN b ON a.id = b.aid) AS j(a_id, nm, b_id, aid, pts) ON c.id = j.a_id ORDER BY c.id",
            &[],
        )
        .unwrap();
    assert_eq!(
        rows.iter().map(|r| r.values.clone()).collect::<Vec<_>>(),
        vec![
            vec![Value::String("first".into()), Value::Int4(90)],
            vec![Value::String("second".into()), Value::Int4(80)],
        ]
    );

    // Inner aliases are hidden outside the parenthesized join.
    assert!(db
        .query("SELECT a.id FROM (a JOIN b ON a.id = b.aid) AS j", &[])
        .is_err());
    // Ambiguous duplicate column `j.id` without column alias is refused.
    assert!(db
        .query("SELECT j.id FROM (a JOIN b ON a.id = b.aid) AS j", &[])
        .is_err());
    // Wildcard still returns all columns.
    let all = db
        .query("SELECT * FROM (a JOIN b ON a.id = b.aid) AS j ORDER BY j.score", &[])
        .unwrap();
    assert_eq!(all.len(), 2);
    assert_eq!(all[0].values.len(), 5);
}

// ---------------------------------------------------------------------------
// 3. Named table-function arguments f(x => 1) / f(x := 1)
// ---------------------------------------------------------------------------

#[test]
fn named_table_function_arguments() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let r1 = db
        .query(
            "SELECT * FROM generate_series(start => 1, stop => 4) AS g(n) ORDER BY n",
            &[],
        )
        .unwrap();
    assert_eq!(ints(&r1), vec![1, 2, 3, 4]);

    let r2 = db
        .query(
            "SELECT * FROM generate_series(step := 2, stop := 7, start := 1) AS g(n) ORDER BY n",
            &[],
        )
        .unwrap();
    assert_eq!(ints(&r2), vec![1, 3, 5, 7]);

    let r3 = db
        .query(
            "SELECT * FROM generate_series(10, step => 5, stop => 20) AS g(n) ORDER BY n",
            &[],
        )
        .unwrap();
    assert_eq!(ints(&r3), vec![10, 15, 20]);

    let r4 = db
        .query("SELECT * FROM unnest(array => ARRAY[4, 5]) AS u(v) ORDER BY v", &[])
        .unwrap();
    assert_eq!(ints(&r4), vec![4, 5]);

    // Parameterized named args via query_params.
    let r5 = db
        .query_params(
            "SELECT * FROM generate_series(stop => $2, start => $1) AS g(n) ORDER BY n",
            &[Value::Int4(2), Value::Int4(4)],
        )
        .unwrap();
    assert_eq!(ints(&r5), vec![2, 3, 4]);

    // Unknown, duplicate, and positional-after-named must error cleanly.
    assert!(db
        .query("SELECT * FROM generate_series(start => 1, bogus => 4)", &[])
        .is_err());
    assert!(db
        .query("SELECT * FROM generate_series(start => 1, start => 2, stop => 4)", &[])
        .is_err());
    assert!(db.query("SELECT * FROM generate_series(start => 1, 4)", &[]).is_err());
    assert!(db.query("SELECT * FROM generate_series(start => 1)", &[]).is_err());
}

// ---------------------------------------------------------------------------
// 4. UPDATE ... SET col = DEFAULT on serial / identity columns
// ---------------------------------------------------------------------------

#[test]
fn update_set_serial_and_identity_default() {
    for params in [false, true] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE items (id SERIAL PRIMARY KEY, seq SERIAL, label TEXT)")
            .unwrap();
        db.execute("INSERT INTO items (label) VALUES ('a'), ('b')").unwrap();
        assert_eq!(
            ints(&db.query("SELECT id FROM items ORDER BY id", &[]).unwrap()),
            vec![1, 2]
        );

        let upd = if params {
            db.execute_params(
                "UPDATE items SET id = DEFAULT, seq = DEFAULT WHERE label = $1",
                &[Value::String("a".into())],
            )
            .unwrap()
        } else {
            db.execute("UPDATE items SET id = DEFAULT, seq = DEFAULT WHERE label = 'a'")
                .unwrap()
        };
        assert_eq!(upd, 1);
        let row = db.query("SELECT id, seq FROM items WHERE label = 'a'", &[]).unwrap();
        // Allocated after existing rows 1, 2.
        assert!(int_val(&row[0].values[0]) >= 3);
        assert!(int_val(&row[0].values[1]) >= 3);

        // IDENTITY column also advances on SET col = DEFAULT.
        db.execute("CREATE TABLE ident (id INT GENERATED BY DEFAULT AS IDENTITY PRIMARY KEY, v INT)")
            .unwrap();
        db.execute("INSERT INTO ident (v) VALUES (10), (20)").unwrap();
        if params {
            db.execute_params("UPDATE ident SET id = DEFAULT", &[]).unwrap();
        } else {
            db.execute("UPDATE ident SET id = DEFAULT").unwrap();
        }
        let ids = ints(&db.query("SELECT id FROM ident ORDER BY id", &[]).unwrap());
        assert_eq!(ids.len(), 2);
        assert!(ids[0] >= 3 && ids[1] > ids[0]);
    }
}

// ---------------------------------------------------------------------------
// 5. Quantified ANY / ALL forms
// ---------------------------------------------------------------------------

#[test]
fn quantified_any_all_subqueries_and_nulls() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE lhs (v INT)").unwrap();
    db.execute("INSERT INTO lhs VALUES (1), (5), (10), (NULL)").unwrap();
    db.execute("CREATE TABLE rhs (x INT)").unwrap();
    db.execute("INSERT INTO rhs VALUES (3), (7)").unwrap();
    db.execute("CREATE TABLE empty_t (x INT)").unwrap();

    // <op> ANY(subquery) for <, <=, >, >=, <>
    assert_eq!(
        ints(
            &db.query("SELECT v FROM lhs WHERE v > ANY(SELECT x FROM rhs) ORDER BY v", &[])
                .unwrap()
        ),
        vec![5, 10]
    );
    assert_eq!(
        ints(
            &db.query("SELECT v FROM lhs WHERE v < ANY(SELECT x FROM rhs) ORDER BY v", &[])
                .unwrap()
        ),
        vec![1, 5]
    );
    assert_eq!(
        ints(
            &db.query("SELECT v FROM lhs WHERE v <> ANY(SELECT x FROM rhs) ORDER BY v", &[])
                .unwrap()
        ),
        vec![1, 5, 10]
    );

    // <op> ALL(subquery)
    assert_eq!(
        ints(
            &db.query("SELECT v FROM lhs WHERE v > ALL(SELECT x FROM rhs) ORDER BY v", &[])
                .unwrap()
        ),
        vec![10]
    );
    assert_eq!(
        ints(
            &db.query("SELECT v FROM lhs WHERE v < ALL(SELECT x FROM rhs) ORDER BY v", &[])
                .unwrap()
        ),
        vec![1]
    );
    assert_eq!(
        ints(
            &db.query("SELECT v FROM lhs WHERE v <> ALL(SELECT x FROM rhs) ORDER BY v", &[])
                .unwrap()
        ),
        vec![1, 5, 10]
    );

    // Empty subquery: ANY -> false (even for NULL lhs), ALL -> true (even for NULL lhs).
    assert_eq!(
        db.query("SELECT v FROM lhs WHERE v = ANY(SELECT x FROM empty_t)", &[])
            .unwrap()
            .len(),
        0
    );
    assert_eq!(
        db.query("SELECT v FROM lhs WHERE v < ALL(SELECT x FROM empty_t)", &[])
            .unwrap()
            .len(),
        4
    );

    // Three-valued NULL semantics with NULL in rhs.
    db.execute("INSERT INTO rhs VALUES (NULL)").unwrap();
    // v > ALL({3, 7, NULL}): 10 > 3 (T), 10 > 7 (T), 10 > NULL (NULL) => NULL (excluded).
    assert_eq!(
        db.query("SELECT v FROM lhs WHERE v > ALL(SELECT x FROM rhs)", &[])
            .unwrap()
            .len(),
        0
    );
    // 1 > ALL({3, 7, NULL}): 1 > 3 (F) => short-circuit FALSE!
    let res = db
        .query(
            "SELECT (1 > ALL(SELECT x FROM rhs)) IS FALSE, (10 > ALL(SELECT x FROM rhs)) IS NULL",
            &[],
        )
        .unwrap();
    assert_eq!(res[0].values, vec![Value::Boolean(true), Value::Boolean(true)]);
    // 5 > ANY({3, 7, NULL}): 5 > 3 (T) => TRUE!
    assert_eq!(
        ints(
            &db.query("SELECT v FROM lhs WHERE v > ANY(SELECT x FROM rhs) ORDER BY v", &[])
                .unwrap()
        ),
        vec![5, 10]
    );
}

#[test]
fn quantified_like_ilike_and_row_constructors() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE words (w TEXT)").unwrap();
    db.execute("INSERT INTO words VALUES ('Apple'), ('apricot'), ('banana'), ('cherry'), (NULL)")
        .unwrap();
    db.execute("CREATE TABLE pats (p TEXT)").unwrap();
    db.execute("INSERT INTO pats VALUES ('ap%'), ('ch%')").unwrap();

    // LIKE ANY / ILIKE ANY / NOT LIKE ALL / NOT ILIKE ALL (arrays & subqueries)
    let str_col = |rows: Vec<Tuple>| -> Vec<String> {
        rows.into_iter()
            .map(|r| match &r.values[0] {
                Value::String(s) => s.clone(),
                other => panic!("expected String, got {other:?}"),
            })
            .collect()
    };

    let got = str_col(
        db.query(
            "SELECT w FROM words WHERE w ILIKE ANY(ARRAY['ap%', 'ch%']) ORDER BY w",
            &[],
        )
        .unwrap(),
    );
    assert_eq!(got, vec!["Apple", "apricot", "cherry"]);

    let got_sub = str_col(
        db.query(
            "SELECT w FROM words WHERE w LIKE ANY(SELECT p FROM pats) ORDER BY w",
            &[],
        )
        .unwrap(),
    );
    assert_eq!(got_sub, vec!["apricot", "cherry"]);

    let got_not_all = str_col(
        db.query(
            "SELECT w FROM words WHERE w NOT LIKE ALL(ARRAY['ap%', 'ch%']) ORDER BY w",
            &[],
        )
        .unwrap(),
    );
    assert_eq!(got_not_all, vec!["Apple", "banana"]);

    let got_not_ilike_all = str_col(
        db.query(
            "SELECT w FROM words WHERE w NOT ILIKE ALL(SELECT p FROM pats) ORDER BY w",
            &[],
        )
        .unwrap(),
    );
    assert_eq!(got_not_ilike_all, vec!["banana"]);

    // Row constructors: (a, b) = ANY(SELECT x, y ...) and (a, b) <> ALL(...)
    db.execute("CREATE TABLE pairs (a INT, b INT)").unwrap();
    db.execute("INSERT INTO pairs VALUES (1, 10), (2, 20), (3, 30), (2, NULL)")
        .unwrap();
    db.execute("CREATE TABLE targets (x INT, y INT)").unwrap();
    db.execute("INSERT INTO targets VALUES (1, 10), (3, 30)").unwrap();

    let matched = db
        .query(
            "SELECT a, b FROM pairs WHERE (a, b) = ANY(SELECT x, y FROM targets) ORDER BY a",
            &[],
        )
        .unwrap();
    assert_eq!(
        matched.iter().map(|r| r.values.clone()).collect::<Vec<_>>(),
        vec![
            vec![Value::Int4(1), Value::Int4(10)],
            vec![Value::Int4(3), Value::Int4(30)],
        ]
    );

    let non_matched = db
        .query(
            "SELECT a FROM pairs WHERE (a, b) <> ALL(SELECT x, y FROM targets) ORDER BY a",
            &[],
        )
        .unwrap();
    // (2, NULL) <> (1, 10) is TRUE (2<>1 short-circuits!) and (2, NULL) <> (3, 30) is TRUE.
    assert_eq!(ints(&non_matched), vec![2, 2]);
}

// ---------------------------------------------------------------------------
// 6. Window FILTER + PG wire extended protocol verification
// ---------------------------------------------------------------------------

#[tokio::test]
async fn pg_wire_extended_protocol_forms_and_window_filter() {
    let client = pg_connect().await;
    client
        .batch_execute(
            "CREATE TABLE wf (id SERIAL PRIMARY KEY, grp INT, v INT); \
             INSERT INTO wf (grp, v) VALUES (1, 5), (1, 20), (2, 30); \
             CREATE TABLE w2 (id INT PRIMARY KEY, wid INT REFERENCES wf(id)); \
             INSERT INTO w2 VALUES (10, 1);",
        )
        .await
        .unwrap();

    // Aggregate window FILTER over extended protocol.
    let rows = client
        .query(
            "SELECT id, SUM(v::float8) FILTER (WHERE v > $1) OVER (ORDER BY id) FROM wf ORDER BY id",
            &[&10i32],
        )
        .await
        .unwrap();
    let got: Vec<(i32, Option<f64>)> = rows.iter().map(|r| (r.get(0), r.get(1))).collect();
    assert_eq!(got, vec![(1, None), (2, Some(20.0)), (3, Some(50.0))]);

    // Non-aggregate window FILTER returns SQLSTATE 0A000.
    let err = client
        .query("SELECT ROW_NUMBER() FILTER (WHERE v > 0) OVER () FROM wf", &[])
        .await
        .unwrap_err();
    assert_eq!(err.code().map(|c| c.code()), Some("0A000"));

    // Quantified > ANY with bound parameter over extended protocol.
    let qrows = client
        .query(
            "SELECT id FROM wf WHERE v > ANY(SELECT v FROM wf WHERE grp = $1) ORDER BY id",
            &[&1i32],
        )
        .await
        .unwrap();
    let qids: Vec<i32> = qrows.iter().map(|r| r.get(0)).collect();
    assert_eq!(qids, vec![2, 3]);

    // Aliased parenthesized join over extended protocol.
    let jrows = client
        .query(
            "SELECT j.wid, j.v FROM (wf JOIN w2 ON wf.id = w2.wid) AS j(fid, grp, v, wid, fk) WHERE j.v > $1",
            &[&1i32],
        )
        .await
        .unwrap();
    assert_eq!(jrows.len(), 1);
    assert_eq!(jrows[0].get::<_, i32>(0), 10);

    // UPDATE SET serial = DEFAULT over extended protocol.
    client
        .execute("UPDATE wf SET id = DEFAULT WHERE v = $1", &[&30i32])
        .await
        .unwrap();
    let new_id: i32 = client
        .query_one("SELECT id FROM wf WHERE v = 30", &[])
        .await
        .unwrap()
        .get(0);
    assert!(new_id >= 4);

    // Multi-table TRUNCATE RESTART IDENTITY CASCADE over extended protocol.
    client
        .execute("TRUNCATE wf RESTART IDENTITY CASCADE", &[])
        .await
        .unwrap();
    let cnt: i64 = client.query_one("SELECT COUNT(*) FROM w2", &[]).await.unwrap().get(0);
    assert_eq!(cnt, 0);
}

// ---------------------------------------------------------------------------
// TRUNCATE … RESTART IDENTITY belongs to its transaction
// ---------------------------------------------------------------------------

fn run(db: &EmbeddedDatabase, params: bool, sql: &str) {
    let done = if params {
        db.execute_params(sql, &[])
    } else {
        db.execute(sql)
    };
    done.unwrap_or_else(|error| panic!("{sql}: {error}"));
}

fn column(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    ints(&db.query(sql, &[]).unwrap_or_else(|error| panic!("{sql}: {error}")))
}

fn three_rows(db: &EmbeddedDatabase) {
    db.execute("CREATE TABLE ri (id SERIAL PRIMARY KEY, v TEXT)").unwrap();
    db.execute("INSERT INTO ri (v) VALUES ('a'), ('b'), ('c')").unwrap();
}

/// The keys of `ri` in order, by a scan, with the index and `COUNT(*)` agreeing.
fn keys(db: &EmbeddedDatabase) -> Vec<i64> {
    let keys = column(db, "SELECT id FROM ri ORDER BY id");
    assert_eq!(column(db, "SELECT COUNT(*) FROM ri"), vec![keys.len() as i64]);
    for key in &keys {
        assert_eq!(column(db, &format!("SELECT id FROM ri WHERE id = {key}")), vec![*key]);
    }
    keys
}

/// The restart was applied at once: after a ROLLBACK the next rows were stored over the
/// ones the rollback had kept, or refused with 23505.
#[test]
fn restart_identity_is_rolled_back_with_its_transaction() {
    for params in [false, true] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        three_rows(&db);
        run(&db, params, "BEGIN");
        run(&db, params, "TRUNCATE ri RESTART IDENTITY");
        run(&db, params, "ROLLBACK");
        run(&db, params, "INSERT INTO ri (v) VALUES ('d')");
        assert_eq!(keys(&db), vec![1, 2, 3, 4]);

        // Only up to the savepoint.
        run(&db, params, "BEGIN");
        run(&db, params, "SAVEPOINT s");
        run(&db, params, "TRUNCATE ri RESTART IDENTITY");
        run(&db, params, "ROLLBACK TO SAVEPOINT s");
        run(&db, params, "INSERT INTO ri (v) VALUES ('e')");
        run(&db, params, "COMMIT");
        assert_eq!(keys(&db), vec![1, 2, 3, 4, 5]);

        // With rows of its own: they are gone, and the ones before are not.
        run(&db, params, "BEGIN");
        run(&db, params, "TRUNCATE ri RESTART IDENTITY");
        run(&db, params, "INSERT INTO ri (v) VALUES ('x'), ('y')");
        assert_eq!(column(&db, "SELECT id FROM ri ORDER BY id"), vec![1, 2]);
        run(&db, params, "ROLLBACK");
        run(&db, params, "INSERT INTO ri (v) VALUES ('f')");
        let kept = keys(&db);
        assert_eq!(kept.len(), 6);
        assert_eq!(&kept[..5], &[1, 2, 3, 4, 5]);
        assert_eq!(
            db.query("SELECT v FROM ri ORDER BY id", &[])
                .unwrap()
                .iter()
                .map(|row| row.values[0].clone())
                .collect::<Vec<_>>(),
            ["a", "b", "c", "d", "e", "f"].map(|v| Value::String(v.to_string()))
        );
    }
}

/// A key that is given, in a table with no generated ones: each row took the storage
/// place of a row the rollback had kept, without an error.
#[test]
fn restart_identity_rolled_back_keeps_rows_with_given_keys() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE li (o INT, l INT, v TEXT, PRIMARY KEY (o, l))")
        .unwrap();
    for l in 1..=5 {
        db.execute(&format!("INSERT INTO li VALUES (1, {l}, 'old')")).unwrap();
    }
    db.execute("BEGIN").unwrap();
    db.execute("TRUNCATE li RESTART IDENTITY").unwrap();
    db.execute("ROLLBACK").unwrap();
    for l in 1..=3 {
        db.execute(&format!("INSERT INTO li VALUES (2, {l}, 'new')")).unwrap();
    }
    assert_eq!(column(&db, "SELECT COUNT(*) FROM li"), vec![8]);
    assert_eq!(
        column(&db, "SELECT l FROM li WHERE v = 'old' ORDER BY l"),
        vec![1, 2, 3, 4, 5]
    );
}

/// The numbering restarts for the transaction's own rows and goes on from them after
/// the commit; the storage's row ids never go back.
#[test]
fn restart_identity_numbers_the_rows_of_its_own_transaction() {
    for params in [false, true] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        three_rows(&db);
        let before = db.storage.row_counter_high_water("ri").unwrap();
        run(&db, params, "BEGIN");
        run(&db, params, "TRUNCATE ri RESTART IDENTITY");
        run(&db, params, "INSERT INTO ri (v) VALUES ('x'), ('y')");
        run(&db, params, "COMMIT");
        assert_eq!(keys(&db), vec![1, 2]);
        run(&db, params, "INSERT INTO ri (v) VALUES ('z')");
        assert_eq!(keys(&db), vec![1, 2, 3]);
        assert!(db.storage.row_counter_high_water("ri").unwrap() >= before + 3);

        // A restart after a savepoint, taken back: the one before it still holds.
        run(&db, params, "BEGIN");
        run(&db, params, "TRUNCATE ri RESTART IDENTITY");
        run(&db, params, "INSERT INTO ri (v) VALUES ('one')");
        run(&db, params, "SAVEPOINT s");
        run(&db, params, "TRUNCATE ri RESTART IDENTITY");
        run(&db, params, "INSERT INTO ri (v) VALUES ('gone')");
        assert_eq!(column(&db, "SELECT id FROM ri"), vec![1]);
        run(&db, params, "ROLLBACK TO SAVEPOINT s");
        run(&db, params, "INSERT INTO ri (v) VALUES ('two')");
        run(&db, params, "COMMIT");
        let kept = keys(&db);
        assert_eq!((kept.len(), kept[0]), (2, 1));
    }
}

/// What reads or moves the generator counts from the restart too.
#[test]
fn the_generator_of_a_restarted_table_answers_from_its_new_start() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    three_rows(&db);
    let returned = |v: &str| {
        let (_, rows) = db
            .execute_returning(&format!("INSERT INTO ri (v) VALUES ('{v}') RETURNING id"))
            .unwrap();
        ints(&rows)
    };
    db.execute("TRUNCATE ri RESTART IDENTITY").unwrap();
    assert_eq!(returned("a"), vec![1]);
    assert_eq!(column(&db, "SELECT nextval('ri_id_seq')"), vec![2]);
    assert_eq!(column(&db, "SELECT setval('ri_id_seq', 10)"), vec![10]);
    assert_eq!(returned("b"), vec![11]);
    // CONTINUE IDENTITY, the default, goes on.
    db.execute("TRUNCATE ri").unwrap();
    assert_eq!(returned("c"), vec![12]);
    // A key that is given moves the generated ones past it.
    db.execute("TRUNCATE ri RESTART IDENTITY").unwrap();
    db.execute("INSERT INTO ri (id, v) VALUES (20, 'd')").unwrap();
    assert_eq!(returned("e"), vec![21]);
    assert_eq!(keys(&db), vec![20, 21]);
}

#[test]
fn a_restarted_numbering_survives_a_reopen_and_a_rename() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        three_rows(&db);
        db.execute("TRUNCATE ri RESTART IDENTITY").unwrap();
        db.execute("INSERT INTO ri (v) VALUES ('x'), ('y')").unwrap();
    }
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute("INSERT INTO ri (v) VALUES ('z')").unwrap();
        assert_eq!(keys(&db), vec![1, 2, 3]);
        db.execute("ALTER TABLE ri RENAME TO renamed").unwrap();
        db.execute("INSERT INTO renamed (v) VALUES ('w')").unwrap();
        assert_eq!(column(&db, "SELECT id FROM renamed ORDER BY id"), vec![1, 2, 3, 4]);
        // The restart went along: a new table of the old name counts its own rows.
        db.execute("CREATE TABLE ri (id SERIAL PRIMARY KEY, v TEXT)").unwrap();
        db.execute("INSERT INTO ri (v) VALUES ('n1')").unwrap();
        assert_eq!(keys(&db), vec![1]);
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    db.execute("INSERT INTO renamed (v) VALUES ('v')").unwrap();
    assert_eq!(column(&db, "SELECT id FROM renamed ORDER BY id"), vec![1, 2, 3, 4, 5]);
    db.execute("INSERT INTO ri (v) VALUES ('n2')").unwrap();
    assert_eq!(keys(&db), vec![1, 2]);
}

/// A copy of the store as a crash at this moment would leave it.
fn crash_copy(db: &EmbeddedDatabase, path: &std::path::Path) {
    let raw = db.storage.db();
    rocksdb::checkpoint::Checkpoint::new(&raw)
        .unwrap()
        .create_checkpoint(path)
        .unwrap();
}

/// A table is restarted and renamed away, and one that takes its name is restarted at a
/// lower row id. The store must get the second start, not the higher first one: after a
/// crash the keys would begin at 1 again, and be refused.
#[test]
fn a_restart_under_a_name_used_before_is_stored_as_it_is() {
    const BASE: &str = "ri\0identity_base";
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("copy");
    {
        let db = EmbeddedDatabase::new(dir.path().join("db")).unwrap();
        three_rows(&db);
        for _ in 0..40 {
            db.execute("INSERT INTO ri (v) VALUES ('more')").unwrap();
        }
        db.execute("TRUNCATE ri RESTART IDENTITY").unwrap();
        db.execute("INSERT INTO ri (v) VALUES ('x')").unwrap();
        db.execute("ALTER TABLE ri RENAME TO ri_old").unwrap();
        three_rows(&db);
        db.execute("TRUNCATE ri RESTART IDENTITY").unwrap();
        db.execute("INSERT INTO ri (v) VALUES ('y'), ('z')").unwrap();
        assert_eq!(keys(&db), vec![1, 2]);

        let stored = db
            .storage
            .get(&format!("counter:{BASE}").into_bytes())
            .unwrap()
            .unwrap();
        let stored = u64::from_le_bytes(stored.try_into().unwrap());
        assert_eq!(Some(stored), db.storage.row_counter_high_water(BASE));
        crash_copy(&db, &copy);
    }
    let db = EmbeddedDatabase::new(&copy).unwrap();
    db.execute("INSERT INTO ri (v) VALUES ('after')").unwrap();
    let kept = keys(&db);
    assert_eq!((kept.len(), kept[0], kept[1]), (3, 1, 2));
}

/// A sequence that a default draws from is not transactional: it starts over at once,
/// and a rollback leaves it so. The rows the rollback keeps are not overwritten.
#[test]
fn restart_identity_of_a_named_sequence_takes_effect_at_once() {
    for params in [false, true] {
        let dir = tempfile::tempdir().unwrap();
        {
            let db = EmbeddedDatabase::new(dir.path()).unwrap();
            db.execute("CREATE SEQUENCE sq START 10").unwrap();
            db.execute("CREATE TABLE ns (id INT PRIMARY KEY DEFAULT nextval('sq'), v TEXT)")
                .unwrap();
            for v in ["a", "b"] {
                run(&db, params, &format!("INSERT INTO ns (v) VALUES ('{v}')"));
            }
            run(&db, params, "BEGIN");
            run(&db, params, "TRUNCATE ns RESTART IDENTITY");
            run(&db, params, "INSERT INTO ns (v) VALUES ('x')");
            assert_eq!(column(&db, "SELECT id FROM ns"), vec![10]);
            run(&db, params, "ROLLBACK");
            assert_eq!(column(&db, "SELECT id FROM ns ORDER BY id"), vec![10, 11]);
            assert!(
                db.execute("INSERT INTO ns (v) VALUES ('taken')").is_err(),
                "the sequence goes on from its restart, and 11 is taken"
            );
            run(&db, params, "INSERT INTO ns (v) VALUES ('c')");
            assert_eq!(
                column(&db, "SELECT COUNT(*) FROM ns WHERE v IN ('a', 'b', 'c')"),
                vec![3]
            );

            run(&db, params, "BEGIN");
            run(&db, params, "TRUNCATE ns RESTART IDENTITY");
            run(&db, params, "INSERT INTO ns (v) VALUES ('d')");
            run(&db, params, "COMMIT");
            run(&db, params, "INSERT INTO ns (v) VALUES ('e')");
            assert_eq!(column(&db, "SELECT id FROM ns ORDER BY id"), vec![10, 11]);
        }
        // A reopen may skip what was reserved, and gives nothing out twice.
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute("INSERT INTO ns (v) VALUES ('f')").unwrap();
        let kept = column(&db, "SELECT id FROM ns ORDER BY id");
        assert_eq!((kept.len(), kept[0], kept[1]), (3, 10, 11));
    }
}

/// What a restarted sequence gives out is stored first, also inside the transaction that
/// restarted it: after a crash it repeats nothing, however many values were drawn.
#[test]
fn a_restarted_sequence_repeats_no_value_after_a_crash() {
    let dir = tempfile::tempdir().unwrap();
    let copy = dir.path().join("copy");
    let mut served = 0;
    {
        let db = EmbeddedDatabase::new(dir.path().join("db")).unwrap();
        db.execute("CREATE SEQUENCE sq").unwrap();
        db.execute("CREATE TABLE ns (id INT PRIMARY KEY DEFAULT nextval('sq'), v TEXT)")
            .unwrap();
        db.execute("INSERT INTO ns (v) VALUES ('a')").unwrap();
        db.execute("BEGIN").unwrap();
        db.execute("TRUNCATE ns RESTART IDENTITY").unwrap();
        for _ in 0..600 {
            served = column(&db, "SELECT nextval('sq')")[0];
        }
        assert_eq!(served, 600);
        db.execute("COMMIT").unwrap();
        crash_copy(&db, &copy);
    }
    let db = EmbeddedDatabase::new(&copy).unwrap();
    assert!(column(&db, "SELECT nextval('sq')")[0] > served);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn restart_identity_is_rolled_back_over_the_wire() {
    let client = pg_connect().await;
    client
        .batch_execute("CREATE TABLE rw (id SERIAL PRIMARY KEY, v TEXT); INSERT INTO rw (v) VALUES ('a'), ('b')")
        .await
        .unwrap();
    for extended in [false, true] {
        for sql in ["BEGIN", "TRUNCATE rw RESTART IDENTITY", "ROLLBACK"] {
            if extended {
                client.execute(sql, &[]).await.unwrap();
            } else {
                client.batch_execute(sql).await.unwrap();
            }
        }
        client
            .execute("INSERT INTO rw (v) VALUES ($1)", &[&"next"])
            .await
            .unwrap();
    }
    let ids: Vec<i32> = client
        .query("SELECT id FROM rw ORDER BY id", &[])
        .await
        .unwrap()
        .iter()
        .map(|row| row.get(0))
        .collect();
    assert_eq!(ids, vec![1, 2, 3, 4]);
}

// ---------------------------------------------------------------------------
// 7. FETCH FIRST, and clauses that are refused instead of left out
// ---------------------------------------------------------------------------

/// Table `f`: `(1, 10), (2, 20), (3, 30), (4, 40)`.
const FOUR_ROWS: [&str; 2] = [
    "CREATE TABLE f (id INT PRIMARY KEY, v INT)",
    "INSERT INTO f VALUES (1, 10), (2, 20), (3, 30), (4, 40)",
];

/// Queries over [`FOUR_ROWS`] with a FETCH clause and their rows, as
/// PostgreSQL 18 answers them.
const FETCH_QUERIES: [(&str, &[i64]); 10] = [
    ("SELECT id FROM f ORDER BY id FETCH FIRST 2 ROWS ONLY", &[1, 2]),
    ("SELECT id FROM f ORDER BY id DESC FETCH NEXT ROW ONLY", &[4]),
    (
        "SELECT id FROM f ORDER BY id OFFSET 1 ROW FETCH NEXT 2 ROWS ONLY",
        &[2, 3],
    ),
    ("SELECT id FROM f WHERE id = 1 FETCH FIRST 0 ROWS ONLY", &[]),
    (
        "SELECT id FROM f WHERE id > 1 ORDER BY id FETCH FIRST '1' ROWS ONLY",
        &[2],
    ),
    (
        "SELECT id FROM (SELECT id FROM f ORDER BY id FETCH FIRST 3 ROWS ONLY) s ORDER BY id",
        &[1, 2, 3],
    ),
    (
        "WITH c AS (SELECT id FROM f ORDER BY v DESC FETCH FIRST 2 ROWS ONLY) SELECT id FROM c ORDER BY id",
        &[3, 4],
    ),
    (
        "(SELECT id FROM f ORDER BY id FETCH FIRST 1 ROW ONLY) UNION ALL \
         (SELECT id FROM f ORDER BY id DESC FETCH FIRST 1 ROW ONLY) ORDER BY 1",
        &[1, 4],
    ),
    (
        "SELECT id FROM f WHERE v = (SELECT max(v) FROM f FETCH FIRST 1 ROW ONLY)",
        &[4],
    ),
    ("SELECT id FROM f ORDER BY id FETCH FIRST 1 ROW ONLY FOR UPDATE", &[1]),
];

/// Statements over [`FOUR_ROWS`] with a clause that is not carried out, and
/// the SQLSTATE each is refused with.
const REFUSED: [(&str, &str); 15] = [
    ("SELECT id FROM f ORDER BY id FETCH FIRST 1 ROW WITH TIES", "0A000"),
    ("SELECT id FROM f ORDER BY id FETCH FIRST 50 PERCENT ROWS ONLY", "0A000"),
    ("SELECT id FROM f LIMIT 1 FETCH FIRST 2 ROWS ONLY", "42601"),
    ("SELECT TOP 2 id FROM f", "0A000"),
    ("SELECT id FROM f GROUP BY ALL", "0A000"),
    ("SELECT id FROM f QUALIFY row_number() OVER (ORDER BY id) = 1", "0A000"),
    ("SELECT id FROM f FOR JSON AUTO", "0A000"),
    ("SELECT id INTO f_copy FROM f UNION SELECT id FROM f", "0A000"),
    (
        "UPDATE f SET v = s.v FROM f AS s WHERE s.id = f.id AND s.id = 2",
        "0A000",
    ),
    ("UPDATE f SET v = 0 FROM other WHERE other.id = f.id", "0A000"),
    ("UPDATE f JOIN f AS s ON s.id = f.id SET v = 0", "0A000"),
    ("DELETE FROM f USING f AS s WHERE s.id = f.id AND s.id = 2", "0A000"),
    ("DELETE FROM f USING other WHERE other.id = f.id", "0A000"),
    ("DELETE FROM f JOIN f AS s ON s.id = f.id WHERE s.id = 2", "0A000"),
    ("DELETE FROM f USING f AS s WHERE s.id = f.id RETURNING f.id", "0A000"),
];

#[test]
fn fetch_first_limits_the_rows_embedded() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in FOUR_ROWS {
        db.execute(sql).unwrap();
    }
    for (sql, want) in FETCH_QUERIES {
        let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(ints(&rows), want, "query: {sql}");
        let rows = db.query_params(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(ints(&rows), want, "query_params: {sql}");
    }
    // The count as a parameter, and through SQL-level PREPARE.
    let sql = "SELECT id FROM f ORDER BY id FETCH FIRST $1 ROWS ONLY";
    let counts: [(i32, &[i64]); 3] = [(0, &[]), (1, &[1]), (3, &[1, 2, 3])];
    for (count, want) in counts {
        assert_eq!(ints(&db.query_params(sql, &[Value::Int4(count)]).unwrap()), want);
    }
    db.execute(&format!("PREPARE firsts AS {sql}")).unwrap();
    assert_eq!(ints(&db.query("EXECUTE firsts(3)", &[]).unwrap()), vec![1, 2, 3]);
    // What a query stores or changes goes by the same rows.
    db.execute("CREATE TABLE top2 AS SELECT id FROM f ORDER BY id DESC FETCH FIRST 2 ROWS ONLY")
        .unwrap();
    assert_eq!(
        ints(&db.query("SELECT id FROM top2 ORDER BY id", &[]).unwrap()),
        vec![3, 4]
    );
    let deleted = db
        .execute("DELETE FROM f WHERE id IN (SELECT id FROM f ORDER BY id FETCH FIRST 1 ROW ONLY)")
        .unwrap();
    assert_eq!(deleted, 1);
    assert_eq!(
        ints(&db.query("SELECT id FROM f ORDER BY id", &[]).unwrap()),
        vec![2, 3, 4]
    );
}

#[test]
fn a_clause_that_is_not_carried_out_is_refused_embedded() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in FOUR_ROWS {
        db.execute(sql).unwrap();
    }
    for (sql, code) in REFUSED {
        let runs: [heliosdb_nano::Result<u64>; 3] = [
            db.execute(sql),
            db.execute_params(sql, &[]),
            db.query(sql, &[]).map(|rows| rows.len() as u64),
        ];
        for (route, run) in ["execute", "execute_params", "query"].into_iter().zip(runs) {
            let err = run.err().unwrap_or_else(|| panic!("{route}: `{sql}` must be refused"));
            assert_eq!(err.raised_sqlstate(), Some(code), "{route}: {sql}: {err}");
        }
    }
    // Nothing was changed on the way.
    let rows = db.query("SELECT v FROM f ORDER BY id", &[]).unwrap();
    assert_eq!(ints(&rows), vec![10, 20, 30, 40]);
}

/// Queries over [`FOUR_ROWS`] with a clause that chooses no rows. It is read and
/// has no effect.
const WITHOUT_EFFECT: [&str; 3] = [
    "SELECT id FROM f SORT BY id",
    "SELECT id FROM f CLUSTER BY id",
    "SELECT id FROM f DISTRIBUTE BY id",
];

/// What an `UPDATE` can say about a conflict. Each of them is the plain
/// `UPDATE`: a conflict is an error and changes nothing.
const UPDATE_OR: [&str; 5] = ["ABORT", "IGNORE", "REPLACE", "FAIL", "ROLLBACK"];

#[test]
fn clauses_that_choose_no_rows_are_accepted_embedded() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in FOUR_ROWS {
        db.execute(sql).unwrap();
    }
    for sql in WITHOUT_EFFECT {
        let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
        let mut got = ints(&rows);
        got.sort_unstable();
        assert_eq!(got, vec![1, 2, 3, 4], "{sql}");
    }
    for (turn, or) in UPDATE_OR.into_iter().enumerate() {
        let sql = format!("UPDATE OR {or} f SET v = {turn} WHERE id = 1");
        assert_eq!(db.execute(&sql).unwrap_or_else(|e| panic!("{sql}: {e}")), 1);
        let sql = format!("UPDATE OR {or} f SET v = v + $1 WHERE id = $2");
        let params = [Value::Int4(1), Value::Int4(1)];
        assert_eq!(
            db.execute_params(&sql, &params)
                .unwrap_or_else(|e| panic!("{sql}: {e}")),
            1
        );
        let rows = db.query("SELECT v FROM f ORDER BY id", &[]).unwrap();
        assert_eq!(ints(&rows), vec![turn as i64 + 1, 20, 30, 40], "{sql}");

        let sql = format!("UPDATE OR {or} f SET id = 2 WHERE id = 1");
        assert!(db.execute(&sql).is_err(), "{sql}");
        assert!(db.execute_params(&sql, &[]).is_err(), "{sql}");
        let rows = db.query("SELECT id FROM f ORDER BY id", &[]).unwrap();
        assert_eq!(ints(&rows), vec![1, 2, 3, 4], "{sql}");
    }
}

#[tokio::test]
async fn pg_wire_clauses_that_choose_no_rows_are_accepted() {
    let client = pg_connect().await;
    for sql in FOUR_ROWS {
        client.batch_execute(sql).await.unwrap();
    }
    for sql in WITHOUT_EFFECT {
        let rows = client.query(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        assert_eq!(rows.len(), 4, "{sql}");
        client.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for or in UPDATE_OR {
        let sql = format!("UPDATE OR {or} f SET v = 11 WHERE id = 1");
        let changed = client.execute(sql.as_str(), &[]).await;
        assert_eq!(changed.unwrap_or_else(|e| panic!("{sql}: {e}")), 1);
        client
            .batch_execute(&sql)
            .await
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    // An ORDER BY alone leaves the rows of the WHERE.
    client
        .batch_execute("DELETE FROM f WHERE id < 3 ORDER BY id")
        .await
        .unwrap();
    let deleted = client
        .execute("DELETE FROM f WHERE id > $1 ORDER BY id", &[&3i32])
        .await;
    assert_eq!(deleted.unwrap(), 1);
    let rows = client.query("SELECT id FROM f", &[]).await.unwrap();
    let got: Vec<i32> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(got, vec![3]);
}

#[tokio::test]
async fn pg_wire_fetch_first_and_refused_clauses() {
    let client = pg_connect().await;
    for sql in FOUR_ROWS {
        client.batch_execute(sql).await.unwrap();
    }
    for (sql, want) in FETCH_QUERIES {
        // Extended protocol, then the simple one.
        let rows = client.query(sql, &[]).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let got: Vec<i64> = rows.iter().map(|r| i64::from(r.get::<_, i32>(0))).collect();
        assert_eq!(got, want, "extended: {sql}");
        let messages = client.simple_query(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
        let got: Vec<i64> = messages
            .iter()
            .filter_map(|m| match m {
                tokio_postgres::SimpleQueryMessage::Row(row) => Some(row.get(0).unwrap().parse().unwrap()),
                _ => None,
            })
            .collect();
        assert_eq!(got, want, "simple: {sql}");
    }
    let firsts = client
        .prepare_typed(
            "SELECT id FROM f ORDER BY id FETCH FIRST $1 ROWS ONLY",
            &[tokio_postgres::types::Type::INT8],
        )
        .await
        .unwrap();
    for count in [2i64, 1, 4] {
        assert_eq!(client.query(&firsts, &[&count]).await.unwrap().len() as i64, count);
    }

    let refused = REFUSED.into_iter().chain([
        ("DELETE FROM f WHERE id > 0 LIMIT 1", "42601"),
        ("DELETE FROM f ORDER BY id LIMIT 1", "42601"),
        ("UPDATE f SET v = 0 LIMIT 1", "42601"),
        ("UPDATE f SET v = 0 ORDER BY id LIMIT 1", "42601"),
    ]);
    for (sql, code) in refused {
        let simple = client.simple_query(sql).await.err();
        let extended = client.query(sql, &[]).await.err();
        for (protocol, err) in [("simple", simple), ("extended", extended)] {
            let err = err.unwrap_or_else(|| panic!("{protocol}: `{sql}` must be refused"));
            assert_eq!(err.code().map(|c| c.code()), Some(code), "{protocol}: {sql}: {err}");
        }
    }
    let rows = client.query("SELECT v FROM f ORDER BY id", &[]).await.unwrap();
    let got: Vec<i32> = rows.iter().map(|r| r.get(0)).collect();
    assert_eq!(got, vec![10, 20, 30, 40]);
}

// ---------------------------------------------------------------------------
// 8. Text in a literal is data, whatever it looks like
// ---------------------------------------------------------------------------

/// Literals and the text each one is.
const TEXTS: [(&str, &str); 10] = [
    ("'please select from the menu'", "please select from the menu"),
    ("'function is SECURITY DEFINER now'", "function is SECURITY DEFINER now"),
    ("E'José\\'s'", "José's"),
    ("'José 日本 🎉'", "José 日本 🎉"),
    // The characters of a text that was read with a wrong encoding elsewhere.
    ("'Ã©'", "Ã©"),
    ("$$a DECIMAL and b IS JSON$$", "a DECIMAL and b IS JSON"),
    ("$q$select from é$q$", "select from é"),
    (
        "'CREATE INDEX i ON t USING btree (a)'",
        "CREATE INDEX i ON t USING btree (a)",
    ),
    (
        "'CREATE SEQUENCE s START 5 INCREMENT 2;'",
        "CREATE SEQUENCE s START 5 INCREMENT 2;",
    ),
    (
        "'id INT GENERATED ALWAYS AS IDENTITY (START 5)'",
        "id INT GENERATED ALWAYS AS IDENTITY (START 5)",
    ),
];

/// One INSERT of all [`TEXTS`] into `s (id, t)`, numbered from 0.
fn insert_all_texts() -> String {
    let rows: Vec<String> = TEXTS
        .iter()
        .enumerate()
        .map(|(id, (literal, _))| format!("({id}, {literal})"))
        .collect();
    format!("INSERT INTO s VALUES {}", rows.join(", "))
}

/// Statements that define objects with such texts in them.
const TEXT_OBJECTS: [&str; 5] = [
    "CREATE TABLE d (id INT, a TEXT DEFAULT 'a STORAGE COLUMNAR b', b TEXT DEFAULT E'select from é')",
    "INSERT INTO d (id) VALUES (1)",
    "CREATE FUNCTION menu() RETURNS TEXT LANGUAGE sql AS $$ SELECT 'please select from the menu, é' $$",
    // A query without columns still works in a function's body.
    "CREATE FUNCTION any_d() RETURNS BOOLEAN LANGUAGE sql AS $$ SELECT EXISTS (SELECT FROM d WHERE id = 1) $$",
    "CREATE TABLE \"señal\" (id INT, año INT)",
];

#[test]
fn text_in_a_literal_is_not_changed_embedded() {
    let text = |rows: &[Tuple], column: usize| -> Vec<String> {
        rows.iter()
            .map(|row| match row.get(column).unwrap() {
                Value::String(s) => s.clone(),
                other => panic!("a text expected, got {other:?}"),
            })
            .collect()
    };
    let want: Vec<&str> = TEXTS.iter().map(|(_, want)| *want).collect();

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE s (id INT, t TEXT)").unwrap();
    db.execute(&insert_all_texts()).unwrap();
    assert_eq!(text(&db.query("SELECT t FROM s ORDER BY id", &[]).unwrap(), 0), want);
    db.execute("DELETE FROM s").unwrap();
    for (id, (literal, _)) in TEXTS.iter().enumerate() {
        db.execute_params(&format!("INSERT INTO s VALUES ({id}, {literal})"), &[])
            .unwrap_or_else(|e| panic!("{literal}: {e}"));
    }
    assert_eq!(text(&db.query("SELECT t FROM s ORDER BY id", &[]).unwrap(), 0), want);
    for (id, (literal, want)) in TEXTS.iter().enumerate() {
        let rows = db.query(&format!("SELECT {literal}"), &[]).unwrap();
        assert_eq!(text(&rows, 0), vec![*want], "SELECT {literal}");
        let rows = db.query(&format!("SELECT id FROM s WHERE t = {literal}"), &[]).unwrap();
        assert_eq!(ints(&rows), vec![id as i64], "WHERE t = {literal}");
    }

    for sql in TEXT_OBJECTS {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let rows = db.query("SELECT a, b, menu() FROM d", &[]).unwrap();
    assert_eq!(text(&rows, 0), vec!["a STORAGE COLUMNAR b"]);
    assert_eq!(text(&rows, 1), vec!["select from é"]);
    assert_eq!(text(&rows, 2), vec!["please select from the menu, é"]);
    let rows = db.query("SELECT any_d()", &[]).unwrap();
    assert_eq!(rows[0].get(0).unwrap(), &Value::Boolean(true));
    // A name with such letters is found in every spelling of it.
    db.execute("INSERT INTO señal (id, año) VALUES (1, 2026)").unwrap();
    let rows = db
        .query("SELECT \"año\" FROM \"señal\" WHERE año > 2000 AND 'año' = 'año'", &[])
        .unwrap();
    assert_eq!(ints(&rows), vec![2026]);
}

#[tokio::test]
async fn pg_wire_text_in_a_literal_is_not_changed() {
    let client = pg_connect().await;
    let want: Vec<&str> = TEXTS.iter().map(|(_, want)| *want).collect();
    client.batch_execute("CREATE TABLE s (id INT, t TEXT)").await.unwrap();
    // The simple protocol, then the extended one.
    for extended in [false, true] {
        client.batch_execute("DELETE FROM s").await.unwrap();
        if extended {
            client.execute(&insert_all_texts(), &[]).await.unwrap();
        } else {
            client.batch_execute(&insert_all_texts()).await.unwrap();
        }
        let rows = client.query("SELECT t FROM s ORDER BY id", &[]).await.unwrap();
        let got: Vec<String> = rows.iter().map(|r| r.get(0)).collect();
        assert_eq!(got, want, "extended: {extended}");
    }

    for sql in TEXT_OBJECTS {
        client.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let row = client
        .query_one("SELECT a, b, menu(), any_d() FROM d", &[])
        .await
        .unwrap();
    assert_eq!(row.get::<_, String>(0), "a STORAGE COLUMNAR b");
    assert_eq!(row.get::<_, String>(1), "select from é");
    assert_eq!(row.get::<_, String>(2), "please select from the menu, é");
    assert!(row.get::<_, bool>(3));
    // The shorthand itself still works, also with a comment in it.
    for sql in [
        "SELECT id FROM d WHERE EXISTS (SELECT FROM s)",
        "SELECT id FROM d WHERE EXISTS (SELECT /* nothing */ FROM s)",
    ] {
        assert_eq!(client.query(sql, &[]).await.unwrap().len(), 1, "{sql}");
    }
}

/// Routines that test for a row with the query without columns and name a
/// parameter, a variable or a record field in it.
const EMPTY_PROJECTION_ROUTINES: [&str; 6] = [
    "CREATE TABLE ep (id INT PRIMARY KEY, note TEXT)",
    "CREATE TABLE ep_log (id INT)",
    "CREATE FUNCTION ep_add(p_id INT) RETURNS INT LANGUAGE plpgsql AS $$ \
     DECLARE wanted INT := p_id; \
     BEGIN \
       IF NOT EXISTS (SELECT FROM ep WHERE id = p_id) THEN \
         INSERT INTO ep VALUES (p_id, 'added'); \
         RETURN 1; \
       END IF; \
       IF EXISTS (select from ep where id = wanted and note = 'added') THEN RETURN 2; END IF; \
       RETURN 3; \
     END $$",
    "CREATE FUNCTION ep_seen() RETURNS TRIGGER LANGUAGE plpgsql AS $$ \
     DECLARE k INT; \
     BEGIN \
       k := NEW.id; \
       IF NOT EXISTS (SELECT FROM ep_log WHERE id = k) THEN INSERT INTO ep_log VALUES (NEW.id); END IF; \
       RETURN NEW; \
     END $$",
    "CREATE TRIGGER ep_seen AFTER INSERT ON ep FOR EACH ROW EXECUTE FUNCTION ep_seen()",
    "DO $$ DECLARE k INT := 7; BEGIN \
       IF NOT EXISTS (SELECT FROM ep WHERE id = k) THEN INSERT INTO ep VALUES (k, 'done'); END IF; \
     END $$",
];

#[test]
fn a_query_without_columns_sees_the_variables_of_a_routine_embedded() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in EMPTY_PROJECTION_ROUTINES {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (id, want) in [(1, 1), (1, 2), (2, 1), (7, 3)] {
        let rows = db
            .query(&format!("SELECT ep_add({id})"), &[])
            .unwrap_or_else(|e| panic!("ep_add({id}): {e}"));
        assert_eq!(ints(&rows), [want], "ep_add({id})");
    }
    assert_eq!(
        ints(&db.query("SELECT id FROM ep ORDER BY id", &[]).unwrap()),
        [1, 2, 7]
    );
    assert_eq!(
        ints(&db.query("SELECT id FROM ep_log ORDER BY id", &[]).unwrap()),
        [1, 2, 7]
    );
}

#[tokio::test]
async fn pg_wire_a_query_without_columns_sees_the_variables_of_a_routine() {
    let client = pg_connect().await;
    for sql in EMPTY_PROJECTION_ROUTINES {
        client.batch_execute(sql).await.unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (id, want) in [(1, 1), (1, 2), (2, 1), (7, 3)] {
        let row = client
            .query_one(&format!("SELECT ep_add({id})"), &[])
            .await
            .unwrap_or_else(|e| panic!("ep_add({id}): {e}"));
        assert_eq!(row.get::<_, i32>(0), want, "ep_add({id})");
    }
    for table in ["ep", "ep_log"] {
        let rows = client
            .query(&format!("SELECT id FROM {table} ORDER BY id"), &[])
            .await
            .unwrap();
        let ids: Vec<i32> = rows.iter().map(|row| row.get(0)).collect();
        assert_eq!(ids, [1, 2, 7], "{table}");
    }
}
