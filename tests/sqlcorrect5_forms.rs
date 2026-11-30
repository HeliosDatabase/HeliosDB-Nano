#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Integration tests for SQL forms: multi-table TRUNCATE (IDENTITY/CASCADE/RESTRICT),
//! aliased parenthesized joins, named table-function arguments, UPDATE SET serial = DEFAULT,
//! quantified ANY/ALL forms (subqueries, LIKE/ILIKE, row constructors), and window FILTER.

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
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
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
        assert_ne!(row[0].values[0], row[0].values[1]);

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
