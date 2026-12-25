//! Statements through a partitioned table whose subqueries read tables
//! (answered once, before any partition is written), row-level security of a
//! partition read by name and through its table, and partition DDL run
//! concurrently (each statement that changes a table's partitions holds the
//! table's catalog lock while it checks and writes them).
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::items_after_statements
)]

use std::sync::Arc;

use heliosdb_nano::tenant::{IsolationMode, RLSCommand, TenantContext};
use heliosdb_nano::{EmbeddedDatabase, Value};

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(i) => i64::from(*i),
        Value::Int4(i) => i64::from(*i),
        Value::Int8(i) => *i,
        other => panic!("not an integer: {other:?}"),
    }
}

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect()
}

fn rows_of(db: &EmbeddedDatabase, table: &str) -> Vec<String> {
    db.query(&format!("SELECT id, v FROM {table} ORDER BY id"), &[])
        .unwrap()
        .iter()
        .map(|r| format!("{}:{:?}", int(&r.values[0]), r.values[1]))
        .collect()
}

/// `q` partitioned by RANGE (id) with `q_1` = [0, 10), `q_2` = [10, 20),
/// `q_3` = [20, 200); `q_plain` an ordinary table; `r` a third table. `q` and
/// `q_plain` hold (1,'a'), (2,'b'), (11,'c'), (12,'d').
fn tables() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE q (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE q_1 PARTITION OF q FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE q_2 PARTITION OF q FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("CREATE TABLE q_3 PARTITION OF q FOR VALUES FROM (20) TO (200)")
        .unwrap();
    db.execute("CREATE TABLE q_plain (id INT NOT NULL, v TEXT)").unwrap();
    db.execute("CREATE TABLE r (id INT NOT NULL, w TEXT)").unwrap();
    db.execute("INSERT INTO r VALUES (1, 'r1'), (12, 'r12')").unwrap();
    for t in ["q", "q_plain"] {
        db.execute(&format!(
            "INSERT INTO {t} VALUES (1, 'a'), (2, 'b'), (11, 'c'), (12, 'd')"
        ))
        .unwrap();
    }
    db
}

/// `template` with `{t}` run on the partitioned and on the ordinary table:
/// the same count and the same rows left.
fn same_effect(db: &EmbeddedDatabase, template: &str) {
    let plain = db.execute(&template.replace("{t}", "q_plain"));
    let part = db.execute(&template.replace("{t}", "q"));
    assert_eq!(
        (part.as_ref().ok().copied(), rows_of(db, "q")),
        (plain.as_ref().ok().copied(), rows_of(db, "q_plain")),
        "{template}: partitioned ({part:?}) and ordinary ({plain:?}) tables disagree"
    );
}

#[test]
fn subqueries_in_set_and_returning_are_answered_once() {
    let db = tables();
    same_effect(&db, "UPDATE {t} SET v = (SELECT max(v) FROM {t}) WHERE id > 1");
    same_effect(
        &db,
        "UPDATE {t} SET id = id + (SELECT count(*) FROM {t} WHERE id < 10) WHERE id IN (2, 12)",
    );
    same_effect(
        &db,
        "DELETE FROM {t} WHERE id NOT IN (SELECT id FROM {t} ORDER BY id DESC LIMIT 3)",
    );
    // with parameters, on the parameter family
    for t in ["q", "q_plain"] {
        db.execute_params(
            &format!("UPDATE {t} SET v = $1 WHERE id IN (SELECT id FROM {t} WHERE id > $2 ORDER BY id LIMIT 1)"),
            &[Value::String("p".into()), Value::Int4(5)],
        )
        .unwrap();
    }
    assert_eq!(rows_of(&db, "q"), rows_of(&db, "q_plain"));
    let (n, returned) = db
        .execute_params_returning(
            "DELETE FROM q WHERE id IN (SELECT id FROM q ORDER BY id LIMIT 2) RETURNING id",
            &[],
        )
        .unwrap();
    assert_eq!(n, 2);
    assert_eq!(returned.len(), 2);
}

#[test]
fn a_statement_in_a_transaction_sees_the_table_as_it_was_before_it() {
    let db = tables();
    db.execute("BEGIN").unwrap();
    db.execute("INSERT INTO q VALUES (3, 'e')").unwrap();
    db.execute("INSERT INTO q_plain VALUES (3, 'e')").unwrap();
    same_effect(
        &db,
        "DELETE FROM {t} WHERE id IN (SELECT id FROM {t} ORDER BY id LIMIT 3)",
    );
    db.execute("ROLLBACK").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM q ORDER BY id"), vec![1, 2, 11, 12]);
}

#[test]
fn a_correlated_subquery_over_another_table_still_runs_per_row() {
    let db = tables();
    same_effect(
        &db,
        "UPDATE {t} SET v = (SELECT r.w FROM r WHERE r.id = {t}.id) WHERE EXISTS (SELECT 1 FROM r WHERE r.id = {t}.id)",
    );
    same_effect(
        &db,
        "DELETE FROM {t} WHERE NOT EXISTS (SELECT 1 FROM r WHERE r.id = {t}.id)",
    );
}

#[test]
fn a_correlated_subquery_over_the_table_being_changed_is_refused() {
    let db = tables();
    for sql in [
        "UPDATE q SET v = 'z' WHERE id = (SELECT max(o.id) FROM q AS o WHERE o.v = q.v)",
        "DELETE FROM q WHERE EXISTS (SELECT 1 FROM q_2 AS o WHERE o.id = q.id + 10)",
        "UPDATE q SET v = (SELECT max(o.v) FROM q AS o WHERE o.id < q.id)",
    ] {
        let err = db.execute(sql).expect_err(sql).to_string();
        assert!(err.contains("partitioning feature not supported"), "{sql}: {err}");
    }
    assert_eq!(rows_of(&db, "q"), rows_of(&db, "q_plain"), "nothing was changed");
}

#[test]
fn an_insert_whose_values_read_the_table_sees_it_as_it_was() {
    let db = tables();
    db.execute("INSERT INTO q VALUES ((SELECT max(id) FROM q) + 1, 'n'), ((SELECT max(id) FROM q) + 10, 'm')")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM q ORDER BY id"), vec![1, 2, 11, 12, 13, 22]);
    assert_eq!(ints(&db, "SELECT id FROM q_2 ORDER BY id"), vec![11, 12, 13]);
    assert_eq!(ints(&db, "SELECT id FROM q_3"), vec![22]);
}

fn with_tenant(db: &EmbeddedDatabase, name: &str) {
    let tenant = db
        .tenant_manager
        .register_tenant(name.to_string(), IsolationMode::SharedSchema);
    db.tenant_manager.set_current_context(TenantContext {
        tenant_id: tenant.id,
        user_id: "bob".to_string(),
        roles: vec!["member".to_string()],
        isolation_mode: IsolationMode::SharedSchema,
    });
}

fn policy(db: &EmbeddedDatabase, table: &str, using: &str) {
    db.tenant_manager.create_rls_policy(
        table.to_string(),
        format!("p_{table}"),
        format!("{table}: {using}"),
        RLSCommand::All,
        using.to_string(),
        None,
    );
}

#[test]
fn each_read_is_under_the_policies_of_the_table_it_names() {
    let db = tables();
    with_tenant(&db, "partition-rls-named");
    policy(&db, "q", "id > 1");
    policy(&db, "q_1", "v = 'a'");
    // through the partitioned table: its policy, in every partition; the
    // partition's own policy does not apply
    let through = ints(&db, "SELECT id FROM q ORDER BY id");
    let pruned = ints(&db, "SELECT id FROM q WHERE id < 10 ORDER BY id");
    // by name: the partition's own policy
    let named = ints(&db, "SELECT id FROM q_1 ORDER BY id");
    // a partition without a policy of its own, by name
    let other = ints(&db, "SELECT id FROM q_2 ORDER BY id");
    let joined = ints(
        &db,
        "SELECT a.id FROM q_1 AS a JOIN q AS b ON a.id = b.id ORDER BY a.id",
    );
    db.tenant_manager.clear_current_context();
    assert_eq!(through, vec![2, 11, 12]);
    assert_eq!(pruned, vec![2]);
    assert_eq!(named, vec![1]);
    assert_eq!(other, vec![11, 12]);
    assert_eq!(joined, Vec::<i64>::new(), "q_1 gives 1, q gives 2, 11, 12");
}

fn run_threads<T: Send + 'static>(n: usize, body: impl Fn(usize) -> T + Send + Sync + 'static) -> Vec<T> {
    let body = Arc::new(body);
    let threads: Vec<_> = (0..n)
        .map(|i| {
            let body = Arc::clone(&body);
            std::thread::Builder::new()
                .stack_size(16 * 1024 * 1024)
                .spawn(move || body(i))
                .unwrap()
        })
        .collect();
    threads.into_iter().map(|t| t.join().unwrap()).collect()
}

#[test]
fn partitions_detached_and_created_concurrently_are_all_accounted_for() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE c (id INT NOT NULL) PARTITION BY RANGE (id)")
        .unwrap();
    for n in 0..16 {
        db.execute(&format!(
            "CREATE TABLE c_{n} PARTITION OF c FOR VALUES FROM ({}) TO ({})",
            n * 10,
            n * 10 + 10
        ))
        .unwrap();
    }
    let worker = Arc::clone(&db);
    run_threads(8, move |i| {
        for j in 0..2 {
            let n = i * 2 + j;
            worker
                .execute(&format!("ALTER TABLE c DETACH PARTITION c_{n}"))
                .unwrap_or_else(|e| panic!("detach c_{n}: {e}"));
            let m = 16 + n;
            worker
                .execute(&format!(
                    "CREATE TABLE c_{m} PARTITION OF c FOR VALUES FROM ({}) TO ({})",
                    m * 10,
                    m * 10 + 10
                ))
                .unwrap_or_else(|e| panic!("create c_{m}: {e}"));
        }
    });
    for n in 0..16 {
        assert!(
            db.execute(&format!("INSERT INTO c VALUES ({})", n * 10)).is_err(),
            "c_{n} was detached"
        );
    }
    for m in 16..32 {
        db.execute(&format!("INSERT INTO c VALUES ({})", m * 10))
            .unwrap_or_else(|e| panic!("c_{m} is not a partition: {e}"));
    }
    assert_eq!(ints(&db, "SELECT count(*) FROM c"), vec![16]);
}

#[test]
fn partitions_dropped_and_created_concurrently_are_all_accounted_for() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE d (id INT NOT NULL) PARTITION BY RANGE (id)")
        .unwrap();
    for n in 0..8 {
        db.execute(&format!(
            "CREATE TABLE d_{n} PARTITION OF d FOR VALUES FROM ({}) TO ({})",
            n * 10,
            n * 10 + 10
        ))
        .unwrap();
    }
    let worker = Arc::clone(&db);
    run_threads(8, move |i| {
        worker
            .execute(&format!("DROP TABLE d_{i}"))
            .unwrap_or_else(|e| panic!("drop d_{i}: {e}"));
        let m = 8 + i;
        worker
            .execute(&format!(
                "CREATE TABLE d_{m} PARTITION OF d FOR VALUES FROM ({}) TO ({})",
                m * 10,
                m * 10 + 10
            ))
            .unwrap_or_else(|e| panic!("create d_{m}: {e}"));
    });
    for m in 8..16 {
        db.execute(&format!("INSERT INTO d VALUES ({})", m * 10))
            .unwrap_or_else(|e| panic!("d_{m} is not a partition: {e}"));
    }
    assert_eq!(ints(&db, "SELECT count(*) FROM d"), vec![8]);
}

#[test]
fn overlapping_partitions_attached_or_created_concurrently_are_refused() {
    for round in 0..4 {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE o (id INT NOT NULL) PARTITION BY RANGE (id)")
            .unwrap();
        for i in 0..2 {
            db.execute(&format!("CREATE TABLE a_{i} (id INT NOT NULL)")).unwrap();
        }
        let worker = Arc::clone(&db);
        let done = run_threads(4, move |i| {
            let sql = if i < 2 {
                format!("ALTER TABLE o ATTACH PARTITION a_{i} FOR VALUES FROM (0) TO (100)")
            } else {
                format!("CREATE TABLE o_{i} PARTITION OF o FOR VALUES FROM (50) TO (150)")
            };
            worker.execute(&sql).is_ok()
        });
        let succeeded = done.iter().filter(|ok| **ok).count();
        assert_eq!(succeeded, 1, "round {round}: {done:?}");
    }
}

// ---------------------------------------------------------------------
// Statements that wait for a transaction
// ---------------------------------------------------------------------

fn run_all(db: &EmbeddedDatabase, statements: &[&str]) {
    for sql in statements {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

/// `waiting`, begun while a transaction with `open` is under way, has to wait until `end`
/// ends that. What it then gave.
fn waits_for(db: &EmbeddedDatabase, open: &[&str], end: &str, waiting: &str) -> heliosdb_nano::Result<u64> {
    waits_after(db, open, end, &[], waiting)
}

/// [`waits_for`], with `before` in the session that waits.
fn waits_after(
    db: &EmbeddedDatabase,
    open: &[&str],
    end: &str,
    before: &[&str],
    waiting: &str,
) -> heliosdb_nano::Result<u64> {
    use heliosdb_nano::session::IsolationLevel::ReadCommitted;
    let holder = db.create_session("holder", ReadCommitted).unwrap();
    let waiter = db.create_session("waiter", ReadCommitted).unwrap();
    for sql in std::iter::once(&"BEGIN").chain(open) {
        db.execute_for_session(holder, sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for sql in before {
        db.execute_for_session(waiter, sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    std::thread::scope(|scope| {
        let (begins, begun) = std::sync::mpsc::channel();
        let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024);
        let answer = thread
            .spawn_scoped(scope, move || {
                begins.send(()).unwrap();
                db.execute_for_session(waiter, waiting)
            })
            .unwrap();
        begun.recv().unwrap();
        std::thread::sleep(std::time::Duration::from_millis(400));
        assert!(!answer.is_finished(), "{waiting} did not wait: {:?}", answer.join());
        db.execute_for_session(holder, end)
            .unwrap_or_else(|e| panic!("{end}: {e}"));
        answer.join().unwrap()
    })
}

/// `w`, by RANGE of `k` in `w0` = [0, 10) and `w1` = [10, 20); `wv` by VECTOR in two clusters.
fn waited_for() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE w (id INT, k INT, n INT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
            "CREATE TABLE w0 PARTITION OF w FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE w1 PARTITION OF w FOR VALUES FROM (10) TO (20)",
            "INSERT INTO w VALUES (1, 1, 0), (2, 2, 0), (3, 11, 0)",
            "CREATE TABLE wv (id INT PRIMARY KEY, n INT, emb VECTOR(2)) \
             PARTITION BY VECTOR (emb USING l2, CLUSTERS 2)",
            "INSERT INTO wv VALUES (1, 0, '[0,0]'), (2, 0, '[0,1]'), (3, 0, '[9,9]'), (4, 0, '[9,8]')",
        ],
    );
    db
}

#[test]
fn a_change_of_the_key_in_place_is_waited_for() {
    for (change, waiting, count) in [
        ("UPDATE w SET k = 5 WHERE id = 1", "DELETE FROM w WHERE id = 1", 1),
        ("UPDATE w SET k = 5 WHERE id = 1", "UPDATE w SET n = n + 1", 3),
        (
            "UPDATE wv SET emb = '[0,0.5]' WHERE id = 1",
            "DELETE FROM wv WHERE id = 1",
            1,
        ),
        (
            "UPDATE wv SET emb = '[0,0]' WHERE id = 1",
            "UPDATE wv SET n = 7 WHERE id = 1",
            1,
        ),
    ] {
        for end in ["ROLLBACK", "COMMIT"] {
            let db = waited_for();
            let done = waits_for(&db, &[change], end, waiting);
            assert_eq!(done.unwrap(), count, "{waiting} after {change}, {end}");
        }
    }
}

#[test]
fn a_row_that_left_the_partition_is_not_passed_over() {
    let move_w = "UPDATE w SET k = 5 WHERE id = 3";
    let move_wv = "UPDATE wv SET emb = '[0,0.5]' WHERE id = 3";
    let db = waited_for();
    for (change, waiting) in [
        (move_w, "UPDATE w SET n = n + 1"),
        (move_wv, "DELETE FROM wv WHERE id = 3"),
    ] {
        let e = waits_after(&db, &[change], "COMMIT", &["BEGIN"], waiting).unwrap_err();
        assert!(e.is_retryable(), "{waiting}: {e}");
        assert!(e.to_string().contains("moved to another partition"), "{waiting}: {e}");
    }
    assert_eq!(ints(&db, "SELECT n FROM w ORDER BY id"), vec![0, 0, 0]);
    assert_eq!(ints(&db, "SELECT count(*) FROM wv"), vec![4]);
    // Outside a transaction the statement is run again.
    let db = waited_for();
    let done = waits_for(&db, &[move_w], "COMMIT", "UPDATE w SET n = n + 1");
    assert_eq!(done.unwrap(), 3);
    assert_eq!(ints(&db, "SELECT n FROM w ORDER BY id"), vec![1, 1, 1]);
    let done = waits_for(&db, &[move_wv], "COMMIT", "DELETE FROM wv WHERE id = 3");
    assert_eq!(done.unwrap(), 1);
    assert_eq!(ints(&db, "SELECT id FROM wv ORDER BY id"), vec![1, 2, 4]);
    // The one that moved it goes on with it, and a row that is gone is passed over.
    let done = waits_for(
        &db,
        &["UPDATE w SET k = 15 WHERE id = 1", "DELETE FROM w WHERE id = 2"],
        "ROLLBACK",
        "UPDATE w SET n = n + 1",
    );
    assert_eq!(done.unwrap(), 3);
    let done = waits_for(&db, &["DELETE FROM w WHERE id = 2"], "COMMIT", "UPDATE w SET n = n + 1");
    assert_eq!(done.unwrap(), 2);
}

/// Each transaction of a session tells the readers about the rows it moves.
#[test]
fn readers_see_every_row_once_while_one_session_moves_them() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT, v INT) PARTITION BY RANGE (v)")
        .unwrap();
    for n in 0..4 {
        db.execute(&format!(
            "CREATE TABLE t_{n} PARTITION OF t FOR VALUES FROM ({}) TO ({})",
            n * 10,
            n * 10 + 10
        ))
        .unwrap();
    }
    db.execute("INSERT INTO t SELECT g, g % 40 FROM generate_series(1, 300) g")
        .unwrap();
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024);
        let mover = thread
            .spawn_scoped(scope, || {
                let session = db
                    .create_session("mover", heliosdb_nano::session::IsolationLevel::ReadCommitted)
                    .unwrap();
                let mut step = 0;
                while !done.load(Ordering::SeqCst) {
                    step += 1;
                    let update = format!("UPDATE t SET v = {} WHERE id = {}", step * 17 % 40, step * 7 % 300 + 1);
                    for sql in ["BEGIN", update.as_str(), "COMMIT"] {
                        db.execute_for_session(session, sql)
                            .unwrap_or_else(|e| panic!("{sql}: {e}"));
                    }
                }
                step
            })
            .unwrap();
        let expected: Vec<i64> = (1..=300).collect();
        let until = std::time::Instant::now() + std::time::Duration::from_secs(4);
        let mut wrong = 0;
        while std::time::Instant::now() < until {
            let mut ids = ints(&db, "SELECT id FROM t");
            ids.sort_unstable();
            wrong += usize::from(ids != expected);
        }
        done.store(true, Ordering::SeqCst);
        assert!(mover.join().unwrap() > 10);
        assert_eq!(wrong, 0);
    });
}

/// What the functions of a query wrote cannot be taken back when only the query is repeated.
#[test]
fn a_function_a_query_calls_writes_once() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE m (id INT, k INT) PARTITION BY RANGE (k)",
            "CREATE TABLE m0 PARTITION OF m FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE m1 PARTITION OF m FOR VALUES FROM (10) TO (20)",
            "INSERT INTO m SELECT g, g FROM generate_series(0, 19) g",
            "CREATE TABLE l (x INT)",
            "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE sql AS 'INSERT INTO l VALUES ($1) RETURNING x'",
        ],
    );
    use heliosdb_nano::session::IsolationLevel::ReadCommitted;
    let reader = db.create_session("reader", ReadCommitted).unwrap();
    std::thread::scope(|scope| {
        let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024);
        let read = thread
            .spawn_scoped(scope, || {
                db.execute_for_session(reader, "BEGIN").unwrap();
                let sql = "SELECT count(f(id)), count(pg_sleep(0.05)) FROM m";
                let rows = db.query_params_for_session(reader, sql, &[]).unwrap();
                db.execute_for_session(reader, "COMMIT").unwrap();
                int(&rows[0].values[0])
            })
            .unwrap();
        while !read.is_finished() {
            db.execute("UPDATE m SET k = 19 - k WHERE id = 3").unwrap();
            std::thread::sleep(std::time::Duration::from_millis(50));
        }
        assert_eq!(read.join().unwrap(), 20);
    });
    assert_eq!(ints(&db, "SELECT count(*) FROM l"), vec![20]);
    assert_eq!(ints(&db, "SELECT count(DISTINCT x) FROM l"), vec![20]);
}

/// Nor what they wrote when a subquery calls them, or `FROM`: for each row, once.
#[test]
fn a_function_a_subquery_calls_writes_once() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE m (id INT, k INT) PARTITION BY RANGE (k)",
            "CREATE TABLE m0 PARTITION OF m FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE m1 PARTITION OF m FOR VALUES FROM (10) TO (20)",
            "INSERT INTO m SELECT g, g FROM generate_series(0, 19) g",
            "CREATE TABLE l (x INT)",
            "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE sql AS 'INSERT INTO l VALUES ($1) RETURNING x'",
        ],
    );
    use heliosdb_nano::session::IsolationLevel::ReadCommitted;
    let reader = db.create_session("reader", ReadCommitted).unwrap();
    for sql in [
        "SELECT count(z), count(s) FROM (SELECT (SELECT f(m.id)) AS z, pg_sleep(0.05) AS s FROM m) q",
        "SELECT count(*), count(pg_sleep(0.05)) FROM m WHERE EXISTS (SELECT f(m.id))",
        "SELECT count(v), count(pg_sleep(0.05)) FROM m, LATERAL f(m.id) AS x(v)",
    ] {
        for in_a_block in [false, true] {
            run_all(&db, &["DELETE FROM l"]);
            std::thread::scope(|scope| {
                let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024);
                let read = thread
                    .spawn_scoped(scope, || {
                        if !in_a_block {
                            return ints(&db, sql)[0];
                        }
                        db.execute_for_session(reader, "BEGIN").unwrap();
                        let rows = db.query_params_for_session(reader, sql, &[]).unwrap();
                        db.execute_for_session(reader, "COMMIT").unwrap();
                        int(&rows[0].values[0])
                    })
                    .unwrap();
                while !read.is_finished() {
                    db.execute("UPDATE m SET k = 19 - k WHERE id = 3").unwrap();
                    std::thread::sleep(std::time::Duration::from_millis(50));
                }
                assert_eq!(read.join().unwrap(), 20, "{sql}, in a block: {in_a_block}");
            });
            let written = ints(&db, "SELECT count(*) FROM l UNION ALL SELECT count(DISTINCT x) FROM l");
            assert_eq!(written, vec![20, 20], "{sql}, in a block: {in_a_block}");
        }
    }
}

/// What a function reads is its own affair: rows that move between two of its calls are no
/// reason to refuse the query after the functions have written.
#[test]
fn a_function_that_reads_the_table_of_the_query_does_not_stop_it() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE m (id INT, k INT) PARTITION BY RANGE (k)",
            "CREATE TABLE m0 PARTITION OF m FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE m1 PARTITION OF m FOR VALUES FROM (10) TO (20)",
            "INSERT INTO m SELECT g, g FROM generate_series(0, 19) g",
            "CREATE TABLE l (x INT)",
            "CREATE FUNCTION f(x INT) RETURNS INT LANGUAGE sql AS 'INSERT INTO l VALUES ($1) RETURNING x'",
            "CREATE FUNCTION g(x INT) RETURNS BIGINT LANGUAGE sql STABLE AS 'SELECT count(*) FROM m'",
            "CREATE FUNCTION h(x INT) RETURNS BIGINT LANGUAGE plpgsql AS \
             $$ DECLARE n BIGINT; BEGIN SELECT count(*) INTO n FROM m; INSERT INTO l VALUES (x); RETURN n; END $$",
        ],
    );
    for sql in [
        "SELECT count(f(id)), min(g(id)), max(g(id)), count(pg_sleep(0.05)) FROM m",
        "SELECT min(h(id)), count(pg_sleep(0.05)) FROM m",
    ] {
        run_all(&db, &["DELETE FROM l"]);
        std::thread::scope(|scope| {
            let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024);
            let read = thread.spawn_scoped(scope, || db.query(sql, &[])).unwrap();
            while !read.is_finished() {
                db.execute("UPDATE m SET k = 19 - k WHERE id = 3").unwrap();
                std::thread::sleep(std::time::Duration::from_millis(20));
            }
            let rows = read.join().unwrap().unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert!(rows[0].values.iter().all(|v| int(v) == 20), "{sql}: {:?}", rows[0]);
        });
        let written = ints(&db, "SELECT count(*) FROM l UNION ALL SELECT count(DISTINCT x) FROM l");
        assert_eq!(written, vec![20, 20], "{sql}");
    }
}

/// Of a join under a `LIMIT` only the rows it needs are made, also when a function is called.
#[test]
fn a_limit_stops_a_join_whose_rows_go_to_a_function() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE m (id INT, one INT) PARTITION BY RANGE (id)",
            "CREATE TABLE m0 PARTITION OF m FOR VALUES FROM (0) TO (1000)",
            "CREATE TABLE m1 PARTITION OF m FOR VALUES FROM (1000) TO (2000)",
            "INSERT INTO m SELECT g, 1 FROM generate_series(0, 1999) g",
            "CREATE TABLE t (id INT, one INT)",
            "INSERT INTO t SELECT g, 1 FROM generate_series(0, 1999) g",
            "CREATE FUNCTION plain(x INT) RETURNS INT LANGUAGE sql AS 'SELECT $1 + 1'",
        ],
    );
    let time = |sql: &str| {
        let begun = std::time::Instant::now();
        let rows = ints(&db, sql);
        (rows.len(), begun.elapsed())
    };
    let (_, all) = time("SELECT count(*) FROM m CROSS JOIN t WHERE m.id + t.id >= 0");
    for sql in [
        "SELECT plain(m.id) FROM m CROSS JOIN t LIMIT 1",
        "SELECT plain(m.id) FROM m JOIN t ON m.id + t.id >= 0 LIMIT 1",
        "SELECT plain(m.id) FROM m JOIN t ON t.one = m.one LIMIT 1",
    ] {
        let (rows, first) = time(sql);
        assert_eq!(rows, 1, "{sql}");
        assert!(first * 4 < all, "{sql}: {first:?}, all rows: {all:?}");
    }
    // More rows than are kept, and none twice.
    let sql = "SELECT count(plain(m.id)) FROM m JOIN t ON t.one = m.one WHERE t.id < 6";
    assert_eq!(ints(&db, sql), vec![12_000]);
}

/// That a function is called once is no reason to read all rows for the few it is called for.
#[test]
fn a_query_that_calls_a_function_uses_the_indexes() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE big (id INT PRIMARY KEY, g INT, pad TEXT) PARTITION BY RANGE (id)",
            "CREATE TABLE big0 PARTITION OF big FOR VALUES FROM (0) TO (15000)",
            "CREATE TABLE big1 PARTITION OF big FOR VALUES FROM (15000) TO (30000)",
            "INSERT INTO big SELECT x, x, 'some more bytes' FROM generate_series(0, 29999) x",
            "CREATE INDEX big_g ON big (g)",
            "CREATE FUNCTION plain(x INT) RETURNS INT LANGUAGE sql AS 'SELECT $1 + 1'",
            "CREATE SCHEMA app",
            "CREATE FUNCTION app.steady(x INT) RETURNS INT LANGUAGE sql STABLE AS 'SELECT $1 + 1'",
            "CREATE VIEW seen AS SELECT id, plain(id) AS next FROM big",
        ],
    );
    use heliosdb_nano::session::IsolationLevel::ReadCommitted;
    let session = db.create_session("reader", ReadCommitted).unwrap();
    db.execute_for_session(session, "BEGIN").unwrap();
    let of = |sql: &str, in_a_block: bool| {
        let rows = if in_a_block {
            db.query_params_for_session(session, sql, &[])
        } else {
            db.query(sql, &[])
        };
        int(&rows.unwrap_or_else(|e| panic!("{sql}: {e}"))[0].values[0])
    };
    // The fastest of some, each next to the other: the host may be busy.
    let fastest = |sql: &str, in_a_block: bool| {
        (0..7)
            .map(|_| {
                let begun = std::time::Instant::now();
                assert!(of(sql, in_a_block) >= 0);
                begun.elapsed()
            })
            .min()
            .unwrap()
    };
    for in_a_block in [false, true] {
        for sql in [
            "SELECT plain(id) FROM big WHERE id = 77",
            "SELECT plain(id) FROM big WHERE g = 77",
            "SELECT id + 1 FROM big WHERE id = 77 AND plain(id) = 78",
            "SELECT app.steady(id) FROM big WHERE id = 77",
            "SELECT next FROM seen WHERE id = 77",
        ] {
            assert_eq!(of(sql, in_a_block), 78, "{sql}");
            // A new text each time: the answer to one that ran before is kept.
            let all = (0..7)
                .map(|n| {
                    let every_row = format!("SELECT count(*) FROM big WHERE pad <> 'x{sql}{in_a_block}{n}'");
                    let begun = std::time::Instant::now();
                    assert_eq!(of(&every_row, in_a_block), 30_000);
                    begun.elapsed()
                })
                .min()
                .unwrap();
            let one = fastest(sql, in_a_block);
            assert!(
                one * 4 < all,
                "{sql}, in a block: {in_a_block}: {one:?}, all rows: {all:?}"
            );
        }
    }
    db.execute_for_session(session, "COMMIT").unwrap();
}

// ---------------------------------------------------------------------
// Partitions that come and go beside transactions
// ---------------------------------------------------------------------

/// `d` in `d_a` = [0, 10) and `d_b` = [10, 20) with documents 1 and 11; `q` refers to it, and
/// `c` follows it by REFERENCE.
fn documents() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE d (id INT PRIMARY KEY, r TEXT) PARTITION BY RANGE (id)",
            "CREATE TABLE d_a PARTITION OF d FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE d_b PARTITION OF d FOR VALUES FROM (10) TO (20)",
            "CREATE TABLE c (id INT PRIMARY KEY, doc INT NOT NULL, \
             CONSTRAINT fk FOREIGN KEY (doc) REFERENCES d(id)) PARTITION BY REFERENCE (fk)",
            "CREATE TABLE q (id INT PRIMARY KEY, doc INT REFERENCES d(id))",
            "INSERT INTO d VALUES (1, 'a'), (11, 'b')",
        ],
    );
    db
}

#[test]
fn a_partition_is_not_detached_under_new_references() {
    for table in ["c", "q"] {
        for how in ["", " CONCURRENTLY"] {
            let db = documents();
            let insert = format!("INSERT INTO {table} VALUES (10, 1)");
            let detach = format!("ALTER TABLE d DETACH PARTITION d_a{how}");
            let e = waits_for(&db, &[&insert], "COMMIT", &detach).unwrap_err().to_string();
            assert!(e.to_lowercase().contains("foreign key"), "{detach}, {table}: {e}");
            // Nothing of it stays: the partition can be read, written and detached.
            assert_eq!(ints(&db, "SELECT id FROM d ORDER BY id"), vec![1, 11], "{detach}");
            assert_eq!(ints(&db, &format!("SELECT doc FROM {table}")), vec![1]);
            db.execute("INSERT INTO d VALUES (2, 'c')").unwrap();
            db.execute(&format!("DELETE FROM {table}")).unwrap();
            db.execute(&detach).unwrap_or_else(|e| panic!("{detach}: {e}"));
            assert_eq!(ints(&db, "SELECT id FROM d ORDER BY id"), vec![11]);
            assert_eq!(ints(&db, "SELECT id FROM d_a ORDER BY id"), vec![1, 2]);
        }
    }
}

#[test]
fn a_transaction_that_changes_partitions_is_waited_for() {
    let db = documents();
    // The row is checked against the table without the partition.
    let e = waits_for(
        &db,
        &["ALTER TABLE d DETACH PARTITION d_a"],
        "COMMIT",
        "INSERT INTO c VALUES (10, 1)",
    );
    assert!(e.is_err());
    assert_eq!(ints(&db, "SELECT count(*) FROM c"), vec![0]);
    let done = waits_for(
        &db,
        &["ALTER TABLE d ATTACH PARTITION d_a FOR VALUES FROM (0) TO (10)"],
        "COMMIT",
        "INSERT INTO d VALUES (3, 'n')",
    );
    assert_eq!(done.unwrap(), 1);
    assert_eq!(ints(&db, "SELECT id FROM d_a ORDER BY id"), vec![1, 3]);
    let done = waits_for(
        &db,
        &["ALTER TABLE d DETACH PARTITION d_b"],
        "ROLLBACK",
        "INSERT INTO d VALUES (12, 'n')",
    );
    assert_eq!(done.unwrap(), 1);
    assert_eq!(ints(&db, "SELECT id FROM d_b ORDER BY id"), vec![11, 12]);
}

#[test]
fn a_new_partition_gets_the_key_as_it_was_changed() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE p (id INT PRIMARY KEY)",
            "CREATE TABLE u (id INT, k INT, p INT, CONSTRAINT fk FOREIGN KEY (p) REFERENCES p(id) NOT ENFORCED) \
             PARTITION BY RANGE (id)",
            "CREATE TABLE u1 PARTITION OF u FOR VALUES FROM (0) TO (100) PARTITION BY LIST (k)",
            "CREATE TABLE u1c (id INT, k INT, p INT)",
        ],
    );
    waits_for(
        &db,
        &["ALTER TABLE u1 ATTACH PARTITION u1c FOR VALUES IN (3)"],
        "COMMIT",
        "ALTER TABLE u ALTER CONSTRAINT fk ENFORCED",
    )
    .unwrap();
    let e = db.execute("INSERT INTO u VALUES (1, 3, 99)").unwrap_err().to_string();
    assert!(e.to_lowercase().contains("foreign key"), "{e}");
}

#[test]
fn a_key_for_references_waits_for_the_rows_of_each_partition() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE d (id INT NOT NULL, t TEXT NOT NULL, PRIMARY KEY (id, t)) PARTITION BY LIST (t)",
            "CREATE TABLE d_a PARTITION OF d FOR VALUES IN ('a')",
            "CREATE TABLE d_b PARTITION OF d FOR VALUES IN ('b')",
            "INSERT INTO d VALUES (5, 'b')",
        ],
    );
    let create = "CREATE TABLE c (id INT PRIMARY KEY, doc INT NOT NULL, \
                  CONSTRAINT fk FOREIGN KEY (doc) REFERENCES d(id)) PARTITION BY REFERENCE (fk)";
    let e = waits_for(&db, &["INSERT INTO d_a VALUES (5, 'a')"], "COMMIT", create)
        .unwrap_err()
        .to_string();
    assert!(e.contains("Duplicate key"), "{e}");
    db.execute("DELETE FROM d WHERE t = 'a'").unwrap();
    db.execute(create).unwrap();
    assert!(db.execute("INSERT INTO d_a VALUES (5, 'a')").is_err());
}

/// They lock the same tables in the same order: none stands still until its time is over.
#[test]
fn partitions_come_and_go_beside_cascades() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE d (id INT PRIMARY KEY) PARTITION BY RANGE (id)",
            "CREATE TABLE d_a PARTITION OF d FOR VALUES FROM (0) TO (1000)",
            "CREATE TABLE d_b PARTITION OF d FOR VALUES FROM (1000) TO (2000)",
            "CREATE TABLE c (id INT PRIMARY KEY, doc INT NOT NULL, \
             CONSTRAINT fk FOREIGN KEY (doc) REFERENCES d(id) ON DELETE CASCADE) PARTITION BY REFERENCE (fk)",
            "INSERT INTO d SELECT g FROM generate_series(1, 200) g",
            "INSERT INTO c SELECT g, g FROM generate_series(1, 200) g",
        ],
    );
    let again = |sql: &str| {
        let started = std::time::Instant::now();
        while let Err(e) = db.execute(sql) {
            assert!(e.is_retryable(), "{sql}: {e}");
        }
        assert!(started.elapsed().as_secs() < 20, "{sql}: {:?}", started.elapsed());
    };
    std::thread::scope(|scope| {
        let changes = std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn_scoped(scope, || {
                for _ in 0..12 {
                    again("ALTER TABLE d DETACH PARTITION d_b");
                    again("ALTER TABLE d ATTACH PARTITION d_b FOR VALUES FROM (1000) TO (2000)");
                }
            })
            .unwrap();
        for id in 1..=60 {
            again(&format!("DELETE FROM d WHERE id = {id}"));
        }
        changes.join().unwrap();
    });
    assert_eq!(ints(&db, "SELECT count(*) FROM c"), vec![140]);
}

/// A row takes the key that another row of the same statement gives up.
#[test]
fn rows_take_each_others_keys() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE p (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id)",
            "CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (3)",
            "CREATE TABLE p2 PARTITION OF p FOR VALUES FROM (3) TO (30)",
            "INSERT INTO p VALUES (1, 1), (2, 2), (3, 3), (4, 4)",
            "CREATE TABLE m (id INT, g INT, PRIMARY KEY (id, g)) PARTITION BY RANGE (g)",
            "CREATE TABLE m1 PARTITION OF m FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE m2 PARTITION OF m FOR VALUES FROM (10) TO (20)",
            "INSERT INTO m VALUES (1, 5), (2, 6)",
        ],
    );
    let of = |v: i64| ints(&db, &format!("SELECT id FROM p WHERE v = {v}"));
    for (change, now) in [
        ("id - 1", [0, 1, 2, 3]),
        ("id + 1", [1, 2, 3, 4]),
        ("5 - id", [4, 3, 2, 1]),
        ("CASE id WHEN 4 THEN 3 WHEN 3 THEN 4 ELSE id END", [3, 4, 2, 1]),
    ] {
        assert_eq!(
            db.execute(&format!("UPDATE p SET id = {change}")).unwrap(),
            4,
            "{change}"
        );
        assert_eq!([of(1), of(2), of(3), of(4)], now.map(|id| vec![id]), "{change}");
        // The index finds them where they are.
        for id in now {
            assert_eq!(
                ints(&db, &format!("SELECT id FROM p WHERE id = {id}")),
                vec![id],
                "{change}"
            );
        }
    }
    let change = "UPDATE m SET g = CASE id WHEN 1 THEN 15 ELSE 5 END, id = 1";
    assert_eq!(db.execute(change).unwrap(), 2);
    assert_eq!(ints(&db, "SELECT g FROM m WHERE id = 1 ORDER BY g"), vec![5, 15]);

    // A key that its row keeps is not free.
    for sql in [
        "UPDATE p SET id = 3 WHERE id = 4",
        "UPDATE p SET id = 7",
        "UPDATE p SET id = 1 WHERE id > 2",
    ] {
        let e = db.execute(sql).unwrap_err().to_string();
        assert!(
            e.to_lowercase().contains("unique") || e.to_lowercase().contains("duplicate"),
            "{sql}: {e}"
        );
        assert_eq!([of(1), of(2), of(3), of(4)], [3, 4, 2, 1].map(|id| vec![id]), "{sql}");
    }
}

/// Both hold the table and both need a partition that is not there: one lets the other go first.
#[test]
fn sessions_that_insert_new_keys_do_not_refuse_each_other() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE a (id INT, tenant TEXT) PARTITION BY LIST (tenant) AUTOMATIC")
        .unwrap();
    let worker = Arc::clone(&db);
    let refused = run_threads(4, move |i| {
        let insert = |step: usize| worker.execute(&format!("INSERT INTO a VALUES ({step}, 'tenant {i} {step}')"));
        (0..25)
            .filter_map(|step| insert(step).err())
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
    });
    assert_eq!(refused.concat(), Vec::<String>::new());
    assert_eq!(ints(&db, "SELECT count(*) FROM a"), vec![100]);
    assert_eq!(ints(&db, "SELECT count(DISTINCT tenant) FROM a"), vec![100]);

    // Several at once, some of them the same as those of the others.
    let worker = Arc::clone(&db);
    let refused = run_threads(4, move |i| {
        let insert = |step: usize| {
            worker.execute(&format!(
                "INSERT INTO a VALUES (1000, 'own {i} {step}'), (1000, 'all {step}'), (1000, 'second {i} {step}')"
            ))
        };
        (0..10)
            .filter_map(|step| insert(step).err())
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
    });
    assert_eq!(refused.concat(), Vec::<String>::new());
    assert_eq!(ints(&db, "SELECT count(*) FROM a WHERE id = 1000"), vec![120]);
    assert_eq!(
        ints(&db, "SELECT count(DISTINCT tenant) FROM a WHERE id = 1000"),
        vec![90]
    );
}

/// In a key that moves the row as in one that does not.
#[test]
fn a_primary_key_set_to_null_is_refused_for_a_row_that_leaves() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE q (id INT, k INT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
            "CREATE TABLE q1 PARTITION OF q FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE q2 PARTITION OF q FOR VALUES FROM (10) TO (20)",
            "INSERT INTO q VALUES (1, 1), (2, 2)",
        ],
    );
    assert!(db.execute("UPDATE q SET id = NULL WHERE id = 2").is_err());
    let moved = db.execute("UPDATE q SET id = NULL, k = 14 WHERE id = 2");
    let e = moved.unwrap_err().to_string();
    assert!(e.contains("violates not-null constraint"), "{e}");
    assert_eq!(ints(&db, "SELECT id FROM q1 ORDER BY id"), vec![1, 2]);
    assert_eq!(ints(&db, "SELECT count(*) FROM q2"), vec![0]);
}

/// `w` with a row in each of three partitions. `waiting` waits for the one in the middle;
/// meanwhile the last row goes to the first partition, which `waiting` has read already.
fn moved_behind(isolation: heliosdb_nano::session::IsolationLevel, block: bool, waiting: &str, end: &str) {
    use heliosdb_nano::session::IsolationLevel::ReadCommitted;
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE w (id INT, k INT, n INT, PRIMARY KEY (id, k)) PARTITION BY RANGE (k)",
            "CREATE TABLE w0 PARTITION OF w FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE w1 PARTITION OF w FOR VALUES FROM (10) TO (20)",
            "CREATE TABLE w2 PARTITION OF w FOR VALUES FROM (20) TO (30)",
            "INSERT INTO w VALUES (1, 1, 0), (2, 11, 0), (3, 21, 0)",
        ],
    );
    let holder = db.create_session("holder", ReadCommitted).unwrap();
    let mover = db.create_session("mover", ReadCommitted).unwrap();
    let waiter = db.create_session("waiter", isolation).unwrap();
    db.execute_for_session(holder, "BEGIN").unwrap();
    db.execute_for_session(holder, "UPDATE w1 SET n = 100 WHERE id = 2")
        .unwrap();
    if block {
        db.execute_for_session(waiter, "BEGIN").unwrap();
        db.query_in_session(waiter, "SELECT count(*) FROM w2", &[]).unwrap();
    }
    let db_ref = &db;
    let answer = std::thread::scope(|scope| {
        let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024);
        let answer = thread
            .spawn_scoped(scope, move || db_ref.execute_for_session(waiter, waiting))
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(500));
        assert!(!answer.is_finished(), "{waiting} did not wait: {:?}", answer.join());
        db.execute_for_session(mover, "UPDATE w SET k = 5 WHERE id = 3")
            .unwrap();
        db.execute_for_session(holder, end).unwrap();
        answer.join().unwrap()
    });
    // Every row there was before, during and after the statement, or a serialization failure.
    match answer {
        Ok(count) => assert_eq!(count, 3, "{waiting}: a row was passed over"),
        Err(e) => assert!(
            e.to_string().contains("moved to another partition") || e.to_string().contains("serialize"),
            "{e}"
        ),
    }
}

#[test]
fn no_row_is_missed_that_moves_behind_a_waiting_statement() {
    use heliosdb_nano::session::IsolationLevel::ReadCommitted;
    moved_behind(ReadCommitted, false, "UPDATE w SET n = n + 1", "COMMIT");
    moved_behind(ReadCommitted, false, "DELETE FROM w", "COMMIT");
    moved_behind(ReadCommitted, true, "UPDATE w SET n = n + 1", "COMMIT");
}

#[test]
fn no_row_is_missed_in_repeatable_read() {
    use heliosdb_nano::session::IsolationLevel::RepeatableRead;
    moved_behind(RepeatableRead, true, "UPDATE w SET n = n + 1", "ROLLBACK");
}

/// With RETURNING as without: outside a transaction the statement is run again, whichever
/// way it comes in.
#[test]
fn a_statement_that_returns_rows_is_run_again() {
    use heliosdb_nano::session::{IsolationLevel::ReadCommitted, SessionId};
    type Way = fn(&EmbeddedDatabase, SessionId) -> heliosdb_nano::Result<(u64, Vec<heliosdb_nano::Tuple>)>;
    const TEXT: &str = "UPDATE w SET n = n + 1 RETURNING id";
    const BOUND: &str = "UPDATE w SET n = n + $1 RETURNING id";
    let ways: [(&str, Way); 4] = [
        ("text", |db, _| db.execute_returning(TEXT)),
        ("parameters", |db, _| {
            db.execute_params_returning(BOUND, &[Value::Int4(1)])
        }),
        ("text in a session", |db, session| {
            db.execute_returning_for_session(session, TEXT)
        }),
        ("parameters in a session", |db, session| {
            db.execute_params_returning_for_session(session, BOUND, &[Value::Int4(1)])
        }),
    ];
    for (name, way) in ways {
        let db = waited_for();
        let mover = db.create_session("mover", ReadCommitted).unwrap();
        let waiter = db.create_session("waiter", ReadCommitted).unwrap();
        for sql in ["BEGIN", "UPDATE w SET k = 5 WHERE id = 3"] {
            db.execute_for_session(mover, sql).unwrap();
        }
        let db_ref = &db;
        let (count, returned) = std::thread::scope(|scope| {
            let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024);
            let answer = thread.spawn_scoped(scope, move || way(db_ref, waiter)).unwrap();
            std::thread::sleep(std::time::Duration::from_millis(400));
            assert!(!answer.is_finished(), "{name} did not wait: {:?}", answer.join());
            db.execute_for_session(mover, "COMMIT").unwrap();
            answer.join().unwrap().unwrap_or_else(|e| panic!("{name}: {e}"))
        });
        assert_eq!((count, returned.len()), (3, 3), "{name}");
        assert_eq!(ints(&db, "SELECT n FROM w ORDER BY id"), vec![1, 1, 1], "{name}");
    }
}

/// `sql` in a session of its own on a thread of its own, after `before`: what it gave and how
/// long it took.
fn beside<'scope>(
    scope: &'scope std::thread::Scope<'scope, '_>,
    db: &'scope EmbeddedDatabase,
    before: &[&str],
    sql: &'scope str,
) -> std::thread::ScopedJoinHandle<'scope, (heliosdb_nano::Result<u64>, std::time::Duration)> {
    let session = db
        .create_session("beside", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    for statement in before {
        db.execute_for_session(session, statement)
            .unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn_scoped(scope, move || {
            let started = std::time::Instant::now();
            (db.execute_for_session(session, sql), started.elapsed())
        })
        .unwrap()
}

fn pause(millis: u64) {
    std::thread::sleep(std::time::Duration::from_millis(millis));
}

/// `insert` into `b`, which has partitions 'x' and 'y', is run again because `src` is altered
/// under it, while a transaction holds `b`. With what it gave, how long it took, and whether
/// another INSERT got through beside it.
fn run_again(before: &[&str], insert: &str) -> (heliosdb_nano::Result<u64>, std::time::Duration, bool) {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE b (id INT, tenant TEXT) PARTITION BY LIST (tenant) AUTOMATIC",
            "INSERT INTO b VALUES (0, 'x'), (0, 'y')",
            "CREATE TABLE src (id INT)",
            "INSERT INTO src VALUES (1), (2)",
            "CREATE BRANCH br FROM main",
        ],
    );
    let open = db
        .create_session("open", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    for sql in ["BEGIN", "INSERT INTO b VALUES (1, 'x')"] {
        db.execute_for_session(open, sql).unwrap();
    }
    std::thread::scope(|scope| {
        let running = beside(scope, &db, before, insert);
        pause(400);
        db.execute("ALTER TABLE src ADD COLUMN n INT").unwrap();
        pause(2000);
        let other = beside(
            scope,
            &db,
            &["SET lock_timeout = '1s'"],
            "INSERT INTO b VALUES (5, 'x')",
        );
        let through = other.join().unwrap().0.is_ok();
        pause(4000);
        db.execute_for_session(open, "COMMIT").unwrap();
        let (done, took) = running.join().unwrap();
        (done, took, through)
    })
}

#[test]
fn a_statement_that_is_run_again_locks_nothing_for_a_partition_it_does_not_need() {
    let insert = "INSERT INTO b SELECT id, 'y' FROM src WHERE pg_sleep(0.5) IS NOT NULL";
    for before in [&["SELECT 1"], &["USE BRANCH br"]] {
        let (done, took, through) = run_again(before, insert);
        assert_eq!(done.unwrap(), 2, "{before:?}");
        assert!(
            through,
            "{before:?}: it kept out an INSERT into a partition that is there"
        );
        assert!(took < std::time::Duration::from_secs(5), "{before:?}: {took:?}");
    }
}

/// `insert` has the table for a second when it needs a partition of it, and another session is
/// waiting for the table already to make one: it is sent back and runs again. That other one
/// gives up after 1.2 s, unless it `makes_it`. `after_two_seconds` runs then, just before the
/// transaction commits that both wait for.
fn sent_back(
    db: &EmbeddedDatabase,
    before: &[&str],
    insert: &str,
    others: &str,
    makes_it: bool,
    after_two_seconds: impl FnOnce(),
) -> (heliosdb_nano::Result<u64>, std::time::Duration) {
    let open = db
        .create_session("open", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    // The first statement holds the table that `insert` and `others` write.
    let held = others.split(" VALUES ").next().unwrap();
    for sql in ["BEGIN".to_string(), format!("{held} SELECT * FROM held")] {
        db.execute_for_session(open, &sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let retries = heliosdb_nano::storage::layout_epochs::retries();
    std::thread::scope(|scope| {
        let running = beside(scope, db, before, insert);
        pause(500);
        let limit = if makes_it {
            ["SET lock_timeout = '20s'"]
        } else {
            ["SET lock_timeout = '1200ms'"]
        };
        let other = beside(scope, db, &limit, others);
        pause(1500);
        assert!(
            heliosdb_nano::storage::layout_epochs::retries() > retries,
            "{insert}: it did not run again"
        );
        after_two_seconds();
        db.execute_for_session(open, "COMMIT").unwrap();
        let other = other.join().unwrap().0;
        assert_eq!(other.is_ok(), makes_it, "{others}: {other:?}");
        running.join().unwrap()
    })
}

/// `e` with a partition for 'x', and the rows that [`sent_back`] needs.
fn automatic(more: &[&str]) -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE e (id INT, tenant TEXT) PARTITION BY LIST (tenant) AUTOMATIC",
            "INSERT INTO e VALUES (0, 'x')",
            "CREATE TABLE held (id INT, tenant TEXT)",
            "INSERT INTO held VALUES (1, 'x')",
            "CREATE TABLE src (id INT)",
            "INSERT INTO src VALUES (3)",
        ],
    );
    run_all(&db, more);
    db
}

/// The wait of the second attempt is bounded as its session says, from when the statement
/// began, and ends with a cancel.
#[test]
fn a_statement_that_is_run_again_waits_no_longer_than_its_session_allows() {
    let insert = "INSERT INTO e SELECT id, 'second' FROM src WHERE pg_sleep(1) IS NOT NULL";
    for (limit, code, at_most) in [
        ("SET lock_timeout = '1500ms'", "55P03", 3200),
        ("SET statement_timeout = '2500ms'", "57014", 3200),
        ("cancel", "57014", 3500),
    ] {
        let db = automatic(&[]);
        let hold = |session, sql: &str| {
            db.execute_for_session(session, sql)
                .unwrap_or_else(|e| panic!("{sql}: {e}"))
        };
        let new_session = || {
            db.create_session("one", heliosdb_nano::session::IsolationLevel::ReadCommitted)
                .unwrap()
        };
        let open = new_session();
        hold(open, "BEGIN");
        hold(open, "INSERT INTO e VALUES (1, 'x')");
        let second = new_session();
        if limit != "cancel" {
            hold(second, limit);
        }
        let retries = heliosdb_nano::storage::layout_epochs::retries();
        std::thread::scope(|scope| {
            let running = std::thread::Builder::new()
                .stack_size(16 * 1024 * 1024)
                .spawn_scoped(scope, || {
                    let started = std::time::Instant::now();
                    (db.execute_for_session(second, insert), started.elapsed())
                })
                .unwrap();
            pause(400);
            let first = beside(scope, &db, &[], "INSERT INTO e VALUES (2, 'first')");
            pause(1600);
            assert!(
                heliosdb_nano::storage::layout_epochs::retries() > retries,
                "{limit}: it did not run again"
            );
            if limit == "cancel" {
                let pid = db.session_backend_pid(second).unwrap();
                db.query(&format!("SELECT pg_cancel_backend({pid})"), &[]).unwrap();
            }
            pause(2500);
            let over = running.is_finished();
            hold(open, "COMMIT");
            assert!(over, "{limit}: it still waited");
            let (refused, took) = running.join().unwrap();
            let e = refused.unwrap_err();
            let shown = heliosdb_nano::protocol::postgres::handler::sqlstate_for_error(&e);
            assert_eq!(shown, code, "{limit}: {e}");
            assert!(took < std::time::Duration::from_millis(at_most), "{limit}: {took:?}");
            first.join().unwrap().0.unwrap();
        });
        assert_eq!(ints(&db, "SELECT id FROM e ORDER BY id"), vec![0, 1, 2]);
    }
}

/// It waits for the table that its partition refers to without the partitioned one.
#[test]
fn a_statement_that_is_run_again_lets_a_transaction_write_both_tables() {
    let db = automatic(&[
        "CREATE TABLE accounts (id INT PRIMARY KEY)",
        "CREATE TABLE events (id INT, tenant TEXT, account INT REFERENCES accounts(id)) \
         PARTITION BY LIST (tenant) AUTOMATIC",
        "INSERT INTO events VALUES (0, 'x', NULL)",
        "DROP TABLE held",
        "CREATE TABLE held (id INT, tenant TEXT, account INT)",
        "INSERT INTO held VALUES (1, 'x', NULL)",
    ]);
    let writer = db
        .create_session("writer", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    let write = |sql: &str| {
        db.execute_for_session(writer, sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    };
    write("SET lock_timeout = '3s'");
    std::thread::scope(|scope| {
        let (started, two_seconds) = std::sync::mpsc::channel();
        let write = &write;
        let goes_on = scope.spawn(move || {
            two_seconds.recv().unwrap();
            // The second attempt has its rows after another second, and asks for `accounts`.
            pause(2000);
            write("INSERT INTO events VALUES (2, 'x', 2)");
            write("COMMIT");
        });
        let (done, _) = sent_back(
            &db,
            &["SET lock_timeout = '20s'"],
            "INSERT INTO events SELECT id, 'new', NULL FROM src WHERE pg_sleep(1) IS NOT NULL",
            "INSERT INTO events VALUES (4, 'gives up', NULL)",
            false,
            || {
                write("BEGIN");
                write("INSERT INTO accounts VALUES (2)");
                started.send(()).unwrap();
            },
        );
        assert_eq!(done.unwrap(), 1);
        goes_on.join().unwrap();
    });
    assert_eq!(ints(&db, "SELECT id FROM events ORDER BY id"), vec![0, 1, 2, 3]);
}

/// The other session makes the partition that this one lacked: from then on it is one writer
/// among others.
#[test]
fn a_statement_whose_partition_another_made_does_not_keep_others_out() {
    let db = automatic(&[]);
    std::thread::scope(|scope| {
        let (committed, goes_on) = std::sync::mpsc::channel();
        let db = &db;
        let writer = scope.spawn(move || {
            goes_on.recv().unwrap();
            // The second attempt reads its source for one and a half seconds.
            pause(700);
            beside(
                scope,
                db,
                &["SET lock_timeout = '500ms'"],
                "INSERT INTO e VALUES (9, 'x')",
            )
            .join()
            .unwrap()
            .0
        });
        let (done, took) = sent_back(
            db,
            &["SET lock_timeout = '20s'"],
            "INSERT INTO e SELECT id, 'new' FROM src WHERE pg_sleep(1.5) IS NOT NULL",
            "INSERT INTO e VALUES (4, 'new')",
            true,
            || committed.send(()).unwrap(),
        );
        assert_eq!(done.unwrap(), 1);
        assert!(took > std::time::Duration::from_millis(3200), "{took:?}");
        assert_eq!(writer.join().unwrap().unwrap(), 1);
    });
    assert_eq!(ints(&db, "SELECT id FROM e ORDER BY id"), vec![0, 1, 3, 4, 9]);
}

#[test]
fn a_function_that_is_run_again_lets_others_write_after_its_insert() {
    let db = automatic(&["CREATE FUNCTION f() RETURNS INT LANGUAGE plpgsql AS $$ BEGIN \
         INSERT INTO e SELECT id, 'new' FROM src WHERE pg_sleep(1) IS NOT NULL; \
         PERFORM pg_sleep(3); RETURN 1; END $$"]);
    std::thread::scope(|scope| {
        let (committed, goes_on) = std::sync::mpsc::channel();
        let db = &db;
        let writer = scope.spawn(move || {
            goes_on.recv().unwrap();
            // Its second INSERT is over after one second, the function after four.
            pause(2200);
            beside(
                scope,
                db,
                &["SET lock_timeout = '500ms'"],
                "INSERT INTO e VALUES (9, 'x')",
            )
            .join()
            .unwrap()
            .0
        });
        let (done, took) = sent_back(
            db,
            &["SET lock_timeout = '20s'"],
            "SELECT f()",
            "INSERT INTO e VALUES (4, 'gives up')",
            false,
            || committed.send(()).unwrap(),
        );
        done.unwrap();
        assert!(took > std::time::Duration::from_secs(5), "{took:?}");
        assert_eq!(writer.join().unwrap().unwrap(), 1);
    });
    assert_eq!(ints(&db, "SELECT id FROM e ORDER BY id"), vec![0, 1, 3, 9]);
}

/// The partition of `chunks` for the documents of an attached partition is made by the first
/// chunk of one of them.
#[test]
fn sessions_that_need_the_same_mirror_do_not_refuse_each_other() {
    let db = automatic(&[
        "CREATE TABLE docs (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant)) \
         PARTITION BY LIST (tenant)",
        "CREATE TABLE docs_a PARTITION OF docs FOR VALUES IN ('a')",
        "CREATE TABLE chunks (id INT PRIMARY KEY, doc INT NOT NULL, \
         CONSTRAINT k FOREIGN KEY (doc) REFERENCES docs(id)) PARTITION BY REFERENCE (k)",
        "CREATE TABLE docs_d (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant))",
        "ALTER TABLE docs ATTACH PARTITION docs_d FOR VALUES IN ('d')",
        "INSERT INTO docs VALUES (1, 'a'), (31, 'd')",
        "DROP TABLE held",
        "CREATE TABLE held (id INT, doc INT)",
        "INSERT INTO held VALUES (1, 1)",
    ]);
    let (done, _) = sent_back(
        &db,
        &["SET lock_timeout = '20s'"],
        "INSERT INTO chunks SELECT id, 31 FROM src WHERE pg_sleep(1) IS NOT NULL",
        "INSERT INTO chunks VALUES (4, 31)",
        true,
        || (),
    );
    assert_eq!(done.unwrap(), 1);
    assert_eq!(ints(&db, "SELECT id FROM chunks ORDER BY id"), vec![1, 3, 4]);
}

/// The rows that a trigger's `TRUNCATE` and cascade take out are gone when the whole
/// statement commits: until then nobody writes these tables.
#[test]
fn what_a_trigger_locks_stays_locked_when_the_insert_ends() {
    let db = automatic(&[
        "CREATE TABLE log (n INT)",
        "INSERT INTO log VALUES (1)",
        "CREATE TABLE parents (id INT PRIMARY KEY)",
        "INSERT INTO parents VALUES (1)",
        "CREATE TABLE kids (id INT, parent INT REFERENCES parents(id) ON DELETE CASCADE)",
        "INSERT INTO kids VALUES (1, 1)",
        "CREATE FUNCTION clean() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN \
         TRUNCATE log; DELETE FROM parents WHERE id = 1; RETURN NEW; END $$",
        "CREATE TRIGGER e_clean AFTER INSERT ON e FOR EACH ROW EXECUTE FUNCTION clean()",
    ]);
    for tenant in ["x", "new"] {
        run_all(
            &db,
            &[
                "DELETE FROM kids",
                "INSERT INTO parents VALUES (1) ON CONFLICT DO NOTHING",
            ],
        );
        let block = format!("DO $$ BEGIN INSERT INTO e VALUES (1, '{tenant}'); PERFORM pg_sleep(4); END $$");
        std::thread::scope(|scope| {
            let running = beside(scope, &db, &[], &block);
            pause(1000);
            for write in ["INSERT INTO log VALUES (2)", "INSERT INTO kids VALUES (2, 1)"] {
                let e = beside(scope, &db, &["SET lock_timeout = '500ms'"], write)
                    .join()
                    .unwrap()
                    .0
                    .expect_err(write);
                let code = heliosdb_nano::protocol::postgres::handler::sqlstate_for_error(&e);
                assert_eq!(code, "55P03", "{tenant}: {write}: {e}");
            }
            assert!(!running.is_finished(), "{tenant}: it was over already");
            running.join().unwrap().0.unwrap();
        });
        assert_eq!(ints(&db, "SELECT count(*) FROM log"), vec![0], "{tenant}");
        assert_eq!(ints(&db, "SELECT count(*) FROM kids"), vec![0], "{tenant}");
    }
}

/// A transaction writes two tables one after the other, and between that another session changes
/// the partitions of one: it holds neither while it waits for the other.
#[test]
fn two_tables_are_written_in_any_order_beside_a_partition_statement() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE docs (id INT PRIMARY KEY) PARTITION BY RANGE (id)",
            "CREATE TABLE docs_a PARTITION OF docs FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE docs_b PARTITION OF docs FOR VALUES FROM (10) TO (20)",
            "CREATE TABLE chunks (id INT PRIMARY KEY, doc INT REFERENCES docs(id))",
            "CREATE TABLE zones (id INT PRIMARY KEY)",
            "INSERT INTO zones VALUES (0)",
            "CREATE TABLE sales (id INT, zone INT REFERENCES zones(id)) PARTITION BY RANGE (id)",
            "CREATE TABLE sales_a PARTITION OF sales FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE sales_b (id INT, zone INT)",
        ],
    );
    let writer = db
        .create_session("writer", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    let write = |sql: &str| {
        db.execute_for_session(writer, sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    };
    write("SET lock_timeout = '4s'");
    for (first, change, then) in [
        (
            "INSERT INTO docs VALUES (1)",
            "ALTER TABLE docs DETACH PARTITION docs_b",
            "INSERT INTO chunks VALUES (1, 1)",
        ),
        (
            "INSERT INTO zones VALUES (1)",
            "ALTER TABLE sales ATTACH PARTITION sales_b FOR VALUES FROM (10) TO (20)",
            "INSERT INTO sales VALUES (1, 1)",
        ),
    ] {
        write("BEGIN");
        write(first);
        std::thread::scope(|scope| {
            let changed = beside(scope, &db, &["SET lock_timeout = '10s'"], change);
            pause(500);
            assert!(!changed.is_finished(), "{change} did not wait");
            let started = std::time::Instant::now();
            write(then);
            assert!(started.elapsed() < std::time::Duration::from_secs(2), "{change}");
            write("COMMIT");
            changed.join().unwrap().0.unwrap_or_else(|e| panic!("{change}: {e}"));
        });
    }
}

#[test]
fn two_partition_statements_that_waited_for_one_writer_both_go_on() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE ref (id INT PRIMARY KEY)",
            "CREATE TABLE sales (id INT, r TEXT, p INT, CONSTRAINT sales_p FOREIGN KEY (p) REFERENCES ref(id)) \
             PARTITION BY LIST (r)",
            "CREATE TABLE eu_sales PARTITION OF sales FOR VALUES IN ('eu')",
            "CREATE TABLE us_sales PARTITION OF sales FOR VALUES IN ('us')",
        ],
    );
    let writer = db
        .create_session("writer", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    for sql in ["BEGIN", "INSERT INTO eu_sales VALUES (1, 'eu')"] {
        db.execute_for_session(writer, sql).unwrap();
    }
    std::thread::scope(|scope| {
        let limit = ["SET lock_timeout = '5s'"];
        let detach = beside(scope, &db, &limit, "ALTER TABLE sales DETACH PARTITION eu_sales");
        pause(300);
        let alter = beside(
            scope,
            &db,
            &limit,
            "ALTER TABLE sales ALTER CONSTRAINT sales_p NOT ENFORCED",
        );
        pause(500);
        db.execute_for_session(writer, "COMMIT").unwrap();
        for waited in [detach, alter] {
            let (done, took) = waited.join().unwrap();
            done.unwrap();
            assert!(took < std::time::Duration::from_secs(4), "{took:?}");
        }
    });
}

/// A transaction needs a new partition, another writes the table and then the one it refers to.
#[test]
fn a_new_partition_in_a_transaction_waits_for_one_that_writes_the_other_table_next() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE accounts (id INT PRIMARY KEY)",
            "INSERT INTO accounts VALUES (1)",
            "CREATE TABLE events (id INT, tenant TEXT, account INT REFERENCES accounts(id)) \
             PARTITION BY LIST (tenant) AUTOMATIC",
            "INSERT INTO events VALUES (0, 'x', 1)",
        ],
    );
    let writer = db
        .create_session("writer", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    let write = |sql: &str| {
        db.execute_for_session(writer, sql)
            .unwrap_or_else(|e| panic!("{sql}: {e}"))
    };
    write("SET lock_timeout = '4s'");
    write("BEGIN");
    write("INSERT INTO events VALUES (1, 'x', 1)");
    std::thread::scope(|scope| {
        let before = ["SET lock_timeout = '10s'", "BEGIN"];
        let makes = beside(scope, &db, &before, "INSERT INTO events VALUES (2, 'new', 1)");
        pause(500);
        assert!(!makes.is_finished());
        write("INSERT INTO accounts VALUES (2)");
        write("COMMIT");
        assert_eq!(makes.join().unwrap().0.unwrap(), 1);
    });
}

#[test]
fn a_routine_that_made_a_partition_lets_others_write() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE e (id INT, tenant TEXT) PARTITION BY LIST (tenant) AUTOMATIC",
            "INSERT INTO e VALUES (0, 'x')",
            "CREATE PROCEDURE pr() LANGUAGE plpgsql AS $$ BEGIN INSERT INTO e VALUES (1, 'p1'); COMMIT; \
             PERFORM pg_sleep(3); INSERT INTO e VALUES (2, 'x'); END $$",
        ],
    );
    for routine in [
        "CALL pr()",
        "DO $$ BEGIN INSERT INTO e VALUES (4, 'd1'); PERFORM pg_sleep(3); END $$",
    ] {
        std::thread::scope(|scope| {
            let running = beside(scope, &db, &[], routine);
            pause(1000);
            let (done, took) = beside(scope, &db, &[], "INSERT INTO e VALUES (9, 'x')").join().unwrap();
            done.unwrap();
            assert!(!running.is_finished(), "{routine}: it was over already");
            assert!(took < std::time::Duration::from_secs(1), "{routine}: {took:?}");
            running.join().unwrap().0.unwrap();
        });
    }
    assert_eq!(ints(&db, "SELECT count(*) FROM e"), vec![6]);
}

/// Several rounds, since the order in which the sessions meet is not fixed.
#[test]
fn new_partitions_on_two_levels_are_made_by_several_sessions_at_once() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    run_all(
        &db,
        &[
            "CREATE TABLE tl (id INT, tenant TEXT, d DATE) PARTITION BY LIST (tenant) AUTOMATIC",
            "CREATE TABLE tl_a (id INT, tenant TEXT, d DATE) PARTITION BY RANGE (d) INTERVAL ('1 day')",
            "ALTER TABLE tl ATTACH PARTITION tl_a FOR VALUES IN ('a')",
            "INSERT INTO tl VALUES (0, 'a', '2026-01-01')",
        ],
    );
    let worker = Arc::clone(&db);
    let refused = run_threads(6, move |i| {
        (1..=12)
            .filter_map(|step| {
                let below = format!("({step}, 'a', '2026-02-{step:02}')");
                let rows = if i % 2 == 1 {
                    format!("({step}, 'n{i} {step}', '2026-01-01'), {below}")
                } else {
                    below
                };
                worker.execute(&format!("INSERT INTO tl VALUES {rows}")).err()
            })
            .map(|e| e.to_string())
            .collect::<Vec<_>>()
    });
    assert_eq!(refused.concat(), Vec::<String>::new());
    assert_eq!(ints(&db, "SELECT count(*) FROM tl"), vec![1 + 6 * 12 + 3 * 12]);
}

/// Rows of `ev` change their partition all the time while `body` runs.
fn while_rows_move<T>(db: &EmbeddedDatabase, body: impl FnOnce() -> T) -> T {
    let done = std::sync::atomic::AtomicBool::new(false);
    std::thread::scope(|scope| {
        scope.spawn(|| {
            for step in 1_u64.. {
                if done.load(std::sync::atomic::Ordering::SeqCst) {
                    break;
                }
                let _ = db.execute(&format!("UPDATE ev SET k = {} WHERE id = 100", 10 * (step % 3)));
                pause(1);
            }
        });
        let result = std::panic::catch_unwind(std::panic::AssertUnwindSafe(body));
        done.store(true, std::sync::atomic::Ordering::SeqCst);
        result.unwrap_or_else(|panic| std::panic::resume_unwind(panic))
    })
}

fn moving_events() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE log (step TEXT)",
            "CREATE TABLE ev (id INT, k INT, v INT) PARTITION BY LIST (k)",
            "CREATE TABLE ev0 PARTITION OF ev FOR VALUES IN (0)",
            "CREATE TABLE ev1 PARTITION OF ev FOR VALUES IN (10)",
            "CREATE TABLE ev2 PARTITION OF ev FOR VALUES IN (20)",
            "INSERT INTO ev VALUES (1, 0, 0), (2, 10, 0), (3, 20, 0), (100, 0, 0)",
        ],
    );
    db
}

/// An UPDATE that never finds the rows at rest gives up.
#[test]
fn an_update_over_rows_that_always_move_ends() {
    let db = moving_events();
    let begun = std::time::Instant::now();
    let done = while_rows_move(&db, || {
        db.execute("UPDATE ev SET v = v + 1 WHERE id < 100 AND pg_sleep(0.03) IS NOT NULL")
    });
    assert!(begun.elapsed() < std::time::Duration::from_secs(60));
    match done {
        Ok(_) => assert_eq!(ints(&db, "SELECT sum(v) FROM ev"), vec![3]),
        Err(e) => {
            assert!(e.to_string().contains("moved to another partition"), "{e}");
            assert_eq!(ints(&db, "SELECT sum(v) FROM ev"), vec![0]);
        }
    }
}

/// What a procedure has committed is not done again.
#[test]
fn a_procedure_that_has_committed_does_not_run_again() {
    for prepared in [false, true] {
        let db = moving_events();
        let session = db
            .create_session("one", heliosdb_nano::session::IsolationLevel::ReadCommitted)
            .unwrap();
        db.execute(
            "CREATE PROCEDURE steps() LANGUAGE plpgsql AS $$ BEGIN INSERT INTO log VALUES ('one'); COMMIT; \
             UPDATE ev SET v = v + 1 WHERE id < 100 AND pg_sleep(0.03) IS NOT NULL; END $$",
        )
        .unwrap();
        let _ = while_rows_move(&db, || {
            if prepared {
                db.execute_params_for_session(session, "CALL steps()", &[])
            } else {
                db.execute("CALL steps()")
            }
        });
        assert_eq!(ints(&db, "SELECT count(*) FROM log"), vec![1], "prepared: {prepared}");
    }
}

/// A name is as volatile as the most volatile of its functions.
#[test]
fn a_volatile_function_beside_a_stable_one_writes_once() {
    let db = moving_events();
    run_all(
        &db,
        &[
            "CREATE FUNCTION f(t TEXT) RETURNS INT LANGUAGE sql STABLE AS 'SELECT 1'",
            "CREATE FUNCTION f(i INT) RETURNS INT LANGUAGE sql VOLATILE AS 'INSERT INTO log VALUES (''x'') RETURNING 1'",
        ],
    );
    let session = db
        .create_session("one", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    while_rows_move(&db, || {
        db.execute_for_session(session, "BEGIN").unwrap();
        db.query_params_for_session(session, "SELECT count(f(ev.id)), count(pg_sleep(0.03)) FROM ev", &[])
            .unwrap();
        db.execute_for_session(session, "COMMIT").unwrap();
    });
    assert_eq!(ints(&db, "SELECT count(*) FROM log"), vec![4]);
}
