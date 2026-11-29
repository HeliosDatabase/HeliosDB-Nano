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
    clippy::many_single_char_names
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
