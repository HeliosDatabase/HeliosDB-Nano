//! Review cases for partitioned tables: each statement is run on a
//! partitioned table and on an ordinary table holding the same rows, and the
//! two must agree (the ordinary table defines the answer). Plus row-level
//! security on a partition read by name, concurrent creation of partitions,
//! and the cached fast paths of a table that is partitioned after use.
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

fn texts(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            Value::Null => "NULL".to_string(),
            other => format!("{other:?}"),
        })
        .collect()
}

/// `q` partitioned by RANGE (id) with `q_1` = [0, 10), `q_2` = [10, 20),
/// `q_3` = [20, 200); `q_plain` an ordinary table. Both hold
/// (1,'a'), (2,'b'), (11,'c'), (12,'d').
fn pair() -> EmbeddedDatabase {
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
    for t in ["q", "q_plain"] {
        db.execute(&format!(
            "INSERT INTO {t} VALUES (1, 'a'), (2, 'b'), (11, 'c'), (12, 'd')"
        ))
        .unwrap();
    }
    db
}

/// Run `template` (with `{t}` for the table) on both tables and compare the
/// rows left, as `id:v` text, ordered by id.
fn same_effect(db: &EmbeddedDatabase, template: &str) {
    let plain = db.execute(&template.replace("{t}", "q_plain"));
    let part = db.execute(&template.replace("{t}", "q"));
    let state = |t: &str| {
        db.query(&format!("SELECT id, v FROM {t} ORDER BY id"), &[])
            .unwrap()
            .iter()
            .map(|r| format!("{}:{:?}", int(&r.values[0]), r.values[1]))
            .collect::<Vec<_>>()
    };
    assert_eq!(
        (part.as_ref().ok().copied(), state("q")),
        (plain.as_ref().ok().copied(), state("q_plain")),
        "{template}: partitioned ({part:?}) and ordinary ({plain:?}) tables disagree"
    );
}

// --- statements on the parent that read the parent in a subquery ----------

// Review B1 (reports/partition-review.md), fixed by e4c08775. The statement runs once per partition, and the
// later runs see what the earlier ones deleted: the subquery picks two other
// rows for the second partition.
#[test]
fn delete_whose_subquery_reads_the_same_table_sees_one_snapshot() {
    let db = pair();
    same_effect(
        &db,
        "DELETE FROM {t} WHERE id IN (SELECT id FROM {t} ORDER BY id LIMIT 2)",
    );
}

// Review B1 (reports/partition-review.md), fixed by e4c08775 (same cause as above).
#[test]
fn delete_with_an_aggregate_subquery_on_the_same_table_sees_one_snapshot() {
    let db = pair();
    same_effect(&db, "DELETE FROM {t} WHERE (SELECT count(*) FROM {t}) = 4");
}

// Review B1 (reports/partition-review.md), fixed by e4c08775 (same cause as above).
#[test]
fn update_whose_subquery_reads_the_same_table_sees_one_snapshot() {
    let db = pair();
    same_effect(
        &db,
        "UPDATE {t} SET v = 'x' WHERE id IN (SELECT id FROM {t} WHERE v <> 'x' ORDER BY id LIMIT 2)",
    );
}

// Review B1 (reports/partition-review.md), fixed by e4c08775 (same cause; the key-changing UPDATE deletes from
// each partition in turn before it inserts).
#[test]
fn key_changing_update_whose_subquery_reads_the_same_table_sees_one_snapshot() {
    let db = pair();
    same_effect(
        &db,
        "UPDATE {t} SET id = id + 5 WHERE id IN (SELECT id FROM {t} ORDER BY id LIMIT 2)",
    );
}

// Review B2 (reports/partition-review.md), fixed by e4c08775. The column qualifier `{t}` inside the subquery
// is rewritten to the partition's name: here the statement fails with
// "Column 'q_1.id' not found in aggregate input schema".
#[test]
fn a_subquery_that_qualifies_columns_with_the_table_name_keeps_its_meaning() {
    let db = pair();
    same_effect(
        &db,
        "UPDATE {t} SET v = 'max' WHERE {t}.id = (SELECT max({t}.id) FROM {t})",
    );
}

// Review B2 (reports/partition-review.md), fixed by e4c08775. Same rewrite, silent form: the uncorrelated
// `EXISTS (… WHERE q.id = 1)` becomes a reference to the outer row, so only
// the row with id 1 is updated instead of all four.
#[test]
fn an_exists_subquery_that_qualifies_columns_with_the_table_name_keeps_its_meaning() {
    let db = pair();
    same_effect(
        &db,
        "UPDATE {t} SET v = 'e' WHERE EXISTS (SELECT 1 FROM {t} WHERE {t}.id = 1)",
    );
}

#[test]
fn key_changing_update_with_an_alias_and_parameters() {
    let db = pair();
    for t in ["q", "q_plain"] {
        db.execute(&format!("UPDATE {t} AS x SET id = x.id + 20 WHERE x.id = 1"))
            .unwrap_or_else(|e| panic!("{t}: {e}"));
        let (n, rows) = db
            .execute_params_returning(
                &format!("UPDATE {t} SET id = $1 WHERE id = $2 RETURNING id, v"),
                &[Value::Int4(15), Value::Int4(2)],
            )
            .unwrap_or_else(|e| panic!("{t}: {e}"));
        assert_eq!((n, rows.len(), int(&rows[0].values[0])), (1, 1, 15), "{t}");
    }
    assert_eq!(
        ints(&db, "SELECT id FROM q ORDER BY id"),
        ints(&db, "SELECT id FROM q_plain ORDER BY id")
    );
    assert_eq!(ints(&db, "SELECT id FROM q_3"), vec![21]);
    assert_eq!(ints(&db, "SELECT id FROM q_2 ORDER BY id"), vec![11, 12, 15]);
    assert_eq!(ints(&db, "SELECT count(*) FROM ONLY q"), vec![0]);
}

// --- pruning against the engine's own comparison semantics ----------------

fn compare_counts(db: &EmbeddedDatabase, part: &str, plain: &str, predicates: &[&str]) {
    for predicate in predicates {
        let a = db
            .query(&format!("SELECT count(*) FROM {part} WHERE {predicate}"), &[])
            .map(|r| int(&r[0].values[0]))
            .map_err(|e| e.to_string());
        let b = db
            .query(&format!("SELECT count(*) FROM {plain} WHERE {predicate}"), &[])
            .map(|r| int(&r[0].values[0]))
            .map_err(|e| e.to_string());
        assert_eq!(a.is_ok(), b.is_ok(), "{predicate}: partitioned {a:?}, ordinary {b:?}");
        if let (Ok(a), Ok(b)) = (a, b) {
            assert_eq!(a, b, "{predicate}: partitioned and ordinary tables count differently");
        }
    }
}

#[test]
fn pruning_on_a_date_key_agrees_with_the_unpruned_answer() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE d (d DATE NOT NULL, n INT) PARTITION BY RANGE (d)")
        .unwrap();
    db.execute("CREATE TABLE d_dec PARTITION OF d FOR VALUES FROM ('2023-12-01') TO ('2024-01-01')")
        .unwrap();
    db.execute("CREATE TABLE d_jan PARTITION OF d FOR VALUES FROM ('2024-01-01') TO ('2024-02-01')")
        .unwrap();
    db.execute("CREATE TABLE d_plain (d DATE NOT NULL, n INT)").unwrap();
    for t in ["d", "d_plain"] {
        db.execute(&format!(
            "INSERT INTO {t} VALUES ('2023-12-31', 1), ('2024-01-01', 2), ('2024-01-02', 3)"
        ))
        .unwrap();
    }
    compare_counts(
        &db,
        "d",
        "d_plain",
        &[
            "d = '2024-01-01'",
            "d < '2024-01-01'",
            "d >= '2024-01-01'",
            "d < '2024-01-01 12:00:00'",
            "d <= '2024-01-01 12:00:00'",
            "d > '2023-12-31 12:00:00'",
            "d >= '2023-12-31 12:00:00'",
            "d = '2024-01-01 00:00:00'",
            "d BETWEEN '2023-12-31 06:00:00' AND '2024-01-01 06:00:00'",
            "d IN ('2024-01-01', '2023-12-31')",
            "d < DATE '2024-01-02'",
            "d > TIMESTAMP '2023-12-31 12:00:00'",
            "d IS NULL",
            "d = NULL",
        ],
    );
}

#[test]
fn pruning_on_numeric_text_and_timestamp_keys_agrees_with_the_unpruned_answer() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE n (k NUMERIC NOT NULL) PARTITION BY RANGE (k)")
        .unwrap();
    db.execute("CREATE TABLE n_lo PARTITION OF n FOR VALUES FROM (0) TO (5)")
        .unwrap();
    db.execute("CREATE TABLE n_hi PARTITION OF n FOR VALUES FROM (5) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE n_plain (k NUMERIC NOT NULL)").unwrap();
    db.execute("CREATE TABLE s (k TEXT NOT NULL) PARTITION BY LIST (k)")
        .unwrap();
    db.execute("CREATE TABLE s_ab PARTITION OF s FOR VALUES IN ('a', 'b')")
        .unwrap();
    db.execute("CREATE TABLE s_rest PARTITION OF s DEFAULT").unwrap();
    db.execute("CREATE TABLE s_plain (k TEXT NOT NULL)").unwrap();
    db.execute("CREATE TABLE ts (k TIMESTAMP NOT NULL) PARTITION BY RANGE (k)")
        .unwrap();
    db.execute("CREATE TABLE ts_1 PARTITION OF ts FOR VALUES FROM ('2024-01-01') TO ('2024-01-02')")
        .unwrap();
    db.execute("CREATE TABLE ts_2 PARTITION OF ts FOR VALUES FROM ('2024-01-02') TO ('2024-01-03')")
        .unwrap();
    db.execute("CREATE TABLE ts_plain (k TIMESTAMP NOT NULL)").unwrap();
    for t in ["n", "n_plain"] {
        db.execute(&format!("INSERT INTO {t} VALUES (4.99), (5.00), (5), (7.5)"))
            .unwrap();
    }
    for t in ["s", "s_plain"] {
        db.execute(&format!("INSERT INTO {t} VALUES ('a'), ('b'), ('B'), ('c'), ('ab')"))
            .unwrap();
    }
    for t in ["ts", "ts_plain"] {
        db.execute(&format!(
            "INSERT INTO {t} VALUES ('2024-01-01 23:59:59'), ('2024-01-02 00:00:00'), ('2024-01-02 12:00:00')"
        ))
        .unwrap();
    }
    compare_counts(
        &db,
        "n",
        "n_plain",
        &[
            "k = 5",
            "k = 5.0",
            "k < 5",
            "k >= 5",
            "k IN (5, 7.5)",
            "k > 4.995",
            "k BETWEEN 4.99 AND 5",
        ],
    );
    compare_counts(
        &db,
        "s",
        "s_plain",
        &[
            "k = 'a'",
            "k = 'B'",
            "k < 'b'",
            "k > 'a'",
            "k IN ('b', 'c')",
            "k >= 'ab'",
            "k BETWEEN 'a' AND 'b'",
        ],
    );
    compare_counts(
        &db,
        "ts",
        "ts_plain",
        &[
            "k = '2024-01-02'",
            "k < '2024-01-02'",
            "k >= '2024-01-02'",
            "k < DATE '2024-01-02'",
            "k > '2024-01-01 23:59:58'",
            "k IN ('2024-01-02 00:00:00', '2024-01-01 23:59:59')",
        ],
    );
}

// --- row-level security on a partition read by name ------------------------

// Review B3 (reports/partition-review.md), fixed by e4c08775. A read of a partition by name is filtered by
// the policies of its partitioned table instead of its own; a policy declared
// on the partition is ignored.
#[test]
fn a_policy_declared_on_a_partition_applies_to_a_read_of_that_partition() {
    let db = pair();
    let tenant = db
        .tenant_manager
        .register_tenant("review-partition-rls".to_string(), IsolationMode::SharedSchema);
    db.tenant_manager.set_current_context(TenantContext {
        tenant_id: tenant.id,
        user_id: "bob".to_string(),
        roles: vec!["member".to_string()],
        isolation_mode: IsolationMode::SharedSchema,
    });
    db.tenant_manager.create_rls_policy(
        "q_1".to_string(),
        "only_a".to_string(),
        "rows with v = 'a'".to_string(),
        RLSCommand::All,
        "v = 'a'".to_string(),
        None,
    );
    db.tenant_manager.create_rls_policy(
        "q_plain".to_string(),
        "only_a".to_string(),
        "rows with v = 'a'".to_string(),
        RLSCommand::All,
        "v = 'a'".to_string(),
        None,
    );
    // control: the same policy on an ordinary table filters
    assert_eq!(ints(&db, "SELECT id FROM q_plain ORDER BY id"), vec![1]);
    let partition = ints(&db, "SELECT id FROM q_1 ORDER BY id");
    db.tenant_manager.clear_current_context();
    assert_eq!(partition, vec![1], "the policy of q_1 was not applied to a read of q_1");
}

// --- concurrent partition DDL ----------------------------------------------

// Review B4 (reports/partition-review.md), fixed by e4c08775. Each CREATE … PARTITION OF reads the parent's
// partition list and writes it back without a lock on the parent: concurrent
// creations lose each other's entries.
#[test]
fn partitions_created_concurrently_are_all_kept() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE c (id INT NOT NULL) PARTITION BY RANGE (id)")
        .unwrap();
    let threads: Vec<_> = (0..8)
        .map(|i| {
            let db = Arc::clone(&db);
            std::thread::Builder::new()
                .stack_size(16 * 1024 * 1024)
                .spawn(move || {
                    for j in 0..4 {
                        let n = i * 4 + j;
                        db.execute(&format!(
                            "CREATE TABLE c_{n} PARTITION OF c FOR VALUES FROM ({}) TO ({})",
                            n * 10,
                            n * 10 + 10
                        ))
                        .unwrap_or_else(|e| panic!("c_{n}: {e}"));
                    }
                })
                .unwrap()
        })
        .collect();
    for t in threads {
        t.join().unwrap();
    }
    let mut lost = Vec::new();
    for n in 0..32 {
        if db.execute(&format!("INSERT INTO c VALUES ({})", n * 10)).is_err() {
            lost.push(n);
        }
    }
    assert!(lost.is_empty(), "partitions created but not routed to: {lost:?}");
    assert_eq!(ints(&db, "SELECT count(*) FROM c"), vec![32]);
}

// Review B4 (reports/partition-review.md), fixed by e4c08775. Concurrent CREATE … PARTITION OF with
// overlapping bounds must not all succeed (seen: 4 of 4 created).
#[test]
fn overlapping_partitions_created_concurrently_are_refused() {
    for round in 0..8 {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE o (id INT NOT NULL) PARTITION BY RANGE (id)")
            .unwrap();
        let threads: Vec<_> = (0..4)
            .map(|i| {
                let db = Arc::clone(&db);
                std::thread::Builder::new()
                    .stack_size(16 * 1024 * 1024)
                    .spawn(move || {
                        db.execute(&format!(
                            "CREATE TABLE o_{i} PARTITION OF o FOR VALUES FROM (0) TO (100)"
                        ))
                        .is_ok()
                    })
                    .unwrap()
            })
            .collect();
        let created = threads.into_iter().map(|t| t.join().unwrap()).filter(|ok| *ok).count();
        assert_eq!(
            created, 1,
            "round {round}: {created} overlapping partitions were created"
        );
    }
}

// --- a table partitioned after its fast paths were used -------------------

#[test]
fn a_table_partitioned_after_use_reads_and_writes_through_its_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE f (id INT PRIMARY KEY, v TEXT)").unwrap();
    db.execute("INSERT INTO f VALUES (1, 'a'), (11, 'b')").unwrap();
    // warm every cached fast path on the ordinary table
    for _ in 0..3 {
        assert_eq!(texts(&db, "SELECT v FROM f WHERE id = 1"), vec!["a"]);
        let rows = db
            .query_params("SELECT v FROM f WHERE id = $1", &[Value::Int4(11)])
            .unwrap();
        assert_eq!(rows.len(), 1);
    }
    db.execute_params(
        "INSERT INTO f VALUES ($1, $2)",
        &[Value::Int4(2), Value::String("c".into())],
    )
    .unwrap();
    db.execute_params(
        "UPDATE f SET v = $1 WHERE id = $2",
        &[Value::String("a1".into()), Value::Int4(1)],
    )
    .unwrap();
    db.execute("INSERT INTO f VALUES (3, 'd')").unwrap();

    db.execute("ALTER TABLE f PARTITION BY RANGE (id)").unwrap();
    db.execute("CREATE TABLE f_1 PARTITION OF f FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE f_2 PARTITION OF f FOR VALUES FROM (10) TO (20)")
        .unwrap();
    assert_eq!(db.execute("ALTER TABLE f REDISTRIBUTE").unwrap(), 4);
    assert_eq!(ints(&db, "SELECT count(*) FROM ONLY f"), vec![0]);

    // the same statement texts, now on a partitioned table
    assert_eq!(texts(&db, "SELECT v FROM f WHERE id = 1"), vec!["a1"]);
    let rows = db
        .query_params("SELECT v FROM f WHERE id = $1", &[Value::Int4(11)])
        .unwrap();
    assert_eq!(rows.len(), 1, "point read by parameter after REDISTRIBUTE");
    db.execute_params(
        "INSERT INTO f VALUES ($1, $2)",
        &[Value::Int4(4), Value::String("e".into())],
    )
    .unwrap();
    db.execute("INSERT INTO f VALUES (5, 'g')").unwrap();
    let n = db
        .execute_params(
            "UPDATE f SET v = $1 WHERE id = $2",
            &[Value::String("b1".into()), Value::Int4(11)],
        )
        .unwrap();
    assert_eq!(n, 1, "UPDATE by parameter after REDISTRIBUTE");
    assert_eq!(
        ints(&db, "SELECT count(*) FROM ONLY f"),
        vec![0],
        "a row written to the parent itself"
    );
    assert_eq!(ints(&db, "SELECT id FROM f ORDER BY id"), vec![1, 2, 3, 4, 5, 11]);
    assert_eq!(texts(&db, "SELECT v FROM f WHERE id = 11"), vec!["b1"]);
    assert_eq!(texts(&db, "SELECT v FROM f WHERE id = 4"), vec!["e"]);
}

// --- every insert API on a parent and on a partition ------------------------

#[test]
fn many_params_and_returning_routes_and_direct_writes_are_checked() {
    let db = pair();
    let rows: Vec<Vec<Value>> = [3, 13, 23]
        .iter()
        .map(|i| vec![Value::Int4(*i), Value::String(format!("m{i}"))])
        .collect();
    assert_eq!(
        db.execute_many_params("INSERT INTO q VALUES ($1, $2)", &rows).unwrap(),
        3
    );
    assert_eq!(ints(&db, "SELECT id FROM q_3"), vec![23]);
    assert_eq!(ints(&db, "SELECT count(*) FROM ONLY q"), vec![0]);
    // straight to a partition, outside its bound, on each route
    let bad = vec![vec![Value::Int4(50), Value::String("x".into())]];
    assert!(db.execute_many_params("INSERT INTO q_1 VALUES ($1, $2)", &bad).is_err());
    assert!(db
        .execute_params(
            "INSERT INTO q_1 VALUES ($1, $2)",
            &[Value::Int4(50), Value::String("x".into())]
        )
        .is_err());
    assert!(db.execute("INSERT INTO q_1 VALUES (50, 'x')").is_err());
    assert!(db
        .execute_params(
            "UPDATE q_1 SET id = $1 WHERE id = $2",
            &[Value::Int4(50), Value::Int4(1)]
        )
        .is_err());
    assert!(db.execute("UPDATE q_1 SET id = 50 WHERE id = 1").is_err());
    let upd: Vec<Vec<Value>> = vec![vec![Value::Int4(60), Value::Int4(2)]];
    assert!(db
        .execute_many_params("UPDATE q_1 SET id = $1 WHERE id = $2", &upd)
        .is_err());
    assert_eq!(ints(&db, "SELECT id FROM q_1 ORDER BY id"), vec![1, 2, 3]);
    // in a transaction too
    db.execute("BEGIN").unwrap();
    assert!(db.execute("INSERT INTO q_2 VALUES (5, 'x')").is_err());
    db.execute("ROLLBACK").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM q_2 ORDER BY id"), vec![11, 12, 13]);
}
