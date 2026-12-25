//! The rest of the engine on a partitioned table: reading a past state through
//! the table, a materialized view over it, a vector index per partition, and
//! row-level security policies declared on the table.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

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

fn range_table(db: &EmbeddedDatabase) {
    db.execute("CREATE TABLE m (id INT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (10) TO (20)")
        .unwrap();
}

#[test]
fn a_past_state_is_read_through_the_partitioned_table() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    range_table(&db);
    db.execute("INSERT INTO m VALUES (1, 100), (11, 200)").unwrap();
    db.execute("UPDATE m SET v = 0").unwrap();
    assert_eq!(ints(&db, "SELECT v FROM m ORDER BY id"), vec![0, 0]);
    // the change number at which both partitions still had their first values
    let before = (1..=64u64)
        .find(|scn| {
            db.query(&format!("SELECT v FROM m AS OF SCN {scn} ORDER BY id"), &[])
                .is_ok_and(|rows| rows.iter().map(|r| int(&r.values[0])).collect::<Vec<_>>() == [100, 200])
        })
        .expect("a change number at which the table had its first values");
    // with a predicate on the partition key (one partition is scanned) and without
    assert_eq!(
        ints(&db, &format!("SELECT v FROM m AS OF SCN {before} WHERE id = 11")),
        vec![200]
    );
    assert_eq!(
        ints(&db, &format!("SELECT sum(v) FROM m AS OF SCN {before}")),
        vec![300]
    );
    assert_eq!(ints(&db, "SELECT sum(v) FROM m"), vec![0]);
}

#[test]
fn a_materialized_view_over_a_partitioned_table_is_refreshed_from_every_partition() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    range_table(&db);
    db.execute("INSERT INTO m VALUES (1, 5), (11, 7)").unwrap();
    db.execute("CREATE MATERIALIZED VIEW m_total AS SELECT count(*) AS c, sum(v) AS s FROM m")
        .unwrap();
    assert_eq!(ints(&db, "SELECT c FROM m_total"), vec![2]);
    db.execute("INSERT INTO m VALUES (2, 1), (12, 1), (13, 1)").unwrap();
    db.execute("CREATE TABLE m_3 PARTITION OF m FOR VALUES FROM (20) TO (30)")
        .unwrap();
    db.execute("INSERT INTO m VALUES (21, 10)").unwrap();
    db.execute("REFRESH MATERIALIZED VIEW m_total").unwrap();
    assert_eq!(ints(&db, "SELECT c FROM m_total"), vec![6]);
    assert_eq!(ints(&db, "SELECT s FROM m_total"), vec![25]);
}

#[test]
fn nearest_neighbours_through_a_partitioned_table_with_a_vector_index_per_partition() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE items (id INT NOT NULL, vec VECTOR(3)) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE items_lo PARTITION OF items FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE items_hi PARTITION OF items FOR VALUES FROM (10) TO (20)")
        .unwrap();
    // the distance to the origin is the first component: ids 1, 12, 3, 14 in that order
    db.execute("INSERT INTO items VALUES (3, '[3.0,0.0,0.0]'), (14, '[4.0,0.0,0.0]')")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, '[1.0,0.0,0.0]'), (12, '[2.0,0.0,0.0]')")
        .unwrap();
    db.execute("CREATE INDEX items_ann ON items USING hnsw (vec)").unwrap();
    db.execute("INSERT INTO items VALUES (15, '[0.5,0.0,0.0]')").unwrap();
    let q = vec![Value::Vector(vec![0.0, 0.0, 0.0])];
    let rows = db
        .query_params("SELECT id FROM items ORDER BY vec <-> $1 LIMIT 3", &q)
        .unwrap();
    assert_eq!(
        rows.iter().map(|r| int(&r.values[0])).collect::<Vec<_>>(),
        vec![15, 1, 12]
    );
    // straight from one partition, through its own index
    let rows = db
        .query_params("SELECT id FROM items_hi ORDER BY vec <-> $1 LIMIT 2", &q)
        .unwrap();
    assert_eq!(rows.iter().map(|r| int(&r.values[0])).collect::<Vec<_>>(), vec![15, 12]);
}

#[test]
fn a_policy_on_the_partitioned_table_filters_reads_and_refuses_writes_through_it() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    range_table(&db);
    db.execute("INSERT INTO m VALUES (1, 1), (2, 2), (11, 1), (12, 2)")
        .unwrap();
    let tenant = db
        .tenant_manager
        .register_tenant("partition-rls".to_string(), IsolationMode::SharedSchema);
    db.tenant_manager.set_current_context(TenantContext {
        tenant_id: tenant.id,
        user_id: "alice".to_string(),
        roles: vec!["member".to_string()],
        isolation_mode: IsolationMode::SharedSchema,
    });
    db.tenant_manager.create_rls_policy(
        "m".to_string(),
        "only_ones".to_string(),
        "rows with v = 1".to_string(),
        RLSCommand::All,
        "v = 1".to_string(),
        None,
    );
    // reads through the table see the policy's rows of every partition
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![1, 11]);
    assert_eq!(ints(&db, "SELECT id FROM m WHERE id >= 10"), vec![11]);
    // a partition read by name is under its own policies (it has none), as in
    // PostgreSQL; the policies of `m` govern reads that name `m`
    assert_eq!(ints(&db, "SELECT id FROM m_1 ORDER BY id"), vec![1, 2]);
    // writes through the parent now enforce the parent's RLS policy (v = 1)
    let err = db.execute("INSERT INTO m VALUES (3, 2)").expect_err("INSERT v=2").to_string();
    assert!(err.contains("row-level security"), "INSERT: {err}");
    assert_eq!(db.execute("UPDATE m SET v = 1 WHERE id = 2").unwrap(), 0);
    assert_eq!(db.execute("DELETE FROM m WHERE id = 12").unwrap(), 0);
    db.tenant_manager.clear_current_context();
    assert_eq!(ints(&db, "SELECT count(*) FROM m"), vec![4]);
}

#[test]
fn only_reads_the_named_table_and_not_its_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    range_table(&db);
    db.execute("INSERT INTO m VALUES (1, 1), (2, 2), (11, 1)").unwrap();
    // a partitioned table holds no rows of its own
    assert_eq!(ints(&db, "SELECT count(*) FROM ONLY m"), vec![0]);
    assert!(ints(&db, "SELECT id FROM ONLY m WHERE id = 1").is_empty());
    assert!(ints(&db, "SELECT x.id FROM ONLY m AS x ORDER BY x.id").is_empty());
    assert_eq!(
        db.query_params("SELECT count(*) FROM ONLY m WHERE id > $1", &[Value::Int4(0)])
            .unwrap()
            .iter()
            .map(|r| int(&r.values[0]))
            .collect::<Vec<_>>(),
        vec![0]
    );
    // a partition, and an ordinary table, are read as without ONLY
    assert_eq!(ints(&db, "SELECT id FROM ONLY m_1 ORDER BY id"), vec![1, 2]);
    assert_eq!(
        ints(&db, "SELECT m.id FROM m JOIN ONLY m_1 o ON o.id = m.id ORDER BY m.id"),
        vec![1, 2]
    );
    // the same table without ONLY, in the same statement, is read whole
    assert_eq!(
        ints(&db, "SELECT count(*) FROM m WHERE id NOT IN (SELECT id FROM ONLY m)"),
        vec![3]
    );
    assert_eq!(ints(&db, "SELECT count(*) FROM m"), vec![3]);

    // UPDATE ONLY / DELETE FROM ONLY target only the parent's own storage (0 rows on standard partitioned table)
    assert_eq!(db.execute("DELETE FROM ONLY m").unwrap(), 0);
    assert_eq!(db.execute("UPDATE ONLY m SET v = 0").unwrap(), 0);
    let err = db.execute("TRUNCATE ONLY m").unwrap_err().to_string();
    assert!(err.contains("cannot truncate only a partitioned table"), "{err}");
    assert_eq!(ints(&db, "SELECT count(*) FROM m"), vec![3]);
    db.execute("TRUNCATE ONLY m_1").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m"), vec![11]);
}

#[test]
fn only_reads_the_rows_a_converted_table_still_holds_itself() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE old (id INT NOT NULL, v INT)").unwrap();
    db.execute("INSERT INTO old VALUES (1, 1), (11, 1)").unwrap();
    db.execute("ALTER TABLE old PARTITION BY RANGE (id)").unwrap();
    db.execute("CREATE TABLE old_1 PARTITION OF old FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE old_2 PARTITION OF old FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO old VALUES (2, 2)").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM old ORDER BY id"), vec![1, 2, 11]);
    assert_eq!(ints(&db, "SELECT id FROM ONLY old ORDER BY id"), vec![1, 11]);
    db.execute("ALTER TABLE old REDISTRIBUTE").unwrap();
    assert!(ints(&db, "SELECT id FROM ONLY old").is_empty());
    assert_eq!(ints(&db, "SELECT id FROM old ORDER BY id"), vec![1, 2, 11]);
}

/// Both ways a database is carried over: the binary dump and the SQL script.
fn copies(db: &EmbeddedDatabase) -> Vec<(&'static str, EmbeddedDatabase)> {
    let dir = tempfile::tempdir().unwrap();
    let (file, script) = (dir.path().join("all.dump"), dir.path().join("all.sql"));
    db.dump_full(&file).unwrap();
    let mut from_file = EmbeddedDatabase::new_in_memory().unwrap();
    from_file.restore_from_dump(&file).unwrap();
    db.dump_sql(&script).unwrap();
    let from_script = EmbeddedDatabase::new_in_memory().unwrap();
    let text = std::fs::read_to_string(&script).unwrap();
    from_script
        .execute_sql_script(&text)
        .unwrap_or_else(|e| panic!("{e}\n{text}"));
    vec![("binary dump", from_file), ("SQL dump", from_script)]
}

#[test]
fn a_dump_keeps_how_rows_find_their_partition() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        // By an expression.
        "CREATE TABLE names (id INT, name TEXT) PARTITION BY LIST (lower(name))",
        "CREATE TABLE names_a PARTITION OF names FOR VALUES IN ('ann', 'abe')",
        "CREATE TABLE names_rest PARTITION OF names DEFAULT",
        "INSERT INTO names VALUES (1, 'Ann'), (2, 'BOB'), (3, 'ABE')",
        // Partitions that make themselves.
        "CREATE TABLE tenants (id INT, tenant TEXT) PARTITION BY LIST (tenant) AUTOMATIC",
        "INSERT INTO tenants VALUES (1, 'x'), (2, 'y'), (3, 'x')",
        "CREATE TABLE days (id INT, day DATE NOT NULL) PARTITION BY RANGE (day) INTERVAL ('1 month')",
        "INSERT INTO days VALUES (1, '2026-01-15'), (2, '2026-03-01')",
        // With the hash functions of PostgreSQL, and with those of this database.
        "SET partition_hash_mode = 'postgres'",
        "CREATE TABLE pg_hash (id INT, v TEXT) PARTITION BY HASH (id)",
        "CREATE TABLE pg_hash_0 PARTITION OF pg_hash FOR VALUES WITH (MODULUS 2, REMAINDER 0)",
        "CREATE TABLE pg_hash_1 PARTITION OF pg_hash FOR VALUES WITH (MODULUS 2, REMAINDER 1)",
        "RESET partition_hash_mode",
        "CREATE TABLE own_hash (id INT, v TEXT) PARTITION BY HASH (id)",
        "CREATE TABLE own_hash_0 PARTITION OF own_hash FOR VALUES WITH (MODULUS 2, REMAINDER 0)",
        "CREATE TABLE own_hash_1 PARTITION OF own_hash FOR VALUES WITH (MODULUS 2, REMAINDER 1)",
        "INSERT INTO pg_hash SELECT i, 'x' FROM generate_series(1, 40) AS i",
        "INSERT INTO own_hash SELECT i, 'x' FROM generate_series(1, 40) AS i",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let halves = |db: &EmbeddedDatabase, table: &str| {
        let half = |n: u32| ints(db, &format!("SELECT id FROM {table}_{n} ORDER BY id"));
        (half(0), half(1))
    };
    assert_ne!(
        halves(&db, "pg_hash"),
        halves(&db, "own_hash"),
        "the two hash modes agree on 40 keys"
    );
    for (how, copy) in copies(&db) {
        copy.execute("INSERT INTO names VALUES (4, 'ANN'), (5, 'Zoe')").unwrap();
        assert_eq!(
            ints(&copy, "SELECT id FROM names_a ORDER BY id"),
            vec![1, 3, 4],
            "{how}"
        );
        assert_eq!(
            ints(&copy, "SELECT id FROM names WHERE lower(name) = 'ann' ORDER BY id"),
            vec![1, 4],
            "{how}"
        );
        copy.execute("INSERT INTO tenants VALUES (4, 'brand new'), (5, 'y')")
            .unwrap();
        assert_eq!(
            ints(&copy, "SELECT id FROM tenants WHERE tenant = 'y' ORDER BY id"),
            vec![2, 5],
            "{how}"
        );
        copy.execute("INSERT INTO days VALUES (3, '2026-01-31'), (4, '2027-12-31')")
            .unwrap();
        assert_eq!(
            ints(&copy, "SELECT id FROM days WHERE day < '2026-02-01' ORDER BY id"),
            vec![1, 3],
            "{how}"
        );
        for table in ["pg_hash", "own_hash"] {
            assert_eq!(halves(&copy, table), halves(&db, table), "{how}");
            copy.execute(&format!(
                "INSERT INTO {table} SELECT i, 'y' FROM generate_series(1, 40) AS i"
            ))
            .unwrap();
            for id in 1..=40 {
                let found = ints(&copy, &format!("SELECT count(*) FROM {table} WHERE id = {id}"));
                assert_eq!(found, vec![2], "{how}: {table} id {id}");
            }
        }
        // The partitions a dump brings are the ones the next dump takes.
        for (again, third) in copies(&copy) {
            let count = |db: &EmbeddedDatabase, sql: &str| ints(db, sql);
            for sql in [
                "SELECT count(*) FROM days",
                "SELECT count(*) FROM own_hash_1",
                "SELECT count(*) FROM names_a",
            ] {
                assert_eq!(count(&third, sql), count(&copy, sql), "{how}, then {again}: {sql}");
            }
        }
    }
}

/// The rows of a query as text, one string per row.
fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    let found = db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
    let text = |value: &Value| match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    found
        .iter()
        .map(|row| row.values.iter().map(text).collect::<Vec<_>>().join("|"))
        .collect()
}

/// `m` is partitioned, `p` is not; all else is the same. Each step is a statement on both,
/// or one that only a partitioned table has (`None` for `p`).
fn a_long_life(db: &EmbeddedDatabase) -> Vec<u64> {
    let both = |sql: &str| {
        for table in ["m", "p"] {
            let sql = sql.replace('@', table);
            db.execute(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    };
    let only_m = |sql: &str| {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    };
    let mut times = Vec::new();
    let mut now = || times.push(db.storage.snapshot_manager().current_scn() - 1);
    only_m("CREATE TABLE m (id INT NOT NULL, a TEXT, b INT) PARTITION BY RANGE (id)");
    only_m("CREATE TABLE p (id INT NOT NULL, a TEXT, b INT)");
    only_m("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)");
    both("INSERT INTO @ VALUES (1, 'one', 10), (2, 'two', 20)");
    now();
    only_m("CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (10) TO (20)");
    both("INSERT INTO @ VALUES (11, 'eleven', 110)");
    now();
    both("ALTER TABLE @ ADD COLUMN c INT DEFAULT 7");
    now();
    both("UPDATE @ SET c = 8, b = b + 1 WHERE id = 2");
    now();
    both("ALTER TABLE @ DROP COLUMN a");
    now();
    both("INSERT INTO @ VALUES (3, 30, 9), (12, 120, 9)");
    both("UPDATE @ SET b = 0 WHERE id = 1");
    now();
    db.execute("BEGIN").unwrap();
    both("ALTER TABLE @ DROP COLUMN b");
    both("ALTER TABLE @ ADD COLUMN d TEXT DEFAULT 'new'");
    db.execute("COMMIT").unwrap();
    now();
    both("ALTER TABLE @ RENAME COLUMN c TO cc");
    both("DELETE FROM @ WHERE id IN (2, 12)");
    now();
    times
}

#[test]
fn the_past_of_a_partitioned_table_is_that_of_a_plain_one() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let times = a_long_life(&db);
    let mut seen = Vec::new();
    for at in &times {
        let then = |table: &str| rows(&db, &format!("SELECT * FROM {table} AS OF SCN {at} ORDER BY id"));
        assert_eq!(then("m"), then("p"), "at {at} of {times:?}");
        seen.push(then("p"));
        let one = |table: &str| rows(&db, &format!("SELECT id FROM {table} AS OF SCN {at} WHERE id = 11"));
        assert_eq!(one("m"), one("p"), "id 11 at {at}");
    }
    assert_eq!(seen[0], vec!["1|one|10", "2|two|20"]);
    assert_eq!(seen[3], vec!["1|one|10|7", "2|two|21|8", "11|eleven|110|7"]);
    assert_eq!(seen[5], vec!["1|0|7", "2|21|8", "3|30|9", "11|110|7", "12|120|9"]);
    assert_eq!(seen[7], vec!["1|7|new", "3|9|new", "11|7|new"]);
    // Before its first partition the table held nothing.
    let first = (1..times[0])
        .find(|at| {
            db.query(&format!("SELECT * FROM m AS OF SCN {at}"), &[])
                .is_ok_and(|rows| rows.is_empty())
        })
        .expect("a time at which the table had no partition");
    assert_eq!(
        rows(&db, &format!("SELECT id, a, b FROM m AS OF SCN {first} WHERE id = 1")).len(),
        0
    );
}

#[test]
fn a_branch_keeps_the_columns_it_was_made_with() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for (table, clause) in [("m", " PARTITION BY RANGE (id)"), ("p", "")] {
        db.execute(&format!(
            "CREATE TABLE {table} (id INT NOT NULL, a TEXT, b INT, c INT){clause}"
        ))
        .unwrap();
    }
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE m_2 PARTITION OF m DEFAULT").unwrap();
    let both = |sql: &str| {
        for table in ["m", "p"] {
            let sql = sql.replace('@', table);
            db.execute(&sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
    };
    let same = |what: &str| {
        let [m, p] = ["m", "p"].map(|table| rows(&db, &format!("SELECT * FROM {table} ORDER BY id")));
        assert_eq!(m, p, "{what}");
        p
    };
    both("INSERT INTO @ VALUES (1, 'one', 10, 100), (11, 'eleven', 110, 1100)");
    db.execute("CREATE BRANCH before_drop").unwrap();
    both("ALTER TABLE @ DROP COLUMN a");
    db.execute("CREATE BRANCH after_drop").unwrap();
    both("INSERT INTO @ VALUES (2, 20, 200)");
    both("ALTER TABLE @ DROP COLUMN b");
    assert_eq!(same("main"), vec!["1|100", "2|200", "11|1100"]);
    db.execute("USE BRANCH after_drop").unwrap();
    assert_eq!(same("after_drop"), vec!["1|10|100", "11|110|1100"]);
    both("UPDATE @ SET b = b + 1");
    assert_eq!(same("after_drop, changed"), vec!["1|11|100", "11|111|1100"]);
    db.execute("USE BRANCH before_drop").unwrap();
    assert_eq!(same("before_drop"), vec!["1|one|10|100", "11|eleven|110|1100"]);
    db.execute("USE BRANCH main").unwrap();
    assert_eq!(same("main again"), vec!["1|100", "2|200", "11|1100"]);
}
