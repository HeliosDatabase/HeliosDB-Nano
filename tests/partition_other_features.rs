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
