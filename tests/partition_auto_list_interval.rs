//! Wave P6 (Gap N): `AUTO LIST` / `LIST (...) AUTOMATIC` and `RANGE (...) INTERVAL (...)`
//! partitioning: auto-materialization, index/trigger inheritance, transactions, moving `UPDATE`,
//! pruning, `O(1)` drop, reopen persistence, and branch isolation.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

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

fn strings(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| match &r.values[0] {
            Value::String(s) => s.clone(),
            other => panic!("not a string: {other:?}"),
        })
        .collect()
}

fn child_names(db: &EmbeddedDatabase, parent: &str) -> Vec<String> {
    strings(
        db,
        &format!(
            "SELECT c.relname FROM pg_partition_tree('{parent}') t \
             JOIN pg_class c ON c.oid = t.relid \
             WHERE t.level > 0 ORDER BY c.relname"
        ),
    )
}

fn child_count(db: &EmbeddedDatabase, parent: &str) -> usize {
    child_names(db, parent).len()
}

#[test]
fn auto_list_materializes_namespaces_inherits_indexes_triggers_and_drops_o1() {
    let dir = tempfile::tempdir().unwrap();
    let child_acme: String;
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute(
            "CREATE TABLE tenant_docs (
                id INT NOT NULL,
                tenant_id TEXT NOT NULL,
                note TEXT,
                PRIMARY KEY (id, tenant_id)
            ) PARTITION BY LIST (tenant_id) AUTOMATIC",
        )
        .unwrap();
        db.execute("CREATE INDEX idx_tenant_docs_note ON tenant_docs (note)")
            .unwrap();
        db.execute("CREATE TABLE tenant_audit (doc_id INT NOT NULL, tenant TEXT NOT NULL)")
            .unwrap();
        db.execute(
            "CREATE OR REPLACE FUNCTION log_tenant_doc() RETURNS trigger LANGUAGE plpgsql AS $$
             BEGIN
                 INSERT INTO tenant_audit VALUES (NEW.id, NEW.tenant_id);
                 RETURN NEW;
             END;
             $$",
        )
        .unwrap();
        db.execute(
            "CREATE TRIGGER trg_tenant_audit AFTER INSERT ON tenant_docs
             FOR EACH ROW EXECUTE FUNCTION log_tenant_doc()",
        )
        .unwrap();

        // Single-row + multi-row inserts auto-create child partitions.
        db.execute("INSERT INTO tenant_docs VALUES (1, 'acme', 'hello')")
            .unwrap();
        db.execute("INSERT INTO tenant_docs VALUES (2, 'beta', 'world'), (3, 'acme', 'again')")
            .unwrap();
        assert_eq!(child_count(&db, "tenant_docs"), 2);
        assert_eq!(ints(&db, "SELECT id FROM tenant_docs ORDER BY id"), vec![1, 2, 3]);
        assert_eq!(ints(&db, "SELECT doc_id FROM tenant_audit ORDER BY doc_id"), vec![1, 2, 3]);

        // Explicit BEGIN ... INSERT ... COMMIT must not deadlock when auto-creating a child.
        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO tenant_docs VALUES (4, 'gamma', 'tx')")
            .unwrap();
        db.execute("COMMIT").unwrap();
        assert_eq!(child_count(&db, "tenant_docs"), 3);

        // Cross-partition UPDATE to an unseen tenant auto-creates the destination child.
        db.execute("UPDATE tenant_docs SET tenant_id = 'delta' WHERE id = 2")
            .unwrap();
        assert_eq!(child_count(&db, "tenant_docs"), 4);
        assert_eq!(
            ints(&db, "SELECT id FROM tenant_docs WHERE tenant_id = 'delta'"),
            vec![2]
        );
        assert_eq!(
            ints(&db, "SELECT id FROM tenant_docs WHERE tenant_id = 'beta'"),
            Vec::<i64>::new()
        );

        // Pruning hits only the matching child partition.
        let plan = strings(
            &db,
            "EXPLAIN SELECT id FROM tenant_docs WHERE tenant_id = 'acme'",
        )
        .join("\n");
        let children = child_names(&db, "tenant_docs");
        child_acme = children
            .iter()
            .find(|c| {
                ints(&db, &format!("SELECT id FROM \"{c}\" ORDER BY id")) == vec![1, 3]
            })
            .expect("acme child partition")
            .clone();
        assert!(
            plan.contains(&child_acme),
            "expected EXPLAIN to mention {child_acme}, got:\n{plan}"
        );

        // Secondary index inherited onto auto-created child partition.
        let child_idx_count = db
            .query(
                &format!(
                    "SELECT indexname FROM pg_indexes WHERE tablename = '{child_acme}'"
                ),
                &[],
            )
            .unwrap()
            .len();
        assert!(
            child_idx_count >= 1,
            "expected inherited index on {child_acme}"
        );

        // O(1) drop of one namespace partition leaves the other tenants intact.
        db.execute(&format!("DROP TABLE \"{child_acme}\"")).unwrap();
        assert_eq!(child_count(&db, "tenant_docs"), 3);
        assert_eq!(ints(&db, "SELECT id FROM tenant_docs ORDER BY id"), vec![2, 4]);

        // AUTO LIST alias works identically.
        db.execute(
            "CREATE TABLE ns_items (id INT NOT NULL, ns TEXT NOT NULL, PRIMARY KEY (id, ns)) PARTITION BY AUTO LIST (ns)",
        )
        .unwrap();
        db.execute("INSERT INTO ns_items VALUES (10, 'alpha'), (20, 'omega')")
            .unwrap();
        assert_eq!(child_count(&db, "ns_items"), 2);

        // AUTO LIST on a non-main branch stays isolated from main.
        db.execute("CREATE BRANCH ns_dev AS OF NOW").unwrap();
        db.execute("USE BRANCH ns_dev").unwrap();
        db.execute("INSERT INTO ns_items VALUES (30, 'branch_only')")
            .unwrap();
        assert_eq!(
            ints(&db, "SELECT id FROM ns_items WHERE ns = 'branch_only'"),
            vec![30]
        );
        db.execute("USE BRANCH main").unwrap();
        assert_eq!(
            ints(&db, "SELECT id FROM ns_items WHERE ns = 'branch_only'"),
            Vec::<i64>::new()
        );
    }

    // Reopen persistence: auto_spec survives restart and continues materializing.
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(ints(&db, "SELECT id FROM tenant_docs ORDER BY id"), vec![2, 4]);
    db.execute("INSERT INTO tenant_docs VALUES (5, 'epsilon', 'after_reopen')")
        .unwrap();
    assert_eq!(child_count(&db, "tenant_docs"), 4);
    assert_eq!(ints(&db, "SELECT id FROM tenant_docs ORDER BY id"), vec![2, 4, 5]);
}

#[test]
fn interval_partitioning_date_timestamp_month_and_numeric_buckets() {
    let dir = tempfile::tempdir().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    // Daily DATE interval partitioning.
    db.execute(
        "CREATE TABLE ev_day (id INT NOT NULL, day DATE NOT NULL, PRIMARY KEY (id, day))
         PARTITION BY RANGE (day) INTERVAL ('1 day')",
    )
    .unwrap();
    db.execute("INSERT INTO ev_day VALUES (1, '2026-01-10'), (2, '2026-01-10'), (3, '2026-01-12')")
        .unwrap();
    assert_eq!(child_count(&db, "ev_day"), 2);
    assert_eq!(
        ints(&db, "SELECT id FROM ev_day WHERE day = '2026-01-10' ORDER BY id"),
        vec![1, 2]
    );
    assert_eq!(ints(&db, "SELECT id FROM ev_day ORDER BY id"), vec![1, 2, 3]);

    // Monthly DATE interval partitioning (out-of-order inserts).
    db.execute(
        "CREATE TABLE ev_month (id INT NOT NULL, day DATE NOT NULL, PRIMARY KEY (id, day))
         PARTITION BY RANGE (day) INTERVAL ('1 month')",
    )
    .unwrap();
    db.execute("INSERT INTO ev_month VALUES (1, '2026-05-15'), (2, '2026-02-28'), (3, '2026-02-01')")
        .unwrap();
    assert_eq!(child_count(&db, "ev_month"), 2);
    assert_eq!(
        ints(&db, "SELECT id FROM ev_month WHERE day >= '2026-02-01' AND day < '2026-03-01' ORDER BY id"),
        vec![2, 3]
    );

    // Numeric interval partitioning including negative keys and INSERT ... SELECT.
    db.execute(
        "CREATE TABLE ev_num (id INT NOT NULL, bucket INT NOT NULL, PRIMARY KEY (id, bucket))
         PARTITION BY RANGE (bucket) INTERVAL (100)",
    )
    .unwrap();
    db.execute("CREATE TABLE src_num (id INT NOT NULL, bucket INT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO src_num VALUES (1, -50), (2, 0), (3, 99), (4, 150), (5, -150)")
        .unwrap();
    db.execute("INSERT INTO ev_num SELECT id, bucket FROM src_num")
        .unwrap();
    assert_eq!(child_count(&db, "ev_num"), 4);
    assert_eq!(
        ints(&db, "SELECT id FROM ev_num WHERE bucket >= 0 AND bucket < 100 ORDER BY id"),
        vec![2, 3]
    );
    assert_eq!(
        ints(&db, "SELECT id FROM ev_num WHERE bucket < 0 ORDER BY id"),
        vec![1, 5]
    );
}
