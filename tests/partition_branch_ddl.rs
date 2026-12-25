//! Wave P5 (Gap K): Partition DDL on non-main branches (`bmeta:{level}:part*`),
//! isolation from `main`, reopen persistence (`has_partitions`), and
//! `MERGE BRANCH` topology replay / `55000` divergence / `23514` DEFAULT checks.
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

#[test]
fn branch_create_partitioned_table_and_children_isolated_from_main() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute("CREATE BRANCH dev AS OF NOW").unwrap();
        db.execute("USE BRANCH dev").unwrap();

        // Standard RANGE partitioned table + sub-partitioned child on branch.
        db.execute("CREATE TABLE br_ev (id INT NOT NULL, region TEXT NOT NULL, PRIMARY KEY (id, region)) PARTITION BY RANGE (id)")
            .unwrap();
        db.execute("CREATE TABLE br_ev_lo PARTITION OF br_ev FOR VALUES FROM (0) TO (10) PARTITION BY LIST (region)")
            .unwrap();
        db.execute("CREATE TABLE br_ev_lo_us PARTITION OF br_ev_lo FOR VALUES IN ('us')")
            .unwrap();
        db.execute("CREATE TABLE br_ev_lo_eu PARTITION OF br_ev_lo FOR VALUES IN ('eu')")
            .unwrap();
        db.execute("CREATE TABLE br_ev_hi PARTITION OF br_ev FOR VALUES FROM (10) TO (20)")
            .unwrap();
        db.execute("INSERT INTO br_ev VALUES (1, 'us'), (2, 'eu'), (15, 'us')")
            .unwrap();
        assert_eq!(ints(&db, "SELECT id FROM br_ev_lo_us"), vec![1]);
        assert_eq!(ints(&db, "SELECT id FROM br_ev_lo_eu"), vec![2]);
        assert_eq!(ints(&db, "SELECT id FROM br_ev_hi"), vec![15]);
        // Duplicate PK enforced on branch partition.
        assert!(db.execute("INSERT INTO br_ev VALUES (1, 'us')").is_err());

        // Cross-partition UPDATE moves row on branch.
        db.execute("UPDATE br_ev SET id = 12 WHERE id = 1").unwrap();
        assert_eq!(ints(&db, "SELECT id FROM br_ev_lo_us"), Vec::<i64>::new());
        assert_eq!(ints(&db, "SELECT id FROM br_ev_hi ORDER BY id"), vec![12, 15]);

        // Expression key and MySQL inline syntax on branch.
        db.execute("CREATE TABLE br_expr (id INT NOT NULL, email TEXT NOT NULL) PARTITION BY LIST (lower(email))")
            .unwrap();
        db.execute("CREATE TABLE br_expr_a PARTITION OF br_expr FOR VALUES IN ('a@x.com')")
            .unwrap();
        db.execute("INSERT INTO br_expr VALUES (1, 'A@X.COM')").unwrap();
        assert_eq!(ints(&db, "SELECT id FROM br_expr_a"), vec![1]);

        db.execute(
            "CREATE TABLE br_my (id INT NOT NULL) PARTITION BY RANGE (id) \
             (PARTITION br_my_p0 VALUES LESS THAN (5), PARTITION br_my_p1 VALUES LESS THAN MAXVALUE)",
        )
        .unwrap();
        db.execute("INSERT INTO br_my VALUES (2), (9)").unwrap();
        assert_eq!(ints(&db, "SELECT id FROM br_my_p0"), vec![2]);
        assert_eq!(ints(&db, "SELECT id FROM br_my_p1"), vec![9]);

        // Catalog inspection on branch sees branch-only partition tree.
        assert_eq!(
            ints(
                &db,
                "SELECT count(*) FROM pg_partitioned_table pt JOIN pg_class c ON c.oid = pt.partrelid WHERE c.relname = 'br_ev'"
            ),
            vec![1]
        );
        assert_eq!(
            ints(&db, "SELECT count(*) FROM pg_partition_tree('br_ev')"),
            vec![5]
        );

        // Main is completely isolated.
        db.execute("USE BRANCH main").unwrap();
        assert!(db.query("SELECT * FROM br_ev", &[]).is_err());
        assert!(db.query("SELECT * FROM br_expr", &[]).is_err());
        assert!(db.query("SELECT * FROM br_my", &[]).is_err());
    }

    // Reopen verifies `db_has_partition_records` detects `bmeta:*:partkey:` records.
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    db.execute("USE BRANCH dev").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM br_ev_hi ORDER BY id"), vec![12, 15]);
    assert_eq!(ints(&db, "SELECT id FROM br_expr_a"), vec![1]);
    assert_eq!(ints(&db, "SELECT id FROM br_my_p0"), vec![2]);
    db.execute("USE BRANCH main").unwrap();
    assert!(db.query("SELECT * FROM br_ev", &[]).is_err());
}

#[test]
fn branch_attach_detach_drop_and_add_column_cascade() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE m (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE m_d PARTITION OF m DEFAULT").unwrap();
    db.execute("CREATE TABLE p (id INT NOT NULL, v TEXT)").unwrap();
    db.execute("INSERT INTO p VALUES (12, 'pre')").unwrap();
    db.execute("INSERT INTO m VALUES (1, 'main')").unwrap();

    db.execute("CREATE BRANCH dev AS OF NOW").unwrap();
    db.execute("USE BRANCH dev").unwrap();

    // Attach inherited plain table `p` on branch.
    db.execute("ALTER TABLE m ATTACH PARTITION p FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO m VALUES (15, 'routed')").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM p ORDER BY id"), vec![12, 15]);
    // Bound is enforced on direct writes to branch-attached `p`.
    assert!(db.execute("INSERT INTO p VALUES (99, 'bad')").is_err());

    // Detach inherited `m_1` on branch: out-of-bound direct write succeeds on dev, still refused on main.
    db.execute("ALTER TABLE m DETACH PARTITION m_1").unwrap();
    db.execute("INSERT INTO m_1 VALUES (500, 'detached')").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m_1 ORDER BY id"), vec![1, 500]);

    // ADD COLUMN on parent cascades to remaining branch partitions (p and m_d).
    db.execute("ALTER TABLE m ADD COLUMN tag TEXT DEFAULT 'v1'")
        .unwrap();
    let tags = db.query("SELECT tag FROM p WHERE id = 12", &[]).unwrap();
    assert_eq!(tags[0].values[0], Value::String("v1".into()));

    // Drop child `m_d` on branch leaves main intact.
    db.execute("DROP TABLE m_d").unwrap();
    assert!(db.query("SELECT * FROM m_d", &[]).is_err());

    db.execute("USE BRANCH main").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m_1"), vec![1]);
    assert!(db.execute("INSERT INTO m_1 VALUES (500, 'bad')").is_err());
    assert_eq!(ints(&db, "SELECT count(*) FROM m_d"), vec![0]);
    assert_eq!(ints(&db, "SELECT id FROM p"), vec![12]);
    // `p` is still standalone on main.
    db.execute("INSERT INTO p VALUES (99, 'ok_on_main')").unwrap();
}

#[test]
fn merge_branch_replays_partition_ddl_and_detects_divergence_55000() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // 1. Branch creates a brand new partitioned table + partitions + rows, merges into main.
    db.execute("CREATE BRANCH feat_new AS OF NOW").unwrap();
    db.execute("USE BRANCH feat_new").unwrap();
    db.execute("CREATE TABLE orders (id INT NOT NULL, note TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE orders_1 PARTITION OF orders FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE orders_2 PARTITION OF orders FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO orders VALUES (3, 'a'), (14, 'b')")
        .unwrap();
    db.execute("USE BRANCH main").unwrap();
    db.execute("MERGE BRANCH feat_new INTO main").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM orders_1"), vec![3]);
    assert_eq!(ints(&db, "SELECT id FROM orders_2"), vec![14]);
    db.execute("INSERT INTO orders VALUES (7, 'main_routed')").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM orders_1 ORDER BY id"), vec![3, 7]);
    assert!(db.execute("INSERT INTO orders_1 VALUES (15, 'bad')").is_err());

    // 2. Branch adds a partition to main's existing table and detaches another, merges cleanly.
    db.execute("CREATE TABLE m (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE m_d PARTITION OF m DEFAULT").unwrap();
    db.execute("INSERT INTO m VALUES (2, 'main')").unwrap();

    db.execute("CREATE BRANCH feat_topo AS OF NOW").unwrap();
    db.execute("USE BRANCH feat_topo").unwrap();
    db.execute("CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO m VALUES (12, 'dev')").unwrap();
    db.execute("ALTER TABLE m DETACH PARTITION m_1").unwrap();
    db.execute("USE BRANCH main").unwrap();
    db.execute("MERGE BRANCH feat_topo INTO main").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m_2"), vec![12]);
    // `m_1` is now detached on main, so out-of-bound insert succeeds.
    db.execute("INSERT INTO m_1 VALUES (99, 'standalone')").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM m ORDER BY id"), vec![12]);

    // 3. Divergent topology conflict (55000): both main and dev mutate `m` after fork.
    db.execute("CREATE BRANCH feat_div AS OF NOW").unwrap();
    db.execute("USE BRANCH feat_div").unwrap();
    db.execute("CREATE TABLE m_3 PARTITION OF m FOR VALUES FROM (20) TO (30)")
        .unwrap();
    db.execute("USE BRANCH main").unwrap();
    db.execute("CREATE TABLE m_main_extra PARTITION OF m FOR VALUES FROM (30) TO (40)")
        .unwrap();
    let err = db.execute("MERGE BRANCH feat_div INTO main").unwrap_err().to_string();
    assert!(
        err.contains("diverged") || err.contains("55000"),
        "expected 55000 divergence error, got: {err}"
    );
    assert!(db.query("SELECT * FROM m_3", &[]).is_err());

    // 4. Target DEFAULT conflict (23514): dev adds m_def_hit (40..50) while main inserts (45) into m_d.
    db.execute("CREATE BRANCH feat_def AS OF NOW").unwrap();
    db.execute("USE BRANCH feat_def").unwrap();
    db.execute("CREATE TABLE m_def_hit PARTITION OF m FOR VALUES FROM (40) TO (50)")
        .unwrap();
    db.execute("USE BRANCH main").unwrap();
    db.execute("INSERT INTO m VALUES (45, 'in_default')").unwrap();
    let err = db.execute("MERGE BRANCH feat_def INTO main").unwrap_err().to_string();
    assert!(
        err.contains("m_d") && err.contains("would be violated by some row"),
        "expected 23514 default conflict, got: {err}"
    );
    assert!(db.query("SELECT * FROM m_def_hit", &[]).is_err());

    // 5. Branch-to-branch merge replays partition DDL cleanly.
    db.execute("CREATE BRANCH b_parent AS OF NOW").unwrap();
    db.execute("USE BRANCH b_parent").unwrap();
    db.execute("CREATE BRANCH b_child AS OF NOW").unwrap();
    db.execute("USE BRANCH b_child").unwrap();
    db.execute("CREATE TABLE bp (id INT NOT NULL) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE bp_1 PARTITION OF bp FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("INSERT INTO bp VALUES (4)").unwrap();
    db.execute("USE BRANCH b_parent").unwrap();
    db.execute("MERGE BRANCH b_child INTO b_parent").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM bp_1"), vec![4]);
    db.execute("USE BRANCH main").unwrap();
    assert!(db.query("SELECT * FROM bp", &[]).is_err());
}

#[test]
fn community_branch_reads_merges_and_edge_drop_guard() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE br_edges (from_node INT NOT NULL, to_node INT NOT NULL)")
        .unwrap();
    db.execute("INSERT INTO br_edges VALUES (1, 2), (2, 3), (10, 11), (11, 12)")
        .unwrap();
    db.execute(
        "CREATE TABLE br_nodes (id INT PRIMARY KEY, v TEXT) \
         PARTITION BY COMMUNITY (id USING br_edges PARTITIONS 4)",
    )
    .unwrap();
    db.execute("INSERT INTO br_nodes VALUES (1, 'a'), (2, 'b'), (10, 'c')")
        .unwrap();

    db.execute("CREATE BRANCH dev AS OF NOW").unwrap();
    db.execute("USE BRANCH dev").unwrap();
    // Cannot rebalance on a branch.
    assert!(db.execute("ALTER TABLE br_nodes REBALANCE PARTITIONS USING LEIDEN").is_err());
    // Dropping edge table alone on branch refuses with 2BP01 dependency error.
    let err = db.execute("DROP TABLE br_edges").unwrap_err().to_string();
    assert!(err.contains("depend on it"), "expected 2BP01 guard, got: {err}");
    db.execute("INSERT INTO br_nodes VALUES (11, 'd')").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM br_nodes ORDER BY id"), vec![1, 2, 10, 11]);

    db.execute("USE BRANCH main").unwrap();
    db.execute("ALTER TABLE br_nodes REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();
    db.execute("MERGE BRANCH dev INTO main").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM br_nodes ORDER BY id"), vec![1, 2, 10, 11]);
    // Dropping both on branch removes both cleanly.
    db.execute("CREATE BRANCH dev2 AS OF NOW").unwrap();
    db.execute("USE BRANCH dev2").unwrap();
    db.execute("DROP TABLE br_nodes, br_edges").unwrap();
    assert!(db.query("SELECT * FROM br_edges", &[]).is_err());
    db.execute("USE BRANCH main").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM br_nodes ORDER BY id"), vec![1, 2, 10, 11]);
}
