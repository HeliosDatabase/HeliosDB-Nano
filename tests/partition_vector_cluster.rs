//! Wave P7 (Gap P): Declarative semantic partitioning (`PARTITION BY VECTOR` and
//! `AUTO LIST ... SUBPARTITION BY VECTOR`), centroid routing, `nprobe` pruning,
//! `helios.vector_nprobe`, local online 2-means split, `TRAIN VECTOR CENTROIDS`,
//! `hdb_vector_partitions`, cross-cluster `UPDATE`, and persistence across reopen.
//! Below those: what must hold whatever cluster a row is in (keys, generated ids, all
//! rows of a query, upserts), while clusters split, and through a dump, a merge and a
//! rename.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation,
    clippy::too_many_lines,
    clippy::similar_names,
    clippy::suboptimal_flops,
    clippy::format_collect,
    clippy::format_in_format_args,
    clippy::maybe_infinite_iter,
    clippy::redundant_closure_for_method_calls
)]

use heliosdb_nano::{EmbeddedDatabase, Value};

fn axis_vec(axis: usize, noise: f32, dim: usize) -> String {
    let mut vals = Vec::with_capacity(dim);
    for i in 0..dim {
        let v = if i == axis % dim {
            1.0_f32
        } else if i == (axis + 1) % dim {
            noise
        } else {
            0.0_f32
        };
        vals.push(format!("{v:.4}"));
    }
    format!("[{}]", vals.join(","))
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(i) => i64::from(*i),
        Value::Int4(i) => i64::from(*i),
        Value::Int8(i) => *i,
        other => panic!("not an integer: {other:?}"),
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => panic!("not a string: {other:?}"),
    }
}

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|r| int(&r.values[0]))
        .collect()
}

fn child_names(db: &EmbeddedDatabase, parent: &str) -> Vec<String> {
    db.query(
        &format!(
            "SELECT c.relname FROM pg_partition_tree('{parent}') t \
             JOIN pg_class c ON c.oid = t.relid \
             WHERE t.isleaf = true ORDER BY c.relname"
        ),
        &[],
    )
    .unwrap()
    .into_iter()
    .map(|r| text(&r.values[0]))
    .collect()
}

#[test]
fn vector_partition_routes_prunes_nprobe_splits_and_persists() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute(
            "CREATE TABLE vec_docs (
                id INT PRIMARY KEY,
                body TEXT,
                emb VECTOR(16)
            ) PARTITION BY VECTOR (emb USING cosine, CLUSTERS 4)
              WITH (nprobe_default = 1, auto_split_rows = 12)",
        )
        .unwrap();
        db.execute("CREATE INDEX vec_docs_hnsw ON vec_docs USING hnsw (emb)")
            .unwrap();

        let children = child_names(&db, "vec_docs");
        assert_eq!(children.len(), 4, "expected 4 initial cluster partitions");

        // Verify HNSW index inherited onto all 4 cluster child partitions.
        for child in &children {
            let idxs = db
                .query(
                    &format!("SELECT indexname FROM pg_indexes WHERE tablename = '{child}'"),
                    &[],
                )
                .unwrap();
            assert!(!idxs.is_empty(), "expected inherited HNSW index on {child}");
        }

        // Seed 4 orthogonal clusters in one batch (4 rows per cluster = 16 rows total).
        let mut id = 1;
        let mut batch_vals = Vec::new();
        for cluster in 0..4 {
            for j in 0..4 {
                let noise = 0.01 * ((j + 1) as f32);
                batch_vals.push(format!(
                    "({id}, 'c{cluster}_r{j}', CAST('{}' AS VECTOR(16)))",
                    axis_vec(cluster, noise, 16)
                ));
                id += 1;
            }
        }
        db.execute(&format!("INSERT INTO vec_docs VALUES {}", batch_vals.join(", ")))
            .unwrap();

        let vinfo = db
            .query(
                "SELECT partition_name, cluster_id, metric, dimension, row_count, centroid_initialized \
                 FROM hdb_vector_partitions WHERE parent_table = 'vec_docs' ORDER BY cluster_id",
                &[],
            )
            .unwrap();
        assert_eq!(vinfo.len(), 4);
        assert!(vinfo.iter().all(|r| matches!(r.values[5], Value::Boolean(true))));
        let total_rows: i64 = vinfo.iter().map(|r| int(&r.values[4])).sum();
        assert_eq!(total_rows, 16);

        // Query axis 2 with nprobe_default = 1 -> scans only 1 of 4 partitions!
        let q2 = axis_vec(2, 0.0, 16);
        heliosdb_nano::sql::partition_plan::reset_last_pruning();
        let top = ints(
            &db,
            &format!("SELECT id FROM vec_docs ORDER BY emb <=> CAST('{q2}' AS VECTOR(16)) LIMIT 3"),
        );
        assert_eq!(top.len(), 3);
        assert!(
            top.iter().all(|&x| (9..=12).contains(&x)),
            "expected axis-2 rows (9..=12), got {top:?}"
        );
        assert_eq!(
            heliosdb_nano::sql::partition_plan::last_pruning(),
            Some((4, 1)),
            "expected nprobe_default=1 to scan 1/4 cluster partitions"
        );

        // Override nprobe via session GUC helios.vector_nprobe = 2 -> scans 2/4 partitions.
        db.execute("SET helios.vector_nprobe = 2").unwrap();
        heliosdb_nano::sql::partition_plan::reset_last_pruning();
        let _ = ints(
            &db,
            &format!("SELECT id FROM vec_docs ORDER BY emb <=> CAST('{q2}' AS VECTOR(16)) LIMIT 3"),
        );
        assert_eq!(
            heliosdb_nano::sql::partition_plan::last_pruning(),
            Some((4, 2)),
            "expected helios.vector_nprobe=2 to scan 2/4 cluster partitions"
        );
        db.execute("SET helios.vector_nprobe = 0").unwrap();

        // Explicit local online 2-means split of one cluster grows 4 -> 5 clusters without losing rows.
        let target_cluster = text(&vinfo[0].values[0]);
        db.execute(&format!(
            "ALTER TABLE vec_docs SPLIT VECTOR PARTITION \"{target_cluster}\""
        ))
        .unwrap();
        assert_eq!(child_names(&db, "vec_docs").len(), 5);
        assert_eq!(ints(&db, "SELECT count(*) FROM vec_docs"), vec![16]);

        // Cross-cluster UPDATE moves a row cleanly.
        db.execute(&format!(
            "UPDATE vec_docs SET emb = CAST('{}' AS VECTOR(16)) WHERE id = 1",
            axis_vec(3, 0.0, 16)
        ))
        .unwrap();
        assert_eq!(ints(&db, "SELECT count(*) FROM vec_docs"), vec![16]);

        // Re-train centroids cleanly.
        let _ = db.execute("ALTER TABLE vec_docs TRAIN VECTOR CENTROIDS").unwrap();
        assert_eq!(ints(&db, "SELECT count(*) FROM vec_docs"), vec![16]);
    }

    // Reopen persistence: centroids and nprobe pruning survive restart.
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM vec_docs"), vec![16]);
    let q3 = axis_vec(3, 0.0, 16);
    heliosdb_nano::sql::partition_plan::reset_last_pruning();
    let top = ints(
        &db,
        &format!("SELECT id FROM vec_docs ORDER BY emb <=> CAST('{q3}' AS VECTOR(16)) LIMIT 2"),
    );
    assert!(top.contains(&1), "moved id=1 should be near axis 3, got {top:?}");
    let (total, scanned) = heliosdb_nano::sql::partition_plan::last_pruning().expect("pruning stats");
    assert_eq!(total, 5);
    assert_eq!(scanned, 1);
}

#[test]
fn auto_list_subpartition_by_vector_composes_scalar_and_semantic_pruning() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE tenant_mem (
            id INT NOT NULL,
            tenant_id TEXT NOT NULL,
            emb VECTOR(16),
            PRIMARY KEY (id, tenant_id)
        ) PARTITION BY LIST (tenant_id) AUTOMATIC
          SUBPARTITION BY VECTOR (emb USING cosine, CLUSTERS 4)
          WITH (nprobe_default = 1)",
    )
    .unwrap();

    let mut rows = Vec::new();
    let mut id = 1;
    for tenant in ["acme", "beta"] {
        for axis in 0..4 {
            rows.push(format!(
                "({id}, '{tenant}', CAST('{}' AS VECTOR(16)))",
                axis_vec(axis, 0.02, 16)
            ));
            id += 1;
        }
    }
    db.execute(&format!("INSERT INTO tenant_mem VALUES {}", rows.join(", ")))
        .unwrap();

    // 2 tenants x 4 vector clusters = 8 total leaf partitions.
    let leaves = child_names(&db, "tenant_mem");
    assert_eq!(
        leaves.len(),
        8,
        "expected 2 tenants x 4 clusters = 8 leaves, got {leaves:?}"
    );

    // Filter tenant='acme' AND ORDER BY emb <=> axis(1) LIMIT 2 -> prunes 7/8 leaves (87.5%)!
    let q1 = axis_vec(1, 0.0, 16);
    heliosdb_nano::sql::partition_plan::reset_last_pruning();
    let res = ints(
        &db,
        &format!(
            "SELECT id FROM tenant_mem WHERE tenant_id = 'acme' \
             ORDER BY emb <=> CAST('{q1}' AS VECTOR(16)) LIMIT 1"
        ),
    );
    assert_eq!(res, vec![2], "expected acme axis-1 row id=2");
    assert_eq!(
        heliosdb_nano::sql::partition_plan::last_pruning(),
        Some((8, 1)),
        "expected composite AUTO LIST + VECTOR pruning to scan 1/8 leaves (87.5% pruned)"
    );
}

fn error_of(db: &EmbeddedDatabase, sql: &str) -> String {
    match db.execute(sql) {
        Ok(n) => panic!("{sql}: expected an error, got {n}"),
        Err(e) => e.to_string(),
    }
}

/// `n` rows `(id, emb)`, spread over `axes` directions.
fn rows(ids: std::ops::Range<i32>, axes: usize) -> String {
    ids.map(|id| {
        let axis = (id as usize) % axes;
        format!("({id}, '{}')", axis_vec(axis, 0.001 * (id % 50) as f32, 8))
    })
    .collect::<Vec<_>>()
    .join(", ")
}

fn vectors(db: &EmbeddedDatabase, name: &str, clusters: usize, options: &str) {
    db.execute(&format!(
        "CREATE TABLE {name} (id INT PRIMARY KEY, emb VECTOR(8), note TEXT) \
         PARTITION BY VECTOR (emb USING cosine, CLUSTERS {clusters}) {options}"
    ))
    .unwrap();
}

/// Every row is stored once, found by its key, and in the cluster a search looks in.
fn check_every_row_once(db: &EmbeddedDatabase, table: &str, ids: &[i64]) {
    assert_eq!(ints(db, &format!("SELECT id FROM {table} ORDER BY id")), ids);
    assert_eq!(
        ints(db, &format!("SELECT count(*) FROM {table}")),
        vec![ids.len() as i64]
    );
    let stored: i64 = child_names(db, table)
        .iter()
        .map(|leaf| ints(db, &format!("SELECT count(*) FROM \"{leaf}\""))[0])
        .sum();
    assert_eq!(stored, ids.len() as i64);
    for id in ids.iter().step_by(ids.len().div_ceil(20).max(1)) {
        assert_eq!(ints(db, &format!("SELECT id FROM {table} WHERE id = {id}")), vec![*id]);
    }
}

#[test]
fn automatic_splits_lose_no_row() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "s", 2, "WITH (auto_split_rows = 12)");
    db.execute("CREATE INDEX s_hnsw ON s USING hnsw (emb)").unwrap();
    for id in 0..150 {
        db.execute(&format!("INSERT INTO s (id, emb) VALUES {}", rows(id..id + 1, 8)))
            .unwrap();
    }
    let ids: Vec<i64> = (0..150).collect();
    assert!(
        child_names(&db, "s").len() > 2,
        "150 rows in clusters of at most 12 were never split"
    );
    check_every_row_once(&db, "s", &ids);
    // Each search with one cluster finds the row that is exactly there.
    for id in (0..150).step_by(7) {
        let own = axis_vec(id % 8, 0.001 * (id % 50) as f32, 8);
        let nearest = ints(&db, &format!("SELECT id FROM s ORDER BY emb <=> '{own}', id LIMIT 1"));
        let same = ints(
            &db,
            &format!("SELECT id FROM s WHERE emb = '{own}' ORDER BY id LIMIT 1"),
        );
        assert_eq!(nearest, same, "nearest row to the vector of row {id}");
    }
}

#[test]
fn a_transaction_that_fills_clusters_rolls_back_whole() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "r", 2, "WITH (auto_split_rows = 10)");
    db.execute(&format!("INSERT INTO r (id, emb) VALUES {}", rows(0..30, 8)))
        .unwrap();
    db.execute("BEGIN").unwrap();
    db.execute(&format!("INSERT INTO r (id, emb) VALUES {}", rows(30..90, 8)))
        .unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM r"), vec![90]);
    db.execute("ROLLBACK").unwrap();
    check_every_row_once(&db, "r", &(0..30).collect::<Vec<i64>>());
    db.execute(&format!("INSERT INTO r (id, emb) VALUES {}", rows(30..60, 8)))
        .unwrap();
    check_every_row_once(&db, "r", &(0..60).collect::<Vec<i64>>());
}

#[test]
fn searches_return_all_the_rows_they_are_asked_for() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "q", 4, "WITH (nprobe_default = 1)");
    db.execute("CREATE TABLE plain (id INT PRIMARY KEY, emb VECTOR(8), note TEXT)")
        .unwrap();
    for table in ["q", "plain"] {
        db.execute(&format!("INSERT INTO {table} (id, emb) VALUES {}", rows(0..40, 4)))
            .unwrap();
        db.execute(&format!(
            "INSERT INTO {table} (id, emb) VALUES (100, NULL), (101, NULL)"
        ))
        .unwrap();
        db.execute(&format!("UPDATE {table} SET note = 'even' WHERE id % 2 = 0"))
            .unwrap();
    }
    let near = axis_vec(1, 0.0, 8);
    // Without LIMIT there is nothing to leave out.
    let same = |sql: &str| {
        let of = |table: &str| ints(&db, &sql.replace("$t", table).replace("$v", &near));
        assert_eq!(of("q"), of("plain"), "{sql}");
    };
    same("SELECT id FROM $t ORDER BY emb <=> '$v', id");
    same("SELECT count(*) FROM (SELECT id FROM $t ORDER BY emb <=> '$v') s");
    same("SELECT count(*) FROM $t");
    same("SELECT id FROM $t WHERE emb IS NULL ORDER BY id");
    // A cluster has 10 rows: more are asked for than the nearest one holds. (A row
    // without a vector is at no distance.)
    for limit in [5, 10, 11, 25, 42, 100] {
        let found = ints(
            &db,
            &format!("SELECT id FROM q ORDER BY emb <=> '{near}' LIMIT {limit}"),
        );
        assert_eq!(found.len(), limit.min(40), "LIMIT {limit}");
    }
    same("SELECT id FROM $t ORDER BY emb <=> '$v', id LIMIT 10");
    same("SELECT id FROM $t WHERE note = 'even' ORDER BY emb <=> '$v', id LIMIT 3");
    // Rows the condition leaves out do not count towards the limit.
    let found = ints(
        &db,
        &format!("SELECT id FROM q WHERE note = 'even' ORDER BY emb <=> '{near}' LIMIT 15"),
    );
    assert_eq!(found.len(), 15);
    // The condition is outside the LIMIT: it filters what the LIMIT chose.
    same(
        "SELECT id FROM (SELECT id, note FROM $t ORDER BY emb <=> '$v', id LIMIT 4) s WHERE note = 'even' ORDER BY id",
    );
}

#[test]
fn a_key_is_held_by_one_row_whatever_its_cluster() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "k", 4, "");
    db.execute(&format!("INSERT INTO k (id, emb) VALUES {}", rows(0..16, 4)))
        .unwrap();
    let elsewhere = axis_vec(3, 0.0, 8);
    // Row 1 is on axis 1.
    let duplicate = [
        format!("INSERT INTO k (id, emb) VALUES (1, '{elsewhere}')"),
        format!("INSERT INTO k (id, emb) VALUES (50, '{elsewhere}'), (1, '{elsewhere}')"),
        format!(
            "INSERT INTO k (id, emb) VALUES (60, '{elsewhere}'), (60, '{}')",
            axis_vec(0, 0.0, 8)
        ),
        "UPDATE k SET id = 1 WHERE id = 2".to_string(),
        format!("UPDATE k SET id = 1, emb = '{elsewhere}' WHERE id = 2"),
        "UPDATE k SET id = 7 WHERE id IN (4, 5)".to_string(),
    ];
    for sql in &duplicate {
        let e = error_of(&db, sql).to_lowercase();
        assert!(e.contains("duplicate key"), "{sql}: {e}");
    }
    let err = db.execute_params(
        "INSERT INTO k (id, emb) VALUES ($1, $2)",
        &[
            Value::Int4(1),
            Value::Vector(vec![0.0, 0.0, 0.0, 1.0, 0.0, 0.0, 0.0, 0.0]),
        ],
    );
    assert!(err.unwrap_err().to_string().to_lowercase().contains("duplicate key"));
    check_every_row_once(&db, "k", &(0..16).collect::<Vec<i64>>());

    // In one transaction: taken back, the key is free again.
    db.execute("BEGIN").unwrap();
    db.execute("DELETE FROM k WHERE id = 1").unwrap();
    db.execute(&format!("INSERT INTO k (id, emb) VALUES (1, '{elsewhere}')"))
        .unwrap();
    db.execute("COMMIT").unwrap();
    check_every_row_once(&db, "k", &(0..16).collect::<Vec<i64>>());
    // A swap of two keys within one statement.
    db.execute("UPDATE k SET id = id + 100 WHERE id < 16").unwrap();
    check_every_row_once(&db, "k", &(100..116).collect::<Vec<i64>>());
}

#[test]
fn an_upsert_meets_the_row_in_another_cluster() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "u", 4, "");
    db.execute(&format!("INSERT INTO u (id, emb) VALUES {}", rows(0..8, 4)))
        .unwrap();
    let elsewhere = axis_vec(3, 0.0, 8);
    db.execute(&format!(
        "INSERT INTO u VALUES (1, '{elsewhere}', 'new'), (90, '{elsewhere}', 'new') ON CONFLICT (id) DO NOTHING"
    ))
    .unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM u WHERE note = 'new'"), vec![1]);
    // The row stays in its cluster, or goes where its new vector says.
    db.execute(&format!(
        "INSERT INTO u VALUES (1, '{elsewhere}', 'x') ON CONFLICT (id) DO UPDATE SET note = 'kept'"
    ))
    .unwrap();
    db.execute(&format!(
        "INSERT INTO u VALUES (2, '{elsewhere}', 'x'), (91, '{elsewhere}', 'y') \
         ON CONFLICT (id) DO UPDATE SET emb = excluded.emb, note = 'moved'"
    ))
    .unwrap();
    let notes = |note: &str| ints(&db, &format!("SELECT id FROM u WHERE note = '{note}' ORDER BY id"));
    assert_eq!(
        (notes("kept"), notes("moved"), notes("y")),
        (vec![1], vec![2], vec![91])
    );
    assert_eq!(
        ints(&db, &format!("SELECT id FROM u WHERE emb = '{elsewhere}' ORDER BY id")),
        vec![2, 90, 91]
    );
    check_every_row_once(&db, "u", &[0, 1, 2, 3, 4, 5, 6, 7, 90, 91]);
}

#[test]
fn generated_ids_are_unique_across_clusters() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE g (id BIGSERIAL PRIMARY KEY, emb VECTOR(8)) PARTITION BY VECTOR (emb USING l2, CLUSTERS 4)",
    )
    .unwrap();
    for round in 0..10 {
        let values: Vec<String> = (0..4).map(|axis| format!("('{}')", axis_vec(axis, 0.0, 8))).collect();
        let sql = format!("INSERT INTO g (emb) VALUES {} RETURNING id", values.join(", "));
        assert_eq!(ints(&db, &sql), (round * 4 + 1..round * 4 + 5).collect::<Vec<i64>>());
    }
    assert_eq!(
        ints(&db, "SELECT id FROM g ORDER BY id"),
        (1..=40).collect::<Vec<i64>>()
    );
}

#[test]
fn clusters_are_written_through_their_table_only() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "d", 4, "");
    db.execute(&format!("INSERT INTO d (id, emb) VALUES {}", rows(0..16, 4)))
        .unwrap();
    let cluster = child_names(&db, "d")[1].clone();
    let held = ints(&db, &format!("SELECT id FROM \"{cluster}\" ORDER BY id"));
    let e = error_of(
        &db,
        &format!(
            "INSERT INTO \"{cluster}\" (id, emb) VALUES (99, '{}')",
            axis_vec(0, 0.0, 8)
        ),
    );
    assert!(e.contains("\"d\""), "names the table to write to: {e}");
    let e = error_of(&db, &format!("UPDATE \"{cluster}\" SET note = 'x'"));
    assert!(e.contains("\"d\""), "{e}");
    db.execute("CREATE TABLE d_x (id INT PRIMARY KEY, emb VECTOR(8), note TEXT)")
        .unwrap();
    for sql in [
        "CREATE TABLE d_y PARTITION OF d FOR VALUES CLUSTER 9",
        "ALTER TABLE d ATTACH PARTITION d_x FOR VALUES CLUSTER 9",
    ] {
        let e = error_of(&db, sql);
        assert!(e.contains("creates its partitions itself"), "{sql}: {e}");
    }
    // A row may be deleted by any name of its table.
    db.execute(&format!("DELETE FROM \"{cluster}\" WHERE id = {}", held[0]))
        .unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM d"), vec![15]);
}

#[test]
fn a_renamed_cluster_takes_its_rows_on() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        vectors(&db, "n", 4, "");
        db.execute(&format!("INSERT INTO n (id, emb) VALUES {}", rows(0..16, 4)))
            .unwrap();
        let cluster = child_names(&db, "n")[2].clone();
        db.execute(&format!("ALTER TABLE \"{cluster}\" RENAME TO n_third"))
            .unwrap();
        db.execute(&format!("INSERT INTO n (id, emb) VALUES {}", rows(16..32, 4)))
            .unwrap();
        db.execute("ALTER TABLE n RENAME TO nn").unwrap();
        db.execute(&format!("INSERT INTO nn (id, emb) VALUES {}", rows(32..48, 4)))
            .unwrap();
        assert_eq!(ints(&db, "SELECT count(*) FROM n_third"), vec![12]);
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    check_every_row_once(&db, "nn", &(0..48).collect::<Vec<i64>>());
    assert_eq!(child_names(&db, "nn").len(), 4);
}

#[test]
fn a_statement_that_works_in_steps_is_refused_in_a_transaction() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "b", 2, "");
    db.execute(&format!("INSERT INTO b (id, emb) VALUES {}", rows(0..16, 4)))
        .unwrap();
    let cluster = child_names(&db, "b")[0].clone();
    for sql in [
        "ALTER TABLE b TRAIN VECTOR CENTROIDS".to_string(),
        format!("ALTER TABLE b SPLIT VECTOR PARTITION \"{cluster}\""),
    ] {
        db.execute("BEGIN").unwrap();
        let e = error_of(&db, &sql);
        assert!(e.contains("cannot run inside a transaction block"), "{e}");
        let _ = db.execute("ROLLBACK");
        db.execute(&sql).unwrap();
    }
    check_every_row_once(&db, "b", &(0..16).collect::<Vec<i64>>());
}

#[test]
fn a_clause_that_is_not_understood_creates_nothing() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for clause in [
        "PARTITION BY VECTOR (emb USING cosine, CLUSTERS 0)",
        "PARTITION BY VECTOR (emb USING cosine, CLUSTERS 100000)",
        "PARTITION BY VECTOR (emb USING hamming)",
        "PARTITION BY VECTOR (emb) WITH (nprobe = 0)",
        "PARTITION BY VECTOR (emb) WITH (unknown = 1)",
        "PARTITION BY VECTOR (emb) CLUSTERS 4",
        "PARTITION BY VECTOR (emb) WITH (nprobe = 2) TABLESPACE x",
        "PARTITION BY VECTOR (id)",
        "PARTITION BY VECTOR (missing)",
    ] {
        let sql = format!("CREATE TABLE c (id INT PRIMARY KEY, emb VECTOR(8)) {clause}");
        assert!(db.execute(&sql).is_err(), "{sql}");
        assert!(db.query("SELECT * FROM c", &[]).is_err(), "{sql} left a table");
    }
}

#[test]
fn a_dump_brings_the_clusters_back() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "x", 4, "WITH (nprobe_default = 1, auto_split_rows = 1000)");
    db.execute(&format!("INSERT INTO x (id, emb) VALUES {}", rows(0..40, 4)))
        .unwrap();
    db.execute(
        "CREATE TABLE m (id INT NOT NULL, tenant TEXT NOT NULL, emb VECTOR(8), PRIMARY KEY (id, tenant)) \
         PARTITION BY LIST (tenant) AUTOMATIC SUBPARTITION BY VECTOR (emb USING l2, CLUSTERS 2)",
    )
    .unwrap();
    for tenant in ["a", "b"] {
        let values: Vec<String> = (0..8)
            .map(|id| format!("({id}, '{tenant}', '{}')", axis_vec(id % 2, 0.01 * id as f32, 8)))
            .collect();
        db.execute(&format!("INSERT INTO m VALUES {}", values.join(", ")))
            .unwrap();
    }
    let dir = tempfile::tempdir().unwrap();
    let near = axis_vec(2, 0.0, 8);
    let check = |copy: &EmbeddedDatabase, how: &str| {
        check_every_row_once(copy, "x", &(0..40).collect::<Vec<i64>>());
        assert_eq!(child_names(copy, "x").len(), 4, "{how}");
        assert_eq!(
            ints(copy, "SELECT count(*) FROM m WHERE tenant = 'b'"),
            vec![8],
            "{how}"
        );
        heliosdb_nano::sql::partition_plan::reset_last_pruning();
        let found = ints(copy, &format!("SELECT id FROM x ORDER BY emb <=> '{near}', id LIMIT 3"));
        assert_eq!(found, vec![2, 6, 10], "{how}");
        let pruned = heliosdb_nano::sql::partition_plan::last_pruning();
        let table = heliosdb_nano::storage::partition_catalog::partitioned_table(&copy.storage, "x").unwrap();
        let centroids = table.and_then(|table| table.centroids.clone()).unwrap();
        assert_eq!(
            pruned,
            Some((4, 1)),
            "{how}: trained {}, unsettled {:?}, settled at {}, now {}",
            centroids.is_trained(),
            centroids.unsettled,
            centroids.settled_at,
            copy.storage.current_timestamp()
        );
        // The rules are back as well: a new tenant, a new row in its cluster, a duplicate.
        copy.execute(&format!("INSERT INTO m VALUES (1, 'c', '{near}')"))
            .unwrap();
        copy.execute(&format!("INSERT INTO x (id, emb) VALUES (77, '{near}')"))
            .unwrap();
        assert_eq!(
            ints(copy, &format!("SELECT id FROM x ORDER BY emb <=> '{near}', id LIMIT 2")),
            vec![77, 2]
        );
        assert!(copy
            .execute(&format!("INSERT INTO x (id, emb) VALUES (3, '{near}')"))
            .is_err());
    };

    let file = dir.path().join("all.dump");
    db.dump_full(&file).unwrap();
    let mut copy = EmbeddedDatabase::new_in_memory().unwrap();
    copy.restore_from_dump(&file).unwrap();
    check(&copy, "binary dump");

    let script = dir.path().join("all.sql");
    db.dump_sql(&script).unwrap();
    let copy = EmbeddedDatabase::new_in_memory().unwrap();
    let text = std::fs::read_to_string(&script).unwrap();
    copy.execute_sql_script(&text).unwrap();
    check(&copy, "SQL dump");
}

#[test]
fn a_branch_merges_its_rows_into_the_clusters() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "w", 4, "WITH (nprobe_default = 1)");
    db.execute(&format!("INSERT INTO w (id, emb) VALUES {}", rows(0..16, 4)))
        .unwrap();
    db.execute("CREATE BRANCH work").unwrap();
    db.execute("USE BRANCH work").unwrap();
    db.execute(&format!("INSERT INTO w (id, emb) VALUES {}", rows(20..28, 4)))
        .unwrap();
    db.execute(&format!("UPDATE w SET emb = '{}' WHERE id = 1", axis_vec(3, 0.0, 8)))
        .unwrap();
    db.execute("DELETE FROM w WHERE id = 2").unwrap();
    let ids: Vec<i64> = (0..16).chain(20..28).filter(|id| *id != 2).collect();
    assert_eq!(ints(&db, "SELECT id FROM w ORDER BY id"), ids);
    db.execute("USE BRANCH main").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM w"), vec![16]);
    // The clusters of main change while the branch is out.
    let first = child_names(&db, "w")[0].clone();
    db.execute(&format!("ALTER TABLE w SPLIT VECTOR PARTITION \"{first}\""))
        .ok();
    db.execute("MERGE BRANCH work INTO main").unwrap();
    check_every_row_once(&db, "w", &ids);
    let near = axis_vec(3, 0.0, 8);
    assert_eq!(
        ints(&db, &format!("SELECT id FROM w ORDER BY emb <=> '{near}', id LIMIT 1")),
        vec![1]
    );

    // One key on both sides, in two clusters.
    db.execute("CREATE BRANCH late").unwrap();
    db.execute(&format!(
        "INSERT INTO w (id, emb) VALUES (500, '{}')",
        axis_vec(0, 0.0, 8)
    ))
    .unwrap();
    db.execute("USE BRANCH late").unwrap();
    db.execute(&format!("INSERT INTO w (id, emb) VALUES (500, '{near}')"))
        .unwrap();
    db.execute("USE BRANCH main").unwrap();
    let e = error_of(&db, "MERGE BRANCH late INTO main").to_lowercase();
    assert!(e.contains("500") && e.contains("primary key"), "{e}");
    assert_eq!(ints(&db, "SELECT count(*) FROM w WHERE id = 500"), vec![1]);
}

#[test]
fn a_branch_meets_the_rows_main_moved() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "w", 2, "WITH (nprobe_default = 1)");
    db.execute("CREATE INDEX w_hnsw ON w USING hnsw (emb)").unwrap();
    db.execute(&format!("INSERT INTO w (id, emb) VALUES {}", rows(0..40, 8)))
        .unwrap();
    let split_all = || {
        for cluster in child_names(&db, "w") {
            db.execute(&format!("ALTER TABLE w SPLIT VECTOR PARTITION \"{cluster}\""))
                .ok();
        }
    };
    let homes = || {
        let of = |leaf: &String| {
            (
                leaf.clone(),
                ints(&db, &format!("SELECT id FROM \"{leaf}\" ORDER BY id")),
            )
        };
        child_names(&db, "w").iter().map(of).collect::<Vec<_>>()
    };
    let elsewhere = axis_vec(5, 0.0, 8);
    for sql in [
        "CREATE BRANCH work".to_string(),
        "USE BRANCH work".to_string(),
        "DELETE FROM w WHERE id % 5 = 0".to_string(),
        "UPDATE w SET note = 'branch' WHERE id % 5 = 1".to_string(),
        format!("UPDATE w SET emb = '{elsewhere}', note = 'moved' WHERE id % 5 = 2"),
        format!("INSERT INTO w (id, emb) VALUES {}", rows(100..104, 8)),
        "USE BRANCH main".to_string(),
    ] {
        db.execute(&sql).unwrap();
    }
    let before = homes();
    split_all();
    split_all();
    assert_ne!(before, homes(), "no row of main moved");
    check_every_row_once(&db, "w", &(0..40).collect::<Vec<i64>>());

    let changes = db
        .query("MERGE BRANCH work INTO main WITH (dry_run = true)", &[])
        .unwrap();
    let conflicts = changes
        .iter()
        .filter(|row| row.values.contains(&Value::Boolean(true)))
        .count();
    assert_eq!(conflicts, 0, "main only moved the rows: {changes:?}");
    db.execute("MERGE BRANCH work INTO main").unwrap();
    let ids: Vec<i64> = (0..40).filter(|id| id % 5 != 0).chain(100..104).collect();
    let settled = |ids: &[i64]| {
        check_every_row_once(&db, "w", ids);
        for id in ids {
            let own = db.query(&format!("SELECT emb FROM w WHERE id = {id}"), &[]).unwrap()[0].values[0].clone();
            let near = "SELECT id FROM w ORDER BY emb <=> $1, id LIMIT 1";
            let nearest = db.query_params(near, std::slice::from_ref(&own)).unwrap();
            let same = db
                .query_params("SELECT id FROM w WHERE emb = $1 ORDER BY id LIMIT 1", &[own])
                .unwrap();
            assert_eq!(
                int(&nearest[0].values[0]),
                int(&same[0].values[0]),
                "nearest row to the vector of row {id}"
            );
        }
    };
    settled(&ids);
    let noted = |note: &str| ints(&db, &format!("SELECT id FROM w WHERE note = '{note}' ORDER BY id"));
    assert_eq!(noted("branch"), (0..40).filter(|id| id % 5 == 1).collect::<Vec<i64>>());
    assert_eq!(noted("moved"), (0..40).filter(|id| id % 5 == 2).collect::<Vec<i64>>());
    // The next rows find the clusters in order again.
    db.execute(&format!("INSERT INTO w (id, emb) VALUES {}", rows(104..108, 8)))
        .unwrap();
    let ids: Vec<i64> = ids.into_iter().chain(104..108).collect();
    settled(&ids);

    // What both sides changed is a conflict, wherever main has the row now.
    for sql in [
        "CREATE BRANCH late",
        "USE BRANCH late",
        "UPDATE w SET note = 'late' WHERE id = 6",
        "DELETE FROM w WHERE id = 8",
        "USE BRANCH main",
        "UPDATE w SET note = 'main' WHERE id IN (6, 8)",
    ] {
        db.execute(sql).unwrap();
    }
    split_all();
    let e = error_of(&db, "MERGE BRANCH late INTO main");
    assert!(e.contains("2 conflicting row(s) changed on both sides"), "{e}");
    check_every_row_once(&db, "w", &ids);
    db.execute("MERGE BRANCH late INTO main WITH (strategy = 'source_wins')")
        .unwrap();
    assert_eq!((noted("late"), noted("main")), (vec![6], vec![]));
    settled(&ids.into_iter().filter(|id| *id != 8).collect::<Vec<i64>>());
}

#[test]
fn a_unique_index_holds_for_all_clusters_or_is_refused() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "n", 4, "");
    db.execute(&format!("INSERT INTO n (id, emb) VALUES {}", rows(0..8, 4)))
        .unwrap();
    db.execute("UPDATE n SET note = 'same' WHERE id IN (0, 1)").unwrap();
    for sql in [
        "CREATE UNIQUE INDEX n_note ON n (note)",
        "ALTER TABLE n ADD CONSTRAINT n_note UNIQUE (note)",
    ] {
        assert!(error_of(&db, sql).to_lowercase().contains("duplicate key"), "{sql}");
    }
    for sql in [
        "CREATE UNIQUE INDEX n_some ON n (note) WHERE id > 3",
        "CREATE UNIQUE INDEX n_lower ON n (lower(note))",
    ] {
        assert!(error_of(&db, sql).contains("not supported"), "{sql}");
    }
    db.execute("UPDATE n SET note = 'other' WHERE id = 1").unwrap();
    db.execute("CREATE UNIQUE INDEX n_note ON n (note)").unwrap();
    let far = axis_vec(3, 0.0, 8);
    let insert = |id: i32, note: &str| db.execute(&format!("INSERT INTO n VALUES ({id}, '{far}', {note})"));
    assert!(insert(20, "'same'")
        .unwrap_err()
        .to_string()
        .to_lowercase()
        .contains("duplicate key"));
    insert(20, "'new'").unwrap();
    insert(21, "NULL").unwrap();
    insert(22, "NULL").unwrap();
    db.execute("DROP INDEX n_note").unwrap();
    insert(23, "'same'").unwrap();
    check_every_row_once(&db, "n", &[0, 1, 2, 3, 4, 5, 6, 7, 20, 21, 22, 23]);
}

#[test]
fn what_names_one_cluster_or_places_rows_otherwise_is_refused() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "one", 2, "");
    let cluster = child_names(&db, "one")[0].clone();
    for sql in [
        format!("CREATE TABLE of_one (id INT, r INT REFERENCES \"{cluster}\"(id))"),
        "CREATE TABLE sv (id INT PRIMARY KEY, emb VECTOR(4)) PARTITION BY VECTOR (emb USING l2, CLUSTERS 2) \
         SHARD KEY (id)"
            .to_string(),
        "ALTER TABLE one ATTACH PARTITION x FOR VALUES IN (1)".to_string(),
        "CREATE TABLE more PARTITION OF one DEFAULT".to_string(),
        "ALTER TABLE one DROP COLUMN emb".to_string(),
        "ALTER TABLE one RENAME COLUMN emb TO e".to_string(),
    ] {
        assert!(db.execute(&sql).is_err(), "{sql}");
    }
    for table in ["of_one", "sv", "more"] {
        assert!(
            db.query(&format!("SELECT * FROM {table}"), &[]).is_err(),
            "{table} was left behind"
        );
    }
    // The table itself can be referenced: a row is in it, whatever its cluster.
    db.execute(&format!("INSERT INTO one (id, emb) VALUES {}", rows(0..8, 2)))
        .unwrap();
    db.execute("CREATE TABLE of_all (id INT, r INT REFERENCES one(id) ON DELETE CASCADE)")
        .unwrap();
    db.execute("INSERT INTO of_all VALUES (1, 1), (2, 2)").unwrap();
    assert!(db.execute("INSERT INTO of_all VALUES (3, 99)").is_err());
    db.execute(&format!("UPDATE one SET emb = '{}' WHERE id = 1", axis_vec(0, 0.0, 8)))
        .unwrap();
    assert_eq!(
        ints(&db, "SELECT id FROM of_all ORDER BY id"),
        vec![1, 2],
        "row 1 of `one` only moved"
    );
    db.execute("DELETE FROM one WHERE id = 1").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM of_all ORDER BY id"), vec![2]);
}

#[test]
fn readers_see_every_row_while_clusters_split() {
    use std::sync::atomic::{AtomicBool, AtomicI64, Ordering};
    let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    vectors(&db, "z", 2, "WITH (auto_split_rows = 25)");
    db.execute(&format!("INSERT INTO z (id, emb) VALUES {}", rows(0..50, 8)))
        .unwrap();
    let committed = AtomicI64::new(50);
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..3)
            .map(|writer| {
                let (db, committed) = (&db, &committed);
                scope.spawn(move || {
                    for step in 0..40 {
                        let id = 1000 * (writer + 1) + step * 5;
                        db.execute(&format!("INSERT INTO z (id, emb) VALUES {}", rows(id..id + 5, 8)))
                            .unwrap();
                        committed.fetch_add(5, Ordering::SeqCst);
                    }
                })
            })
            .collect();
        for _ in 0..2 {
            scope.spawn(|| {
                while !done.load(Ordering::SeqCst) {
                    let before = committed.load(Ordering::SeqCst);
                    let row = db.query("SELECT count(*), count(DISTINCT id) FROM z", &[]).unwrap();
                    let (all, distinct) = (int(&row[0].values[0]), int(&row[0].values[1]));
                    assert!(all >= before, "{all} rows counted, {before} were committed before");
                    assert_eq!(all, distinct, "a row was read twice");
                }
            });
        }
        let results: Vec<_> = writers.into_iter().map(|writer| writer.join()).collect();
        done.store(true, Ordering::SeqCst);
        for result in results {
            result.unwrap();
        }
    });
    assert_eq!(ints(&db, "SELECT count(*) FROM z"), vec![650]);
    // Splits that waited too long for the writers were put off: later INSERTs do them.
    let patience = std::time::Instant::now() + std::time::Duration::from_secs(60);
    for id in 9000..i32::MAX {
        if child_names(&db, "z").len() > 4 {
            break;
        }
        assert!(std::time::Instant::now() < patience, "the clusters are not split");
        db.execute(&format!("INSERT INTO z (id, emb) VALUES {}", rows(id..id + 1, 8)))
            .unwrap();
        std::thread::sleep(std::time::Duration::from_millis(20));
    }
    let ids = ints(&db, "SELECT id FROM z ORDER BY id");
    assert!(ids.len() >= 650);
    check_every_row_once(&db, "z", &ids);
}

#[test]
fn the_past_is_searched_wherever_its_rows_were() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "h", 2, "WITH (nprobe_default = 1)");
    db.execute(&format!("INSERT INTO h (id, emb) VALUES {}", rows(0..40, 8)))
        .unwrap();
    let before = db.storage.snapshot_manager().current_scn() - 1;
    let far = axis_vec(7, 0.0, 8);
    db.execute("DELETE FROM h WHERE id % 4 = 3").unwrap();
    db.execute(&format!("UPDATE h SET emb = '{far}' WHERE id % 8 = 1"))
        .unwrap();
    for _ in 0..2 {
        for cluster in child_names(&db, "h") {
            db.execute(&format!("ALTER TABLE h SPLIT VECTOR PARTITION \"{cluster}\""))
                .ok();
        }
    }
    let then = |rest: &str| ints(&db, &format!("SELECT id FROM h AS OF SCN {before} {rest}"));
    assert_eq!(then("ORDER BY id"), (0..40).collect::<Vec<i64>>());
    for id in 0..8 {
        let own = axis_vec(id, 0.001 * id as f32, 8);
        assert_eq!(
            then(&format!("ORDER BY emb <=> '{own}', id LIMIT 1")),
            vec![id as i64],
            "row {id} as it was"
        );
        assert_eq!(then(&format!("WHERE id = {id}")), vec![id as i64]);
    }
    let now: Vec<i64> = (0..40).filter(|id| id % 4 != 3).collect();
    check_every_row_once(&db, "h", &now);
}

/// Names the directory of the database to the process that the test below kills.
const KILLED_PROCESS: &str = "NANO_KILLED_CLUSTER_PROCESS";

/// Row `id` as the killed process first writes it, and as it changes it: no two rows are
/// so close that rounding decides which is nearer.
fn written(id: i64) -> (String, String) {
    let axis = id as usize % 8;
    (
        axis_vec(axis, 0.01 * (id % 50) as f32, 8),
        axis_vec(axis + 3, 0.005 + 0.01 * (id % 45) as f32, 8),
    )
}

/// The process that is killed. On its own this is an empty test.
#[test]
fn the_process_that_is_killed() {
    let Ok(dir) = std::env::var(KILLED_PROCESS) else {
        return;
    };
    let db = EmbeddedDatabase::new(dir).unwrap();
    let first = ints(&db, "SELECT count(*) FROM k")[0];
    for id in first..i64::MAX {
        // This may be what the last process was killed at, so each step can be repeated.
        if id % 3 == 1 {
            let (last, (_, moved)) = (id - 1, written(id - 1));
            db.execute(&format!(
                "UPDATE k SET emb = '{moved}', note = 'moved' WHERE id = {last}"
            ))
            .unwrap();
        }
        let twice = "ON CONFLICT DO NOTHING";
        db.execute(&format!("INSERT INTO docs VALUES ({id}, {}) {twice}", id % 3))
            .unwrap();
        db.execute(&format!("INSERT INTO chunks VALUES ({id}, {id}) {twice}"))
            .unwrap();
        db.execute(&format!("UPDATE docs SET tenant = tenant + 1 WHERE id = {}", id / 2))
            .unwrap();
        db.execute(&format!("INSERT INTO k (id, emb) VALUES ({id}, '{}')", written(id).0))
            .unwrap();
        println!("\nwritten {id}");
    }
}

/// Clusters are divided and rows move between partitions while a process is killed again
/// and again: each time every acknowledged row is there, once, and in its partition.
#[test]
fn a_killed_process_leaves_every_row_in_one_place() {
    use std::io::{BufRead, BufReader};
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        vectors(&db, "k", 2, "WITH (auto_split_rows = 12)");
        db.execute("CREATE INDEX k_hnsw ON k USING hnsw (emb)").unwrap();
        for sql in [
            "CREATE TABLE docs (id INT NOT NULL, tenant INT NOT NULL, PRIMARY KEY (id, tenant)) \
             PARTITION BY LIST (tenant) AUTOMATIC",
            "CREATE TABLE chunks (id INT PRIMARY KEY, doc INT NOT NULL, \
             CONSTRAINT of_doc FOREIGN KEY (doc) REFERENCES docs(id)) PARTITION BY REFERENCE (of_doc)",
        ] {
            db.execute(sql).unwrap();
        }
    }
    let mut acknowledged = -1;
    for more in [25, 40, 31, 58] {
        let mut process = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "the_process_that_is_killed",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env(KILLED_PROCESS, dir.path())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let until = acknowledged + more;
        for line in BufReader::new(process.stdout.take().unwrap()).lines() {
            if let Some(id) = line.unwrap().strip_prefix("written ") {
                acknowledged = id.parse().unwrap();
                if acknowledged >= until {
                    break;
                }
            }
        }
        process.kill().unwrap();
        process.wait().unwrap();
        assert!(
            acknowledged >= until,
            "the process ended by itself after row {acknowledged}"
        );

        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        let there = ints(&db, "SELECT count(*) FROM k")[0];
        assert!(
            there > acknowledged,
            "{acknowledged} was acknowledged, {there} rows are there"
        );
        check_every_row_once(&db, "k", &(0..there).collect::<Vec<i64>>());
        for id in (0..there).step_by(5) {
            let (new, moved) = written(id);
            let is_moved = ints(
                &db,
                &format!("SELECT count(*) FROM k WHERE id = {id} AND note = 'moved'"),
            )[0] == 1;
            assert!(is_moved == (id % 3 == 0) || id >= acknowledged, "row {id}");
            let own = if is_moved { moved } else { new };
            let same = ints(&db, &format!("SELECT id FROM k WHERE emb = '{own}' ORDER BY id"));
            assert!(same.contains(&id), "row {id} holds the vector it was given");
            let nearest = ints(&db, &format!("SELECT id FROM k ORDER BY emb <=> '{own}', id LIMIT 1"));
            assert!(
                same.contains(&nearest[0]),
                "a search for the vector of row {id} finds {nearest:?}"
            );
        }
        // The chunks are with their documents, also those that moved.
        let chunks = ints(&db, "SELECT id FROM chunks ORDER BY id");
        assert!(chunks.len() as i64 > acknowledged && ints(&db, "SELECT count(*) FROM docs")[0] >= chunks.len() as i64);
        for tenant in 0..8 {
            let of = |sql: &str| ints(&db, &format!("{sql} WHERE d.tenant = {tenant} ORDER BY 1"));
            let joined = of("SELECT c.id FROM docs d JOIN chunks c ON c.doc = d.id");
            let docs: Vec<i64> = of("SELECT d.id FROM docs d")
                .into_iter()
                .filter(|id| chunks.contains(id))
                .collect();
            assert_eq!(joined, docs, "chunks of tenant {tenant}");
        }
    }
}

/// `COPY … FROM STDIN` over the PostgreSQL protocol: its command tag, or the error.
fn copy_in(port: u16, sql: &str, lines: &str) -> Result<String, String> {
    use std::io::{Read, Write};
    fn message(tag: &[u8], body: &[u8]) -> Vec<u8> {
        let length = (body.len() as i32 + 4).to_be_bytes();
        [tag, &length, body].concat()
    }
    let stream = std::net::TcpStream::connect(("127.0.0.1", port)).unwrap();
    stream
        .set_read_timeout(Some(std::time::Duration::from_secs(120)))
        .unwrap();
    let next = || {
        let mut head = [0u8; 5];
        (&stream).read_exact(&mut head).unwrap();
        let mut body = vec![0u8; i32::from_be_bytes([head[1], head[2], head[3], head[4]]) as usize - 4];
        (&stream).read_exact(&mut body).unwrap();
        (
            head[0],
            String::from_utf8_lossy(&body).replace('\0', " ").trim().to_string(),
        )
    };
    let hello = [&196_608i32.to_be_bytes()[..], b"user\0postgres\0database\0postgres\0\0"].concat();
    (&stream).write_all(&message(b"", &hello)).unwrap();
    while next().0 != b'Z' {}
    (&stream)
        .write_all(&message(b"Q", format!("{sql}\0").as_bytes()))
        .unwrap();
    let mut answer = Err("no answer".to_string());
    loop {
        match next() {
            (b'G', _) => {
                let rows = [message(b"d", lines.as_bytes()), message(b"c", b"")].concat();
                (&stream).write_all(&rows).unwrap();
            }
            (b'C', tag) => answer = Ok(tag),
            (b'E', error) => answer = Err(error),
            (b'Z', _) => return answer,
            _ => {}
        }
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn copy_puts_each_row_in_its_cluster() {
    use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
    let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    vectors(&db, "c", 4, "WITH (nprobe_default = 1)");
    db.execute("CREATE INDEX c_hnsw ON c USING hnsw (emb)").unwrap();
    for sql in [
        "CREATE TABLE lists (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant)) \
         PARTITION BY LIST (tenant) AUTOMATIC",
        "CREATE TABLE of_lists (id INT PRIMARY KEY, list INT NOT NULL, \
         CONSTRAINT to_list FOREIGN KEY (list) REFERENCES lists(id)) PARTITION BY REFERENCE (to_list)",
    ] {
        db.execute(sql).unwrap();
    }
    let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
    let address = listener.local_addr().unwrap();
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(address), std::sync::Arc::clone(&db)).unwrap();
    tokio::spawn(async move { server.serve().await.ok() });
    tokio::time::sleep(std::time::Duration::from_millis(200)).await;
    let copying = std::sync::Arc::clone(&db);
    tokio::task::spawn_blocking(move || {
        let db = &copying;
        let port = address.port();
        let line = |id: i32| {
            format!(
                "{id}\t{}\t\\N\n",
                axis_vec(id as usize % 4, 0.001 * (id % 50) as f32, 8)
            )
        };
        let lines = |ids: std::ops::Range<i32>| ids.map(line).collect::<String>();
        assert_eq!(
            copy_in(port, "COPY c FROM STDIN", &lines(0..600)),
            Ok("COPY 600".to_string())
        );
        let all: Vec<i64> = (0..600).collect();
        check_every_row_once(db, "c", &all);
        for id in 0..8 {
            let own = axis_vec(id % 4, 0.001 * id as f32, 8);
            assert_eq!(
                ints(db, &format!("SELECT id FROM c ORDER BY emb <=> '{own}', id LIMIT 1")),
                vec![id as i64]
            );
        }
        // A key that another cluster holds: nothing of the COPY stays.
        let twice = format!("{}{}", lines(600..610), format!("5\t{}\t\\N\n", axis_vec(3, 0.0, 8)));
        let refused = copy_in(port, "COPY c FROM STDIN", &twice).unwrap_err();
        assert!(refused.contains("23505"), "{refused}");
        check_every_row_once(db, "c", &all);

        let lists: String = (0..40).map(|id| format!("{id}\tt{}\n", id % 5)).collect();
        assert_eq!(
            copy_in(port, "COPY lists FROM STDIN", &lists),
            Ok("COPY 40".to_string())
        );
        let items: String = (0..400).map(|id| format!("{id}\t{}\n", id % 40)).collect();
        assert_eq!(
            copy_in(port, "COPY of_lists FROM STDIN", &items),
            Ok("COPY 400".to_string())
        );
        assert_eq!(
            (child_names(db, "lists").len(), child_names(db, "of_lists").len()),
            (5, 5)
        );
        let joined = "SELECT count(*) FROM lists l JOIN of_lists o ON o.list = l.id WHERE l.tenant = 't3'";
        assert_eq!(ints(db, joined), vec![80]);
        let refused = copy_in(port, "COPY of_lists FROM STDIN", "900\t77\n").unwrap_err();
        assert!(refused.contains("23503"), "{refused}");
        assert_eq!(ints(db, "SELECT count(*) FROM of_lists"), vec![400]);
    })
    .await
    .unwrap();
}

/// Counting inside a transaction that goes on, while other sessions give rows another
/// cluster: every row is counted once.
#[test]
fn a_transaction_counts_rows_that_move_once() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "z", 4, "");
    db.execute(&format!("INSERT INTO z (id, emb) VALUES {}", rows(0..200, 8)))
        .unwrap();
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let movers: Vec<_> = (0..2)
            .map(|mover| {
                let db = &db;
                scope.spawn(move || {
                    let session = db
                        .create_session("mover", heliosdb_nano::session::IsolationLevel::ReadCommitted)
                        .unwrap();
                    for step in 0..60_usize {
                        let sql = format!(
                            "UPDATE z SET emb = '{}' WHERE id % 40 = {}",
                            axis_vec(step % 8, 0.01, 8),
                            mover * 20 + step % 20
                        );
                        db.execute_for_session(session, &sql).unwrap();
                    }
                })
            })
            .collect();
        for in_a_transaction in [true, false] {
            let (db, done) = (&db, &done);
            scope.spawn(move || {
                let session = db
                    .create_session("reader", heliosdb_nano::session::IsolationLevel::ReadCommitted)
                    .unwrap();
                while !done.load(Ordering::SeqCst) {
                    if in_a_transaction {
                        db.execute_for_session(session, "BEGIN").unwrap();
                    }
                    for _ in 0..3 {
                        let row = db
                            .query_params_for_session(session, "SELECT count(*), count(DISTINCT id) FROM z", &[])
                            .unwrap();
                        let counted = (int(&row[0].values[0]), int(&row[0].values[1]));
                        assert_eq!(counted, (200, 200), "in a transaction: {in_a_transaction}");
                    }
                    if in_a_transaction {
                        db.execute_for_session(session, "COMMIT").unwrap();
                    }
                }
            });
        }
        let results: Vec<_> = movers.into_iter().map(|mover| mover.join()).collect();
        done.store(true, Ordering::SeqCst);
        for result in results {
            result.unwrap();
        }
    });
    check_every_row_once(&db, "z", &(0..200).collect::<Vec<i64>>());
}

/// The type of another column changes while the clusters keep their rows.
#[test]
fn a_column_of_a_clustered_table_changes_its_type() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "v", 3, "");
    db.execute(&format!("INSERT INTO v (id, emb) VALUES {}", rows(0..30, 3)))
        .unwrap();
    db.execute("ALTER TABLE v ALTER COLUMN note TYPE VARCHAR(20)").unwrap();
    db.execute("ALTER TABLE v ALTER COLUMN id TYPE BIGINT").unwrap();
    check_every_row_once(&db, "v", &(0..30).collect::<Vec<i64>>());
}

/// Integer keys raise the counter of row numbers: that says nothing about how many rows
/// there are, or where.
#[test]
fn large_numbers_as_keys_do_not_keep_a_table_from_being_clustered() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for (table, first, step) in [
        ("low", 1_i64, 1_i64),
        ("high", 1_700_000_000, 1),
        ("wide", 5, 1_000_003),
    ] {
        db.execute(&format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, emb VECTOR(8)) \
             PARTITION BY VECTOR (emb USING l2, CLUSTERS 4) WITH (auto_split_rows = 60)"
        ))
        .unwrap();
        let ids: Vec<i64> = (0..600).map(|n| first + n * step).collect();
        for some in ids.chunks(3) {
            let values: Vec<String> = some
                .iter()
                .map(|id| {
                    let n = (id - first) / step;
                    format!("({id}, '{}')", axis_vec((n % 8) as usize, 0.001 * (n % 50) as f32, 8))
                })
                .collect();
            db.execute(&format!("INSERT INTO {table} VALUES {}", values.join(", ")))
                .unwrap();
        }
        // Splits wait for one another, so do not ask for the last one.
        let largest = |db: &EmbeddedDatabase| {
            child_names(db, table)
                .iter()
                .map(|leaf| ints(db, &format!("SELECT count(*) FROM \"{leaf}\""))[0])
                .max()
                .unwrap()
        };
        assert!(
            largest(&db) <= 300,
            "{table}: a cluster with {} of 600 rows",
            largest(&db)
        );
        db.execute(&format!("ALTER TABLE {table} TRAIN VECTOR CENTROIDS"))
            .unwrap();
        assert!(
            largest(&db) <= 300,
            "{table}: a cluster with {} of 600 rows",
            largest(&db)
        );
        check_every_row_once(&db, table, &ids);
    }
}

/// Transactions lock clusters in the order of their statements, and a command that moves
/// rows locks several too: neither may wait for the other for long.
#[test]
fn commands_and_transactions_do_not_wait_for_each_other() {
    use std::sync::atomic::{AtomicBool, Ordering};
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "z", 14, "");
    db.execute(&format!("INSERT INTO z (id, emb) VALUES {}", rows(0..280, 8)))
        .unwrap();
    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writers: Vec<_> = (0..3)
            .map(|writer| {
                let (db, done) = (&db, &done);
                scope.spawn(move || {
                    let session = db
                        .create_session("writer", heliosdb_nano::session::IsolationLevel::ReadCommitted)
                        .unwrap();
                    let run = |sql: &str| {
                        let started = std::time::Instant::now();
                        db.execute_for_session(session, sql)
                            .unwrap_or_else(|e| panic!("{sql}: {e}"));
                        assert!(started.elapsed().as_secs() < 15, "{sql}: {:?}", started.elapsed());
                    };
                    let mut id = 1000 * (writer + 1);
                    while !done.load(Ordering::SeqCst) {
                        run("BEGIN");
                        // Each transaction in another order.
                        for step in 0..4 {
                            let axis = if id % 2 == 0 { step * 2 } else { 7 - step * 2 };
                            run(&format!(
                                "INSERT INTO z (id, emb) VALUES ({id}, '{}')",
                                axis_vec(axis, 0.02, 8)
                            ));
                            id += 1;
                        }
                        run("COMMIT");
                    }
                })
            })
            .collect();
        for _ in 0..3 {
            db.execute("ALTER TABLE z TRAIN VECTOR CENTROIDS").unwrap();
            let largest = child_names(&db, "z")
                .into_iter()
                .max_by_key(|leaf| ints(&db, &format!("SELECT count(*) FROM \"{leaf}\""))[0])
                .unwrap();
            // Its rows can be all alike.
            let _ = db.execute(&format!("ALTER TABLE z SPLIT VECTOR PARTITION \"{largest}\""));
        }
        done.store(true, Ordering::SeqCst);
        for writer in writers {
            writer.join().unwrap();
        }
    });
    let ids = ints(&db, "SELECT id FROM z ORDER BY id");
    check_every_row_once(&db, "z", &ids);
}

#[test]
fn a_name_with_spaces_and_a_key_left_out() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "\"to train vector\"", 2, "");
    db.execute(&format!(
        "INSERT INTO \"to train vector\" (id, emb) VALUES {}",
        rows(0..20, 4)
    ))
    .unwrap();
    db.execute("ALTER TABLE \"to train vector\" TRAIN VECTOR CENTROIDS")
        .unwrap();
    let largest = child_names(&db, "\"to train vector\"")
        .into_iter()
        .max_by_key(|leaf| ints(&db, &format!("SELECT count(*) FROM \"{leaf}\""))[0])
        .unwrap();
    db.execute(&format!(
        "ALTER TABLE \"to train vector\" SPLIT VECTOR PARTITION \"{largest}\""
    ))
    .unwrap();
    check_every_row_once(&db, "\"to train vector\"", &(0..20).collect::<Vec<i64>>());

    // INT PRIMARY KEY counts nothing up, as without partitions.
    db.execute("CREATE TABLE plain (id INT PRIMARY KEY, note TEXT)")
        .unwrap();
    vectors(&db, "v", 2, "");
    for table in ["plain", "v"] {
        let e = db
            .execute(&format!("INSERT INTO {table} (note) VALUES ('x')"))
            .unwrap_err();
        assert!(e.to_string().to_lowercase().contains("null"), "{table}: {e}");
        assert_eq!(ints(&db, &format!("SELECT count(*) FROM {table}")), vec![0]);
    }
}

/// Where a vector lies is in the centroids: a condition on the column says nothing about
/// the cluster, least of all one on a vector that is missing.
#[test]
fn rows_are_changed_by_conditions_on_their_vector() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE v (id INT PRIMARY KEY, emb VECTOR(2), n INT) \
         PARTITION BY VECTOR (emb USING l2, CLUSTERS 3)",
        "INSERT INTO v VALUES (1, '[0,0]', 0), (2, '[10,10]', 0), (3, NULL, 0), (4, '[20,20]', 0), (5, NULL, 0)",
        "ALTER TABLE v TRAIN VECTOR CENTROIDS",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for (sql, rows) in [
        ("UPDATE v SET n = 1 WHERE emb IS NULL", 2),
        ("UPDATE v SET n = 2 WHERE emb = '[10,10]'", 1),
        ("UPDATE v SET n = 3 WHERE emb = NULL", 0),
        ("UPDATE v SET emb = '[1,1]' WHERE emb IS NULL AND id = 3", 1),
        ("DELETE FROM v WHERE emb IS NULL", 1),
        ("DELETE FROM v WHERE emb = '[20,20]'", 1),
    ] {
        assert_eq!(db.execute(sql).unwrap(), rows, "{sql}");
    }
    check_every_row_once(&db, "v", &[1, 2, 3]);
}

/// `ORDER BY` of a name the query gave the distance: a row without a vector is one of its rows.
#[test]
fn a_named_distance_sorts_every_row() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE plain (id INT PRIMARY KEY, emb VECTOR(2), n INT)",
        "CREATE TABLE ranged (id INT PRIMARY KEY, emb VECTOR(2), n INT) PARTITION BY RANGE (id)",
        "CREATE TABLE ranged_1 PARTITION OF ranged FOR VALUES FROM (0) TO (3)",
        "CREATE TABLE ranged_2 PARTITION OF ranged DEFAULT",
        "CREATE TABLE near (id INT PRIMARY KEY, emb VECTOR(2), n INT) \
         PARTITION BY VECTOR (emb USING l2, CLUSTERS 2) WITH (nprobe_default = 1)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    for table in ["plain", "ranged", "near"] {
        db.execute(&format!(
            "INSERT INTO {table} VALUES (1, '[0,0]', 0), (2, NULL, 0), (3, '[5,5]', 0), (4, NULL, 1), (5, '[5,6]', 1)"
        ))
        .unwrap();
    }
    for order in [
        "d, id",
        "2, id",
        "d NULLS FIRST, id",
        "d DESC, id",
        "d DESC, id DESC",
        "d DESC NULLS LAST, id",
        "n, d, id",
        "n DESC, d DESC, id",
    ] {
        for limit in 1..=6 {
            let of = |table: &str| {
                ints(
                    &db,
                    &format!("SELECT id, emb <-> '[0,0]' AS d, n FROM {table} ORDER BY {order} LIMIT {limit}"),
                )
            };
            assert_eq!(of("ranged"), of("plain"), "ORDER BY {order} LIMIT {limit}");
            assert_eq!(of("near"), of("plain"), "by VECTOR, ORDER BY {order} LIMIT {limit}");
        }
    }
    let of = |table: &str, condition: &str| {
        ints(
            &db,
            &format!("SELECT id, emb <-> '[0,0]' AS d FROM {table} WHERE {condition} ORDER BY d, id LIMIT 3 OFFSET 1"),
        )
    };
    for condition in ["n = 0", "n = 1", "id > 1", "emb IS NULL", "emb IS NOT NULL"] {
        assert_eq!(of("ranged", condition), of("plain", condition), "{condition}");
        assert_eq!(of("near", condition), of("plain", condition), "{condition}");
    }
}

#[test]
fn training_ends_with_its_time() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    vectors(&db, "z", 6, "WITH (auto_split_rows = 0)");
    for part in 0..10 {
        let ids = part * 400..(part + 1) * 400;
        db.execute(&format!("INSERT INTO z (id, emb) VALUES {}", rows(ids, 8)))
            .unwrap();
    }
    let session = db
        .create_session("impatient", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(session, "SET statement_timeout = 1").unwrap();
    let train = "ALTER TABLE z TRAIN VECTOR CENTROIDS";
    let e = db.execute_for_session(session, train).unwrap_err().to_string();
    assert!(e.contains("statement timeout"), "{e}");
    check_every_row_once(&db, "z", &(0..4000).collect::<Vec<_>>());
    db.execute_for_session(session, "SET statement_timeout = 0").unwrap();
    db.execute_for_session(session, train).unwrap();
    check_every_row_once(&db, "z", &(0..4000).collect::<Vec<_>>());
}

/// Also while the table has no partition that tells what it is divided by.
#[test]
fn the_vector_of_a_level_below_keeps_its_column() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE a (t INT, v VECTOR(2), w VECTOR(2)) PARTITION BY LIST (t) AUTOMATIC \
         SUBPARTITION BY VECTOR (v USING l2, CLUSTERS 2)",
    )
    .unwrap();
    for sql in ["ALTER TABLE a RENAME COLUMN v TO x", "ALTER TABLE a DROP COLUMN v"] {
        assert!(db.execute(sql).is_err(), "{sql}");
    }
    db.execute("ALTER TABLE a DROP COLUMN w").unwrap();
    db.execute("INSERT INTO a VALUES (1, '[1,2]')").unwrap();
}

/// Rows `(id, emb)` of `dim` numbers between `whole` and the next, no two alike.
fn scattered_rows(ids: std::ops::Range<u64>, dim: u64, whole: u32) -> String {
    ids.map(|id| {
        let numbers: Vec<String> = (0..dim)
            .map(|at| {
                let mixed = (id * dim + at + 1).wrapping_mul(0x9E37_79B9_7F4A_7C15);
                format!("{whole}.{:04}", (mixed ^ (mixed >> 29)) % 10_000)
            })
            .collect();
        format!("({id}, '[{}]')", numbers.join(","))
    })
    .collect::<Vec<_>>()
    .join(", ")
}

/// A training that takes longer than a statement may is done by several.
#[test]
fn a_short_timeout_does_not_keep_the_centroids_from_being_trained() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE q (id INT PRIMARY KEY, emb VECTOR(64)) \
         PARTITION BY VECTOR (emb USING l2, CLUSTERS 48) WITH (auto_split_rows = 0)",
    )
    .unwrap();
    // Too few to be trained on, and in each INSERT fewer than there are clusters.
    for part in 0..45 {
        let rows = scattered_rows(part * 40..(part + 1) * 40, 64, 0);
        db.execute(&format!("INSERT INTO q (id, emb) VALUES {rows}")).unwrap();
    }
    let session = db
        .create_session("hurried", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(session, "SET statement_timeout = 40").unwrap();
    let clusters_with_rows = || {
        let holds_rows = |leaf: &&String| ints(&db, &format!("SELECT count(*) FROM \"{leaf}\""))[0] > 0;
        child_names(&db, "q").iter().filter(holds_rows).count()
    };
    assert_eq!(clusters_with_rows(), 1, "not trained yet");
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let mut id = 1800;
    while clusters_with_rows() < 2 {
        assert!(std::time::Instant::now() < until, "not trained after {id} rows");
        for _ in 0..10 {
            let insert = format!("INSERT INTO q (id, emb) VALUES {}", scattered_rows(id..id + 1, 64, 0));
            // The INSERT itself may take too long on a busy host. What comes before it may not.
            if let Err(e) = db.execute_for_session(session, &insert) {
                assert!(e.to_string().contains("statement timeout"), "{e}");
            }
            id += 1;
        }
    }
}

/// Nor does a training that was begun go on with rows that TRUNCATE took away.
#[test]
fn a_training_that_was_begun_ends_with_the_rows_it_is_on() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE q (id INT PRIMARY KEY, emb VECTOR(64)) \
         PARTITION BY VECTOR (emb USING l2, CLUSTERS 48) WITH (auto_split_rows = 0)",
    )
    .unwrap();
    let fill = |from: u64, whole: u32| {
        for part in 0..48 {
            let rows = scattered_rows(from + part * 40..from + (part + 1) * 40, 64, whole);
            db.execute(&format!("INSERT INTO q (id, emb) VALUES {rows}")).unwrap();
        }
    };
    fill(0, 0);
    let session = db
        .create_session("hurried", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(session, "SET statement_timeout = 4").unwrap();
    // What comes before it begins the training. It may itself take too long.
    let _ = db.execute_for_session(
        session,
        &format!("INSERT INTO q (id, emb) VALUES {}", scattered_rows(1920..1921, 64, 0)),
    );
    db.execute("BEGIN").unwrap();
    db.execute("TRUNCATE q").unwrap();
    fill(10_000, 5);
    db.execute("COMMIT").unwrap();
    // Seen from the old rows, the new ones are all in one direction.
    let clusters_with_rows = || {
        let holds_rows = |leaf: &&String| ints(&db, &format!("SELECT count(*) FROM \"{leaf}\""))[0] > 0;
        child_names(&db, "q").iter().filter(holds_rows).count()
    };
    let until = std::time::Instant::now() + std::time::Duration::from_secs(60);
    let mut id = 20_000;
    while clusters_with_rows() < 24 {
        assert!(
            std::time::Instant::now() < until,
            "{} clusters have rows",
            clusters_with_rows()
        );
        for _ in 0..10 {
            db.execute(&format!(
                "INSERT INTO q (id, emb) VALUES {}",
                scattered_rows(id..id + 1, 64, 5)
            ))
            .unwrap();
            id += 1;
        }
    }
}
