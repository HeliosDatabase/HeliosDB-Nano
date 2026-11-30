#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::{
    config::{Config, VectorIndexType},
    session::IsolationLevel,
    EmbeddedDatabase, Value,
};

fn q(db: &EmbeddedDatabase, sql: &str) -> heliosdb_nano::Result<Vec<heliosdb_nano::Tuple>> {
    db.query_params(sql, &[])
}

fn q_sess(
    db: &EmbeddedDatabase,
    sid: heliosdb_nano::session::SessionId,
    sql: &str,
) -> heliosdb_nano::Result<Vec<heliosdb_nano::Tuple>> {
    db.query_params_for_session(sid, sql, &[])
}

#[test]
fn null_vectors_insert_filter_delete_update_and_knn_skip_nulls() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE vec_nulls (id INT PRIMARY KEY, v VECTOR(3))")
        .unwrap();
    db.execute("CREATE INDEX vec_nulls_hnsw ON vec_nulls USING hnsw (v)")
        .unwrap();

    // Small table (brute-force kNN path) with NULL vectors.
    db.execute("INSERT INTO vec_nulls (id) VALUES (1)").unwrap();
    db.execute("INSERT INTO vec_nulls VALUES (2, NULL)").unwrap();
    db.execute("INSERT INTO vec_nulls VALUES (3, '[1.0, 0.0, 0.0]')")
        .unwrap();
    db.execute("INSERT INTO vec_nulls VALUES (4, '[0.8, 0.2, 0.0]')")
        .unwrap();

    let nulls = q(&db, "SELECT id FROM vec_nulls WHERE v IS NULL ORDER BY id").unwrap();
    assert_eq!(nulls.len(), 2);

    // kNN must skip NULL vectors and never fail with "Vector distance operators require vector operands, got Null".
    let knn_small = q(
        &db,
        "SELECT id, v FROM vec_nulls ORDER BY v <=> '[1.0, 0.0, 0.0]' LIMIT 5",
    )
    .unwrap();
    assert_eq!(knn_small.len(), 2, "kNN must skip NULL vectors: {knn_small:?}");
    assert_eq!(knn_small[0].values[0], Value::Int4(3));
    assert_eq!(knn_small[1].values[0], Value::Int4(4));

    // Deleting and updating NULL-vector rows must not poison HNSW hook_error_generation.
    db.execute("DELETE FROM vec_nulls WHERE id = 1").unwrap();
    db.execute("UPDATE vec_nulls SET v = '[0.0, 1.0, 0.0]' WHERE id = 2")
        .unwrap();

    // Grow past 256 live vectors so HNSW fast-path engages, plus extra NULL rows.
    for id in 10..300 {
        db.execute(&format!("INSERT INTO vec_nulls VALUES ({id}, '[0.0, 0.0, 1.0]')"))
            .unwrap();
    }
    db.execute("INSERT INTO vec_nulls VALUES (999, NULL)").unwrap();

    let knn_large = q(
        &db,
        "SELECT id, v FROM vec_nulls ORDER BY v <=> '[1.0, 0.0, 0.0]' LIMIT 3",
    )
    .unwrap();
    assert_eq!(knn_large.len(), 3);
    assert_eq!(knn_large[0].values[0], Value::Int4(3));
    for row in &knn_large {
        assert_ne!(row.values[1], Value::Null, "kNN returned a NULL vector");
    }
}

#[test]
fn rls_knn_returns_full_k_visible_rows_and_respects_deletes_branches_and_time_travel() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE tenant_vecs (id INT PRIMARY KEY, owner TEXT NOT NULL, v VECTOR(3))")
        .unwrap();
    db.execute("CREATE INDEX tenant_vecs_idx ON tenant_vecs USING hnsw (v)")
        .unwrap();

    // 290 close vectors owned by 'alice' + 15 vectors owned by 'bob'.
    for id in 1..=290 {
        db.execute(&format!(
            "INSERT INTO tenant_vecs VALUES ({id}, 'alice', '[1.0, 0.01, 0.0]')"
        ))
        .unwrap();
    }
    for i in 1..=15 {
        let id = 1000 + i;
        let y = (i as f32) * 0.05;
        db.execute(&format!(
            "INSERT INTO tenant_vecs VALUES ({id}, 'bob', '[0.5, {y:.3}, 0.5]')"
        ))
        .unwrap();
    }

    db.execute("CREATE ROLE bob LOGIN").unwrap();
    db.execute("GRANT SELECT ON tenant_vecs TO bob").unwrap();
    db.execute("ALTER TABLE tenant_vecs ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY tenant_vecs_pol ON tenant_vecs FOR SELECT USING (owner = current_user)")
        .unwrap();

    let bob_sid = db.create_session("bob", IsolationLevel::ReadCommitted).unwrap();
    let bob_knn = q_sess(
        &db,
        bob_sid,
        "SELECT id, owner FROM tenant_vecs ORDER BY v <=> '[1.0, 0.0, 0.0]' LIMIT 5",
    )
    .unwrap();
    assert_eq!(
        bob_knn.len(),
        5,
        "RLS-filtered kNN must return full k=5 visible rows for bob, got {}",
        bob_knn.len()
    );
    for r in &bob_knn {
        assert_eq!(r.values[1], Value::String("bob".into()));
    }

    // Delete bob's top row (1001) and verify kNN no longer returns it.
    let first_bob_id = bob_knn[0].values[0].clone();
    let ts_before_delete = chrono::Utc::now().to_rfc3339();
    std::thread::sleep(std::time::Duration::from_millis(20));
    db.execute(&format!("DELETE FROM tenant_vecs WHERE id = {first_bob_id}"))
        .unwrap();

    let bob_after_del = q_sess(
        &db,
        bob_sid,
        "SELECT id FROM tenant_vecs ORDER BY v <=> '[1.0, 0.0, 0.0]' LIMIT 5",
    )
    .unwrap();
    assert_eq!(bob_after_del.len(), 5);
    assert!(
        bob_after_del.iter().all(|r| r.values[0] != first_bob_id),
        "deleted vector row returned by kNN"
    );

    // Branch isolation: insert a much closer vector for bob on branch `exp`, invisible on `main`.
    db.execute("CREATE BRANCH exp FROM main AS OF NOW").unwrap();
    db.execute("USE BRANCH exp").unwrap();
    db.execute("INSERT INTO tenant_vecs VALUES (2001, 'bob', '[1.0, 0.0, 0.0]')")
        .unwrap();
    let exp_top = q(
        &db,
        "SELECT id FROM tenant_vecs WHERE owner = 'bob' ORDER BY v <=> '[1.0, 0.0, 0.0]' LIMIT 1",
    )
    .unwrap();
    assert_eq!(exp_top[0].values[0], Value::Int4(2001));

    db.execute("USE BRANCH main").unwrap();
    let main_top = q(
        &db,
        "SELECT id FROM tenant_vecs WHERE owner = 'bob' ORDER BY v <=> '[1.0, 0.0, 0.0]' LIMIT 1",
    )
    .unwrap();
    assert_ne!(main_top[0].values[0], Value::Int4(2001));

    // AS OF time travel: either returns the true historical row (`first_bob_id`) or refuses with explicit reason.
    let as_of_sql = format!(
        "SELECT id FROM tenant_vecs AS OF TIMESTAMP '{ts_before_delete}' WHERE owner = 'bob' \
         ORDER BY v <=> '[1.0, 0.0, 0.0]' LIMIT 1"
    );
    match q(&db, &as_of_sql) {
        Ok(rows) => assert_eq!(
            rows[0].values[0], first_bob_id,
            "AS OF vector search must return historical vector state"
        ),
        Err(err) => {
            let msg = err.to_string().to_lowercase();
            assert!(
                msg.contains("time travel") || msg.contains("as of"),
                "unexpected AS OF error: {msg}"
            );
        }
    }
}

#[test]
fn persistent_hnsw_reopen_matches_rebuild_and_hdb_vector_indexes_reports_parameters() {
    let dir = tempfile::tempdir().unwrap();
    let mut cfg = Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.vector.default_index_type = VectorIndexType::Hnsw;
    cfg.vector.enable_pq = true;
    cfg.vector.pq_subvectors = 4;
    cfg.vector.pq_bits = 8;

    let expected_ids: Vec<i32>;
    {
        let db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        db.execute("CREATE TABLE pvecs (id INT PRIMARY KEY, v VECTOR(8))")
            .unwrap();
        db.execute(
            "CREATE INDEX pvecs_p_idx ON pvecs USING hnsw (v) WITH (m = 12, ef_construction = 64, persistent = true)",
        )
        .unwrap();

        for i in 1..=40 {
            let x = (i as f32) / 40.0;
            let y = 1.0 - x;
            db.execute(&format!(
                "INSERT INTO pvecs VALUES ({i}, '[{x:.4}, {y:.4}, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6]')"
            ))
            .unwrap();
        }
        db.execute("DELETE FROM pvecs WHERE id IN (39, 40)").unwrap();

        // Check hdb_vector_indexes exposes size, state, and parameters!
        let (rows, cols) = db
            .query_with_columns(
                "SELECT table_name, column_name, index_name, vector_count, dimensions, state, \
                        m, ef_construction, ef_search, quantization, is_persistent, memory_bytes \
                 FROM hdb_vector_indexes WHERE index_name = 'pvecs_p_idx'",
            )
            .unwrap();
        assert_eq!(cols.len(), 12);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values[0], Value::String("pvecs".into()));
        assert_eq!(rows[0].values[1], Value::String("v".into()));
        assert_eq!(rows[0].values[2], Value::String("pvecs_p_idx".into()));
        assert_eq!(rows[0].values[3], Value::Int8(38));
        assert_eq!(rows[0].values[4], Value::Int4(8));
        assert_eq!(rows[0].values[5], Value::String("ready".into()));
        assert_eq!(rows[0].values[6], Value::Int4(12));
        assert_eq!(rows[0].values[7], Value::Int4(64));
        assert_eq!(rows[0].values[10], Value::Boolean(true));

        let pre = q(
            &db,
            "SELECT id FROM pvecs ORDER BY v <=> '[1.0, 0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6]' LIMIT 5",
        )
        .unwrap();
        expected_ids = pre
            .iter()
            .map(|r| match r.values[0] {
                Value::Int4(n) => n,
                _ => panic!("expected Int4"),
            })
            .collect();
        assert!(!expected_ids.contains(&40));
        assert!(!expected_ids.contains(&39));
    }

    // Reopen persistent index and verify kNN results match a fresh rebuild.
    let reopened = EmbeddedDatabase::with_config(cfg).unwrap();
    let post = q(
        &reopened,
        "SELECT id FROM pvecs ORDER BY v <=> '[1.0, 0.0, 0.1, 0.2, 0.3, 0.4, 0.5, 0.6]' LIMIT 5",
    )
    .unwrap();
    let reopened_ids: Vec<i32> = post
        .iter()
        .map(|r| match r.values[0] {
            Value::Int4(n) => n,
            _ => panic!("expected Int4"),
        })
        .collect();
    assert_eq!(reopened_ids, expected_ids);
}
