#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::storage::predicate_pushdown::{AnalyzedPredicate, PredicateOp};
use heliosdb_nano::storage::simd_filter::SimdPredicateFilteringEngine;
use heliosdb_nano::{Column, DataType, EmbeddedDatabase, Schema, Tuple, Value};
use tempfile::TempDir;

#[test]
fn n_w06_zone_map_uses_row_id_not_lexicographic_position() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE zm_t (id INT PRIMARY KEY, score INT)")
        .unwrap();
    // Insert >= 12 rows so RocksDB lexicographic data:zm_t:{row_id} ordering
    // ("1", "10", "11", "2", ...) differs from numeric row_id ordering!
    for i in 1..=25 {
        db.execute(&format!("INSERT INTO zm_t VALUES ({i}, {})", i * 10))
            .unwrap();
    }

    // Build zone maps + bloom filters via StorageEngine API.
    let schema = db.storage.catalog().get_table_schema("zm_t").unwrap();
    db.storage.build_zone_maps_for_table("zm_t", 10).unwrap();
    db.storage.build_bloom_filters_for_table("zm_t").unwrap();

    // Scan rows with PredicatePushdownManager using small block size or full rows.
    let tuples = db.storage.scan_table_with_schema("zm_t", &schema).unwrap();
    let pred = AnalyzedPredicate {
        column_name: "score".to_string(),
        column_index: 1,
        op: PredicateOp::Gt,
        value: Value::Int4(200),
        value2: None,
        value_list: Vec::new(),
        selectivity: 0.2,
        can_use_bloom: false,
        can_use_zone_map: true,
    };
    let out = db
        .storage
        .predicate_pushdown()
        .scan_with_pushdown("zm_t", tuples, &[pred], &schema, None);
    assert_eq!(out.len(), 5, "scores 210..=250 must all survive zone-map pruning");

    // Insert a brand-new value AFTER building filters: invalidation must ensure
    // the bloom filter never false-negative drops the newly inserted row!
    db.execute("INSERT INTO zm_t VALUES (26, 9999)").unwrap();
    let rows = db
        .query("SELECT id FROM zm_t WHERE score = 9999", &[])
        .unwrap();
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values[0], Value::Int4(26));

    // Refresh filters after flush and verify bloom filter still finds 9999.
    db.storage.flush().unwrap();
    let tuples2 = db.storage.scan_table_with_schema("zm_t", &schema).unwrap();
    let eq_pred = AnalyzedPredicate {
        column_name: "score".to_string(),
        column_index: 1,
        op: PredicateOp::Eq,
        value: Value::Int4(9999),
        value2: None,
        value_list: Vec::new(),
        selectivity: 0.05,
        can_use_bloom: true,
        can_use_zone_map: true,
    };
    let out2 = db
        .storage
        .predicate_pushdown()
        .scan_with_pushdown("zm_t", tuples2, &[eq_pred], &schema, None);
    assert_eq!(out2.len(), 1);
}

#[test]
fn n_w06_simd_int32_filter_batch_integration() {
    let simd = SimdPredicateFilteringEngine::new();
    let schema = Schema::new(vec![
        Column::new("id", DataType::Int4).primary_key(),
        Column::new("val", DataType::Int4),
    ]);
    let tuples: Vec<Tuple> = (0..100)
        .map(|i| Tuple::new(vec![Value::Int4(i), Value::Int4(i * 3)]))
        .collect();
    let pred = AnalyzedPredicate {
        column_name: "val".to_string(),
        column_index: 1,
        op: PredicateOp::GtEq,
        value: Value::Int4(270),
        value2: None,
        value_list: Vec::new(),
        selectivity: 0.1,
        can_use_bloom: false,
        can_use_zone_map: false,
    };
    let matched = simd.filter_batch(&tuples, &[pred], &schema);
    assert_eq!(matched.len(), 10); // 90..=99 => 270..=297
}

#[test]
fn n_w06_gin_index_accelerates_jsonb_and_fts_across_dml_and_reopen() {
    let temp = TempDir::new().unwrap();

    {
        let db = EmbeddedDatabase::new(temp.path()).unwrap();
        db.execute("CREATE TABLE docs (id INT PRIMARY KEY, meta JSONB, body TSVECTOR)")
            .unwrap();
        db.execute("INSERT INTO docs VALUES (1, '{\"role\":\"admin\",\"tags\":[\"rust\",\"db\"]}', to_tsvector('english', 'fast rust storage engine'))")
            .unwrap();
        db.execute("INSERT INTO docs VALUES (2, '{\"role\":\"user\",\"tags\":[\"python\"]}', to_tsvector('english', 'python web framework'))")
            .unwrap();
        db.execute("INSERT INTO docs VALUES (3, '{\"role\":\"admin\",\"region\":\"us\"}', to_tsvector('english', 'distributed consensus protocol'))")
            .unwrap();

        db.execute("CREATE INDEX idx_docs_meta_gin ON docs USING gin (meta)")
            .unwrap();
        db.execute("CREATE INDEX idx_docs_body_gin ON docs USING gin (body)")
            .unwrap();
        assert!(db.storage.gin_indexes().index_exists("idx_docs_meta_gin"));
        assert!(db.storage.gin_indexes().index_exists("idx_docs_body_gin"));

        // JSONB @> containment + ? key-exists + ?| / ?&
        let hits_before = db.storage.gin_indexes().lookup_hits();
        let rows = db
            .query("SELECT id FROM docs WHERE meta @> '{\"role\":\"admin\"}' ORDER BY id", &[])
            .unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(rows[0].values[0], Value::Int4(1));
        assert_eq!(rows[1].values[0], Value::Int4(3));
        assert!(
            db.storage.gin_indexes().lookup_hits() > hits_before,
            "JSONB @> query must route through GinIndexManager"
        );

        let key_rows = db
            .query("SELECT id FROM docs WHERE meta ?| ARRAY['region']", &[])
            .unwrap();
        assert_eq!(key_rows.len(), 1);
        assert_eq!(key_rows[0].values[0], Value::Int4(3));

        // FTS @@ query
        let fts_hits_before = db.storage.gin_indexes().lookup_hits();
        let fts_rows = db
            .query("SELECT id FROM docs WHERE body @@ to_tsquery('english', 'rust & engine')", &[])
            .unwrap();
        assert_eq!(fts_rows.len(), 1);
        assert_eq!(fts_rows[0].values[0], Value::Int4(1));
        assert!(
            db.storage.gin_indexes().lookup_hits() > fts_hits_before,
            "FTS @@ query must route through GinIndexManager"
        );

        // DML update + insert + delete keep GIN index accurate.
        db.execute("INSERT INTO docs VALUES (4, '{\"role\":\"admin\",\"tags\":[\"sql\"]}', to_tsvector('english', 'sql rust planner'))")
            .unwrap();
        db.execute("DELETE FROM docs WHERE id = 3").unwrap();
        db.execute("UPDATE docs SET body = to_tsvector('english', 'legacy node') WHERE id = 1")
            .unwrap();

        let after_dml = db
            .query("SELECT id FROM docs WHERE body @@ to_tsquery('english', 'rust')", &[])
            .unwrap();
        assert_eq!(after_dml.len(), 1);
        assert_eq!(after_dml[0].values[0], Value::Int4(4));

        let admin_after = db
            .query("SELECT id FROM docs WHERE meta @> '{\"role\":\"admin\"}' ORDER BY id", &[])
            .unwrap();
        assert_eq!(admin_after.len(), 2);
        assert_eq!(admin_after[0].values[0], Value::Int4(1));
        assert_eq!(admin_after[1].values[0], Value::Int4(4));
    }

    // Reopen: GIN indexes are rebuilt automatically by Catalog::rebuild_all_indexes.
    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    assert!(db.storage.gin_indexes().index_exists("idx_docs_meta_gin"));
    assert!(db.storage.gin_indexes().index_exists("idx_docs_body_gin"));
    let reopened = db
        .query("SELECT id FROM docs WHERE body @@ to_tsquery('english', 'rust')", &[])
        .unwrap();
    assert_eq!(reopened.len(), 1);
    assert_eq!(reopened[0].values[0], Value::Int4(4));

    db.execute("DROP INDEX idx_docs_meta_gin").unwrap();
    assert!(!db.storage.gin_indexes().index_exists("idx_docs_meta_gin"));
}

#[test]
fn n_w06_bulk_sst_copy_invalidates_filters_and_preserves_query_accuracy() {
    let temp = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    db.execute("CREATE TABLE bulk_t (id INT PRIMARY KEY, bucket INT, tag TEXT)")
        .unwrap();
    for i in 1..=100 {
        db.execute(&format!("INSERT INTO bulk_t VALUES ({i}, {}, 'seed')", i % 10))
            .unwrap();
    }
    db.storage.build_bloom_filters_for_table("bulk_t").unwrap();
    db.storage.build_zone_maps_for_table("bulk_t", 16).unwrap();

    let schema = db.storage.catalog().get_table_schema("bulk_t").unwrap();
    let total_bulk: usize = 16_400;
    let total_bulk_i32 = i32::try_from(total_bulk).unwrap();
    let mut prepared = Vec::with_capacity(total_bulk);
    for idx in 1..=total_bulk_i32 {
        let row_id = db.storage.next_row_id("bulk_t").unwrap();
        let id = 100 + idx;
        let bucket = if idx == total_bulk_i32 { 987_654 } else { idx % 10 };
        let tag = if idx == total_bulk_i32 { "sst_needle" } else { "bulk" };
        prepared.push((
            row_id,
            Tuple::new(vec![
                Value::Int4(id),
                Value::Int4(bucket),
                Value::String(tag.to_string()),
            ]),
        ));
    }
    let inserted = db
        .storage
        .insert_prepared_tuples_fast_batch("bulk_t", prepared, &schema)
        .unwrap();
    assert_eq!(inserted, u64::try_from(total_bulk).unwrap());

    let count_rows = db.query("SELECT COUNT(*) FROM bulk_t", &[]).unwrap();
    assert_eq!(count_rows[0].values[0], Value::Int8(100 + i64::from(total_bulk_i32)));

    let needle = db
        .query("SELECT id, tag FROM bulk_t WHERE bucket = 987654", &[])
        .unwrap();
    assert_eq!(needle.len(), 1);
    assert_eq!(
        needle[0].values,
        vec![Value::Int4(100 + total_bulk_i32), Value::String("sst_needle".into())]
    );
}

#[test]
fn n_w06_pushdown_inverted_not_between_and_gin_json_exists_all_empty_array() {
    use heliosdb_nano::sql::logical_plan::LogicalExpr;

    // Direct Rust API test for PredicatePushdownManager on inverted NOT BETWEEN (20 AND 10).
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE nb_t (id INT PRIMARY KEY, v INT)")
        .unwrap();
    for i in 1..=25 {
        db.execute(&format!("INSERT INTO nb_t VALUES ({i}, {i})")).unwrap();
    }
    let schema = db.storage.catalog().get_table_schema("nb_t").unwrap();
    db.storage.build_zone_maps_for_table("nb_t", 5).unwrap();
    let tuples = db.storage.scan_table_with_schema("nb_t", &schema).unwrap();

    let expr = LogicalExpr::Between {
        expr: Box::new(LogicalExpr::Column {
            table: None,
            name: "v".to_string(),
        }),
        low: Box::new(LogicalExpr::Literal(Value::Int4(20))),
        high: Box::new(LogicalExpr::Literal(Value::Int4(10))),
        negated: true,
    };
    let preds = db
        .storage
        .predicate_pushdown()
        .analyze_predicate(&expr, &schema, &[]);
    let out = db
        .storage
        .predicate_pushdown()
        .scan_with_pushdown("nb_t", tuples, &preds, &schema, None);
    assert_eq!(
        out.len(),
        25,
        "NOT BETWEEN 20 AND 10 must retain all 25 rows including v=20"
    );

    // GIN ?& ARRAY[]::text[] must evaluate true (matching unindexed Evaluator).
    db.execute("CREATE TABLE gin_docs (id INT PRIMARY KEY, meta JSONB)")
        .unwrap();
    db.execute("CREATE TABLE plain_docs (id INT PRIMARY KEY, meta JSONB)")
        .unwrap();
    for tbl in ["gin_docs", "plain_docs"] {
        db.execute(&format!(
            "INSERT INTO {tbl} VALUES (1, '{{\"a\":1}}'), (2, '{{}}'), (3, NULL)"
        ))
        .unwrap();
    }
    db.execute("CREATE INDEX idx_gin_docs_meta ON gin_docs USING gin (meta)")
        .unwrap();

    let gin_rows = db
        .query("SELECT id FROM gin_docs WHERE meta ?& ARRAY[]::text[] ORDER BY id", &[])
        .unwrap();
    let plain_rows = db
        .query("SELECT id FROM plain_docs WHERE meta ?& ARRAY[]::text[] ORDER BY id", &[])
        .unwrap();
    assert_eq!(gin_rows.len(), plain_rows.len());
    assert_eq!(gin_rows.len(), 2);
    assert_eq!(gin_rows[0].values[0], Value::Int4(1));
    assert_eq!(gin_rows[1].values[0], Value::Int4(2));
}
