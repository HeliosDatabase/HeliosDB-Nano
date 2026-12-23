#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

//! Release v5.0.0 verification tests:
//! 1. `pg_catalog.regclass` OID resolution for `pgbench -i` (`pg_class.oid = $1::pg_catalog.regclass`),
//!    `to_regclass()`, qualified/quoted relation names, and existing `nextval(...::regclass)` parity.
//! 2. Oversized (`> 16 MiB`) single-transaction native WAL spillover under `DirectRedoLgwr`
//!    (`durable_commit = true`) with causal pre/oversized/post commit recovery across reopen.

use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use tempfile::TempDir;

#[test]
fn pg_catalog_regclass_resolves_pg_class_oids_and_preserves_sequences() {
    let dir = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    db.execute("CREATE TABLE my_tbl (id SERIAL PRIMARY KEY, v TEXT)")
        .unwrap();
    db.execute("CREATE TABLE my_part (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE my_part_0 PARTITION OF my_part FOR VALUES FROM (0) TO (100)")
        .unwrap();

    // Exact query executed by upstream PostgreSQL `pgbench -i -s 1`.
    let q = "SELECT relkind FROM pg_catalog.pg_class WHERE oid = $1::pg_catalog.regclass";
    let r_tbl = db.query_params(q, &[Value::String("my_tbl".to_string())]).unwrap();
    assert_eq!(r_tbl.len(), 1);
    assert_eq!(r_tbl[0].values[0], Value::String("r".to_string()));

    let r_part = db
        .query_params(q, &[Value::String("public.my_part".to_string())])
        .unwrap();
    assert_eq!(r_part.len(), 1);
    assert_eq!(r_part[0].values[0], Value::String("p".to_string()));

    // Literal and quoted casts + to_regclass() + ::regclass::int4
    let r_lit = db
        .query(
            "SELECT relkind FROM pg_catalog.pg_class WHERE oid = '\"my_tbl\"'::regclass",
            &[],
        )
        .unwrap();
    assert_eq!(r_lit.len(), 1);
    assert_eq!(r_lit[0].values[0], Value::String("r".to_string()));

    let r_to = db
        .query(
            "SELECT to_regclass('my_tbl') IS NOT NULL, to_regclass('does_not_exist_xyz') IS NULL",
            &[],
        )
        .unwrap();
    assert_eq!(r_to[0].values, vec![Value::Boolean(true), Value::Boolean(true)]);

    let r_oid_cast = db
        .query("SELECT ('my_tbl'::pg_catalog.regclass::int4 > 0)", &[])
        .unwrap();
    assert_eq!(r_oid_cast[0].values[0], Value::Boolean(true));

    // Existing sequence lookup pattern (`nextval('...'::regclass)`) remains intact.
    let r_seq = db.query("SELECT nextval('my_tbl_id_seq'::regclass)", &[]).unwrap();
    assert_eq!(r_seq[0].values[0], Value::Int8(1));
}

#[test]
fn durable_direct_redo_spills_oversized_batch_over_16mib_and_recovers_cleanly() {
    let dir = TempDir::new().unwrap();
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.memory_only = false;
    cfg.storage.wal_enabled = true;
    cfg.storage.durable_commit = true;

    let chunk_payload = "Z".repeat(1_100_000); // 20 rows = ~22 MiB > 16 MiB ring
    {
        let db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        assert!(
            dir.path().join("redo").exists(),
            "DirectRedoLgwr redo dir must be active with durable_commit = true"
        );
        db.execute("CREATE TABLE big_load (id INT PRIMARY KEY, body TEXT)")
            .unwrap();

        // 1. Pre-oversized OLTP commits on DirectRedoLgwr ring.
        for i in 1..=3_i32 {
            db.execute_params(
                "INSERT INTO big_load VALUES ($1, $2)",
                &[Value::Int4(i), Value::String(format!("pre-{i}"))],
            )
            .unwrap();
        }

        // 2. Single atomic transaction > 16 MiB (`~22 MiB` payload) spilling to native RocksDB WAL.
        db.execute("BEGIN").unwrap();
        for i in 100..120_i32 {
            db.execute_params(
                "INSERT INTO big_load VALUES ($1, $2)",
                &[Value::Int4(i), Value::String(chunk_payload.clone())],
            )
            .unwrap();
        }
        db.execute("COMMIT").unwrap();

        // 3. Post-oversized OLTP commits on DirectRedoLgwr ring (table must NOT be quarantined).
        for i in 201..=203_i32 {
            db.execute_params(
                "INSERT INTO big_load VALUES ($1, $2)",
                &[Value::Int4(i), Value::String(format!("post-{i}"))],
            )
            .unwrap();
        }
        drop(db);
    }

    // Reopen and verify pre-, oversized-, and post-commits all survived in causal order.
    let db = EmbeddedDatabase::with_config(cfg).unwrap();
    let cnt = db.query("SELECT COUNT(*) FROM big_load", &[]).unwrap();
    assert_eq!(cnt[0].values[0], Value::Int8(26));

    let sample_big = db
        .query("SELECT length(body) FROM big_load WHERE id = 110", &[])
        .unwrap();
    assert_eq!(sample_big[0].values[0], Value::Int4(1_100_000));

    let post = db.query("SELECT body FROM big_load WHERE id = 202", &[]).unwrap();
    assert_eq!(post[0].values[0], Value::String("post-202".to_string()));
}
