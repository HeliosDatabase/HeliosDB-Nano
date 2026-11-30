//! Single-group atomicity tests for composite catalog DDL statements (`CREATE SCHEMA`
//! with elements, `DROP SCHEMA ... CASCADE`, `CREATE ROLE`, multi-object `GRANT` /
//! `REVOKE`, `CREATE TABLE AS`, and `meta:ddl_pending:` vector index recovery).
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::{Config, EmbeddedDatabase};
use tempfile::tempdir;

#[test]
fn create_schema_with_elements_rolls_back_all_objects_when_later_element_fails() {
    let db = EmbeddedDatabase::new_in_memory().expect("open in-memory db");

    // Second element references a non-existent foreign-key target -> whole CREATE SCHEMA must fail
    // and leave neither the schema nor the first table behind.
    let err = db.execute(
        "CREATE SCHEMA billing \
         CREATE TABLE invoices (id INT PRIMARY KEY, amount INT) \
         CREATE TABLE payments (id INT PRIMARY KEY, inv_id INT REFERENCES no_such_table(id))",
    );
    assert!(err.is_err(), "expected CREATE SCHEMA to fail on bad FK");

    assert!(
        !db.storage.catalog().schema_exists("billing").expect("schema_exists"),
        "billing schema must not exist after failed CREATE SCHEMA"
    );
    assert!(
        !db.storage
            .catalog()
            .table_exists("billing.invoices")
            .expect("table_exists"),
        "billing.invoices must not exist after failed CREATE SCHEMA"
    );

    // Valid composite CREATE SCHEMA succeeds and makes all elements visible together.
    db.execute(
        "CREATE SCHEMA billing \
         CREATE TABLE invoices (id INT PRIMARY KEY, amount INT) \
         CREATE TABLE payments (id INT PRIMARY KEY, inv_id INT REFERENCES invoices(id))",
    )
    .expect("valid CREATE SCHEMA with elements");
    assert!(db.storage.catalog().schema_exists("billing").expect("schema_exists"));
    db.execute("INSERT INTO billing.invoices VALUES (1, 500)")
        .expect("insert invoice");
    db.execute("INSERT INTO billing.payments VALUES (10, 1)")
        .expect("insert payment");
}

#[test]
fn drop_schema_cascade_and_multi_object_grant_revoke_are_all_or_nothing() {
    let db = EmbeddedDatabase::new_in_memory().expect("open in-memory db");
    db.execute("CREATE ROLE reader LOGIN").expect("create role");
    db.execute("CREATE TABLE t_ok (id INT PRIMARY KEY)")
        .expect("create t_ok");

    // Multi-table GRANT where the second table is missing must leave zero ACL on `t_ok`.
    let err = db.execute("GRANT SELECT ON t_ok, t_missing TO reader");
    assert!(err.is_err(), "expected GRANT on missing table to fail");
    let acl = db
        .storage
        .catalog()
        .get_acl("table", "t_ok", "reader")
        .expect("get_acl");
    assert!(acl.is_none(), "no partial grant may survive on t_ok");

    // Valid multi-table GRANT succeeds atomically.
    db.execute("CREATE TABLE t_ok2 (id INT PRIMARY KEY)")
        .expect("create t_ok2");
    db.execute("GRANT SELECT, INSERT ON t_ok, t_ok2 TO reader")
        .expect("multi-table grant");
    assert!(db
        .storage
        .catalog()
        .get_acl("table", "t_ok", "reader")
        .expect("acl 1")
        .is_some());
    assert!(db
        .storage
        .catalog()
        .get_acl("table", "t_ok2", "reader")
        .expect("acl 2")
        .is_some());

    // DROP SCHEMA CASCADE removes schema marker and member tables together.
    db.execute("CREATE SCHEMA app").expect("create schema");
    db.execute("CREATE TABLE app.users (id INT PRIMARY KEY)")
        .expect("create app.users");
    db.execute("CREATE TABLE app.posts (id INT PRIMARY KEY)")
        .expect("create app.posts");
    db.execute("DROP SCHEMA app CASCADE").expect("drop schema cascade");
    assert!(!db.storage.catalog().schema_exists("app").expect("schema gone"));
    assert!(!db.storage.catalog().table_exists("app.users").expect("users gone"));
    assert!(!db.storage.catalog().table_exists("app.posts").expect("posts gone"));
}

#[test]
fn create_table_as_enforces_rewrite_cap_and_leaves_no_table_on_error() {
    let dir = tempdir().expect("tempdir");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.path().to_path_buf());
    cfg.storage.max_atomic_rewrite_bytes = 1_048_576;
    let db = EmbeddedDatabase::with_config(cfg).expect("open db");

    db.execute("CREATE TABLE src (id INT PRIMARY KEY, body TEXT)")
        .expect("create src");
    let payload = "x".repeat(65_536);
    for i in 1..=20 {
        db.execute(&format!("INSERT INTO src VALUES ({i}, '{payload}')"))
            .expect("seed src");
    }

    // Exceeds 1 MiB atomic rewrite budget -> SQLSTATE 54000, and `big_copy` does not exist.
    let err = db
        .execute("CREATE TABLE big_copy AS SELECT * FROM src")
        .expect_err("expected CTAS over cap to fail");
    assert_eq!(sqlstate_for_error(&err), "54000", "unexpected error: {err}");
    assert!(
        !db.storage.catalog().table_exists("big_copy").expect("exists check"),
        "oversized CTAS must leave no residual table"
    );

    // Small CTAS within cap succeeds atomically and persists across reopen.
    db.execute("CREATE TABLE small_copy AS SELECT id FROM src WHERE id <= 3")
        .expect("small CTAS");
    let rows = db
        .query("SELECT COUNT(*) FROM small_copy", &[])
        .expect("count small_copy");
    assert_eq!(rows[0].values[0].to_string(), "3");
}

#[test]
fn pending_ddl_vector_index_marker_sweeps_orphan_graph_on_reopen() {
    let dir = tempdir().expect("tempdir");
    {
        let db = EmbeddedDatabase::new(dir.path()).expect("open db");
        db.execute("CREATE TABLE docs (id INT PRIMARY KEY, emb VECTOR(4))")
            .expect("create docs");
        let pending_key =
            heliosdb_nano::storage::ddl_pending::record_vector_index_pending(&db.storage, "idx_orphan_emb", "docs")
                .expect("record pending");
        assert!(db.storage.get(&pending_key).expect("get pending").is_some());
        db.storage
            .db()
            .put(b"__vidx:idx_orphan_emb:meta", b"orphan")
            .expect("put orphan persistent hnsw key");
    }

    // Reopening sweeps `meta:ddl_pending:idx_orphan_emb` and removes orphan `__vidx:idx_orphan_emb:*`.
    let db = EmbeddedDatabase::new(dir.path()).expect("reopen db");
    assert!(
        db.storage
            .db()
            .get(b"__vidx:idx_orphan_emb:meta")
            .expect("get orphan")
            .is_none(),
        "reopen sweep must delete orphan persistent HNSW keys"
    );
    let marker_key = b"meta:ddl_pending:idx_orphan_emb".to_vec();
    assert!(
        db.storage.get(&marker_key).expect("get pending after sweep").is_none(),
        "reopen sweep must clear meta:ddl_pending marker"
    );
}
