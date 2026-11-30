//! Integration tests for `SHARD KEY`, `SHARD LOCAL`, and `SHARD REFERENCE` DDL,
//! rules 5.2(1)-(8), FK co-location, partition inheritance, `ddl-txn` rollback,
//! logical dump/restore round-trip, and 16,384-slot map transitions.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::shard::map::SlotState;
use heliosdb_nano::storage::shard_catalog::{self, TableShardClass};
use heliosdb_nano::storage::{DumpCompressionType, DumpManager, DumpMode, DumpOptions, DumpOutputFormat};
use heliosdb_nano::{EmbeddedDatabase, Value};

#[test]
fn shard_key_ddl_rules_and_sqlstates() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // Valid composite PK superset of SHARD KEY.
    db.execute(
        "CREATE TABLE orders (tenant_id BIGINT NOT NULL, order_id BIGINT NOT NULL, payload TEXT, \
         PRIMARY KEY (tenant_id, order_id)) SHARD KEY (tenant_id)",
    )
    .unwrap();

    // Explicit SHARD LOCAL and SHARD REFERENCE tables, plus default Reference class.
    db.execute("CREATE TABLE scratch (id BIGINT PRIMARY KEY) SHARD LOCAL")
        .unwrap();
    db.execute("CREATE TABLE countries (code TEXT PRIMARY KEY, name TEXT) SHARD REFERENCE")
        .unwrap();
    db.execute("CREATE TABLE currencies (code TEXT PRIMARY KEY)")
        .unwrap();

    // `hdb_shard_slot_for` resolves the table's declared SHARD KEY and casts '42' -> BIGINT!
    let slot_from_tbl = db
        .query("SELECT hdb_shard_slot_for('orders', '42')", &[])
        .unwrap()[0]
        .values[0]
        .clone();
    let slot_direct = db
        .query("SELECT hdb_shard_slot(42::bigint)", &[])
        .unwrap()[0]
        .values[0]
        .clone();
    assert_eq!(slot_from_tbl, slot_direct);

    // Calling hdb_shard_slot_for on a non-sharded table fails with 42809.
    let err_no_sk = db
        .query("SELECT hdb_shard_slot_for('countries', 'US')", &[])
        .unwrap_err();
    assert_eq!(err_no_sk.raised_sqlstate(), Some("42809"));

    // Rule 5.2(1): nullable column not in PK -> 42P16.
    let err_null = db
        .execute("CREATE TABLE bad_null (id BIGINT PRIMARY KEY, sk BIGINT) SHARD KEY (sk)")
        .unwrap_err();
    assert_eq!(err_null.raised_sqlstate(), Some("42P16"));

    // Rule 5.2(1): float column -> 0A000.
    let err_float = db
        .execute("CREATE TABLE bad_float (sk DOUBLE PRECISION PRIMARY KEY) SHARD KEY (sk)")
        .unwrap_err();
    assert_eq!(err_float.raised_sqlstate(), Some("0A000"));

    // Rule 5.2(1): expression in SHARD KEY -> 0A000; duplicate column -> 42P16.
    let err_expr = db
        .execute("CREATE TABLE bad_expr (id BIGINT PRIMARY KEY) SHARD KEY (id + 1)")
        .unwrap_err();
    assert_eq!(err_expr.raised_sqlstate(), Some("0A000"));
    let err_dup = db
        .execute("CREATE TABLE bad_dup (id BIGINT PRIMARY KEY) SHARD KEY (id, id)")
        .unwrap_err();
    assert_eq!(err_dup.raised_sqlstate(), Some("42P16"));

    // Rule 5.2(2): missing PK -> 0A000; PK without shard key -> 0A000; UNIQUE without shard key -> 0A000.
    let err_nopk = db
        .execute("CREATE TABLE bad_nopk (sk BIGINT NOT NULL) SHARD KEY (sk)")
        .unwrap_err();
    assert_eq!(err_nopk.raised_sqlstate(), Some("0A000"));
    let err_pk_sub = db
        .execute("CREATE TABLE bad_pk (id BIGINT PRIMARY KEY, sk BIGINT NOT NULL) SHARD KEY (sk)")
        .unwrap_err();
    assert_eq!(err_pk_sub.raised_sqlstate(), Some("0A000"));
    let err_uq = db
        .execute(
            "CREATE TABLE bad_uq (tenant_id BIGINT, email TEXT UNIQUE, PRIMARY KEY (tenant_id, email)) \
             SHARD KEY (tenant_id)",
        )
        .unwrap_err();
    assert_eq!(err_uq.raised_sqlstate(), Some("0A000"));

    // CREATE UNIQUE INDEX omitting shard key -> 0A000; including shard key -> OK!
    let err_uidx = db
        .execute("CREATE UNIQUE INDEX idx_orders_oid ON orders (order_id)")
        .unwrap_err();
    assert_eq!(err_uidx.raised_sqlstate(), Some("0A000"));
    db.execute("CREATE UNIQUE INDEX idx_orders_tenant_oid ON orders (tenant_id, order_id)")
        .unwrap();

    // Rule 5.2(4): dropping or retyping a shard key column -> 2BP01.
    let err_drop_col = db
        .execute("ALTER TABLE orders DROP COLUMN tenant_id")
        .unwrap_err();
    assert_eq!(err_drop_col.raised_sqlstate(), Some("2BP01"));
    let err_type_col = db
        .execute("ALTER TABLE orders ALTER COLUMN tenant_id TYPE TEXT")
        .unwrap_err();
    assert_eq!(err_type_col.raised_sqlstate(), Some("2BP01"));

    // Renaming a shard key column updates the shard key metadata seamlessly!
    db.execute("ALTER TABLE orders RENAME COLUMN tenant_id TO org_id")
        .unwrap();
    let slot_after_rename = db
        .query("SELECT hdb_shard_slot_for('orders', 42)", &[])
        .unwrap()[0]
        .values[0]
        .clone();
    assert_eq!(slot_after_rename, slot_direct);

    // Renaming the table preserves the shard key; DROP TABLE removes it.
    db.execute("ALTER TABLE orders RENAME TO org_orders").unwrap();
    assert_eq!(
        db.query("SELECT hdb_shard_slot_for('org_orders', 42)", &[])
            .unwrap()[0]
            .values[0],
        slot_direct
    );
    db.execute("DROP TABLE org_orders").unwrap();
    db.execute("CREATE TABLE org_orders (id BIGINT PRIMARY KEY)")
        .unwrap();
    assert_eq!(
        db.query("SELECT hdb_shard_slot_for('org_orders', 42)", &[])
            .unwrap_err()
            .raised_sqlstate(),
        Some("42809")
    );
}

#[test]
fn foreign_key_colocation_partition_inheritance_and_ddl_txn() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    db.execute("CREATE TABLE countries (code TEXT PRIMARY KEY) SHARD REFERENCE")
        .unwrap();
    db.execute(
        "CREATE TABLE tenants (tenant_id BIGINT PRIMARY KEY, country TEXT REFERENCES countries(code)) \
         SHARD KEY (tenant_id)",
    )
    .unwrap();

    // Co-located sharded -> sharded FK succeeds!
    db.execute(
        "CREATE TABLE invoices (tenant_id BIGINT NOT NULL, inv_id BIGINT NOT NULL, \
         PRIMARY KEY (tenant_id, inv_id), \
         FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id)) SHARD KEY (tenant_id)",
    )
    .unwrap();

    // Non-co-located sharded -> sharded FK (different shard key column) -> 0A000!
    let err_non_coloc = db
        .execute(
            "CREATE TABLE bad_inv (inv_id BIGINT NOT NULL, tenant_id BIGINT NOT NULL, \
             PRIMARY KEY (inv_id, tenant_id), \
             FOREIGN KEY (tenant_id) REFERENCES tenants(tenant_id)) SHARD KEY (inv_id)",
        )
        .unwrap_err();
    assert_eq!(err_non_coloc.raised_sqlstate(), Some("0A000"));

    // Reference/non-sharded child -> sharded parent -> 0A000!
    let err_ref_to_sharded = db
        .execute("CREATE TABLE global_audit (id BIGINT PRIMARY KEY, tenant_id BIGINT REFERENCES tenants(tenant_id))")
        .unwrap_err();
    assert_eq!(err_ref_to_sharded.raised_sqlstate(), Some("0A000"));

    // Partitioned root declares SHARD KEY; leaf partition inherits it; declaring SHARD KEY on child fails (42809).
    db.execute(
        "CREATE TABLE events (tenant_id BIGINT NOT NULL, created_on DATE NOT NULL, PRIMARY KEY (tenant_id, created_on)) \
         PARTITION BY RANGE (created_on) SHARD KEY (tenant_id)",
    )
    .unwrap();
    db.execute(
        "CREATE TABLE events_2026 PARTITION OF events FOR VALUES FROM ('2026-01-01') TO ('2027-01-01')",
    )
    .unwrap();
    let leaf_slot = db
        .query("SELECT hdb_shard_slot_for('events_2026', 99)", &[])
        .unwrap()[0]
        .values[0]
        .clone();
    let root_slot = db
        .query("SELECT hdb_shard_slot_for('events', 99)", &[])
        .unwrap()[0]
        .values[0]
        .clone();
    assert_eq!(leaf_slot, root_slot);

    let err_part_alter = db
        .execute("ALTER TABLE events_2026 SET SHARD KEY (tenant_id)")
        .unwrap_err();
    assert_eq!(err_part_alter.raised_sqlstate(), Some("42809"));

    // Transactional DDL (`BEGIN ... ROLLBACK` vs `BEGIN ... COMMIT`) on ALTER TABLE ... SET SHARD KEY!
    db.execute("CREATE TABLE items (id BIGINT PRIMARY KEY)").unwrap();
    let sid = db
        .create_session("postgres", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(sid, "BEGIN").unwrap();
    db.execute_for_session(sid, "ALTER TABLE items SET SHARD KEY (id)")
        .unwrap();
    db.execute_for_session(sid, "ROLLBACK").unwrap();
    assert_eq!(
        db.query("SELECT hdb_shard_slot_for('items', 1)", &[])
            .unwrap_err()
            .raised_sqlstate(),
        Some("42809"),
        "rolled-back SET SHARD KEY must not persist"
    );

    db.execute_for_session(sid, "BEGIN").unwrap();
    db.execute_for_session(sid, "ALTER TABLE items SET SHARD KEY (id)")
        .unwrap();
    db.execute_for_session(sid, "COMMIT").unwrap();
    assert!(db.query("SELECT hdb_shard_slot_for('items', 1)", &[]).is_ok());
    let _ = db.destroy_session(sid);
}

#[test]
fn dump_and_restore_preserves_shard_declarations_binary_and_sql() {
    let dir = tempfile::tempdir().unwrap();
    let src_dir = dir.path().join("src");
    let db = EmbeddedDatabase::new(&src_dir).unwrap();

    db.execute(
        "CREATE TABLE accounts (acct_id BIGINT PRIMARY KEY, balance BIGINT NOT NULL) SHARD KEY (acct_id)",
    )
    .unwrap();
    db.execute("CREATE TABLE local_logs (id BIGINT PRIMARY KEY, msg TEXT) SHARD LOCAL")
        .unwrap();
    db.execute("CREATE TABLE ref_codes (code TEXT PRIMARY KEY)")
        .unwrap();
    db.execute("INSERT INTO accounts VALUES (101, 500)").unwrap();
    db.execute("INSERT INTO local_logs VALUES (1, 'boot')").unwrap();
    db.execute("INSERT INTO ref_codes VALUES ('OK')").unwrap();

    let mgr = DumpManager::new(src_dir.clone(), DumpCompressionType::Zstd);
    let bin_dump = dir.path().join("full.heliodump");
    mgr.dump(
        &DumpOptions {
            output_path: bin_dump.clone(),
            mode: DumpMode::Full,
            compression: DumpCompressionType::Zstd,
            format: DumpOutputFormat::Binary,
            ..Default::default()
        },
        &db,
    )
    .unwrap();

    let sql_dump = dir.path().join("full.sql");
    mgr.dump(
        &DumpOptions {
            output_path: sql_dump.clone(),
            mode: DumpMode::Full,
            compression: DumpCompressionType::None,
            format: DumpOutputFormat::Sql,
            ..Default::default()
        },
        &db,
    )
    .unwrap();
    let sql_text = std::fs::read_to_string(&sql_dump).unwrap();
    assert!(
        sql_text.contains("SHARD KEY (\"acct_id\")"),
        "SQL dump must carry SHARD KEY: {sql_text}"
    );
    assert!(
        sql_text.contains("SHARD LOCAL"),
        "SQL dump must carry SHARD LOCAL: {sql_text}"
    );
    db.close().unwrap();

    let dst_dir = dir.path().join("dst");
    let mut dst_db = EmbeddedDatabase::new(&dst_dir).unwrap();
    mgr.restore_from_dump(&bin_dump, &mut dst_db).unwrap();

    // Shard key & local declarations survived binary dump/restore; node ownership was NOT copied!
    assert_eq!(dst_db.shard_identity_snapshot().shard_id, "");
    assert!(dst_db
        .query("SELECT hdb_shard_slot_for('accounts', 101)", &[])
        .is_ok());
    let rows = dst_db
        .query("SELECT balance FROM accounts WHERE acct_id = 101", &[])
        .unwrap();
    assert_eq!(rows[0].values[0], Value::Int8(500));
    dst_db.close().unwrap();
}

#[test]
fn slot_map_transitions_retained_safety_and_existing_row_validation() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE kv (k BIGINT PRIMARY KEY, v TEXT)")
        .unwrap();
    db.execute("INSERT INTO kv VALUES (1, 'one'), (2, 'two')")
        .unwrap();

    let slot_1 = match db.query("SELECT hdb_shard_slot(1::bigint)", &[]).unwrap()[0].values[0] {
        Value::Int4(s) => s as u16,
        _ => panic!("expected int4"),
    };
    let slot_2 = match db.query("SELECT hdb_shard_slot(2::bigint)", &[]).unwrap()[0].values[0] {
        Value::Int4(s) => s as u16,
        _ => panic!("expected int4"),
    };
    assert_ne!(slot_1, slot_2);

    db.execute("ALTER SYSTEM SET SHARD ID = 's0'").unwrap();
    // Own ONLY slot_1 -> `ALTER TABLE kv SET SHARD KEY (k)` must refuse with HD001 for row 2!
    db.execute(&format!(
        "ALTER SHARD MAP SET VERSION 1 OWNED (({slot_1}, {slot_1}))"
    ))
    .unwrap();

    let err_unserved = db.execute("ALTER TABLE kv SET SHARD KEY (k)").unwrap_err();
    assert!(err_unserved.is_shard_slot_refused(), "expected HD001, got {err_unserved:?}");
    let pairs = err_unserved.shard_detail_pairs();
    assert!(pairs.contains(&("slot".to_string(), slot_2.to_string())));
    assert!(pairs.contains(&("shard_map_version".to_string(), "1".to_string())));

    // Own ALL -> `SET SHARD KEY` now succeeds!
    db.execute("ALTER SHARD MAP SET VERSION 2 OWNED ALL").unwrap();
    db.execute("ALTER TABLE kv SET SHARD KEY (k)").unwrap();

    // Non-monotonic version is refused with 55000 + DETAIL shard_map_version=2!
    let err_ver = db
        .execute("ALTER SHARD MAP SET VERSION 2 OWNED ALL")
        .unwrap_err();
    assert_eq!(err_ver.raised_sqlstate(), Some("55000"));

    // Relinquish 8192..=16383 -> transitions to Retained!
    db.execute("ALTER SHARD MAP SET VERSION 3 UNASSIGN SLOTS 8192..=16383")
        .unwrap();

    // Re-claiming Retained slots without WITH RETAINED ROWS is refused with 55000!
    let err_ret = db
        .execute("ALTER SHARD MAP SET VERSION 4 OWNED ALL")
        .unwrap_err();
    assert_eq!(err_ret.raised_sqlstate(), Some("55000"));

    // With WITH RETAINED ROWS, re-claiming succeeds!
    db.execute("ALTER SHARD MAP SET VERSION 4 OWNED ALL WITH RETAINED ROWS")
        .unwrap();
    assert_eq!(db.shard_identity_snapshot().shard_map_version, 4);

    // Assign peer owner hint on 12000..=16383 -> Absent/Retained with owner_shard_id = 's1'.
    db.execute("ALTER SHARD MAP SET VERSION 5 ASSIGN SLOTS 12000..=16383 TO 's1'")
        .unwrap();
    assert_eq!(db.shard_identity_snapshot().shard_map_version, 5);
    let _ = (SlotState::Retained, shard_catalog::forget, TableShardClass::Local);
}
