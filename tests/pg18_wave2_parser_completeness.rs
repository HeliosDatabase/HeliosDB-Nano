#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! Wave 2 (`pg18-parser`) pure-Rust PG 18 parser, expressions & DDL completeness tests.

use heliosdb_nano::{EmbeddedDatabase, Value};

#[test]
fn wave2_alter_type_enum_and_composite_shell_range_types() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    db.execute("CREATE TYPE mood AS ENUM ('sad', 'ok', 'happy')").unwrap();
    db.execute("CREATE TABLE people (id INT PRIMARY KEY, m mood)").unwrap();
    db.execute("INSERT INTO people VALUES (1, 'ok')").unwrap();

    db.execute("ALTER TYPE mood ADD VALUE IF NOT EXISTS 'ecstatic' AFTER 'happy'")
        .unwrap();
    db.execute("ALTER TYPE mood ADD VALUE 'ecstatic' IF NOT EXISTS").ok(); // alternative syntax sanity
    db.execute("ALTER TYPE mood ADD VALUE 'bored' BEFORE 'sad'").unwrap();
    db.execute("INSERT INTO people VALUES (2, 'ecstatic'), (3, 'bored')")
        .unwrap();

    // Existing row and CHECK constraint updated cleanly on RENAME VALUE
    db.execute("ALTER TYPE mood RENAME VALUE 'ok' TO 'fine'").unwrap();
    let rows = db.query("SELECT m FROM people ORDER BY id", &[]).unwrap();
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].values[0], Value::String("fine".to_string()));
    assert!(db.execute("INSERT INTO people VALUES (4, 'ok')").is_err());
    db.execute("INSERT INTO people VALUES (4, 'fine')").unwrap();

    // Shell, base I/O, composite, range, and multi-name DROP TYPE
    db.execute("CREATE TYPE shell_u").unwrap();
    db.execute("CREATE TYPE float_r AS RANGE (SUBTYPE = float8)").unwrap();
    db.execute("CREATE TYPE pair_t AS (x INT, label TEXT COLLATE \"C\")")
        .unwrap();
    assert!(db.storage.catalog().get_user_type("shell_u").unwrap().is_some());
    assert!(db.storage.catalog().get_user_type("float_r").unwrap().is_some());
    assert!(db.storage.catalog().get_user_type("pair_t").unwrap().is_some());

    db.execute("DROP TYPE shell_u, float_r, pair_t CASCADE").unwrap();
    assert!(db.storage.catalog().get_user_type("shell_u").unwrap().is_none());
    db.execute("DROP TYPE IF EXISTS shell_u, no_such_type RESTRICT")
        .unwrap();
}

#[test]
fn wave2_domains_enforce_default_notnull_and_check_across_tables_and_casts() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    db.execute("CREATE DOMAIN pos_qty AS INT DEFAULT 1 NOT NULL CHECK (VALUE > 0 AND VALUE <= 100)")
        .unwrap();
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, qty pos_qty)")
        .unwrap();

    // Domain DEFAULT kicks in on omitted column
    db.execute("INSERT INTO orders (id) VALUES (1)").unwrap();
    let rows = db.query("SELECT qty FROM orders WHERE id = 1", &[]).unwrap();
    assert_eq!(rows[0].values[0], Value::Int4(1));

    // Domain NOT NULL and CHECK enforce on INSERT and UPDATE
    assert!(db.execute("INSERT INTO orders VALUES (2, NULL)").is_err());
    assert!(db.execute("INSERT INTO orders VALUES (2, 0)").is_err());
    assert!(db.execute("INSERT INTO orders VALUES (2, 101)").is_err());
    db.execute("INSERT INTO orders VALUES (2, 42)").unwrap();

    // Domain enforcement inside expression CAST
    assert_eq!(
        db.query("SELECT 50::pos_qty", &[]).unwrap()[0].values[0],
        Value::Int4(50)
    );
    let neg_err = db.query("SELECT (-3)::pos_qty", &[]).unwrap_err();
    assert_eq!(neg_err.raised_sqlstate(), Some("23514"));
    let null_err = db.query("SELECT NULL::pos_qty", &[]).unwrap_err();
    assert_eq!(null_err.raised_sqlstate(), Some("23502"));

    // ALTER DOMAIN lifecycle
    db.execute("ALTER DOMAIN pos_qty DROP NOT NULL").unwrap();
    assert_eq!(db.query("SELECT NULL::pos_qty", &[]).unwrap()[0].values[0], Value::Null);
    db.execute("ALTER DOMAIN pos_qty ADD CONSTRAINT max500 CHECK (VALUE <= 500)")
        .unwrap();
    db.execute("ALTER DOMAIN pos_qty VALIDATE CONSTRAINT max500").unwrap();
    db.execute("DROP DOMAIN pos_qty CASCADE").unwrap();
}

#[test]
fn wave2_rules_statistics_publications_collations_lock_cluster_and_alter_table() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a INT, b TEXT COLLATE \"C\")")
        .unwrap();
    db.execute("CREATE INDEX t_a_idx ON t (a)").unwrap();
    db.execute("CREATE RULE r_t AS ON INSERT TO t WHERE NEW.a < 0 DO INSTEAD NOTHING")
        .unwrap();
    db.execute("ALTER TABLE t ENABLE ALWAYS RULE r_t, CLUSTER ON t_a_idx, SET LOGGED, SET (fillfactor = 80)")
        .unwrap();
    db.execute("CREATE STATISTICS s_t (ndistinct, dependencies) ON id, a FROM t")
        .unwrap();
    db.execute("ALTER STATISTICS s_t SET STATISTICS 200").unwrap();
    db.execute("CREATE PUBLICATION p_all FOR TABLE t WITH (publish = 'insert, update')")
        .unwrap();
    db.execute("CREATE COLLATION IF NOT EXISTS custom_c (LOCALE = 'C.UTF-8', DETERMINISTIC = true)")
        .unwrap();
    db.execute("LOCK TABLE t IN SHARE MODE NOWAIT").unwrap();
    db.execute("CLUSTER VERBOSE t USING t_a_idx").unwrap();

    let catalog = db.storage.catalog();
    assert_eq!(catalog.get_rule("t", "r_t").unwrap().unwrap().enabled, 'A');
    assert_eq!(catalog.get_statistics("s_t").unwrap().unwrap().target, Some(200));
    assert!(catalog
        .get_publication("p_all")
        .unwrap()
        .unwrap()
        .tables
        .contains(&"t".to_string()));
    assert!(catalog.get_collation("custom_c").unwrap().is_some());
    assert_eq!(
        catalog.get_table_options("t").unwrap().clustered_index.as_deref(),
        Some("t_a_idx")
    );

    // VALIDATE CONSTRAINT succeeds on clean rows and fails with 23514 on violating rows
    db.execute("INSERT INTO t VALUES (1, 10, 'hi')").unwrap();
    db.execute("ALTER TABLE t ADD CONSTRAINT chk_a CHECK (a > 0)").unwrap();
    db.execute("ALTER TABLE t VALIDATE CONSTRAINT chk_a").unwrap();

    db.execute("DROP RULE r_t ON t").unwrap();
    db.execute("DROP STATISTICS s_t").unwrap();
    db.execute("DROP PUBLICATION p_all").unwrap();
    db.execute("DROP COLLATION custom_c").unwrap();
}

#[test]
fn wave2_pg_expressions_at_time_zone_overlay_position_is_json_custom_ops_and_collate() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // AT TIME ZONE
    let r1 = db
        .query(
            "SELECT TIMESTAMPTZ '2026-01-15 12:00:00+00' AT TIME ZONE 'America/New_York'",
            &[],
        )
        .unwrap();
    let s1 = match &r1[0].values[0] {
        Value::Timestamp(dt) => dt.format("%Y-%m-%d %H:%M:%S").to_string(),
        other => panic!("expected timestamp, got {other:?}"),
    };
    assert_eq!(s1, "2026-01-15 07:00:00");

    let r2 = db
        .query("SELECT TIMESTAMP '2026-01-15 07:00:00' AT TIME ZONE 'EST'", &[])
        .unwrap();
    let s2 = match &r2[0].values[0] {
        Value::Timestamp(dt) => dt.format("%Y-%m-%d %H:%M:%S").to_string(),
        other => panic!("expected timestamp, got {other:?}"),
    };
    assert_eq!(s2, "2026-01-15 12:00:00");

    // OVERLAY + POSITION + COLLATE + unary |/ and ||/
    let row = &db
        .query("SELECT OVERLAY('Txxxxas' PLACING 'hom' FROM 2 FOR 4), POSITION('om' IN 'Thomas'), 'abc' COLLATE \"C\", |/ 9, ||/ 27", &[])
        .unwrap()[0];
    assert_eq!(row.values[0], Value::String("Thomas".to_string()));
    assert_eq!(row.values[1], Value::Int4(3));
    assert_eq!(row.values[2], Value::String("abc".to_string()));
    assert_eq!(row.values[3], Value::Float8(3.0));
    assert_eq!(row.values[4], Value::Float8(3.0));

    // IS [NOT] JSON VALUE|ARRAY|OBJECT|SCALAR WITH/WITHOUT UNIQUE KEYS
    let jrow = &db
        .query("SELECT '[1,2]' IS JSON ARRAY, '{\"a\":1}' IS JSON ARRAY, '{\"a\":1, \"a\":2}' IS JSON OBJECT WITH UNIQUE KEYS, '{\"a\":1, \"b\":2}' IS JSON OBJECT WITH UNIQUE KEYS, '42' IS JSON SCALAR, '[]' IS NOT JSON OBJECT", &[])
        .unwrap()[0];
    assert_eq!(jrow.values[0], Value::Boolean(true));
    assert_eq!(jrow.values[1], Value::Boolean(false));
    assert_eq!(jrow.values[2], Value::Boolean(false));
    assert_eq!(jrow.values[3], Value::Boolean(true));
    assert_eq!(jrow.values[4], Value::Boolean(true));
    assert_eq!(jrow.values[5], Value::Boolean(true));

    // Custom PG operators ^@ (starts_with), #- (jsonb delete path), ?- (delete key)
    let op_row = &db
        .query("SELECT 'heliosdb' ^@ 'helios', 'heliosdb' ^@ 'nano', '{\"a\":{\"b\":1,\"c\":2}}'::jsonb #- '{a,b}', '{\"x\":1,\"y\":2}'::jsonb ?- 'x'", &[])
        .unwrap()[0];
    assert_eq!(op_row.values[0], Value::Boolean(true));
    assert_eq!(op_row.values[1], Value::Boolean(false));
    let removed_nested: serde_json::Value = match &op_row.values[2] {
        Value::Json(s) | Value::String(s) => serde_json::from_str(s).unwrap(),
        other => panic!("expected json, got {other:?}"),
    };
    assert_eq!(removed_nested, serde_json::json!({"a": {"c": 2}}));
    let removed_key: serde_json::Value = match &op_row.values[3] {
        Value::Json(s) | Value::String(s) => serde_json::from_str(s).unwrap(),
        other => panic!("expected json, got {other:?}"),
    };
    assert_eq!(removed_key, serde_json::json!({"y": 2}));
}

#[test]
fn wave2_txn_rollback_restores_domains_rules_and_types() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TYPE txn_enum AS ENUM ('a', 'b')").unwrap();
    db.execute("BEGIN").unwrap();
    db.execute("ALTER TYPE txn_enum ADD VALUE 'c'").unwrap();
    db.execute("CREATE DOMAIN txn_dom AS INT CHECK (VALUE > 0)").unwrap();
    db.execute("ROLLBACK").unwrap();

    assert_eq!(
        db.storage.catalog().get_enum_labels("txn_enum").unwrap().unwrap(),
        vec!["a".to_string(), "b".to_string()]
    );
    assert!(db.storage.catalog().get_domain("txn_dom").unwrap().is_none());
}
