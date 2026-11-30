//! Historical schema time-travel (`AS OF`) tests under `snapshot_schema_evolution = "versioned"`
//! (the 5.0 default) and compatibility verification for `"null_pad"`.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::config::SnapshotSchemaEvolution;
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use tempfile::tempdir;

fn latest_scn(db: &EmbeddedDatabase) -> u64 {
    db.storage.snapshot_manager().current_scn().saturating_sub(1)
}

#[test]
fn as_of_resolves_historical_schema_across_add_drop_rename_and_type_change() {
    let dir = tempdir().expect("tempdir");
    let db = EmbeddedDatabase::new(dir.path()).expect("open db with default versioned evolution");

    db.execute("CREATE TABLE items (id INT PRIMARY KEY, legacy_name TEXT, qty INT)")
        .expect("create items");
    db.execute("INSERT INTO items VALUES (1, 'alpha', 10), (2, 'beta', 20)")
        .expect("seed items");
    let scn_v1 = latest_scn(&db);

    // 1. ADD COLUMN with DEFAULT
    db.execute("ALTER TABLE items ADD COLUMN tag TEXT DEFAULT 'std'")
        .expect("add tag");
    let scn_v2 = latest_scn(&db);

    // 2. RENAME COLUMN legacy_name -> title
    db.execute("ALTER TABLE items RENAME COLUMN legacy_name TO title")
        .expect("rename legacy_name -> title");
    let scn_v3 = latest_scn(&db);

    // 3. DROP COLUMN qty
    db.execute("ALTER TABLE items DROP COLUMN qty").expect("drop qty");
    let scn_v4 = latest_scn(&db);

    // 4. ADD numeric code and retype to TEXT
    db.execute("ALTER TABLE items ADD COLUMN code INT DEFAULT 7")
        .expect("add code");
    let scn_v5 = latest_scn(&db);
    db.execute("ALTER TABLE items ALTER COLUMN code TYPE TEXT")
        .expect("alter code type to text");
    db.execute("UPDATE items SET code = 'seven' WHERE id = 1")
        .expect("update code");

    // Query at scn_v1: columns were `(id, legacy_name, qty)` — 3 columns, `legacy_name` and `qty` work!
    let v1_rows = db
        .query(
            &format!("SELECT id, legacy_name, qty FROM items AS OF SCN {scn_v1} ORDER BY id"),
            &[],
        )
        .expect("AS OF scn_v1");
    assert_eq!(v1_rows.len(), 2);
    assert_eq!(
        v1_rows[0].values,
        vec![Value::Int4(1), Value::String("alpha".into()), Value::Int4(10)]
    );
    assert_eq!(
        v1_rows[1].values,
        vec![Value::Int4(2), Value::String("beta".into()), Value::Int4(20)]
    );

    // Selecting `SELECT *` at scn_v1 returns 3 columns (without `tag` or `code`!).
    let v1_star = db
        .query(&format!("SELECT * FROM items AS OF SCN {scn_v1} WHERE id = 1"), &[])
        .expect("SELECT * AS OF scn_v1");
    assert_eq!(v1_star[0].values.len(), 3);

    // Query at scn_v2: `tag` exists with default `'std'`, `legacy_name` still has old name, `qty` still exists!
    let v2_rows = db
        .query(
            &format!("SELECT id, legacy_name, qty, tag FROM items AS OF SCN {scn_v2} WHERE id = 1"),
            &[],
        )
        .expect("AS OF scn_v2");
    assert_eq!(
        v2_rows[0].values,
        vec![
            Value::Int4(1),
            Value::String("alpha".into()),
            Value::Int4(10),
            Value::String("std".into()),
        ]
    );

    // Query at scn_v3: `title` is the renamed column name, `qty` still exists!
    let v3_rows = db
        .query(
            &format!("SELECT id, title, qty FROM items AS OF SCN {scn_v3} WHERE id = 2"),
            &[],
        )
        .expect("AS OF scn_v3");
    assert_eq!(
        v3_rows[0].values,
        vec![Value::Int4(2), Value::String("beta".into()), Value::Int4(20)]
    );

    // Query at scn_v4: `qty` was dropped, so `SELECT *` has `(id, title, tag)` (3 columns).
    let v4_star = db
        .query(&format!("SELECT * FROM items AS OF SCN {scn_v4} WHERE id = 1"), &[])
        .expect("AS OF scn_v4");
    assert_eq!(
        v4_star[0].values,
        vec![
            Value::Int4(1),
            Value::String("alpha".into()),
            Value::String("std".into()),
        ]
    );

    // Query at scn_v5 (before `ALTER COLUMN code TYPE TEXT`): `code` was INT4 = 7!
    let v5_rows = db
        .query(
            &format!("SELECT id, code FROM items AS OF SCN {scn_v5} WHERE id = 1"),
            &[],
        )
        .expect("AS OF scn_v5 across type change");
    assert_eq!(v5_rows[0].values, vec![Value::Int4(1), Value::Int4(7)]);
}

#[test]
fn as_of_before_table_creation_errors_and_null_pad_mode_remains_available() {
    let dir = tempdir().expect("tempdir");
    let db = EmbeddedDatabase::new(dir.path()).expect("open db");
    db.execute("CREATE TABLE marker (id INT PRIMARY KEY)").expect("marker");
    db.execute("INSERT INTO marker VALUES (1)").expect("seed marker");
    let before_t = latest_scn(&db);

    db.execute("CREATE TABLE later_tbl (id INT PRIMARY KEY, v TEXT)")
        .expect("create later_tbl");
    db.execute("INSERT INTO later_tbl VALUES (1, 'now')")
        .expect("seed later_tbl");

    // `later_tbl` did not exist at `before_t` -> error in versioned mode.
    let err = db.query(&format!("SELECT * FROM later_tbl AS OF SCN {before_t}"), &[]);
    assert!(err.is_err(), "table created after AS OF SCN must not exist at that SCN");

    // Verify explicit `null_pad` mode pads historical rows to the current schema width.
    let dir2 = tempdir().expect("tempdir2");
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir2.path().to_path_buf());
    cfg.storage.snapshot_schema_evolution = SnapshotSchemaEvolution::NullPad;
    let db2 = EmbeddedDatabase::with_config(cfg).expect("open null_pad db");
    db2.execute("CREATE TABLE p (id INT PRIMARY KEY)").expect("create p");
    db2.execute("INSERT INTO p VALUES (1)").expect("insert p");
    let scn0 = latest_scn(&db2);
    db2.execute("ALTER TABLE p ADD COLUMN extra TEXT DEFAULT 'padded'")
        .expect("add extra");
    let rows = db2
        .query(&format!("SELECT id, extra FROM p AS OF SCN {scn0}"), &[])
        .expect("null_pad AS OF");
    assert_eq!(rows[0].values, vec![Value::Int4(1), Value::String("padded".into())]);
}
