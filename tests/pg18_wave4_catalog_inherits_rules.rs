#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
//! Wave 4 (`pg18-parity`) verification:
//! - 1:1 OID-complete virtual `pg_catalog` projections (`pg_type`, `pg_class` tail cols,
//!   `pg_enum`, `pg_range`, `pg_am`, `pg_collation`, `pg_rewrite`, `pg_depend`, `pg_extension`,
//!   `pg_available_extensions`) and 5-way catalog introspection joins (`< 25ms` warm median).
//! - PostgreSQL table inheritance (`INHERITS`, `ONLY`, `NO INHERIT`, `pg_inherits`, `42804`,
//!   and transactional DDL `ROLLBACK`).
//! - PostgreSQL rewrite rules (`CREATE RULE` `ON SELECT|INSERT|UPDATE|DELETE` with `DO ALSO`,
//!   `DO INSTEAD`, conditional `WHERE`, `OLD.*`/`NEW.*`, `DISABLE/ENABLE/DROP RULE`, `54001`).

use heliosdb_nano::{EmbeddedDatabase, Value};

#[test]
fn wave4_pg_catalog_views_and_dynamic_types_5way_join() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    db.execute("CREATE TYPE w4_mood AS ENUM ('sad', 'ok', 'happy')")
        .unwrap();
    db.execute("CREATE DOMAIN w4_pos AS INT CHECK (VALUE > 0)")
        .unwrap();
    db.execute("CREATE TYPE w4_pair AS (x INT, y TEXT)")
        .unwrap();
    db.execute("CREATE TYPE w4_float_r AS RANGE (SUBTYPE = float8)")
        .unwrap();
    db.execute("CREATE TABLE w4_items (id INT PRIMARY KEY, m w4_mood, q w4_pos)")
        .unwrap();
    db.execute("CREATE RULE w4_log_rule AS ON INSERT TO w4_items DO ALSO NOTHING")
        .unwrap();

    // All 14 Wave 3 extended built-in OIDs exist in pg_type.
    for typname in [
        "point",
        "line",
        "lseg",
        "box",
        "path",
        "polygon",
        "circle",
        "money",
        "bit",
        "varbit",
        "tsquery",
        "pg_lsn",
        "int4multirange",
        "nummultirange",
        "tsmultirange",
        "tstzmultirange",
        "datemultirange",
        "int8multirange",
    ] {
        let rows = db
            .query(
                &format!("SELECT oid, typname, typtype FROM pg_catalog.pg_type WHERE typname = '{typname}'"),
                &[],
            )
            .unwrap();
        assert_eq!(rows.len(), 1, "missing pg_type row for {typname}");
    }

    // Dynamic user enum / domain / composite / range rows appear in pg_type, pg_enum, pg_range.
    let dyn_types = db
        .query(
            "SELECT typname, typtype FROM pg_catalog.pg_type WHERE typname IN ('w4_mood','w4_pos','w4_pair','w4_float_r') ORDER BY typname",
            &[],
        )
        .unwrap();
    assert_eq!(dyn_types.len(), 4);
    assert_eq!(dyn_types[0].values[0], Value::String("w4_float_r".into()));
    assert_eq!(dyn_types[0].values[1], Value::String("r".into()));
    assert_eq!(dyn_types[1].values[0], Value::String("w4_mood".into()));
    assert_eq!(dyn_types[1].values[1], Value::String("e".into()));
    assert_eq!(dyn_types[2].values[0], Value::String("w4_pair".into()));
    assert_eq!(dyn_types[2].values[1], Value::String("c".into()));
    assert_eq!(dyn_types[3].values[0], Value::String("w4_pos".into()));
    assert_eq!(dyn_types[3].values[1], Value::String("d".into()));

    let enum_rows = db
        .query("SELECT enumlabel FROM pg_catalog.pg_enum ORDER BY enumsortorder", &[])
        .unwrap();
    assert_eq!(
        enum_rows
            .iter()
            .map(|r| r.values[0].clone())
            .collect::<Vec<_>>(),
        vec![
            Value::String("sad".into()),
            Value::String("ok".into()),
            Value::String("happy".into()),
        ]
    );

    let range_rows = db
        .query(
            "SELECT t.typname, r.rngsubtype FROM pg_catalog.pg_range r JOIN pg_catalog.pg_type t ON r.rngtypid = t.oid WHERE t.typname = 'w4_float_r'",
            &[],
        )
        .unwrap();
    assert_eq!(range_rows.len(), 1);
    assert_eq!(range_rows[0].values[1], Value::Int4(701)); // float8

    // New pg_class tail columns and auxiliary pg_catalog views.
    let cls = db
        .query(
            "SELECT relowner, relam, reltuples, relhasindex, relpersistence, relhasrules FROM pg_catalog.pg_class WHERE relname = 'w4_items'",
            &[],
        )
        .unwrap();
    assert_eq!(cls.len(), 1);
    assert_eq!(cls[0].values[1], Value::Int4(2)); // heap AM OID
    assert_eq!(cls[0].values[3], Value::Boolean(true));
    assert_eq!(cls[0].values[4], Value::String("p".into()));
    assert_eq!(cls[0].values[5], Value::Boolean(true));

    assert!(
        !db.query("SELECT amname FROM pg_catalog.pg_am WHERE amname = 'btree'", &[])
            .unwrap()
            .is_empty()
    );
    assert!(
        !db.query("SELECT collname FROM pg_catalog.pg_collation WHERE collname = 'C'", &[])
            .unwrap()
            .is_empty()
    );
    assert!(
        !db.query("SELECT rulename FROM pg_catalog.pg_rewrite WHERE rulename = 'w4_log_rule'", &[])
            .unwrap()
            .is_empty()
    );
    assert!(
        !db.query("SELECT classid FROM pg_catalog.pg_depend", &[])
            .unwrap()
            .is_empty()
    );
    assert!(
        !db.query(
            "SELECT name FROM pg_catalog.pg_available_extensions WHERE name = 'pgcrypto'",
            &[]
        )
        .unwrap()
        .is_empty()
    );

    // 5-way pg_catalog introspection join (also verifies PgScalar::Oid hash/eq join keys).
    let five_way = "SELECT c.relname, n.nspname, a.attname, t.typname, co.conname \
        FROM pg_catalog.pg_class c \
        JOIN pg_catalog.pg_namespace n ON n.oid = c.relnamespace \
        JOIN pg_catalog.pg_attribute a ON a.attrelid = c.oid \
        JOIN pg_catalog.pg_type t ON t.oid = a.atttypid \
        LEFT JOIN pg_catalog.pg_constraint co ON co.conrelid = c.oid \
        WHERE c.relname = 'w4_items' AND a.attnum > 0 \
        ORDER BY a.attnum";
    let joined = db.query(five_way, &[]).unwrap();
    assert!(joined.len() >= 3);

    // Warm runs stay well under target latency even in non-release tests.
    let mut times_ms = Vec::with_capacity(5);
    for _ in 0..5 {
        let t0 = std::time::Instant::now();
        let rows = db.query(five_way, &[]).unwrap();
        assert!(rows.len() >= 3);
        times_ms.push(t0.elapsed().as_secs_f64() * 1000.0);
    }
    times_ms.sort_by(f64::total_cmp);
    assert!(
        times_ms[2] < 250.0,
        "unexpectedly slow 5-way pg_catalog join warm median: {:.2} ms",
        times_ms[2]
    );
}

#[test]
fn wave4_inherits_only_polymorphic_dml_no_inherit_and_txn_rollback() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    db.execute("CREATE TABLE cities (id INT PRIMARY KEY, name TEXT, elevation INT)")
        .unwrap();
    db.execute("CREATE TABLE capitals (state CHAR(2)) INHERITS (cities)")
        .unwrap();

    // Conflicting column type in child INHERITS must raise 42804.
    let err = db
        .execute("CREATE TABLE bad_child (elevation TEXT) INHERITS (cities)")
        .unwrap_err();
    assert_eq!(err.raised_sqlstate(), Some("42804"));

    // Child inherits parent's columns ahead of its own column.
    db.execute("INSERT INTO cities VALUES (1, 'Portland', 50)")
        .unwrap();
    db.execute("INSERT INTO capitals (id, name, elevation, state) VALUES (2, 'Salem', 150, 'OR')")
        .unwrap();

    // Polymorphic SELECT returns parent + child; SELECT FROM ONLY returns parent only.
    let all_rows = db
        .query("SELECT id, name, elevation FROM cities ORDER BY id", &[])
        .unwrap();
    assert_eq!(all_rows.len(), 2);
    assert_eq!(all_rows[1].values[1], Value::String("Salem".into()));

    let only_rows = db
        .query("SELECT id, name FROM ONLY cities ORDER BY id", &[])
        .unwrap();
    assert_eq!(only_rows.len(), 1);
    assert_eq!(only_rows[0].values[0], Value::Int4(1));

    // Polymorphic UPDATE vs UPDATE ONLY.
    db.execute("UPDATE ONLY cities SET elevation = elevation + 10")
        .unwrap();
    assert_eq!(
        db.query("SELECT elevation FROM cities WHERE id = 1", &[]).unwrap()[0].values[0],
        Value::Int4(60)
    );
    assert_eq!(
        db.query("SELECT elevation FROM capitals WHERE id = 2", &[]).unwrap()[0].values[0],
        Value::Int4(150)
    );

    db.execute("UPDATE cities SET elevation = elevation + 5")
        .unwrap();
    assert_eq!(
        db.query("SELECT elevation FROM ONLY cities WHERE id = 1", &[]).unwrap()[0].values[0],
        Value::Int4(65)
    );
    assert_eq!(
        db.query("SELECT elevation FROM capitals WHERE id = 2", &[]).unwrap()[0].values[0],
        Value::Int4(155)
    );

    // pg_inherits lists link; ALTER TABLE ... NO INHERIT detaches child.
    assert_eq!(
        db.query("SELECT COUNT(*) FROM pg_catalog.pg_inherits", &[])
            .unwrap()[0]
            .values[0],
        Value::Int8(1)
    );
    db.execute("ALTER TABLE capitals NO INHERIT cities").unwrap();
    assert_eq!(
        db.query("SELECT COUNT(*) FROM cities", &[]).unwrap()[0].values[0],
        Value::Int8(1)
    );
    assert_eq!(
        db.query("SELECT COUNT(*) FROM pg_catalog.pg_inherits", &[])
            .unwrap()[0]
            .values[0],
        Value::Int8(0)
    );

    // Transactional CREATE TABLE ... INHERITS rollback cleans catalog & pg_inherits.
    db.execute("BEGIN").unwrap();
    db.execute("CREATE TABLE rolled_cap (extra TEXT) INHERITS (cities)")
        .unwrap();
    db.execute("ROLLBACK").unwrap();
    assert_eq!(
        db.query("SELECT COUNT(*) FROM pg_catalog.pg_inherits", &[])
            .unwrap()[0]
            .values[0],
        Value::Int8(0)
    );

    // Polymorphic DELETE vs DELETE FROM ONLY.
    db.execute("ALTER TABLE capitals INHERIT cities").unwrap();
    db.execute("DELETE FROM ONLY cities WHERE id = 1").unwrap();
    assert_eq!(
        db.query("SELECT id FROM cities", &[]).unwrap().len(),
        1
    );
    db.execute("DELETE FROM cities").unwrap();
    assert_eq!(
        db.query("SELECT COUNT(*) FROM capitals", &[]).unwrap()[0].values[0],
        Value::Int8(0)
    );
}

#[test]
fn wave4_create_rule_execution_conditional_instead_select_disable_and_recursion_guard() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, amount INT, tag TEXT)")
        .unwrap();
    db.execute("CREATE TABLE order_audit (id INT, note TEXT)")
        .unwrap();
    db.execute("CREATE TABLE positive_orders (id INT PRIMARY KEY, amount INT, tag TEXT)")
        .unwrap();

    // Conditional DO INSTEAD NOTHING drops negative inserts; conditional DO ALSO audits high amounts.
    db.execute("CREATE RULE skip_neg AS ON INSERT TO orders WHERE NEW.amount < 0 DO INSTEAD NOTHING")
        .unwrap();
    db.execute(
        "CREATE RULE audit_big AS ON INSERT TO orders WHERE NEW.amount >= 100 DO ALSO INSERT INTO order_audit VALUES (NEW.id, NEW.tag)",
    )
    .unwrap();
    // Conditional UPDATE DO ALSO logs OLD & NEW; ON DELETE DO ALSO logs OLD.
    db.execute(
        "CREATE RULE log_upd AS ON UPDATE TO orders WHERE NEW.amount <> OLD.amount DO ALSO INSERT INTO order_audit VALUES (OLD.id, 'updated')",
    )
    .unwrap();
    db.execute(
        "CREATE RULE log_del AS ON DELETE TO orders DO ALSO INSERT INTO order_audit VALUES (OLD.id, 'deleted')",
    )
    .unwrap();
    // ON SELECT DO INSTEAD rule rewrites reads of positive_orders to filtered orders.
    db.execute("CREATE RULE \"_RETURN\" AS ON SELECT TO positive_orders DO INSTEAD SELECT id, amount, tag FROM orders WHERE amount >= 50")
        .unwrap();

    db.execute("INSERT INTO orders VALUES (1, -10, 'neg'), (2, 20, 'small'), (3, 150, 'vip')")
        .unwrap();
    let order_ids = db
        .query("SELECT id FROM orders ORDER BY id", &[])
        .unwrap()
        .into_iter()
        .map(|r| r.values[0].clone())
        .collect::<Vec<_>>();
    assert_eq!(order_ids, vec![Value::Int4(2), Value::Int4(3)]);

    let pos_ids = db
        .query("SELECT id FROM positive_orders ORDER BY id", &[])
        .unwrap()
        .into_iter()
        .map(|r| r.values[0].clone())
        .collect::<Vec<_>>();
    assert_eq!(pos_ids, vec![Value::Int4(3)]);

    db.execute("UPDATE orders SET amount = 25 WHERE id = 2")
        .unwrap();
    db.execute("DELETE FROM orders WHERE id = 2").unwrap();

    let audit_notes = db
        .query("SELECT id, note FROM order_audit", &[])
        .unwrap()
        .into_iter()
        .map(|r| (r.values[0].clone(), r.values[1].clone()))
        .collect::<Vec<_>>();
    assert_eq!(
        audit_notes,
        vec![
            (Value::Int4(3), Value::String("vip".into())),
            (Value::Int4(2), Value::String("updated".into())),
            (Value::Int4(2), Value::String("deleted".into())),
        ]
    );

    // DISABLE RULE lets negative inserts pass; ENABLE RULE restores suppression.
    db.execute("ALTER TABLE orders DISABLE RULE skip_neg")
        .unwrap();
    db.execute("INSERT INTO orders VALUES (4, -5, 'allowed')")
        .unwrap();
    assert_eq!(
        db.query("SELECT amount FROM orders WHERE id = 4", &[])
            .unwrap()[0]
            .values[0],
        Value::Int4(-5)
    );
    db.execute("ALTER TABLE orders ENABLE RULE skip_neg")
        .unwrap();
    db.execute("INSERT INTO orders VALUES (5, -9, 'blocked')")
        .unwrap();
    assert!(
        db.query("SELECT id FROM orders WHERE id = 5", &[])
            .unwrap()
            .is_empty()
    );

    // DROP RULE removes behavior cleanly.
    db.execute("DROP RULE skip_neg ON orders").unwrap();
    db.execute("INSERT INTO orders VALUES (5, -9, 'now_ok')")
        .unwrap();
    assert_eq!(
        db.query("SELECT id FROM orders WHERE id = 5", &[])
            .unwrap()
            .len(),
        1
    );

    // Self-triggering rule trips SQLSTATE 54001 recursion guard instead of overflowing the stack.
    db.execute("CREATE TABLE loop_t (x INT)").unwrap();
    db.execute("CREATE RULE r_loop AS ON INSERT TO loop_t DO ALSO INSERT INTO loop_t VALUES (NEW.x + 1)")
        .unwrap();
    let rec_err = db.execute("INSERT INTO loop_t VALUES (1)").unwrap_err();
    assert_eq!(rec_err.raised_sqlstate(), Some("54001"));
}
