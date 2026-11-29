#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Stored generated columns and BEFORE row triggers: the generated value is
//! computed from the row the triggers leave, on INSERT and on UPDATE, as in
//! PostgreSQL.

use heliosdb_nano::{EmbeddedDatabase, Value};

#[derive(Clone, Copy, Debug)]
enum Family {
    Text,
    Params,
}

const FAMILIES: [Family; 2] = [Family::Text, Family::Params];

fn ok(db: &EmbeddedDatabase, family: Family, sql: &str) {
    let result = match family {
        Family::Text => db.execute(sql),
        Family::Params => db.execute_params(sql, &[]),
    };
    result.unwrap_or_else(|e| panic!("{family:?}: `{sql}` failed: {e}"));
}

fn row(db: &EmbeddedDatabase) -> Vec<String> {
    let rows = db.query("SELECT qty, total FROM items WHERE id = 1", &[]).unwrap();
    assert_eq!(rows.len(), 1);
    rows[0]
        .values
        .iter()
        .map(|v| match v {
            Value::Null => "NULL".to_string(),
            other => format!("{other}"),
        })
        .collect()
}

#[test]
fn a_generated_column_follows_the_row_a_before_trigger_changed() {
    for family in FAMILIES {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute(
            "CREATE TABLE items (id INT PRIMARY KEY, qty INT, price INT, \
             total INT GENERATED ALWAYS AS (qty * price) STORED)",
        )
        .unwrap();
        db.execute(
            "CREATE FUNCTION double_qty() RETURNS TRIGGER AS $$ \
             BEGIN NEW.qty := NEW.qty * 2; RETURN NEW; END $$ LANGUAGE plpgsql",
        )
        .unwrap();
        db.execute(
            "CREATE TRIGGER items_double BEFORE INSERT OR UPDATE ON items \
             FOR EACH ROW EXECUTE FUNCTION double_qty()",
        )
        .unwrap();

        ok(&db, family, "INSERT INTO items (id, qty, price) VALUES (1, 3, 10)");
        assert_eq!(row(&db), vec!["6", "60"], "{family:?}: INSERT");

        ok(&db, family, "UPDATE items SET price = 5 WHERE id = 1");
        assert_eq!(row(&db), vec!["12", "60"], "{family:?}: UPDATE");

        ok(
            &db,
            family,
            "INSERT INTO items (id, qty, price) VALUES (1, 1, 1) \
             ON CONFLICT (id) DO UPDATE SET price = 2",
        );
        assert_eq!(row(&db), vec!["24", "48"], "{family:?}: ON CONFLICT DO UPDATE");
    }
}
