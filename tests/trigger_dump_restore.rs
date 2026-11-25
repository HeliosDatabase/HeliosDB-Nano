#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Triggers survive a dump and a restore, in both formats: the SQL dump
//! (`dump_sql` + `execute_sql_script`) and the binary dump (`dump_full` +
//! `restore_from_dump`). The functions the triggers run travel with them, the
//! restored rows do not fire them, and they fire for the first write after
//! the restore. A script that holds an inline trigger body is split into the
//! right statements.

use heliosdb_nano::{EmbeddedDatabase, Value};
use tempfile::TempDir;

#[derive(Clone, Copy, Debug)]
enum Format {
    Sql,
    Binary,
}

const FORMATS: [Format; 2] = [Format::Sql, Format::Binary];

fn text(value: &Value) -> String {
    match value {
        Value::Null => "NULL".to_string(),
        Value::String(s) => s.clone(),
        other => format!("{other}"),
    }
}

fn rows(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("`{sql}` failed: {e}"))
        .iter()
        .map(|row| row.values.iter().map(text).collect::<Vec<_>>().join("|"))
        .collect()
}

/// A database with a function trigger (arguments, `WHEN`, `UPDATE OF`), a
/// statement-level trigger, an inline body of several statements, and a
/// disabled trigger; three rows written through them.
fn source() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().expect("in-memory db");
    for sql in [
        "CREATE TABLE items (id INT PRIMARY KEY, qty INT, note TEXT)",
        "CREATE TABLE log (line TEXT)",
        "CREATE FUNCTION audit() RETURNS TRIGGER AS $$ BEGIN \
           INSERT INTO log VALUES (TG_ARGV[0] || ' ' || TG_OP || ' ' || NEW.id || ' it''s; done'); RETURN NEW; END $$ \
         LANGUAGE plpgsql",
        "CREATE FUNCTION mark() RETURNS TRIGGER AS $$ BEGIN INSERT INTO log VALUES ('statement'); RETURN NULL; END $$ \
         LANGUAGE plpgsql",
        "CREATE TRIGGER b_audit AFTER INSERT OR UPDATE OF qty ON items FOR EACH ROW WHEN (NEW.qty > 0) EXECUTE \
         FUNCTION audit('tag''d', 7)",
        "CREATE TRIGGER a_mark BEFORE DELETE ON items FOR EACH STATEMENT EXECUTE FUNCTION mark()",
        "CREATE TRIGGER c_inline BEFORE INSERT ON items FOR EACH ROW BEGIN \
           IF NEW.qty IS NULL THEN SET NEW.qty = 1; END IF; SET NEW.note = 'inline; body'; END",
        "CREATE TRIGGER d_off AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit('off')",
        "ALTER TABLE items DISABLE TRIGGER d_off",
        "INSERT INTO items (id, qty) VALUES (1, 5), (2, NULL), (3, 0)",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("`{sql}` failed: {e}"));
    }
    db
}

fn restore(src: &EmbeddedDatabase, format: Format) -> (EmbeddedDatabase, TempDir, String) {
    let dir = TempDir::new().expect("tempdir");
    let mut db = EmbeddedDatabase::new_in_memory().expect("target");
    let mut script = String::new();
    match format {
        Format::Sql => {
            let path = dir.path().join("dump.sql");
            src.dump_sql(&path).expect("dump_sql");
            script = std::fs::read_to_string(&path).expect("read");
            db.execute_sql_script(&script)
                .unwrap_or_else(|e| panic!("sql restore failed: {e}\n----\n{script}"));
        }
        Format::Binary => {
            let path = dir.path().join("dump.heliodump");
            src.dump_full(&path).expect("dump_full");
            db.restore_from_dump(&path).expect("binary restore");
        }
    }
    (db, dir, script)
}

#[test]
fn the_source_fires_its_triggers_as_the_test_expects() {
    let db = source();
    assert_eq!(
        rows(&db, "SELECT id, qty, note FROM items ORDER BY id"),
        vec!["1|5|inline; body", "2|1|inline; body", "3|0|inline; body"]
    );
    assert_eq!(
        rows(&db, "SELECT line FROM log ORDER BY line"),
        vec!["tag'd INSERT 1 it's; done", "tag'd INSERT 2 it's; done"]
    );
}

#[test]
fn restored_rows_do_not_fire_the_triggers() {
    let src = source();
    for format in FORMATS {
        let (db, _dir, _) = restore(&src, format);
        assert_eq!(
            rows(&db, "SELECT id, qty, note FROM items ORDER BY id"),
            vec!["1|5|inline; body", "2|1|inline; body", "3|0|inline; body"],
            "{format:?}"
        );
        assert_eq!(
            rows(&db, "SELECT line FROM log ORDER BY line"),
            vec!["tag'd INSERT 1 it's; done", "tag'd INSERT 2 it's; done"],
            "{format:?}: the log holds the dumped rows and nothing a restored row added"
        );
    }
}

#[test]
fn every_trigger_is_back_with_its_function_arguments_condition_and_state() {
    let src = source();
    let listing = "SELECT tgname, tgfname, tgtype, tgenabled, tgnargs, tgqual FROM pg_trigger ORDER BY tgname";
    let expected = rows(&src, listing);
    assert_eq!(
        expected,
        vec![
            "a_mark|mark|10|O|0|NULL",
            "b_audit|audit|21|O|2|NEW.qty > 0",
            "c_inline|NULL|7|O|0|NULL",
            "d_off|audit|5|D|1|NULL",
        ]
    );
    for format in FORMATS {
        let (db, _dir, _) = restore(&src, format);
        assert_eq!(rows(&db, listing), expected, "{format:?}");
        assert_eq!(
            rows(
                &db,
                "SELECT action_statement FROM information_schema.triggers WHERE trigger_name = 'b_audit' AND \
                 event_manipulation = 'UPDATE'"
            ),
            vec!["EXECUTE FUNCTION audit('tag''d', '7')"],
            "{format:?}"
        );
    }
}

#[test]
fn the_restored_triggers_fire_for_the_next_writes() {
    let src = source();
    for format in FORMATS {
        let (db, _dir, _) = restore(&src, format);
        db.execute("DELETE FROM log").unwrap();
        db.execute("INSERT INTO items (id, qty) VALUES (10, NULL)").unwrap();
        assert_eq!(
            rows(&db, "SELECT qty, note FROM items WHERE id = 10"),
            vec!["1|inline; body"],
            "{format:?}: the inline body ran"
        );
        // UPDATE OF qty: a change of note alone does not fire; WHEN (NEW.qty > 0) holds for 9.
        db.execute("UPDATE items SET note = 'n' WHERE id = 10").unwrap();
        db.execute("UPDATE items SET qty = 9 WHERE id = 10").unwrap();
        db.execute("UPDATE items SET qty = 0 WHERE id = 10").unwrap();
        db.execute("DELETE FROM items WHERE id = 10").unwrap();
        assert_eq!(
            rows(&db, "SELECT line FROM log ORDER BY line"),
            vec!["statement", "tag'd INSERT 10 it's; done", "tag'd UPDATE 10 it's; done"],
            "{format:?}: the disabled trigger stayed disabled, the others fired"
        );
        // The function is the one the trigger records: replacing it takes effect.
        db.execute(
            "CREATE OR REPLACE FUNCTION mark() RETURNS TRIGGER AS $$ BEGIN INSERT INTO log VALUES ('replaced'); \
             RETURN NULL; END $$ LANGUAGE plpgsql",
        )
        .unwrap();
        db.execute("DELETE FROM items WHERE id = 1").unwrap();
        assert!(
            rows(&db, "SELECT line FROM log").contains(&"replaced".to_string()),
            "{format:?}"
        );
    }
}

#[test]
fn the_sql_dump_writes_the_triggers_after_the_rows() {
    let src = source();
    let (_db, _dir, script) = restore(&src, Format::Sql);
    let data = script.find("INSERT INTO").expect("rows in the script");
    let function = script
        .find("CREATE OR REPLACE FUNCTION audit()")
        .expect("the function in the script");
    let trigger = script
        .find("CREATE TRIGGER b_audit AFTER INSERT OR UPDATE OF \"qty\" ON \"items\" FOR EACH ROW WHEN (NEW.qty > 0)")
        .expect("the trigger in the script");
    assert!(data < function && function < trigger, "{script}");
    assert!(
        script.contains("ALTER TABLE \"items\" DISABLE TRIGGER d_off;"),
        "{script}"
    );
    assert!(
        !script.contains("NOT CARRIED: trigger"),
        "every trigger is carried: {script}"
    );
}

#[test]
fn a_script_with_an_inline_body_between_other_statements_runs_statement_by_statement() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute_sql_script(
        "CREATE TABLE t (id INT PRIMARY KEY, v INT);\n\
         CREATE TABLE seen (line TEXT);\n\
         -- an inline body holds semicolons that do not end the statement\n\
         CREATE TRIGGER t_seen AFTER INSERT ON t BEGIN\n\
           INSERT INTO seen VALUES ('row ' || NEW.id);\n\
           INSERT INTO seen VALUES (CASE WHEN NEW.v > 1 THEN 'big' ELSE 'small' END);\n\
         END;\n\
         CREATE TRIGGER t_clamp BEFORE INSERT ON t FOR EACH ROW IF NEW.v < 0 THEN SET NEW.v = 0; END IF;\n\
         INSERT INTO t VALUES (1, 5);\n\
         INSERT INTO t VALUES (2, -3);",
    )
    .unwrap();
    assert_eq!(rows(&db, "SELECT id, v FROM t ORDER BY id"), vec!["1|5", "2|0"]);
    assert_eq!(
        rows(&db, "SELECT line FROM seen ORDER BY line"),
        vec!["big", "row 1", "row 2", "small"]
    );
}

#[test]
fn a_database_without_triggers_dumps_as_before() {
    // A dump of a database without triggers has no trigger section and reads as before.
    let plain = EmbeddedDatabase::new_in_memory().unwrap();
    plain.execute("CREATE TABLE t (id INT PRIMARY KEY)").unwrap();
    plain.execute("INSERT INTO t VALUES (1)").unwrap();
    for format in FORMATS {
        let (db, _dir, script) = restore(&plain, format);
        assert_eq!(rows(&db, "SELECT id FROM t"), vec!["1"], "{format:?}");
        assert!(rows(&db, "SELECT tgname FROM pg_trigger").is_empty(), "{format:?}");
        assert!(!script.contains("-- Triggers"), "{script}");
    }
}
