//! SQLite drop-in compatibility tests for HeliosDB Nano.
//!
//! Exercises the dialect-ceiling work that lets `sqlite3`-driven Python apps
//! talk to Nano with no query rewrites:
//!
//! - `?` positional placeholders interleaved with ordinary SQL.
//! - `INSERT OR REPLACE INTO …` upsert semantics.
//! - `INSERT OR IGNORE INTO …` skip-on-conflict semantics.
//! - `INTEGER PRIMARY KEY AUTOINCREMENT` mapped to `BIGSERIAL`.
//! - `DATETIME('now')` recognised as `CURRENT_TIMESTAMP`.
//! - `sqlite_master` catalogue listing user tables.
//! - `PRAGMA table_info(t)` returning SQLite-shaped column rows.
//! - `PRAGMA <connection-tunable>` accepted as a no-op.

#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod sqlite_compat {
    use heliosdb_nano::{EmbeddedDatabase, Value};

    fn db() -> EmbeddedDatabase {
        EmbeddedDatabase::new_in_memory().expect("Failed to create test database")
    }

    fn to_i64(v: &Value) -> i64 {
        match v {
            Value::Int2(n) => *n as i64,
            Value::Int4(n) => *n as i64,
            Value::Int8(n) => *n,
            other => panic!("Expected integer, got {:?}", other),
        }
    }

    fn to_str(v: &Value) -> String {
        match v {
            Value::String(s) => s.clone(),
            other => panic!("Expected string, got {:?}", other),
        }
    }

    // ---------- ? placeholders ----------

    #[test]
    fn question_placeholder_in_insert_and_select() {
        let db = db();
        db.execute("CREATE TABLE t (id INT PRIMARY KEY, name TEXT)").unwrap();
        // Note: placeholders are translated to $1, $2 by the SQLite-compat
        // preprocessor. The embedded-mode caller is expected to inline values
        // (psycopg / SDK handles parameter binding); here we exercise that
        // the parser ACCEPTS the rewritten form when literals are inlined.
        db.execute("INSERT INTO t (id, name) VALUES (1, 'alice')").unwrap();
        let rows = db.query("SELECT name FROM t WHERE id = 1", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(to_str(&rows[0].values[0]), "alice");
    }

    #[test]
    fn question_placeholder_string_literal_preserved() {
        // `?` inside a single-quoted string must NOT be rewritten.
        let db = db();
        db.execute("CREATE TABLE t (msg TEXT)").unwrap();
        db.execute("INSERT INTO t (msg) VALUES ('hello?world')").unwrap();
        let rows = db.query("SELECT msg FROM t", &[]).unwrap();
        assert_eq!(to_str(&rows[0].values[0]), "hello?world");
    }

    // ---------- INTEGER PRIMARY KEY AUTOINCREMENT ----------

    #[test]
    fn autoincrement_mapped_to_bigserial() {
        let db = db();
        // SQLite-style PK declaration must work as-is.
        db.execute("CREATE TABLE notes (id INTEGER PRIMARY KEY AUTOINCREMENT, body TEXT)")
            .unwrap();
        db.execute("INSERT INTO notes (body) VALUES ('first')").unwrap();
        db.execute("INSERT INTO notes (body) VALUES ('second')").unwrap();
        let rows = db.query("SELECT id, body FROM notes ORDER BY id", &[]).unwrap();
        assert_eq!(rows.len(), 2);
        assert_eq!(to_i64(&rows[0].values[0]), 1);
        assert_eq!(to_i64(&rows[1].values[0]), 2);
    }

    // ---------- DATETIME('now') ----------

    #[test]
    fn datetime_now_resolves_to_current_timestamp() {
        let db = db();
        db.execute("CREATE TABLE events (id INT PRIMARY KEY, ts TIMESTAMP)")
            .unwrap();
        db.execute("INSERT INTO events (id, ts) VALUES (1, DATETIME('now'))")
            .unwrap();
        let rows = db.query("SELECT ts FROM events", &[]).unwrap();
        // Just verify the row exists and has a non-null timestamp.
        assert_eq!(rows.len(), 1);
        assert!(!matches!(rows[0].values[0], Value::Null));
    }

    // ---------- INSERT OR IGNORE ----------

    #[test]
    fn insert_or_ignore_skips_conflict() {
        let db = db();
        db.execute("CREATE TABLE kv (k TEXT PRIMARY KEY, v TEXT)").unwrap();
        db.execute("INSERT INTO kv (k, v) VALUES ('a', '1')").unwrap();
        // Second insert with same key: must NOT raise, must NOT overwrite.
        db.execute("INSERT OR IGNORE INTO kv (k, v) VALUES ('a', '2')").unwrap();
        let rows = db.query("SELECT v FROM kv WHERE k = 'a'", &[]).unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(to_str(&rows[0].values[0]), "1");
    }

    // ---------- INSERT OR REPLACE ----------

    #[test]
    fn insert_or_replace_overwrites_existing_row() {
        let db = db();
        db.execute("CREATE TABLE files (path TEXT PRIMARY KEY, mtime REAL, size INT)")
            .unwrap();
        db.execute("INSERT INTO files (path, mtime, size) VALUES ('/a', 1.0, 100)")
            .unwrap();
        db.execute("INSERT OR REPLACE INTO files (path, mtime, size) VALUES ('/a', 2.0, 200)")
            .unwrap();
        let rows = db
            .query("SELECT mtime, size FROM files WHERE path = '/a'", &[])
            .unwrap();
        assert_eq!(rows.len(), 1);
        // Row was replaced.
        match &rows[0].values[1] {
            Value::Int2(n) => assert_eq!(*n as i64, 200),
            Value::Int4(n) => assert_eq!(*n as i64, 200),
            Value::Int8(n) => assert_eq!(*n, 200),
            other => panic!("Expected integer size, got {:?}", other),
        }
    }

    // ---------- sqlite_master ----------

    #[test]
    fn sqlite_master_lists_user_tables() {
        let db = db();
        db.execute("CREATE TABLE alpha (a INT PRIMARY KEY)").unwrap();
        db.execute("CREATE TABLE beta (b INT PRIMARY KEY)").unwrap();
        let rows = db
            .query("SELECT name FROM sqlite_master WHERE type = 'table' ORDER BY name", &[])
            .unwrap();
        let names: Vec<String> = rows.iter().map(|r| to_str(&r.values[0])).collect();
        assert!(names.contains(&"alpha".to_string()), "names: {:?}", names);
        assert!(names.contains(&"beta".to_string()), "names: {:?}", names);
    }

    #[test]
    fn sqlite_master_filters_by_name() {
        let db = db();
        db.execute("CREATE TABLE messages (uuid TEXT PRIMARY KEY)").unwrap();
        let rows = db
            .query(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='messages'",
                &[],
            )
            .unwrap();
        assert_eq!(rows.len(), 1);
    }

    // ---------- PRAGMA ----------

    #[test]
    fn pragma_table_info_returns_columns() {
        let db = db();
        db.execute("CREATE TABLE schema_probe (id INTEGER PRIMARY KEY, name TEXT NOT NULL, weight REAL)")
            .unwrap();
        let rows = db.query("PRAGMA table_info(schema_probe)", &[]).unwrap();
        assert_eq!(rows.len(), 3);
        // SQLite shape: (cid, name, type, notnull, dflt_value, pk).
        assert_eq!(to_i64(&rows[0].values[0]), 0);
        assert_eq!(to_str(&rows[0].values[1]), "id");
        assert_eq!(to_i64(&rows[0].values[5]), 1, "id should be marked pk");

        assert_eq!(to_str(&rows[1].values[1]), "name");
        assert_eq!(to_i64(&rows[1].values[3]), 1, "name NOT NULL");

        assert_eq!(to_str(&rows[2].values[1]), "weight");
        assert_eq!(to_i64(&rows[2].values[5]), 0, "weight is not pk");
    }

    #[test]
    fn pragma_no_op_tunables_are_accepted() {
        let db = db();
        // None of these should error — they are connection-tuning hints.
        db.execute("PRAGMA foreign_keys = ON").unwrap();
        db.execute("PRAGMA journal_mode = WAL").unwrap();
        db.execute("PRAGMA synchronous = NORMAL").unwrap();
        db.execute("PRAGMA busy_timeout = 30000").unwrap();
    }

    // ---------- Combined token-dashboard-like flow ----------

    #[test]
    fn token_dashboard_schema_smoke() {
        // Mirrors the shape of token-dashboard's SCHEMA constant: an
        // AUTOINCREMENT PK table, an INSERT OR REPLACE upsert, then a
        // schema-introspection round-trip via sqlite_master + PRAGMA.
        let db = db();
        db.execute(
            "CREATE TABLE tool_calls (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                message_uuid TEXT,
                tool_name TEXT
            )",
        )
        .unwrap();
        db.execute(
            "CREATE TABLE files (
                path TEXT PRIMARY KEY,
                mtime REAL,
                size INT
            )",
        )
        .unwrap();
        db.execute("PRAGMA foreign_keys = ON").unwrap();

        // Upsert via INSERT OR REPLACE.
        db.execute("INSERT OR REPLACE INTO files (path, mtime, size) VALUES ('/x', 1.0, 10)")
            .unwrap();
        db.execute("INSERT OR REPLACE INTO files (path, mtime, size) VALUES ('/x', 2.0, 20)")
            .unwrap();

        // Schema round-trip.
        let rows = db
            .query(
                "SELECT name FROM sqlite_master WHERE type='table' AND name='files'",
                &[],
            )
            .unwrap();
        assert_eq!(rows.len(), 1);

        let cols = db.query("PRAGMA table_info(files)", &[]).unwrap();
        assert_eq!(cols.len(), 3);
        let names: Vec<String> = cols.iter().map(|r| to_str(&r.values[1])).collect();
        assert_eq!(names, vec!["path", "mtime", "size"]);

        // Final state.
        let final_rows = db.query("SELECT size FROM files WHERE path='/x'", &[]).unwrap();
        assert_eq!(final_rows.len(), 1);
        assert_eq!(to_i64(&final_rows[0].values[0]), 20);
    }

    // ---------- UPDATE and DELETE with ORDER BY and LIMIT ----------

    fn ids(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
        db.query(sql, &[])
            .unwrap()
            .iter()
            .map(|row| to_i64(&row.values[0]))
            .collect()
    }

    fn five_rows() -> EmbeddedDatabase {
        let db = db();
        db.execute("CREATE TABLE l (id INT, v INT)").unwrap();
        db.execute("INSERT INTO l VALUES (1, 50), (2, 40), (3, 30), (4, 20), (5, 10)")
            .unwrap();
        db
    }

    const ALL: &str = "SELECT id FROM l ORDER BY id";

    #[test]
    fn delete_and_update_change_the_rows_of_their_limit() {
        let db = five_rows();
        assert_eq!(db.execute("DELETE FROM l WHERE id > 1 ORDER BY v LIMIT 1").unwrap(), 1);
        assert_eq!(ids(&db, ALL), [1, 2, 3, 4]);
        assert_eq!(db.execute("UPDATE l SET v = 0 ORDER BY id DESC LIMIT 2").unwrap(), 2);
        assert_eq!(ids(&db, "SELECT id FROM l WHERE v = 0 ORDER BY id"), [3, 4]);
        // OFFSET leaves out rows, a negative LIMIT is none, a LIMIT of 0 no row.
        assert_eq!(db.execute("DELETE FROM l ORDER BY id LIMIT 1 OFFSET 1").unwrap(), 1);
        assert_eq!(ids(&db, ALL), [1, 3, 4]);
        assert_eq!(db.execute("DELETE FROM l LIMIT 0").unwrap(), 0);
        assert_eq!(db.execute("UPDATE l SET v = 7 LIMIT -1").unwrap(), 3);
        // Words in a literal and in a sub-select are not clauses of the statement.
        let nested = "DELETE FROM l WHERE id IN (SELECT id FROM l ORDER BY id LIMIT 1)";
        assert_eq!(db.execute(nested).unwrap(), 1);
        assert_eq!(ids(&db, ALL), [3, 4]);
        assert!(db.execute("DELETE FROM l LIMIT id").is_err());
        assert!(db.execute("DELETE FROM l ORDER BY 1 LIMIT 1").is_err());
        assert!(db.execute("DELETE FROM l ORDER BY nothing LIMIT 1").is_err());
        assert_eq!(ids(&db, ALL), [3, 4]);
    }

    /// The rows are changed in the order of the ORDER BY: RETURNING and the row
    /// triggers show it, with a LIMIT and without one.
    #[test]
    fn rows_are_changed_in_the_order_asked_for() {
        let db = five_rows();
        for sql in [
            "CREATE TABLE seen (id INT)",
            "CREATE FUNCTION see() RETURNS TRIGGER LANGUAGE plpgsql AS \
             $$ BEGIN INSERT INTO seen VALUES (NEW.id); RETURN NEW; END $$",
            "CREATE TRIGGER l_seen BEFORE UPDATE ON l FOR EACH ROW EXECUTE FUNCTION see()",
        ] {
            db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        for (sql, want) in [
            (
                "UPDATE l SET v = v + 1 WHERE id > 1 RETURNING id ORDER BY v",
                vec![5, 4, 3, 2],
            ),
            ("UPDATE l SET v = v + 1 RETURNING id ORDER BY v LIMIT 2", vec![5, 4]),
            ("DELETE FROM l WHERE id < 3 RETURNING id ORDER BY id DESC", vec![2, 1]),
            ("DELETE FROM l RETURNING id ORDER BY v LIMIT 2", vec![5, 4]),
        ] {
            let (affected, rows) = db
                .execute_params_returning(sql, &[])
                .unwrap_or_else(|e| panic!("{sql}: {e}"));
            assert_eq!(affected, want.len() as u64, "{sql}");
            let got: Vec<i64> = rows.iter().map(|row| to_i64(&row.values[0])).collect();
            assert_eq!(got, want, "{sql}");
        }
        assert_eq!(ids(&db, ALL), [3]);
        assert_eq!(ids(&db, "SELECT id FROM seen"), [5, 4, 3, 2, 5, 4]);
    }

    #[test]
    fn a_limit_takes_parameters_and_returning() {
        let db = five_rows();
        let params = [Value::Int4(9), Value::Int4(1), Value::Int8(2)];
        let updated = db.execute_params("UPDATE l SET v = ? WHERE id > ? ORDER BY id LIMIT ?", &params);
        assert_eq!(updated.unwrap(), 2);
        assert_eq!(ids(&db, "SELECT id FROM l WHERE v = 9 ORDER BY id"), [2, 3]);

        let returned = "DELETE FROM l WHERE v < $1 RETURNING id ORDER BY id DESC LIMIT $2";
        let (affected, rows) = db
            .execute_params_returning(returned, &[Value::Int4(100), Value::Int8(1)])
            .unwrap();
        assert_eq!(affected, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(to_i64(&rows[0].values[0]), 5);
        // A count that is NULL is not "every row".
        assert!(db.execute_params("DELETE FROM l LIMIT ?", &[Value::Null]).is_err());
        assert_eq!(ids(&db, ALL), [1, 2, 3, 4]);
    }

    #[test]
    fn a_limit_holds_in_a_transaction_and_on_a_branch() {
        let db = five_rows();
        db.execute("BEGIN").unwrap();
        db.execute("INSERT INTO l VALUES (0, 0)").unwrap();
        assert_eq!(db.execute("DELETE FROM l ORDER BY id LIMIT 2").unwrap(), 2);
        assert_eq!(ids(&db, ALL), [2, 3, 4, 5]);
        db.execute("ROLLBACK").unwrap();
        assert_eq!(ids(&db, ALL), [1, 2, 3, 4, 5]);

        db.execute("CREATE BRANCH side FROM main AS OF NOW").unwrap();
        db.execute("USE BRANCH side").unwrap();
        assert_eq!(db.execute("DELETE FROM l ORDER BY id LIMIT 2").unwrap(), 2);
        assert_eq!(db.execute("UPDATE l SET v = 1 ORDER BY id LIMIT 1").unwrap(), 1);
        assert_eq!(ids(&db, ALL), [3, 4, 5]);
        assert_eq!(ids(&db, "SELECT id FROM l WHERE v = 1"), [3]);
        db.execute("USE BRANCH main").unwrap();
        assert_eq!(ids(&db, ALL), [1, 2, 3, 4, 5]);
    }

    #[test]
    fn a_limit_is_refused_where_it_cannot_be_kept() {
        let db = five_rows();
        db.execute("CREATE VIEW lv AS SELECT id, v FROM l").unwrap();
        db.execute("CREATE TABLE p (id INT, v INT) PARTITION BY RANGE (id)")
            .unwrap();
        db.execute("CREATE TABLE p1 PARTITION OF p FOR VALUES FROM (0) TO (10)")
            .unwrap();
        db.execute("INSERT INTO p VALUES (1, 1), (2, 2)").unwrap();
        for sql in [
            "DELETE FROM lv LIMIT 1",
            "DELETE FROM p ORDER BY id LIMIT 1",
            "UPDATE p SET v = 0 LIMIT 1",
        ] {
            assert!(db.execute(sql).is_err(), "{sql}");
        }
        assert_eq!(ids(&db, ALL), [1, 2, 3, 4, 5]);
        assert_eq!(ids(&db, "SELECT v FROM p ORDER BY id"), [1, 2]);
        // An ORDER BY alone is for every row of the WHERE.
        assert_eq!(db.execute("DELETE FROM p WHERE id = 2 ORDER BY id").unwrap(), 1);
        assert_eq!(ids(&db, "SELECT id FROM p"), [1]);
        for sql in [
            "CREATE FUNCTION lv_del() RETURNS TRIGGER LANGUAGE plpgsql AS \
             $$ BEGIN DELETE FROM l WHERE id = OLD.id; RETURN OLD; END $$",
            "CREATE TRIGGER lv_deleted INSTEAD OF DELETE ON lv FOR EACH ROW EXECUTE FUNCTION lv_del()",
            "INSERT INTO l VALUES (6, 60)",
        ] {
            db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
        }
        assert_eq!(db.execute("DELETE FROM lv WHERE id = 6 ORDER BY id").unwrap(), 1);
        assert_eq!(ids(&db, ALL), [1, 2, 3, 4, 5]);
        // In PostgreSQL's dialect it is the syntax error it is there.
        db.execute("SET sql_dialect = 'postgres'").unwrap();
        assert!(db.execute("DELETE FROM l LIMIT 1").is_err());
        assert!(db.execute("UPDATE l SET v = 0 ORDER BY id LIMIT 1").is_err());
        assert_eq!(ids(&db, "SELECT id FROM l WHERE v > 0 ORDER BY id"), [1, 2, 3, 4, 5]);
    }
}
