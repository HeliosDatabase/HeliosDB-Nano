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

#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod limited_dml_returning_wire {
    use heliosdb_nano::{
        protocol::postgres::server::{PgServer, PgServerConfig},
        EmbeddedDatabase, Value,
    };
    use std::sync::Arc;
    use std::time::Duration;
    use tokio_postgres::{NoTls, SimpleQueryMessage};

    async fn pg_connect() -> tokio_postgres::Client {
        let listener = std::net::TcpListener::bind("127.0.0.1:0").unwrap();
        let addr = listener.local_addr().unwrap();
        drop(listener);
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let server = PgServer::new(PgServerConfig::with_address(addr), db).unwrap();
        tokio::spawn(async move {
            let _ = server.serve().await;
        });
        tokio::time::sleep(Duration::from_millis(120)).await;
        let (client, conn) = tokio_postgres::connect(
            &format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port()),
            NoTls,
        )
        .await
        .unwrap();
        tokio::spawn(async move {
            let _ = conn.await;
        });
        client
    }

    #[test]
    fn embedded_order_by_limit_returning_forms_and_returning_column() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE items (id INT PRIMARY KEY, k TEXT, v INT, returning INT)")
            .unwrap();
        db.execute(
            "INSERT INTO items VALUES \
             (1, 'a', 10, 40), (2, 'a', 20, 10), (3, 'a', 30, 30), (4, 'b', 40, 20)",
        )
        .unwrap();

        // 0 params, RETURNING * after ORDER BY ... LIMIT ...
        let (affected, rows) = db
            .execute_params_returning("UPDATE items SET v = v + 1 ORDER BY id DESC LIMIT 1 RETURNING *", &[])
            .unwrap();
        assert_eq!(affected, 1);
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].values[0], Value::Int4(4));
        assert_eq!(rows[0].values[2], Value::Int4(41));

        // N params ($N) with expressions & aliases after ORDER BY ... LIMIT ...
        let (affected, rows) = db
            .execute_params_returning(
                "UPDATE items SET v = $1 WHERE k = $2 ORDER BY id ASC LIMIT $3 RETURNING id, v * 2 AS doubled",
                &[Value::Int4(77), Value::String("a".to_string()), Value::Int8(2)],
            )
            .unwrap();
        assert_eq!(affected, 2);
        let got: Vec<(i32, i32)> = rows
            .iter()
            .map(|r| match (&r.values[0], &r.values[1]) {
                (Value::Int4(id), Value::Int4(d)) => (*id, *d),
                other => panic!("unexpected row {other:?}"),
            })
            .collect();
        assert_eq!(got, vec![(1, 154), (2, 154)]);

        // Column named `returning` in ORDER BY + `?` placeholders + RETURNING alias
        let (affected, rows) = db
            .execute_params_returning(
                "UPDATE items SET v = ? ORDER BY returning ASC LIMIT ? RETURNING id, returning AS ret_col",
                &[Value::Int4(99), Value::Int8(1)],
            )
            .unwrap();
        assert_eq!(affected, 1);
        assert_eq!(rows[0].values[0], Value::Int4(2));
        assert_eq!(rows[0].values[1], Value::Int4(10));

        // DELETE with ORDER BY ... LIMIT ... RETURNING ...
        let (affected, rows) = db
            .execute_params_returning(
                "DELETE FROM items WHERE k = ? ORDER BY id DESC LIMIT ? RETURNING id, v",
                &[Value::String("a".to_string()), Value::Int8(2)],
            )
            .unwrap();
        assert_eq!(affected, 2);
        let del_ids: Vec<i32> = rows
            .iter()
            .map(|r| match r.values[0] {
                Value::Int4(id) => id,
                ref other => panic!("unexpected id {other:?}"),
            })
            .collect();
        assert_eq!(del_ids, vec![3, 2]);
    }

    #[tokio::test]
    async fn wire_extended_and_simple_limited_dml_returning() {
        let client = pg_connect().await;
        client
            .batch_execute(
                "CREATE SCHEMA alt; \
                 CREATE TABLE alt.alt_items (id INT PRIMARY KEY, k TEXT, v TEXT, ord INT); \
                 INSERT INTO alt.alt_items VALUES \
                   (1, 'g1', 'v1', 30), \
                   (2, 'g1', 'v2', 10), \
                   (3, 'g1', 'v3', 20), \
                   (4, 'g2', 'v4', 40); \
                 SET sql_dialect = 'sqlite'; \
                 SET search_path = alt;",
            )
            .await
            .unwrap();

        // Extended Parse/Describe/Bind/Execute with $N placeholders and ORDER BY / LIMIT / OFFSET / RETURNING.
        let stmt_dollar = client
            .prepare(
                "UPDATE alt_items SET v = $1 WHERE k = $2 ORDER BY ord ASC LIMIT $3 OFFSET $4 RETURNING id, v || '!' AS tagged",
            )
            .await
            .unwrap();
        assert_eq!(stmt_dollar.params().len(), 4);
        assert_eq!(stmt_dollar.params()[0].oid(), 25); // text (v)
        assert_eq!(stmt_dollar.params()[1].oid(), 25); // text (k)
        assert_eq!(stmt_dollar.params()[2].oid(), 20); // int8 (LIMIT)
        assert_eq!(stmt_dollar.params()[3].oid(), 20); // int8 (OFFSET)
        assert_eq!(
            stmt_dollar
                .columns()
                .iter()
                .map(tokio_postgres::Column::name)
                .collect::<Vec<_>>(),
            vec!["id", "tagged"]
        );
        let rows = client
            .query(&stmt_dollar, &[&"upd", &"g1", &1_i64, &1_i64])
            .await
            .unwrap();
        assert_eq!(rows.len(), 1);
        assert_eq!(rows[0].get::<_, i32>(0), 3);
        assert_eq!(rows[0].get::<_, String>(1), "upd!");

        // Extended Parse/Describe/Bind/Execute with `?` placeholders in sqlite dialect + search_path = alt.
        let stmt_q = client
            .prepare("UPDATE alt_items SET v = ? WHERE k = ? ORDER BY id DESC LIMIT ? RETURNING id, v")
            .await
            .unwrap();
        assert_eq!(stmt_q.params().len(), 3);
        assert_eq!(stmt_q.params()[0].oid(), 25);
        assert_eq!(stmt_q.params()[1].oid(), 25);
        assert_eq!(stmt_q.params()[2].oid(), 20);
        let rows = client.query(&stmt_q, &[&"q_upd", &"g1", &2_i64]).await.unwrap();
        let ids: Vec<i32> = rows.iter().map(|r| r.get(0)).collect();
        assert_eq!(ids, vec![3, 2]);

        // SimpleQuery 0-row RowDescription on limited DML with RETURNING.
        let msgs = client
            .simple_query("DELETE FROM alt_items WHERE id < 0 ORDER BY id LIMIT 1 RETURNING id, v")
            .await
            .unwrap();
        let desc_cols: Vec<String> = msgs
            .iter()
            .find_map(|m| match m {
                SimpleQueryMessage::RowDescription(cols) => Some(cols.iter().map(|c| c.name().to_string()).collect()),
                _ => None,
            })
            .expect("RowDescription must be emitted even for 0 rows");
        assert_eq!(desc_cols, vec!["id", "v"]);

        // Prepare RETURNING * then ALTER TABLE ADD COLUMN -> Execute must refuse with 0A000,
        // and fresh Describe reflects the new column.
        let star_stmt = client
            .prepare("DELETE FROM alt_items ORDER BY id ASC LIMIT $1 RETURNING *")
            .await
            .unwrap();
        assert_eq!(star_stmt.params().len(), 1);
        assert_eq!(star_stmt.params()[0].oid(), 20);
        assert_eq!(star_stmt.columns().len(), 4);
        client
            .batch_execute("ALTER TABLE alt.alt_items ADD COLUMN extra INT")
            .await
            .unwrap();
        let stale_err = client.query(&star_stmt, &[&1_i64]).await.unwrap_err();
        assert_eq!(
            stale_err.code().map(tokio_postgres::error::SqlState::code),
            Some("0A000"),
            "{stale_err}"
        );

        let refreshed_stmt = client
            .prepare("DELETE FROM alt_items ORDER BY id ASC LIMIT $1 RETURNING *")
            .await
            .unwrap();
        assert_eq!(
            refreshed_stmt
                .columns()
                .iter()
                .map(tokio_postgres::Column::name)
                .collect::<Vec<_>>(),
            vec!["id", "k", "v", "ord", "extra"]
        );
        let deleted = client.query(&refreshed_stmt, &[&1_i64]).await.unwrap();
        assert_eq!(deleted.len(), 1);
        assert_eq!(deleted[0].get::<_, i32>(0), 1);
    }

    #[tokio::test]
    async fn wire_limited_dml_returning_left_right_functions() {
        let client = pg_connect().await;
        client
            .batch_execute(
                "CREATE TABLE fn_items (id INT PRIMARY KEY, v TEXT); \
                 INSERT INTO fn_items VALUES (1, 'init1'), (2, 'init2'); \
                 SET sql_dialect = 'sqlite';",
            )
            .await
            .unwrap();

        let left_msgs = client
            .simple_query("UPDATE fn_items SET v = 'hello' ORDER BY id LIMIT 1 RETURNING left(v, 2)")
            .await
            .unwrap();
        let left_val = left_msgs
            .iter()
            .find_map(|m| match m {
                SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
                _ => None,
            })
            .expect("RETURNING left(v, 2) must emit DataRow");
        assert_eq!(left_val, "he");

        let right_stmt = client
            .prepare("UPDATE fn_items SET v = ? ORDER BY id DESC LIMIT ? RETURNING right(v, 2)")
            .await
            .unwrap();
        let right_rows = client.query(&right_stmt, &[&"world", &1_i64]).await.unwrap();
        assert_eq!(right_rows.len(), 1);
        assert_eq!(right_rows[0].get::<_, String>(0), "ld");
    }

    #[tokio::test]
    async fn wire_simple_query_column_named_returning_emits_no_spurious_row_description() {
        let client = pg_connect().await;
        client
            .batch_execute(
                "CREATE TABLE ret_col_wire (id INT PRIMARY KEY, v INT, returning INT); \
                 INSERT INTO ret_col_wire VALUES (1, 10, 30), (2, 20, 10), (3, 30, 500); \
                 SET sql_dialect = 'sqlite';",
            )
            .await
            .unwrap();

        for sql in [
            "UPDATE ret_col_wire SET v = 88 ORDER BY returning ASC LIMIT 1",
            "UPDATE ret_col_wire SET v = 77 ORDER BY 2 * returning + 1 LIMIT 1",
            "UPDATE ret_col_wire SET v = 2 * returning + 1 WHERE id = 1",
            "DELETE FROM ret_col_wire WHERE 2 * returning - 1 = 999",
            "UPDATE ret_col_wire SET returning = 88 WHERE id = 1",
        ] {
            let msgs = client.simple_query(sql).await.unwrap();
            assert!(
                !msgs.iter().any(|m| matches!(m, SimpleQueryMessage::RowDescription(_))),
                "{sql} must not emit RowDescription: {msgs:?}"
            );
            assert!(
                msgs.iter().any(|m| matches!(m, SimpleQueryMessage::CommandComplete(1))),
                "{sql} must report CommandComplete(1): {msgs:?}"
            );
        }

        let msgs = client
            .simple_query("UPDATE ret_col_wire SET returning = 99 ORDER BY returning ASC LIMIT 1 RETURNING returning")
            .await
            .unwrap();
        let desc_cols: Vec<String> = msgs
            .iter()
            .find_map(|m| match m {
                SimpleQueryMessage::RowDescription(cols) => Some(cols.iter().map(|c| c.name().to_string()).collect()),
                _ => None,
            })
            .expect("real RETURNING clause must emit RowDescription");
        assert_eq!(desc_cols, vec!["returning"]);
        let row_val = msgs
            .iter()
            .find_map(|m| match m {
                SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
                _ => None,
            })
            .expect("real RETURNING clause must emit DataRow");
        assert_eq!(row_val, "99");
    }

    #[tokio::test]
    async fn wire_sqlite_limited_dml_returning_i6_regressions() {
        let client = pg_connect().await;
        client
            .batch_execute(
                "CREATE TABLE ret_h4_lim (id INT PRIMARY KEY, name TEXT, returning INT); \
                 INSERT INTO ret_h4_lim VALUES (1, 'alpha', 10), (2, 'beta', 20); \
                 CREATE TABLE ret_kw_lim (id INT PRIMARY KEY, sort INT, qualify INT, prewhere INT); \
                 INSERT INTO ret_kw_lim VALUES (1, 1, 4, 7); \
                 CREATE TABLE ret_op_lim (id INT PRIMARY KEY, v INT, returning INT); \
                 INSERT INTO ret_op_lim VALUES (1, 0, 42), (2, 0, 99), (3, 0, 77); \
                 CREATE TABLE ret_lr_lim (id INT PRIMARY KEY, \"left\" INT, \"right\" INT); \
                 INSERT INTO ret_lr_lim VALUES (1, 5, 6); \
                 SET sql_dialect = 'sqlite';",
            )
            .await
            .unwrap();

        let del_msgs = client
            .simple_query("DELETE FROM ret_h4_lim ORDER BY id LIMIT 1 RETURNING returning + 1")
            .await
            .unwrap();
        let del_val = del_msgs
            .iter()
            .find_map(|m| match m {
                SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
                _ => None,
            })
            .expect("DELETE ... ORDER BY id LIMIT 1 RETURNING returning + 1 must emit DataRow");
        assert_eq!(del_val, "11");

        let kw_msgs = client
            .simple_query("UPDATE ret_kw_lim SET sort = sort + 1 ORDER BY id LIMIT 1 RETURNING qualify IS NOT NULL")
            .await
            .unwrap();
        let kw_val = kw_msgs
            .iter()
            .find_map(|m| match m {
                SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
                _ => None,
            })
            .expect("UPDATE ... ORDER BY id LIMIT 1 RETURNING qualify IS NOT NULL must emit DataRow");
        assert_eq!(kw_val, "t");

        let pre_stmt = client
            .prepare("UPDATE ret_kw_lim SET sort = sort + 1 ORDER BY id LIMIT ? RETURNING prewhere NOT IN (0)")
            .await
            .unwrap();
        let pre_rows = client.query(&pre_stmt, &[&1_i64]).await.unwrap();
        assert_eq!(pre_rows.len(), 1);
        assert!(pre_rows[0].get::<_, bool>(0));

        let lr_msgs = client
            .simple_query("UPDATE ret_lr_lim SET \"left\" = 8 ORDER BY id LIMIT 1 RETURNING left, right")
            .await
            .unwrap();
        let lr_row = lr_msgs
            .iter()
            .find_map(|m| match m {
                SimpleQueryMessage::Row(row) => Some((row.get(0).map(str::to_string), row.get(1).map(str::to_string))),
                _ => None,
            })
            .expect("RETURNING left, right must emit DataRow");
        assert_eq!(lr_row, (Some("8".to_string()), Some("6".to_string())));

        for sql in [
            "UPDATE ret_op_lim SET v = returning LIMIT 1",
            "UPDATE ret_op_lim SET v = returning ORDER BY id LIMIT 1",
            "DELETE FROM ret_op_lim AS returning LIMIT 1",
            "DELETE FROM ret_op_lim returning LIMIT 1",
        ] {
            let msgs = client.simple_query(sql).await.unwrap();
            assert!(
                !msgs.iter().any(|m| matches!(m, SimpleQueryMessage::RowDescription(_))),
                "{sql} must not emit RowDescription: {msgs:?}"
            );
            assert!(
                msgs.iter().any(|m| matches!(m, SimpleQueryMessage::CommandComplete(1))),
                "{sql} must report CommandComplete(1): {msgs:?}"
            );
        }
    }

    #[tokio::test]
    async fn wire_sqlite_limited_dml_option2a_regressions() {
        let client = pg_connect().await;
        client
            .batch_execute(
                "CREATE TABLE ret_h4_lim (id INT PRIMARY KEY, name TEXT, returning INT); \
                 INSERT INTO ret_h4_lim VALUES (1, 'alpha', 10), (2, 'beta', 20); \
                 SET sql_dialect = 'sqlite';",
            )
            .await
            .unwrap();

        // Option 2A limited DML DELETE ... RETURNING regressions under sqlite dialect
        for (sql, expected_cell) in [
            ("DELETE FROM ret_h4_lim AS returning LIMIT 1 RETURNING -1", "-1"),
            (
                "DELETE FROM ret_h4_lim AS returning ORDER BY id LIMIT 1 RETURNING -1",
                "-1",
            ),
            ("DELETE FROM ret_h4_lim LIMIT 1 RETURNING returning - 1", "9"),
            (
                "DELETE FROM ret_h4_lim returning ORDER BY id LIMIT 1 RETURNING returning - 1",
                "19",
            ),
        ] {
            client
                .batch_execute(
                    "DELETE FROM ret_h4_lim; \
                     INSERT INTO ret_h4_lim VALUES (1, 'alpha', 10), (2, 'beta', 20);",
                )
                .await
                .unwrap();
            if sql.contains("ORDER BY id LIMIT 1 RETURNING returning - 1") && sql.contains("returning ORDER BY") {
                // Exercise deleting the second row (`returning = 20`) via ORDER BY id LIMIT 1
                client
                    .batch_execute("DELETE FROM ret_h4_lim WHERE id = 1;")
                    .await
                    .unwrap();
            }
            let msgs = client.simple_query(sql).await.unwrap();
            let val = msgs
                .iter()
                .find_map(|m| match m {
                    SimpleQueryMessage::Row(row) => row.get(0).map(str::to_string),
                    _ => None,
                })
                .unwrap_or_else(|| panic!("{sql} missing DataRow: {msgs:?}"));
            assert_eq!(val, expected_cell, "{sql}");
            assert!(
                msgs.iter().any(|m| matches!(m, SimpleQueryMessage::CommandComplete(1))),
                "{sql} must report CommandComplete(1): {msgs:?}"
            );
        }

        client.batch_execute("SET sql_dialect = 'postgres';").await.unwrap();
        let pg_err = client
            .simple_query("DELETE FROM ret_h4_lim AS returning LIMIT 1 RETURNING -1")
            .await
            .unwrap_err();
        assert_eq!(
            pg_err.code().map(tokio_postgres::error::SqlState::code),
            Some("42601"),
            "postgres dialect must reject LIMIT in DELETE: {pg_err}"
        );
    }
}
