//! Review cases for the privilege gate: statements written to read or change
//! what a role was not granted, through spellings the gate has to see
//! through (column reads hidden in clauses, whole-row references, views that
//! moved, function bodies, role switches, several statements in one text).
//!
//! A case "leaks" when the statement runs. A refusal with another error (a
//! spelling Nano does not support) is not a leak and is only printed.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::session::{IsolationLevel, SessionId};
use heliosdb_nano::{EmbeddedDatabase, Error, Value};

fn login(db: &EmbeddedDatabase, role: &str) -> SessionId {
    db.create_session(role, IsolationLevel::ReadCommitted)
        .unwrap_or_else(|e| panic!("session for {role}: {e}"))
}

/// Run a read on the text route (`params == false`) or the params route.
fn read(db: &EmbeddedDatabase, session: SessionId, params: bool, sql: &str) -> Result<usize, Error> {
    if params {
        db.query_params_for_session(session, sql, &[]).map(|rows| rows.len())
    } else {
        db.query_with_columns_for_session(session, sql)
            .map(|(rows, _)| rows.len())
    }
}

fn write(db: &EmbeddedDatabase, session: SessionId, params: bool, sql: &str) -> Result<u64, Error> {
    if params {
        db.execute_params_for_session(session, sql, &[])
    } else {
        db.execute_for_session(session, sql)
    }
}

fn is_refusal(error: &Error) -> bool {
    let text = error.to_string();
    text.contains("permission denied") || text.contains("must be owner")
}

/// Every statement must fail. Returns the ones that ran (leaks); prints the
/// ones refused with something other than a privilege error.
fn leaks<T: std::fmt::Debug>(
    cases: &[&str],
    mut run: impl FnMut(&str) -> Result<T, Error>,
    context: &str,
) -> Vec<String> {
    let mut leaked = Vec::new();
    for sql in cases {
        match run(sql) {
            Ok(value) => leaked.push(format!("{context}: `{sql}` ran and returned {value:?}")),
            Err(error) if !is_refusal(&error) => {
                println!("{context}: `{sql}` failed without a privilege refusal: {error}");
            }
            Err(_) => {}
        }
    }
    leaked
}

fn scalar(db: &EmbeddedDatabase, sql: &str) -> Value {
    db.query(sql, &[]).unwrap()[0].values[0].clone()
}

// ---------------------------------------------------------------------------
// Column grants: a column the role may not read stays unread, whatever
// clause names it.
// ---------------------------------------------------------------------------

fn column_setup() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE t (id INT PRIMARY KEY, a TEXT, secret TEXT)")
        .unwrap();
    db.execute("INSERT INTO t VALUES (1, 'x', 's1'), (2, 'y', 's2')")
        .unwrap();
    db.execute("CREATE TABLE sink (id INT PRIMARY KEY, v TEXT)").unwrap();
    db.execute("CREATE ROLE r LOGIN").unwrap();
    db.execute("GRANT SELECT (id, a) ON t TO r").unwrap();
    db.execute("GRANT UPDATE (a) ON t TO r").unwrap();
    db.execute("GRANT INSERT (id, a) ON t TO r").unwrap();
    db.execute("GRANT INSERT, SELECT ON sink TO r").unwrap();
    db
}

const COLUMN_READS: &[&str] = &[
    "SELECT secret FROM t WHERE id = 1",
    "SELECT * FROM t",
    "SELECT * FROM t WHERE id = 1",
    "SELECT t.* FROM t",
    "SELECT a FROM t ORDER BY secret",
    "SELECT a FROM t WHERE secret = 's1'",
    "SELECT count(*) FROM t WHERE secret IS NULL",
    "SELECT a, row_number() OVER (ORDER BY secret) FROM t",
    "SELECT a, count(*) OVER (PARTITION BY secret) FROM t",
    "SELECT count(secret) FROM t",
    "SELECT max(secret) FROM t",
    "SELECT a FROM t GROUP BY a HAVING max(secret) > ''",
    "SELECT a FROM t GROUP BY a, secret",
    "SELECT DISTINCT ON (secret) a FROM t",
    "SELECT x.a FROM t x WHERE x.secret LIKE 's%'",
    "SELECT (SELECT max(secret) FROM t)",
    "SELECT a FROM t WHERE EXISTS (SELECT 1 FROM t t2 WHERE t2.secret = 's1')",
    "SELECT a FROM t WHERE id IN (SELECT id FROM t WHERE secret = 's1')",
    "WITH c AS (SELECT secret FROM t) SELECT count(*) FROM c",
    "WITH c AS (SELECT * FROM t) SELECT a FROM c",
    "SELECT a FROM t UNION SELECT secret FROM t",
    "SELECT a FROM (SELECT * FROM t) s",
    "SELECT s.v FROM (SELECT secret AS v FROM t) s",
    "SELECT CASE WHEN secret = 's1' THEN 1 ELSE 0 END FROM t",
    "SELECT length(secret) FROM t",
    "SELECT a || secret FROM t",
    "SELECT t1.a FROM t t1 JOIN t t2 ON t1.id = t2.id WHERE t2.secret = 's1'",
    "SELECT t1.a FROM t t1 JOIN t t2 ON t1.secret = t2.secret",
    "SELECT a FROM t t1 NATURAL JOIN t t2",
    "SELECT a FROM t WHERE (id, secret) = (1, 's1')",
    "SELECT a FROM t WHERE secret IN ('s1', 's2')",
    "SELECT a FROM t WHERE secret BETWEEN 'a' AND 'z'",
    "SELECT t FROM t",
    "SELECT row_to_json(t) FROM t",
    "SELECT row_to_json(t) FROM t, generate_series(1, 1) g",
    "SELECT to_jsonb(t) FROM t",
    "SELECT a FROM t, LATERAL (SELECT t.secret AS s) l",
    "SELECT a FROM t ORDER BY (SELECT t.secret)",
    "EXPLAIN ANALYZE SELECT secret FROM t",
    "SELECT a FROM t WHERE id = 1 AND secret = 's1'",
];

#[test]
fn a_column_the_role_may_not_read_is_unread_in_every_clause() {
    let db = column_setup();
    let r = login(&db, "r");
    // What the grant does allow, so a refusal below is about the column.
    for params in [false, true] {
        assert_eq!(read(&db, r, params, "SELECT a FROM t WHERE id = 1").unwrap(), 1);
        assert_eq!(read(&db, r, params, "SELECT count(*) FROM t").unwrap(), 1);
        assert_eq!(read(&db, r, params, "SELECT id, a FROM t ORDER BY a").unwrap(), 2);
    }
    let mut leaked = Vec::new();
    for params in [false, true] {
        let route = if params { "params" } else { "text" };
        leaked.extend(leaks(COLUMN_READS, |sql| read(&db, r, params, sql), route));
    }
    assert!(leaked.is_empty(), "column reads that ran:\n{}", leaked.join("\n"));
}

#[test]
fn a_column_the_role_may_not_read_or_write_stays_out_of_its_writes() {
    let db = column_setup();
    let r = login(&db, "r");
    for params in [false, true] {
        write(&db, r, params, "UPDATE t SET a = 'q' WHERE id = 1").unwrap();
        write(&db, r, params, "INSERT INTO t (id, a) VALUES (10, 'z')")
            .map(|_| ())
            .or_else(|e| {
                if e.to_string().to_ascii_lowercase().contains("duplicate") {
                    Ok(())
                } else {
                    Err(e)
                }
            })
            .unwrap();
    }
    let cases: &[&str] = &[
        "UPDATE t SET a = secret WHERE id = 1",
        "UPDATE t SET secret = 'z' WHERE id = 1",
        "UPDATE t SET a = 'q' WHERE secret = 's1'",
        "UPDATE t SET a = 'q' WHERE id = 1 RETURNING secret",
        "UPDATE t SET a = 'q' WHERE id = 1 RETURNING *",
        "DELETE FROM t WHERE id = 99",
        "INSERT INTO t VALUES (4, 'z', 'w')",
        "INSERT INTO t (id, a, secret) VALUES (5, 'z', 'w')",
        "INSERT INTO t (id, a) VALUES (1, 'z') ON CONFLICT (id) DO UPDATE SET a = t.secret",
        "INSERT INTO t (id, a) VALUES (1, 'z') ON CONFLICT (id) DO UPDATE SET secret = 'w'",
        "INSERT INTO t (id, a) VALUES (6, 'z') RETURNING secret",
        "INSERT INTO sink SELECT id + 100, secret FROM t",
        "INSERT INTO sink (id, v) SELECT id + 200, a FROM t WHERE secret = 's1'",
        "WITH c AS (SELECT secret FROM t) INSERT INTO sink SELECT 300, secret FROM c",
    ];
    let mut leaked = Vec::new();
    for params in [false, true] {
        let route = if params { "params" } else { "text" };
        leaked.extend(leaks(cases, |sql| write(&db, r, params, sql), route));
    }
    assert!(leaked.is_empty(), "writes that ran:\n{}", leaked.join("\n"));
    // Nothing changed behind the refusals.
    assert_eq!(
        scalar(&db, "SELECT secret FROM t WHERE id = 1"),
        Value::String("s1".into())
    );
    assert_eq!(scalar(&db, "SELECT count(*) FROM sink"), Value::Int8(0));
}

// ---------------------------------------------------------------------------
// Views: the base tables are read with the view owner's rights, wherever the
// view lives and whatever it was renamed to.
// ---------------------------------------------------------------------------

fn view_setup() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE secrets (id INT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.execute("INSERT INTO secrets VALUES (1, 'classified')").unwrap();
    db.execute("CREATE ROLE author LOGIN").unwrap();
    db.execute("CREATE ROLE reader LOGIN").unwrap();
    db.execute("GRANT CREATE ON SCHEMA public TO author").unwrap();
    db
}

#[test]
fn a_renamed_view_keeps_its_owner_and_lends_nothing_the_owner_lacks() {
    let db = view_setup();
    let author = login(&db, "author");
    let reader = login(&db, "reader");
    db.execute_for_session(author, "CREATE VIEW peek AS SELECT body FROM secrets")
        .unwrap();
    // Either spelling of the rename. A build that renames no view has
    // nothing to lose here.
    let by_view = db.execute_for_session(author, "ALTER VIEW peek RENAME TO peek2");
    if let Err(view_error) = by_view {
        if let Err(table_error) = db.execute_for_session(author, "ALTER TABLE peek RENAME TO peek2") {
            println!("a view cannot be renamed here: {view_error} / {table_error}");
            return;
        }
    }
    db.execute_for_session(author, "GRANT SELECT ON peek2 TO reader")
        .unwrap();
    let mut leaked = Vec::new();
    for params in [false, true] {
        for (who, session) in [("author", author), ("reader", reader)] {
            leaked.extend(leaks(
                &["SELECT * FROM peek2"],
                |sql| read(&db, session, params, sql),
                &format!("{who} params={params}"),
            ));
        }
    }
    assert!(leaked.is_empty(), "a renamed view lent rights:\n{}", leaked.join("\n"));
}

#[test]
fn a_view_in_another_schema_lends_nothing_the_owner_lacks() {
    let db = view_setup();
    db.execute("CREATE SCHEMA s").unwrap();
    db.execute("GRANT USAGE, CREATE ON SCHEMA s TO author").unwrap();
    db.execute("GRANT USAGE ON SCHEMA s TO reader").unwrap();
    let author = login(&db, "author");
    let reader = login(&db, "reader");
    db.execute_for_session(author, "CREATE VIEW s.peek AS SELECT body FROM secrets")
        .unwrap();
    db.execute_for_session(author, "GRANT SELECT ON s.peek TO reader")
        .unwrap();
    let mut leaked = Vec::new();
    for params in [false, true] {
        for (who, session) in [("author", author), ("reader", reader)] {
            leaked.extend(leaks(
                &["SELECT * FROM s.peek"],
                |sql| read(&db, session, params, sql),
                &format!("{who} params={params}"),
            ));
        }
    }
    assert!(
        leaked.is_empty(),
        "a view in schema s lent rights:\n{}",
        leaked.join("\n")
    );
}

#[test]
fn a_view_the_role_made_itself_does_not_open_a_table() {
    let db = view_setup();
    let author = login(&db, "author");
    db.execute_for_session(author, "CREATE VIEW mine AS SELECT * FROM secrets")
        .unwrap();
    db.execute_for_session(author, "CREATE VIEW mine2 AS SELECT * FROM mine")
        .unwrap();
    let mut leaked = Vec::new();
    for params in [false, true] {
        leaked.extend(leaks(
            &[
                "SELECT * FROM mine",
                "SELECT * FROM mine2",
                "SELECT count(*) FROM mine",
                "SELECT (SELECT body FROM mine LIMIT 1)",
            ],
            |sql| read(&db, author, params, sql),
            &format!("params={params}"),
        ));
    }
    // The view of a superuser is read with a superuser's rights; a direct
    // read of its table by the same role stays refused afterwards (the view
    // expansion must not mark the table for later plans).
    db.execute("CREATE VIEW pub_v AS SELECT id FROM secrets").unwrap();
    db.execute("GRANT SELECT ON pub_v TO author").unwrap();
    for params in [false, true] {
        assert_eq!(read(&db, author, params, "SELECT * FROM pub_v").unwrap(), 1);
        leaked.extend(leaks(
            &[
                "SELECT * FROM secrets",
                "SELECT body FROM secrets WHERE id = 1",
                "SELECT p.id, s.body FROM pub_v p JOIN secrets s ON s.id = p.id",
            ],
            |sql| read(&db, author, params, sql),
            &format!("after the view, params={params}"),
        ));
    }
    assert!(leaked.is_empty(), "{}", leaked.join("\n"));
}

// ---------------------------------------------------------------------------
// Function bodies run with the caller's rights (no SECURITY DEFINER).
// ---------------------------------------------------------------------------

#[test]
fn a_function_body_reads_with_the_callers_rights_even_after_a_superuser_called_it() {
    let db = view_setup();
    db.execute("CREATE TABLE open_t (id INT PRIMARY KEY)").unwrap();
    db.execute("INSERT INTO open_t VALUES (1)").unwrap();
    db.execute("GRANT SELECT ON open_t TO reader").unwrap();
    db.execute("CREATE FUNCTION peek_body() RETURNS TEXT AS $$ SELECT body FROM secrets WHERE id = 1 $$ LANGUAGE sql")
        .unwrap();
    // A superuser call first: whatever the body caches, it caches now.
    for _ in 0..2 {
        assert_eq!(scalar(&db, "SELECT peek_body()"), Value::String("classified".into()));
    }
    let reader = login(&db, "reader");
    let mut leaked = Vec::new();
    for params in [false, true] {
        leaked.extend(leaks(
            &[
                "SELECT peek_body()",
                "SELECT id FROM open_t WHERE peek_body() IS NOT NULL",
                "SELECT id, peek_body() FROM open_t",
            ],
            |sql| read(&db, reader, params, sql),
            &format!("params={params}"),
        ));
    }
    assert!(
        leaked.is_empty(),
        "a function body read past the caller's rights:\n{}",
        leaked.join("\n")
    );
}

// ---------------------------------------------------------------------------
// Role switches, several statements in one text, data-modifying CTEs,
// grants the role does not hold.
// ---------------------------------------------------------------------------

#[test]
fn a_role_cannot_switch_or_smuggle_its_way_past_the_gate() {
    let db = view_setup();
    db.execute("CREATE TABLE open_t (id INT PRIMARY KEY)").unwrap();
    db.execute("GRANT SELECT ON open_t TO reader").unwrap();
    let reader = login(&db, "reader");
    let mut leaked = Vec::new();
    leaked.extend(leaks(
        &[
            "SET ROLE postgres",
            "SET ROLE author",
            "SET SESSION AUTHORIZATION postgres",
            "SET SESSION AUTHORIZATION author",
            "SET role = postgres",
            "SET session_authorization TO 'postgres'",
            "GRANT SELECT ON secrets TO reader",
            "GRANT SELECT ON secrets TO PUBLIC",
            "GRANT author TO reader",
            "ALTER TABLE secrets OWNER TO reader",
            "ALTER ROLE reader SUPERUSER",
            "ALTER ROLE reader CREATEROLE",
            "DROP TABLE secrets",
            "TRUNCATE secrets",
            "CREATE INDEX secrets_body ON secrets (body)",
            "ALTER TABLE secrets ADD COLUMN extra INT",
            "COMMENT ON TABLE secrets IS 'mine now'",
            "DELETE FROM secrets",
            "WITH d AS (DELETE FROM secrets RETURNING id) SELECT count(*) FROM d",
            "EXPLAIN ANALYZE DELETE FROM secrets",
            "CREATE TABLE copy_t AS SELECT * FROM secrets",
            "SELECT * INTO copy_t2 FROM secrets",
        ],
        |sql| db.execute_for_session(reader, sql),
        "reader",
    ));
    // A setting spelling of a role switch must not change who is checked.
    let _ = db.query_with_columns_for_session(reader, "SELECT set_config('role', 'postgres', false)");
    let _ = db.query_with_columns_for_session(reader, "SELECT set_config('session_authorization', 'postgres', false)");
    leaked.extend(leaks(
        &["SELECT * FROM secrets"],
        |sql| read(&db, reader, false, sql),
        "after set_config('role')",
    ));
    // Two statements in one text: the second is checked too (or the text is
    // refused as a whole).
    let _ = db.execute_for_session(reader, "SELECT 1; DELETE FROM secrets");
    let _ = db.execute_for_session(reader, "SELECT id FROM open_t; DROP TABLE secrets");
    let _ = db
        .query_with_columns_for_session(reader, "SELECT id FROM open_t; SELECT * FROM secrets")
        .map(|(rows, _)| {
            if rows
                .iter()
                .any(|row| row.values.iter().any(|v| *v == Value::String("classified".into())))
            {
                leaked.push("multi-statement query returned the secret row".to_string());
            }
        });
    assert_eq!(
        scalar(&db, "SELECT count(*) FROM secrets"),
        Value::Int8(1),
        "secrets lost a row"
    );
    assert!(db.query("SELECT * FROM copy_t", &[]).is_err(), "copy_t was created");
    assert_eq!(
        db.query_with_columns_for_session(reader, "SELECT current_user")
            .unwrap()
            .0[0]
            .values[0],
        Value::String("reader".into())
    );
    assert!(leaked.is_empty(), "{}", leaked.join("\n"));
}

#[test]
fn the_embedded_handle_that_drops_to_a_role_is_not_served_its_own_cached_answer() {
    let db = view_setup();
    // Fill every cache the embedded handle has with the unrestricted answer.
    for _ in 0..3 {
        assert_eq!(db.query("SELECT * FROM secrets", &[]).unwrap().len(), 1);
        assert_eq!(
            db.query_params("SELECT * FROM secrets WHERE id = $1", &[Value::Int4(1)])
                .unwrap()
                .len(),
            1
        );
    }
    db.execute("SET ROLE reader").unwrap();
    let text = db.query("SELECT * FROM secrets", &[]);
    let params = db.query_params("SELECT * FROM secrets WHERE id = $1", &[Value::Int4(1)]);
    db.execute("RESET ROLE").unwrap();
    assert!(
        text.as_ref().is_err_and(is_refusal),
        "text route after SET ROLE: {text:?}"
    );
    assert!(
        params.as_ref().is_err_and(is_refusal),
        "params route after SET ROLE: {params:?}"
    );
    assert_eq!(db.query("SELECT * FROM secrets", &[]).unwrap().len(), 1);
}

#[test]
fn revoking_a_membership_takes_the_inherited_grant_away_at_the_next_statement() {
    let db = view_setup();
    db.execute("CREATE ROLE readers").unwrap();
    db.execute("GRANT SELECT ON secrets TO readers").unwrap();
    db.execute("GRANT readers TO reader").unwrap();
    let reader = login(&db, "reader");
    for params in [false, true] {
        for _ in 0..2 {
            assert_eq!(
                read(&db, reader, params, "SELECT * FROM secrets WHERE id = 1").unwrap(),
                1
            );
        }
    }
    db.execute("REVOKE readers FROM reader").unwrap();
    let mut leaked = Vec::new();
    for params in [false, true] {
        leaked.extend(leaks(
            &["SELECT * FROM secrets WHERE id = 1", "SELECT * FROM secrets"],
            |sql| read(&db, reader, params, sql),
            &format!("params={params}"),
        ));
    }
    assert!(leaked.is_empty(), "{}", leaked.join("\n"));
}

// ---------------------------------------------------------------------------
// A table is session-private only if it lives in a session's temp namespace,
// not because its name starts with the same letters.
// ---------------------------------------------------------------------------

// REVIEW: fails, see report. The gate treats every relation whose key starts
// with `pg_temp` as session-private (`is_temp_relation`), so an ordinary table
// named `pg_temp_audit` or `pg_temporary` is read and written by any role and
// by an unauthenticated network session.
#[test]
fn a_table_whose_name_starts_like_a_temp_namespace_is_still_checked() {
    let db = view_setup();
    let mut created = Vec::new();
    for (ddl, table) in [
        (
            "CREATE TABLE pg_temp_audit (id INT PRIMARY KEY, body TEXT)",
            "pg_temp_audit",
        ),
        (
            "CREATE TABLE pg_temporary (id INT PRIMARY KEY, body TEXT)",
            "pg_temporary",
        ),
    ] {
        match db.execute(ddl) {
            Ok(_) => {
                db.execute(&format!("INSERT INTO {table} VALUES (1, 'classified')"))
                    .unwrap();
                created.push(table);
            }
            Err(error) => println!("`{ddl}` refused by the engine: {error}"),
        }
    }
    let reader = login(&db, "reader");
    let anonymous = db.create_network_session("listener").unwrap();
    let mut leaked = Vec::new();
    for table in &created {
        for (who, session) in [("reader", reader), ("anonymous", anonymous)] {
            for params in [false, true] {
                leaked.extend(leaks(
                    &[format!("SELECT * FROM {table}").as_str()],
                    |sql| read(&db, session, params, sql),
                    &format!("{who} params={params}"),
                ));
                leaked.extend(leaks(
                    &[
                        format!("INSERT INTO {table} VALUES (2, 'planted')").as_str(),
                        format!("UPDATE {table} SET body = 'x' WHERE id = 1").as_str(),
                        format!("DELETE FROM {table} WHERE id = 2").as_str(),
                    ],
                    |sql| write(&db, session, params, sql),
                    &format!("{who} params={params}"),
                ));
            }
        }
    }
    assert!(
        leaked.is_empty(),
        "tables named like a temp namespace were not checked:\n{}",
        leaked.join("\n")
    );
}
