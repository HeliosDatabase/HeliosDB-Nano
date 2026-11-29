//! Review cases for the DDL forms: generated columns, ALTER COLUMN, and the
//! constraints added over a transaction's inserted rows, on the inputs the
//! package's own suites do not use.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod ddl_forms_support;
use ddl_forms_support::*;
use heliosdb_nano::Value;
use std::time::Duration;

fn int(v: i32) -> Value {
    Value::Int4(v)
}

fn temp_dir() -> tempfile::TempDir {
    let home = std::env::var("HOME").unwrap();
    tempfile::Builder::new()
        .prefix("review-ddl-forms-")
        .tempdir_in(home)
        .unwrap()
}

// ---------------------------------------------------------------------------
// Generated columns
// ---------------------------------------------------------------------------

/// The fast INSERT / UPDATE paths keep a per-table spec. Warmed before the
/// column is added, they must not write a row without computing it afterwards.
#[test]
fn review_generated_column_added_after_the_fast_paths_were_warmed() {
    let db = setup(&["CREATE TABLE g (id INT PRIMARY KEY, a INT, b INT)"]);
    db.execute("INSERT INTO g (id, a, b) VALUES (1, 1, 1)").unwrap();
    db.execute("INSERT INTO g (id, a, b) VALUES (2, 2, 2)").unwrap();
    db.execute_params(
        "INSERT INTO g (id, a, b) VALUES ($1, $2, $3)",
        &[int(3), int(3), int(3)],
    )
    .unwrap();
    db.execute("UPDATE g SET a = 10 WHERE id = 1").unwrap();
    db.execute_params("UPDATE g SET a = $1 WHERE id = $2", &[int(20), int(2)])
        .unwrap();

    db.execute("ALTER TABLE g ADD COLUMN s INT GENERATED ALWAYS AS (a + b) STORED")
        .unwrap();
    assert_eq!(
        text_rows(&db, "SELECT id, a, b, s FROM g ORDER BY id"),
        vec![
            vec!["1", "10", "1", "11"],
            vec!["2", "20", "2", "22"],
            vec!["3", "3", "3", "6"]
        ]
    );

    db.execute("INSERT INTO g (id, a, b) VALUES (4, 4, 4)").unwrap();
    db.execute_params(
        "INSERT INTO g (id, a, b) VALUES ($1, $2, $3)",
        &[int(5), int(5), int(5)],
    )
    .unwrap();
    db.execute("UPDATE g SET a = 100 WHERE id = 1").unwrap();
    db.execute_params("UPDATE g SET a = $1 WHERE id = $2", &[int(200), int(2)])
        .unwrap();
    db.execute("UPDATE g SET b = b + 1 WHERE id = 3").unwrap();
    assert_eq!(
        text_rows(&db, "SELECT id, a, b, s FROM g ORDER BY id"),
        vec![
            vec!["1", "100", "1", "101"],
            vec!["2", "200", "2", "202"],
            vec!["3", "3", "4", "7"],
            vec!["4", "4", "4", "8"],
            vec!["5", "5", "5", "10"]
        ]
    );
}

/// A correlated subquery assigns a source column, and the subquery's table has
/// a column of the same name as the other column the generated column reads:
/// the generated value is computed from the target row's column, never the
/// subquery table's. (`UPDATE … FROM` itself is not supported by the planner at
/// the base commit, with or without a generated column.)
#[test]
fn review_generated_column_under_a_correlated_subquery_with_a_same_named_column() {
    for family in FAMILIES {
        let db = setup(&[
            "CREATE TABLE tgt (id INT PRIMARY KEY, a INT, b INT, s INT GENERATED ALWAYS AS (a + b) STORED)",
            "CREATE TABLE src (id INT PRIMARY KEY, v INT, b INT)",
            "INSERT INTO tgt (id, a, b) VALUES (1, 1, 10), (2, 2, 20)",
            "INSERT INTO src VALUES (1, 100, 1000), (2, 200, 2000)",
        ]);
        ok(
            &db,
            family,
            "UPDATE tgt SET a = (SELECT src.v FROM src WHERE src.id = tgt.id)",
        );
        assert_eq!(
            text_rows(&db, "SELECT id, a, b, s FROM tgt ORDER BY id"),
            vec![vec!["1", "100", "10", "110"], vec!["2", "200", "20", "220"]],
            "{family:?}"
        );
    }
}

/// A source column left out takes its default, a source column given a scalar
/// subquery, and RETURNING shows the value that is stored.
#[test]
fn review_generated_column_defaults_subqueries_and_returning() {
    for family in FAMILIES {
        let db = setup(&[
            "CREATE TABLE r (id INT PRIMARY KEY, a INT, b INT DEFAULT 10, s INT GENERATED ALWAYS AS (a * b) STORED)",
            "CREATE TABLE k (n INT)",
            "INSERT INTO k VALUES (3), (7)",
        ]);
        ok(&db, family, "INSERT INTO r (id, a) VALUES (1, 2)");
        ok(&db, family, "INSERT INTO r (id, a, b) VALUES (2, 2, DEFAULT)");
        ok(&db, family, "UPDATE r SET b = (SELECT max(n) FROM k) WHERE id = 2");
        assert_eq!(
            text_rows(&db, "SELECT id, a, b, s FROM r ORDER BY id"),
            vec![vec!["1", "2", "10", "20"], vec!["2", "2", "7", "14"]],
            "{family:?}"
        );
        let returning = |sql: &str| match family {
            Family::Text => db.execute_returning(sql).unwrap().1,
            Family::Params => db.execute_params_returning(sql, &[]).unwrap().1,
        };
        let returned = returning("INSERT INTO r (id, a, b) VALUES (3, 4, 5) RETURNING s");
        assert_eq!(returned.len(), 1);
        assert_eq!(text(&returned[0].values[0]), "20", "{family:?}");
        let returned = returning("UPDATE r SET a = 6 WHERE id = 3 RETURNING s");
        assert_eq!(text(&returned[0].values[0]), "30", "{family:?}");
        // Through an index on the generated column.
        ok(&db, family, "CREATE INDEX r_s_idx ON r (s)");
        ok(&db, family, "UPDATE r SET a = 9 WHERE id = 1");
        assert_eq!(text_rows(&db, "SELECT id FROM r WHERE s = 90"), vec![vec!["1"]]);
        assert!(text_rows(&db, "SELECT id FROM r WHERE s = 20").is_empty());
    }
}

// ---------------------------------------------------------------------------
// ALTER COLUMN
// ---------------------------------------------------------------------------

/// Rows older than an `ADD COLUMN` read its missing value. `SET DEFAULT` and
/// `DROP DEFAULT` change what later inserts get, never what those rows hold.
#[test]
fn review_set_and_drop_default_leave_rows_older_than_the_column() {
    for family in FAMILIES {
        let db = setup(&[
            "CREATE TABLE o (id INT PRIMARY KEY)",
            "INSERT INTO o VALUES (1), (2)",
            "ALTER TABLE o ADD COLUMN c INT DEFAULT 5",
            "ALTER TABLE o ADD COLUMN d INT",
        ]);
        ok(&db, family, "ALTER TABLE o ALTER COLUMN c SET DEFAULT 7");
        ok(&db, family, "ALTER TABLE o ALTER COLUMN d SET DEFAULT 9");
        ok(&db, family, "INSERT INTO o (id) VALUES (3)");
        assert_eq!(
            text_rows(&db, "SELECT id, c, d FROM o ORDER BY id"),
            vec![vec!["1", "5", "NULL"], vec!["2", "5", "NULL"], vec!["3", "7", "9"]],
            "{family:?}"
        );
        ok(&db, family, "ALTER TABLE o ALTER COLUMN c DROP DEFAULT");
        ok(&db, family, "INSERT INTO o (id) VALUES (4)");
        assert_eq!(
            text_rows(&db, "SELECT id, c FROM o ORDER BY id"),
            vec![vec!["1", "5"], vec!["2", "5"], vec!["3", "7"], vec!["4", "NULL"]],
            "{family:?}"
        );
        // A NULL that exists only as the missing value of an older row.
        let message = refused(&db, family, "ALTER TABLE o ALTER COLUMN d SET NOT NULL");
        assert!(message.contains('d'), "{family:?}: {message}");
        ok(&db, family, "INSERT INTO o (id, d) VALUES (5, NULL)");
    }
}

/// The literal and bound-parameter INSERT fast paths, warmed before the default
/// changes, take the new default.
#[test]
fn review_set_default_after_the_fast_insert_paths_were_warmed() {
    let db = setup(&["CREATE TABLE f (id INT PRIMARY KEY, name TEXT, qty INT)"]);
    db.execute("INSERT INTO f (id, name) VALUES (1, 'a')").unwrap();
    db.execute_params(
        "INSERT INTO f (id, name) VALUES ($1, $2)",
        &[int(2), Value::String("b".into())],
    )
    .unwrap();
    db.execute("ALTER TABLE f ALTER COLUMN qty SET DEFAULT 42").unwrap();
    db.execute("INSERT INTO f (id, name) VALUES (3, 'c')").unwrap();
    db.execute_params(
        "INSERT INTO f (id, name) VALUES ($1, $2)",
        &[int(4), Value::String("d".into())],
    )
    .unwrap();
    db.execute("ALTER TABLE f ALTER COLUMN qty SET NOT NULL").unwrap_err();
    db.execute("ALTER TABLE f ALTER COLUMN qty DROP DEFAULT").unwrap();
    db.execute("INSERT INTO f (id, name) VALUES (5, 'e')").unwrap();
    assert_eq!(
        text_rows(&db, "SELECT id, qty FROM f ORDER BY id"),
        vec![
            vec!["1", "NULL"],
            vec!["2", "NULL"],
            vec!["3", "42"],
            vec!["4", "42"],
            vec!["5", "NULL"]
        ]
    );
}

/// A primary key changed from INT to TEXT: lookups by the new type, ORDER BY in
/// the new type's order, duplicates refused; and after a restart.
#[test]
fn review_type_change_of_a_primary_key_and_an_index_survives_a_restart() {
    let dir = temp_dir();
    {
        let db = open(dir.path());
        db.execute("CREATE TABLE k (id INT PRIMARY KEY, v TEXT)").unwrap();
        db.execute("CREATE INDEX k_v_idx ON k (v)").unwrap();
        db.execute("INSERT INTO k VALUES (2, '20'), (10, '9'), (1, '100')")
            .unwrap();
        db.execute("ALTER TABLE k ALTER COLUMN id TYPE TEXT").unwrap();
        db.execute_params("ALTER TABLE k ALTER COLUMN v TYPE INT", &[]).unwrap();
        assert_eq!(text_rows(&db, "SELECT v FROM k WHERE id = '10'"), vec![vec!["9"]]);
        assert_eq!(text_rows(&db, "SELECT id FROM k WHERE v = 100"), vec![vec!["1"]]);
        assert_eq!(
            text_rows(&db, "SELECT id FROM k ORDER BY id"),
            vec![vec!["1"], vec!["10"], vec!["2"]]
        );
        assert_eq!(
            text_rows(&db, "SELECT v FROM k ORDER BY v"),
            vec![vec!["9"], vec!["20"], vec!["100"]]
        );
        let message = db.execute("INSERT INTO k VALUES ('2', 5)").unwrap_err().to_string();
        assert!(
            message.to_lowercase().contains("duplicate") || message.to_lowercase().contains("unique"),
            "{message}"
        );
        db.close().unwrap();
    }
    let db = open(dir.path());
    assert_eq!(text_rows(&db, "SELECT v FROM k WHERE id = '2'"), vec![vec!["20"]]);
    assert_eq!(text_rows(&db, "SELECT id FROM k WHERE v = 9"), vec![vec!["10"]]);
    let message = db.execute("INSERT INTO k VALUES ('10', 1)").unwrap_err().to_string();
    assert!(
        message.to_lowercase().contains("duplicate") || message.to_lowercase().contains("unique"),
        "{message}"
    );
}

/// A row another connection inserted and has not committed when the type change
/// starts: the change must either convert it, refuse, or make the commit fail.
/// It must never leave a value of the old type in the column.
#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn review_type_change_against_another_connections_uncommitted_insert() {
    let server = serve(setup(&[
        "CREATE TABLE w (id INT PRIMARY KEY, v TEXT)",
        "INSERT INTO w VALUES (1, '1')",
    ]))
    .await;
    let (writer, writer_task) = connect(&server).await;
    let (ddl, ddl_task) = connect(&server).await;
    wire_ok(&writer, "BEGIN").await;
    wire_ok(&writer, "INSERT INTO w VALUES (2, 'two')").await;
    let change = tokio::spawn(async move {
        let result = ddl.simple_query("ALTER TABLE w ALTER COLUMN v TYPE INT").await;
        (ddl, result.map(|_| ()))
    });
    tokio::time::sleep(Duration::from_millis(800)).await;
    let commit = writer.simple_query("COMMIT").await;
    let (ddl, changed) = change.await.unwrap();
    let rows = wire_rows(&ddl, "SELECT id, v FROM w ORDER BY id").await;
    match (changed.is_ok(), commit.is_ok()) {
        (true, true) => panic!("both the type change and the commit of 'two' succeeded: {rows:?}"),
        (true, false) => assert_eq!(rows, vec![vec!["1", "1"]]),
        (false, _) => {
            // The column stays TEXT and holds what was committed.
            let types = wire_rows(
                &ddl,
                "SELECT data_type FROM information_schema.columns WHERE table_name = 'w' AND column_name = 'v'",
            )
            .await;
            assert_ne!(types, vec![vec!["Int4"]], "{rows:?}");
        }
    }
    writer_task.abort();
    ddl_task.abort();
}

/// Table-level ALTER TABLE forms with no support: 0A000, never a syntax error
/// with a debug rendering, never XX000 (brief item 1, last paragraph).
// REVIEW: fails, see report (CLUSTER ON, SET WITHOUT CLUSTER, SET (…), REPLICA
// IDENTITY and SET LOGGED answer 42601 from the parser, not 0A000).
#[tokio::test]
async fn review_unsupported_alter_table_forms_answer_0a000_over_the_wire() {
    let server = serve(setup(&[
        "CREATE TABLE u (id INT PRIMARY KEY, v TEXT)",
        "CREATE INDEX u_v_idx ON u (v)",
    ]))
    .await;
    let (client, task) = connect(&server).await;
    let mut wrong = Vec::new();
    for statement in [
        "ALTER TABLE u ALTER COLUMN v SET COMPRESSION lz4",
        "ALTER TABLE u ALTER COLUMN v RESET (n_distinct)",
        "ALTER TABLE u ALTER COLUMN id RESTART WITH 5",
        "ALTER TABLE u CLUSTER ON u_v_idx",
        "ALTER TABLE u SET WITHOUT CLUSTER",
        "ALTER TABLE u SET (fillfactor = 70)",
        "ALTER TABLE u REPLICA IDENTITY FULL",
        "ALTER TABLE u SET LOGGED",
    ] {
        match client.simple_query(statement).await {
            Ok(_) => {}
            Err(e) => {
                let code = sqlstate(&e);
                let message = e.as_db_error().map(|d| d.message().to_string()).unwrap_or_default();
                if code != "0A000" || message.contains('{') {
                    wrong.push(format!("{statement}: {code} {message}"));
                }
            }
        }
    }
    assert!(wrong.is_empty(), "forms not answered with 0A000:\n{}", wrong.join("\n"));
    task.abort();
}

// ---------------------------------------------------------------------------
// Constraints over a transaction's inserted rows
// ---------------------------------------------------------------------------

/// A UNIQUE constraint added over inserted rows: after ROLLBACK the rolled-back
/// keys are free again; after COMMIT they are taken.
#[test]
fn review_unique_over_inserted_rows_then_rollback_or_commit() {
    for family in FAMILIES {
        let db = setup(&[
            "CREATE TABLE q (id INT PRIMARY KEY, v INT)",
            "INSERT INTO q VALUES (1, 1)",
        ]);
        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO q VALUES (2, 2), (3, 3)");
        ok(&db, family, "ALTER TABLE q ADD CONSTRAINT q_v_key UNIQUE (v)");
        let message = refused(&db, family, "INSERT INTO q VALUES (4, 2)");
        assert!(
            message.to_lowercase().contains("unique") || message.contains("uplicate"),
            "{message}"
        );
        let _ = run(&db, family, "ROLLBACK");
        // The constraint stays (DDL is not transactional); the keys 2 and 3 went.
        ok(&db, family, "INSERT INTO q VALUES (2, 2)");
        ok(&db, family, "INSERT INTO q VALUES (3, 3)");
        assert_eq!(text_rows(&db, "SELECT id FROM q WHERE v = 3"), vec![vec!["3"]]);
        let message = refused(&db, family, "INSERT INTO q VALUES (9, 1)");
        assert!(
            message.to_lowercase().contains("unique") || message.contains("uplicate"),
            "{message}"
        );

        ok(&db, family, "BEGIN");
        ok(&db, family, "INSERT INTO q VALUES (5, 5)");
        ok(&db, family, "ALTER TABLE q ADD CONSTRAINT q_v_chk CHECK (v > 0)");
        ok(&db, family, "COMMIT");
        let message = refused(&db, family, "INSERT INTO q VALUES (6, 5)");
        assert!(
            message.to_lowercase().contains("unique") || message.contains("uplicate"),
            "{message}"
        );
        refused(&db, family, "INSERT INTO q VALUES (7, -1)");
        assert_eq!(text_rows(&db, "SELECT count(*) FROM q"), vec![vec!["4"]]);
    }
}

// ---------------------------------------------------------------------------
// ON DELETE SET DEFAULT
// ---------------------------------------------------------------------------

/// The action on each DELETE route: bound parameters, several parents in one
/// statement, RETURNING, and an explicit transaction.
#[test]
fn review_on_delete_set_default_on_every_delete_route() {
    let fixture: &[&str] = &[
        "CREATE TABLE team (id INT PRIMARY KEY, name TEXT)",
        "INSERT INTO team VALUES (0, 'none'), (1, 'red'), (2, 'blue'), (3, 'green')",
        "CREATE TABLE player (id INT PRIMARY KEY, team_id INT DEFAULT 0 \
         REFERENCES team(id) ON DELETE SET DEFAULT)",
        "INSERT INTO player VALUES (10, 1), (11, 2), (12, 3)",
    ];
    let players = "SELECT id, team_id FROM player ORDER BY id";

    let db = setup(fixture);
    db.execute_params("DELETE FROM team WHERE id = $1", &[int(1)]).unwrap();
    assert_eq!(
        text_rows(&db, players),
        vec![vec!["10", "0"], vec!["11", "2"], vec!["12", "3"]]
    );
    db.execute_params("DELETE FROM team WHERE id IN ($1, $2)", &[int(2), int(3)])
        .unwrap();
    assert_eq!(
        text_rows(&db, players),
        vec![vec!["10", "0"], vec!["11", "0"], vec!["12", "0"]]
    );

    for family in FAMILIES {
        let db = setup(fixture);
        let returned = match family {
            Family::Text => {
                db.execute_returning("DELETE FROM team WHERE id = 1 RETURNING name")
                    .unwrap()
                    .1
            }
            Family::Params => {
                db.execute_params_returning("DELETE FROM team WHERE id = $1 RETURNING name", &[int(1)])
                    .unwrap()
                    .1
            }
        };
        assert_eq!(returned.len(), 1, "{family:?}");
        ok(&db, family, "BEGIN");
        ok(&db, family, "DELETE FROM team WHERE id = 2");
        ok(&db, family, "COMMIT");
        ok(&db, family, "DELETE FROM team WHERE id >= 3");
        assert_eq!(
            text_rows(&db, players),
            vec![vec!["10", "0"], vec!["11", "0"], vec!["12", "0"]],
            "{family:?}"
        );
    }
}
