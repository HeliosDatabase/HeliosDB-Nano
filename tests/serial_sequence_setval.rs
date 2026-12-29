//! `setval()` moves the generator of a SERIAL column (GitHub #51).
//!
//! A table migrated with its ids needs its sequence moved past them:
//! `SELECT setval(pg_get_serial_sequence('jobs', 'id'), (SELECT MAX(id) FROM jobs))`.
//! The name `pg_get_serial_sequence` returns had nothing behind it: `setval`
//! created a sequence of that literal name, answered with its argument, and
//! the column went on generating from where it was.
//!
//! And which columns are numbered at all: a SERIAL or IDENTITY column that was
//! not the one key column of its table got NULL, or an invented value as a part
//! of a composite key. The expected values are PostgreSQL 18.4's.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::{EmbeddedDatabase, Value};

fn int(value: &Value) -> i64 {
    match value {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("not an integer: {other:?}"),
    }
}

fn scalar(db: &EmbeddedDatabase, sql: &str) -> i64 {
    let rows = db.query(sql, &[]).unwrap_or_else(|error| panic!("{sql}: {error}"));
    int(&rows[0].values[0])
}

fn insert(db: &EmbeddedDatabase, data: &str) -> i64 {
    let (_, rows) = db
        .execute_returning(&format!("INSERT INTO jobs (data) VALUES ('{data}') RETURNING id"))
        .unwrap_or_else(|error| panic!("insert {data}: {error}"));
    int(&rows[0].values[0])
}

fn jobs(db: &EmbeddedDatabase) {
    db.execute("CREATE TABLE jobs (id BIGSERIAL PRIMARY KEY, data TEXT)")
        .unwrap();
}

#[test]
fn setval_moves_the_generator_under_every_spelling_of_the_name() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    jobs(&db);
    assert_eq!(insert(&db, "a"), 1);
    assert_eq!(scalar(&db, "SELECT setval('public.jobs_id_seq', 9)"), 9);
    assert_eq!(insert(&db, "b"), 10);
    assert_eq!(scalar(&db, "SELECT setval('jobs_id_seq', 30)"), 30);
    assert_eq!(insert(&db, "c"), 31);
    assert_eq!(
        scalar(&db, "SELECT setval(pg_get_serial_sequence('jobs', 'id'), 50)"),
        50
    );
    assert_eq!(insert(&db, "d"), 51);
    // `is_called = false`: the value itself is the next one.
    assert_eq!(scalar(&db, "SELECT setval('jobs_id_seq', 70, false)"), 70);
    assert_eq!(insert(&db, "e"), 70);
    // nextval on the same name takes the key the next row would have had.
    assert_eq!(scalar(&db, "SELECT nextval('jobs_id_seq')"), 71);
    assert_eq!(insert(&db, "f"), 72);
}

#[test]
fn the_idiom_after_a_migration_with_explicit_ids() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE events (seq BIGSERIAL PRIMARY KEY, note TEXT)")
        .unwrap();
    jobs(&db);
    db.execute("INSERT INTO jobs (id, data) VALUES (5, 'a'), (900, 'b')")
        .unwrap();
    assert_eq!(
        scalar(
            &db,
            "SELECT setval(pg_get_serial_sequence('jobs', 'id'), (SELECT MAX(id) FROM jobs))"
        ),
        900
    );
    assert_eq!(insert(&db, "c"), 901);
    // Another table's generator was not touched.
    db.execute("INSERT INTO events (note) VALUES ('x')").unwrap();
    assert_eq!(scalar(&db, "SELECT seq FROM events"), 1);
}

#[test]
fn the_generator_never_moves_below_a_key_it_may_have_given() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    jobs(&db);
    assert_eq!(scalar(&db, "SELECT setval('jobs_id_seq', 40)"), 40);
    assert_eq!(insert(&db, "a"), 41);
    // Asked to go back: no key can repeat.
    assert_eq!(scalar(&db, "SELECT setval('jobs_id_seq', 3)"), 3);
    assert_eq!(insert(&db, "b"), 42);
    assert!(db.query("SELECT setval('jobs_id_seq', 0)", &[]).is_err());
    assert!(db.query("SELECT setval('jobs_id_seq', -5)", &[]).is_err());
}

#[test]
fn the_position_survives_a_restart() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        jobs(&db);
        assert_eq!(scalar(&db, "SELECT setval('public.jobs_id_seq', 500)"), 500);
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(insert(&db, "after restart"), 501);
}

#[test]
fn a_sequence_of_its_own_is_what_it_was_and_answers_to_its_schema_too() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE SEQUENCE ticket_no_seq").unwrap();
    db.execute("CREATE TABLE tickets (id BIGINT PRIMARY KEY DEFAULT nextval('ticket_no_seq'), v TEXT)")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT setval('ticket_no_seq', 100)"), 100);
    db.execute("INSERT INTO tickets (v) VALUES ('a')").unwrap();
    assert_eq!(scalar(&db, "SELECT MAX(id) FROM tickets"), 101);
    // `public.ticket_no_seq` is the same sequence, not a new one.
    assert_eq!(scalar(&db, "SELECT setval('public.ticket_no_seq', 200)"), 200);
    db.execute("INSERT INTO tickets (v) VALUES ('b')").unwrap();
    assert_eq!(scalar(&db, "SELECT MAX(id) FROM tickets"), 201);
    assert_eq!(scalar(&db, "SELECT nextval('public.ticket_no_seq')"), 202);
    assert_eq!(scalar(&db, "SELECT nextval('ticket_no_seq')"), 203);
}

#[test]
fn a_table_made_after_the_name_was_first_used_takes_the_name_over() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    // No such table yet: strict PG 18 semantics reject unknown nextval with 42P01
    // (and resolve_target still caches the miss until CREATE TABLE bumps generation).
    let err = db.query("SELECT nextval('later_id_seq')", &[]).unwrap_err();
    assert!(
        err.to_string().contains("relation \"later_id_seq\" does not exist"),
        "expected missing sequence error before table creation, got: {err}"
    );
    db.execute("CREATE TABLE later (id SERIAL PRIMARY KEY, v TEXT)")
        .unwrap();
    assert_eq!(scalar(&db, "SELECT setval('later_id_seq', 20)"), 20);
    db.execute("INSERT INTO later (v) VALUES ('a')").unwrap();
    assert_eq!(scalar(&db, "SELECT id FROM later"), 21);
}

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|error| panic!("{sql}: {error}"))
        .iter()
        .map(|row| int(&row.values[0]))
        .collect()
}

fn run(db: &EmbeddedDatabase, sql: &str) {
    db.execute(sql).unwrap_or_else(|error| panic!("{sql}: {error}"));
}

/// What `sql` is refused with, through both ways a statement runs.
fn refusals(db: &EmbeddedDatabase, sql: &str) -> [String; 2] {
    [
        db.execute(sql).expect_err(sql).to_string(),
        db.execute_params(sql, &[]).expect_err(sql).to_string(),
    ]
}

fn refused(db: &EmbeddedDatabase, sql: &str, expected: &str) {
    for error in refusals(db, sql) {
        assert!(error.contains(expected), "{sql}: {error}");
    }
}

/// `column` may not be NULL.
fn refused_null(db: &EmbeddedDatabase, sql: &str, column: &str) {
    for error in refusals(db, sql) {
        assert!(
            error.to_lowercase().contains("null constraint") || error.contains("violates not-null constraint"),
            "{sql}: {error}"
        );
        assert!(
            error.contains(&format!("\"{column}\"")) || error.contains(&format!("'{column}'")),
            "{sql}: {error}"
        );
    }
}

#[test]
fn every_insert_numbers_a_serial_column_that_is_no_key() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(
        &db,
        "CREATE TABLE s (k TEXT PRIMARY KEY DEFAULT 'none', n SERIAL, b BIGSERIAL, c SMALLSERIAL)",
    );
    run(&db, "INSERT INTO s (k) VALUES ('one')");
    run(&db, "INSERT INTO s (k) VALUES ('two'), ('three')");
    run(&db, "INSERT INTO s (k, n) VALUES ('four', DEFAULT)");
    run(&db, "INSERT INTO s (k) SELECT k || '+' FROM s WHERE k = 'four'");
    db.execute_params("INSERT INTO s (k) VALUES ($1)", &[Value::String("six".into())])
        .unwrap();
    db.execute_params("INSERT INTO s (k) VALUES ($1)", &[Value::String("seven".into())])
        .unwrap();
    run(&db, "INSERT INTO s DEFAULT VALUES");
    run(&db, "BEGIN");
    run(&db, "INSERT INTO s (k) VALUES ('nine')");
    run(&db, "COMMIT");
    let (_, rows) = db
        .execute_returning("INSERT INTO s (k) VALUES ('ten') RETURNING n")
        .unwrap();
    assert_eq!(int(&rows[0].values[0]), 10);
    run(
        &db,
        "INSERT INTO s (k) VALUES ('eleven') ON CONFLICT (k) DO UPDATE SET n = 0",
    );
    let numbers: Vec<i64> = (1..=11).collect();
    for column in ["n", "b", "c"] {
        assert_eq!(
            ints(&db, &format!("SELECT {column} FROM s ORDER BY b")),
            numbers,
            "{column}"
        );
    }
    assert_eq!(scalar(&db, "SELECT n FROM s WHERE k = 'four+'"), 5);
    // The sequence answers under the name PostgreSQL gives it.
    let name = db.query("SELECT pg_get_serial_sequence('s', 'n')", &[]).unwrap();
    assert_eq!(name[0].values[0], Value::String("public.s_n_seq".into()));
    assert_eq!(scalar(&db, "SELECT setval('s_n_seq', 100)"), 100);
    run(&db, "INSERT INTO s (k) VALUES ('after')");
    assert_eq!(scalar(&db, "SELECT n FROM s WHERE k = 'after'"), 101);
    // A given value is stored, NULL is refused.
    run(&db, "INSERT INTO s (k, n) VALUES ('given', 7000)");
    assert_eq!(scalar(&db, "SELECT n FROM s WHERE k = 'given'"), 7000);
    refused_null(&db, "INSERT INTO s (k, n) VALUES ('null', NULL)", "n");
}

#[test]
fn a_serial_part_of_a_composite_key_is_numbered_and_another_part_must_be_given() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE c (a INT, b SERIAL, v TEXT, PRIMARY KEY (a, b))");
    run(&db, "INSERT INTO c (a, v) VALUES (7, 'x'), (7, 'y')");
    run(&db, "INSERT INTO c (a, v) VALUES (8, 'z')");
    assert_eq!(ints(&db, "SELECT b FROM c ORDER BY b"), vec![1, 2, 3]);
    // The part that is no serial was filled with a number nobody asked for.
    refused_null(&db, "INSERT INTO c (v) VALUES ('w')", "a");
    run(&db, "CREATE TABLE p (a INT, b INT, PRIMARY KEY (a, b))");
    refused_null(&db, "INSERT INTO p (a) VALUES (1)", "b");
    assert!(ints(&db, "SELECT a FROM p").is_empty());
}

#[test]
fn the_options_of_an_identity_column_count() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(
        &db,
        "CREATE TABLE o (id INT GENERATED BY DEFAULT AS IDENTITY (START WITH 10 INCREMENT BY 5) PRIMARY KEY, v TEXT)",
    );
    run(&db, "INSERT INTO o (v) VALUES ('a'), ('b')");
    run(&db, "INSERT INTO o (id, v) VALUES (1, 'given')");
    assert_eq!(ints(&db, "SELECT id FROM o ORDER BY id"), vec![1, 10, 15]);
    // Out of numbers: an error, not a NULL.
    run(
        &db,
        "CREATE TABLE few (k TEXT, n INT GENERATED ALWAYS AS IDENTITY (MAXVALUE 2))",
    );
    run(&db, "INSERT INTO few (k) VALUES ('a'), ('b')");
    refused(&db, "INSERT INTO few (k) VALUES ('c')", "reached maximum value");
    refused(
        &db,
        "CREATE TABLE odd (n INT GENERATED ALWAYS AS IDENTITY (INCREMENT BY 0))",
        "INCREMENT must not be zero",
    );
}

#[test]
fn generated_always_takes_no_given_value_unless_the_statement_overrides_it() {
    for key in ["PRIMARY KEY", ""] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        run(
            &db,
            &format!("CREATE TABLE a (id INT GENERATED ALWAYS AS IDENTITY {key}, v TEXT)"),
        );
        run(&db, "INSERT INTO a (v) VALUES ('one')");
        run(&db, "INSERT INTO a (id, v) VALUES (DEFAULT, 'two')");
        let given = "cannot insert a non-DEFAULT value into column \"id\"";
        refused(&db, "INSERT INTO a (id, v) VALUES (9, 'x')", given);
        refused(&db, "INSERT INTO a (id, v) VALUES (NULL, 'x')", given);
        refused(&db, "INSERT INTO a VALUES (9, 'x')", given);
        refused(&db, "INSERT INTO a (id, v) VALUES (DEFAULT, 'x'), (9, 'y')", given);
        refused(&db, "INSERT INTO a (id, v) SELECT 9, 'x'", given);
        let error = db
            .execute_params(
                "INSERT INTO a (id, v) VALUES ($1, $2)",
                &[Value::Int4(9), Value::String("x".into())],
            )
            .expect_err("a parameter is a given value");
        assert_eq!(error.raised_sqlstate(), Some("428C9"), "{error}");
        refused(
            &db,
            "UPDATE a SET id = 5 WHERE v = 'one'",
            "column \"id\" can only be updated to DEFAULT",
        );
        assert_eq!(ints(&db, "SELECT id FROM a ORDER BY id"), vec![1, 2], "{key}");

        run(&db, "INSERT INTO a (id, v) OVERRIDING SYSTEM VALUE VALUES (50, 'kept')");
        assert_eq!(scalar(&db, "SELECT id FROM a WHERE v = 'kept'"), 50, "{key}");
        run(
            &db,
            "INSERT INTO a (id, v) OVERRIDING USER VALUE VALUES (900, 'numbered')",
        );
        assert_ne!(scalar(&db, "SELECT id FROM a WHERE v = 'numbered'"), 900, "{key}");
    }
}

#[test]
fn add_column_numbers_the_rows_there_are() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE t (v TEXT)");
    run(&db, "INSERT INTO t (v) VALUES ('a'), ('b'), ('c')");
    run(&db, "ALTER TABLE t ADD COLUMN n SERIAL");
    run(&db, "INSERT INTO t (v) VALUES ('d')");
    assert_eq!(ints(&db, "SELECT n FROM t ORDER BY v"), vec![1, 2, 3, 4]);
}

#[test]
fn the_sequence_follows_its_column_and_goes_with_it() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let sequences = "SELECT count(*) FROM pg_sequences WHERE sequencename = 't_n_seq'";
    run(&db, "CREATE TABLE t (v TEXT, n SERIAL)");
    assert_eq!(scalar(&db, sequences), 1);
    refused(&db, "DROP SEQUENCE t_n_seq", "other objects depend on it");
    run(&db, "ALTER TABLE t RENAME COLUMN n TO m");
    run(&db, "ALTER TABLE t RENAME TO u");
    run(&db, "INSERT INTO u (v) VALUES ('a')");
    assert_eq!(ints(&db, "SELECT m FROM u"), vec![1]);
    // It is still that column's, under the name it was made with.
    run(&db, "DROP TABLE u");
    assert_eq!(scalar(&db, sequences), 0);
    run(&db, "CREATE TABLE t (v TEXT, n SERIAL)");
    run(&db, "INSERT INTO t (v) VALUES ('a')");
    assert_eq!(ints(&db, "SELECT n FROM t"), vec![1]);
    run(&db, "ALTER TABLE t DROP COLUMN n");
    assert_eq!(scalar(&db, sequences), 0);
}

#[test]
fn a_table_made_on_a_branch_is_numbered_too() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, "CREATE TABLE t (v TEXT)");
    run(&db, "INSERT INTO t (v) VALUES ('a'), ('b')");
    run(&db, "CREATE BRANCH work AS OF NOW");
    run(&db, "USE BRANCH work");
    run(&db, "CREATE TABLE w (v TEXT, n SERIAL)");
    run(&db, "INSERT INTO w (v) VALUES ('a'), ('b')");
    assert_eq!(ints(&db, "SELECT n FROM w ORDER BY n"), vec![1, 2]);
    run(&db, "ALTER TABLE t ADD COLUMN n SERIAL");
    run(&db, "INSERT INTO t (v) VALUES ('c')");
    assert_eq!(ints(&db, "SELECT n FROM t ORDER BY n"), vec![1, 2, 3]);
    run(&db, "USE BRANCH main");
}

#[test]
fn a_sequence_made_in_a_transaction_can_be_drawn_from_in_it() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let session = db.create_session("postgres", IsolationLevel::ReadCommitted).unwrap();
    let execute = |sql: &str| {
        db.execute_for_session(session, sql)
            .unwrap_or_else(|error| panic!("{sql}: {error}"));
    };
    let next = || {
        let rows = db
            .query_params_for_session(session, "SELECT nextval('made')", &[])
            .unwrap_or_else(|error| panic!("nextval: {error}"));
        int(&rows[0].values[0])
    };
    db.begin_transaction_for_session(session).unwrap();
    execute("CREATE SEQUENCE made");
    assert_eq!(next(), 1);
    execute("CREATE TABLE t (v TEXT, n SERIAL)");
    execute("INSERT INTO t (v) VALUES ('a'), ('b')");
    db.commit_transaction_for_session(session).unwrap();
    assert_eq!(next(), 2);
    execute("INSERT INTO t (v) VALUES ('c')");
    assert_eq!(ints(&db, "SELECT n FROM t ORDER BY n"), vec![1, 2, 3]);
}

/// The table as versions before 5.5.1 made it: the column is recorded as a SERIAL one,
/// it has no default, and the rows that did not bring a value hold NULL.
fn table_of_an_earlier_version(db: &EmbeddedDatabase) {
    run(db, "CREATE TABLE legacy (v TEXT, n INT)");
    run(
        db,
        "INSERT INTO legacy (v, n) VALUES ('a', NULL), ('b', 41), ('c', NULL)",
    );
    db.storage
        .catalog()
        .register_identity_columns("legacy", &["n".to_string()])
        .unwrap();
}

#[test]
fn a_table_of_an_earlier_version_is_numbered_once_the_database_opens() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        table_of_an_earlier_version(&db);
    }
    for (round, next) in [(1, 42), (2, 43)] {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, &format!("INSERT INTO legacy (v) VALUES ('new {round}')"));
        let rows = format!("SELECT n FROM legacy WHERE v = 'new {round}'");
        // Above the largest value there was. The second open may leave a gap.
        assert!(scalar(&db, &rows) >= next, "round {round}");
        // What was NULL stays NULL, and can still be written.
        assert_eq!(scalar(&db, "SELECT count(*) FROM legacy WHERE n IS NULL"), 2);
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(
        scalar(
            &db,
            "SELECT count(*) - count(DISTINCT n) FROM legacy WHERE n IS NOT NULL"
        ),
        0
    );
    // How to number the old rows as well.
    run(&db, "UPDATE legacy SET n = nextval('legacy_n_seq') WHERE n IS NULL");
    assert_eq!(scalar(&db, "SELECT count(DISTINCT n) FROM legacy"), 5);
    assert_eq!(
        scalar(
            &db,
            "SELECT count(*) FROM pg_sequences WHERE sequencename LIKE 'legacy%'"
        ),
        1
    );
}

/// A batch of rows with parameters numbers them from the sequence of its own
/// database, also while another database with the same table is open.
#[test]
fn a_batch_with_parameters_draws_from_its_own_database() {
    let first = EmbeddedDatabase::new_in_memory().unwrap();
    let second = EmbeddedDatabase::new_in_memory().unwrap();
    for db in [&first, &second] {
        run(db, "CREATE TABLE batch (id INT PRIMARY KEY, nr SERIAL)");
    }
    assert_eq!(scalar(&second, "SELECT setval('batch_nr_seq', 500)"), 500);
    let rows: Vec<Vec<Value>> = (1..=3).map(|id| vec![Value::Int4(id)]).collect();
    for (db, expected) in [(&first, vec![1, 2, 3]), (&second, vec![501, 502, 503])] {
        assert_eq!(
            db.execute_many_params("INSERT INTO batch (id) VALUES ($1)", &rows)
                .unwrap(),
            3
        );
        assert_eq!(ints(db, "SELECT nr FROM batch ORDER BY id"), expected);
    }
}

/// The record of a table, as it is stored.
fn stored_definition(db: &EmbeddedDatabase, table: &str) -> Vec<u8> {
    db.storage
        .get(&format!("meta:table:{table}").into_bytes())
        .unwrap()
        .expect("the table has a record")
}

/// A database of an earlier version with a branch: the branch has rows of its own, one
/// of them with the largest value of all.
fn database_of_an_earlier_version_with_a_branch(dir: &std::path::Path) -> Vec<u8> {
    let db = EmbeddedDatabase::new(dir).unwrap();
    table_of_an_earlier_version(&db);
    run(&db, "CREATE BRANCH work AS OF NOW");
    run(&db, "USE BRANCH work");
    run(&db, "INSERT INTO legacy (v, n) VALUES ('on the branch', 90)");
    run(&db, "USE BRANCH main");
    stored_definition(&db, "legacy")
}

#[test]
fn a_branch_of_an_earlier_version_can_be_used_and_merged_after_the_upgrade() {
    let dir = tempfile::tempdir().unwrap();
    let before = database_of_an_earlier_version_with_a_branch(dir.path());
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    // Branches are compared with the definition they were made from.
    assert_eq!(stored_definition(&db, "legacy"), before);
    run(&db, "USE BRANCH work");
    run(&db, "INSERT INTO legacy (v) VALUES ('w')");
    assert_eq!(ints(&db, "SELECT n FROM legacy WHERE v = 'w'"), vec![91]);
    run(&db, "USE BRANCH main");
    run(&db, "INSERT INTO legacy (v) VALUES ('m')");
    assert_eq!(ints(&db, "SELECT n FROM legacy WHERE v = 'm'"), vec![92]);
    assert_eq!(stored_definition(&db, "legacy"), before);
    run(&db, "MERGE BRANCH work INTO main");
    assert_eq!(
        ints(&db, "SELECT n FROM legacy WHERE n IS NOT NULL ORDER BY n"),
        vec![41, 90, 91, 92]
    );
}

#[test]
fn a_branch_of_an_earlier_version_goes_on_numbering_when_main_changes_the_table() {
    for change in [
        "ALTER TABLE legacy RENAME TO other",
        "ALTER TABLE legacy RENAME COLUMN n TO m",
        "ALTER TABLE legacy DROP COLUMN n",
        "ALTER TABLE legacy ADD COLUMN more INT",
        "DROP TABLE legacy",
    ] {
        let dir = tempfile::tempdir().unwrap();
        database_of_an_earlier_version_with_a_branch(dir.path());
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, change);
        run(&db, "USE BRANCH work");
        run(&db, "INSERT INTO legacy (v) VALUES ('w')");
        assert_eq!(
            ints(&db, "SELECT n FROM legacy WHERE v = 'w'"),
            vec![91],
            "after {change}"
        );
        run(&db, "USE BRANCH main");
    }
}

#[test]
fn a_table_of_an_earlier_version_can_be_changed_and_goes_on_numbering() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        table_of_an_earlier_version(&db);
    }
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "ALTER TABLE legacy RENAME COLUMN n TO m");
        run(&db, "ALTER TABLE legacy RENAME TO newer");
        run(&db, "ALTER TABLE newer ADD COLUMN more INT");
        run(&db, "INSERT INTO newer (v) VALUES ('d')");
        assert_eq!(ints(&db, "SELECT m FROM newer WHERE v = 'd'"), vec![42]);
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    run(&db, "INSERT INTO newer (v) VALUES ('e')");
    assert!(scalar(&db, "SELECT m FROM newer WHERE v = 'e'") > 42);
    let sequences = "SELECT count(*) FROM pg_sequences WHERE sequencename LIKE 'legacy%'";
    assert_eq!(scalar(&db, sequences), 1);
    // The sequence is the column's, as one made now is.
    refused(&db, "DROP SEQUENCE legacy_n_seq", "other objects depend on it");
    run(&db, "DROP TABLE newer");
    assert_eq!(scalar(&db, sequences), 0);
}

/// An open that gives a column its sequence and ends before it is used, however it ends,
/// leaves nothing half done: the next one finds the same place.
#[test]
fn a_sequence_given_at_an_open_finds_its_place_when_it_is_used() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        table_of_an_earlier_version(&db);
    }
    for _ in 0..2 {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        // No table was read for it.
        assert!(db.storage.catalog().get_sequence("legacy_n_seq").unwrap().is_some());
        assert!(db
            .storage
            .catalog()
            .get_sequence_state("legacy_n_seq")
            .unwrap()
            .is_none());
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    run(&db, "INSERT INTO legacy (v, n) VALUES ('given', 60)");
    run(&db, "INSERT INTO legacy (v) VALUES ('d')");
    assert_eq!(ints(&db, "SELECT n FROM legacy WHERE v = 'd'"), vec![61]);
}

#[test]
fn a_database_of_an_earlier_version_can_be_opened_for_reading_only() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        table_of_an_earlier_version(&db);
    }
    let db = EmbeddedDatabase::open_read_only(dir.path()).unwrap();
    assert_eq!(scalar(&db, "SELECT count(*) FROM legacy"), 3);
    assert_eq!(ints(&db, "SELECT n FROM legacy WHERE n IS NOT NULL"), vec![41]);
    assert!(db.storage.catalog().list_sequences().unwrap().is_empty());
}

/// An earlier version took `GENERATED … AS IDENTITY` on a column of any type. Such a
/// column stays as it was, and the others of its table are numbered.
#[test]
fn an_identity_column_that_is_no_integer_does_not_hold_the_others_up() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(&db, "CREATE TABLE legacy (v TEXT, code NUMERIC, n INT)");
        run(&db, "INSERT INTO legacy (v, code, n) VALUES ('a', 1.5, 7)");
        db.storage
            .catalog()
            .register_identity_columns("legacy", &["code".to_string(), "n".to_string()])
            .unwrap();
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    run(&db, "INSERT INTO legacy (v) VALUES ('b')");
    assert_eq!(ints(&db, "SELECT n FROM legacy WHERE v = 'b'"), vec![8]);
    assert_eq!(scalar(&db, "SELECT count(*) FROM legacy WHERE code IS NULL"), 1);
}

/// What main drops, a branch still has: its rows go on being numbered. Without a branch
/// the sequence goes with the column (`the_sequence_follows_its_column_and_goes_with_it`).
#[test]
fn a_branch_keeps_the_sequence_of_what_main_drops() {
    for (declared, change) in [
        ("n SERIAL", "DROP TABLE t"),
        ("n SERIAL", "ALTER TABLE t DROP COLUMN n"),
        (
            "n INT GENERATED ALWAYS AS IDENTITY",
            "ALTER TABLE t ALTER COLUMN n DROP IDENTITY",
        ),
    ] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        run(&db, &format!("CREATE TABLE t (v TEXT, {declared})"));
        run(&db, "INSERT INTO t (v) VALUES ('a')");
        run(&db, "CREATE BRANCH work AS OF NOW");
        run(&db, change);
        run(&db, "USE BRANCH work");
        run(&db, "INSERT INTO t (v) VALUES ('b')");
        assert_eq!(ints(&db, "SELECT n FROM t ORDER BY v"), vec![1, 2], "after {change}");
        run(&db, "USE BRANCH main");
    }
}
