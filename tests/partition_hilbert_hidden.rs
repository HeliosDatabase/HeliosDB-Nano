//! Hidden transforms in a partition key: `PARTITION BY RANGE (day(ts))`, and `hour`,
//! `month`, `year`, `truncate(k, N)`, `bucket(k, N)`. A condition on the column itself finds
//! the partitions; nothing else of the table shows that its key is not a column. Every
//! query runs on a plain table with the same rows as well.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::too_many_lines
)]

use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::sql::partition_plan::{last_pruning, reset_last_pruning};
use heliosdb_nano::storage::partition_community::set_test_failpoint_for;
use heliosdb_nano::{EmbeddedDatabase, Error, Value};

struct CurveFailpointReset(u64);

impl Drop for CurveFailpointReset {
    fn drop(&mut self) {
        set_test_failpoint_for(self.0, None);
    }
}

fn database() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().unwrap()
}

fn run(db: &EmbeddedDatabase, sql: &str) -> u64 {
    db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"))
}

/// The SQLSTATE that `sql` is refused with.
fn state(db: &EmbeddedDatabase, sql: &str) -> &'static str {
    match db.execute(sql) {
        Ok(_) => panic!("accepted: {sql}"),
        Err(e) => sqlstate_for_error(&e),
    }
}

fn shown(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        value => value.to_string(),
    }
}

/// The rows of a query as text, in no order.
fn rows(db: &EmbeddedDatabase, sql: &str, params: &[Value]) -> Vec<String> {
    let mut rows: Vec<String> = db
        .query_params(sql, params)
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|row| row.values.iter().map(shown).collect::<Vec<_>>().join("|"))
        .collect();
    rows.sort();
    rows
}

fn one(db: &EmbeddedDatabase, sql: &str) -> String {
    let rows = rows(db, sql, &[]);
    assert_eq!(rows.len(), 1, "{sql}: {rows:?}");
    rows[0].clone()
}

/// `t` partitioned `by`, and `p` a plain table with the same `values` of a column `c`.
fn twins(column: &str, by: &str, bounds: &[&str], values: &[&str]) -> EmbeddedDatabase {
    let db = database();
    run(&db, &format!("CREATE TABLE t (id INT, c {column}) PARTITION BY {by}"));
    for (number, bound) in bounds.iter().enumerate() {
        run(&db, &format!("CREATE TABLE t_{number} PARTITION OF t {bound}"));
    }
    run(&db, &format!("CREATE TABLE p (id INT, c {column})"));
    let values: Vec<String> = values
        .iter()
        .enumerate()
        .map(|(id, value)| format!("({id}, {value})"))
        .collect();
    run(&db, &format!("INSERT INTO t VALUES {}", values.join(", ")));
    assert_eq!(run(&db, "INSERT INTO p SELECT * FROM t"), values.len() as u64);
    db
}

/// The partitions of `table` with rows that pass `condition`.
fn places(db: &EmbeddedDatabase, table: &str, condition: &str) -> Vec<String> {
    let partitions = format!(
        "SELECT c.relname FROM pg_partition_tree('{table}') t JOIN pg_class c ON c.oid = t.relid WHERE t.level > 0"
    );
    let mut places = rows(db, &partitions, &[]);
    places.retain(|name| one(db, &format!("SELECT count(*) FROM \"{name}\" WHERE {condition}")) != "0");
    places
}

/// The rows of partition `t_{number}`.
fn ids_in(db: &EmbeddedDatabase, number: usize) -> Vec<String> {
    rows(db, &format!("SELECT id FROM t_{number}"), &[])
}

/// Four moments of the days 1 to 4 of May, one before, one after, and none.
fn moments() -> Vec<String> {
    let mut moments = Vec::new();
    for day in 1..=4 {
        for time in ["00:00:00", "10:30:00", "10:45:00", "23:59:59.999999"] {
            moments.push(format!("'2026-05-{day:02} {time}'"));
        }
    }
    moments.extend(["'2026-04-30 12:00:00'", "'2027-01-01 00:00:00'", "NULL"].map(String::from));
    moments
}

const DAYS: &[&str] = &[
    "FOR VALUES FROM ('2026-05-01') TO ('2026-05-02')",
    "FOR VALUES FROM ('2026-05-02') TO ('2026-05-03')",
    "FOR VALUES FROM ('2026-05-03') TO ('2026-05-04')",
    "FOR VALUES FROM ('2026-05-04') TO ('2026-05-05')",
    "DEFAULT",
];

#[test]
fn rows_go_where_the_transform_says() {
    let moments = moments();
    let moments: Vec<&str> = moments.iter().map(String::as_str).collect();
    for column in ["TIMESTAMP", "TIMESTAMPTZ"] {
        let db = twins(column, "RANGE (day(c))", DAYS, &moments);
        assert_eq!(ids_in(&db, 0), ["0", "1", "2", "3"], "{column}");
        assert_eq!(ids_in(&db, 3), ["12", "13", "14", "15"], "{column}");
        assert_eq!(ids_in(&db, 4), ["16", "17", "18"], "{column}");
        // Its own rows, and only them, may be written to a partition by name.
        run(&db, "INSERT INTO t_0 VALUES (90, '2026-05-01 05:00:00')");
        assert_eq!(
            state(&db, "INSERT INTO t_0 VALUES (91, '2026-05-02 05:00:00')"),
            "23514"
        );
        // A row that changes its day changes its partition.
        run(&db, "UPDATE t SET c = '2026-05-04 01:00:00' WHERE id = 90");
        assert_eq!(ids_in(&db, 3), ["12", "13", "14", "15", "90"], "{column}");
        assert_eq!(ids_in(&db, 0), ["0", "1", "2", "3"], "{column}");
    }

    // A partition for each unit, made when a row needs it.
    let half_year: Vec<String> = (1..=6).map(|m| format!("'2026-{m:02}-17'")).collect();
    let half_year: Vec<&str> = half_year.iter().map(String::as_str).collect();
    for (column, by, partitions) in [
        ("DATE", "RANGE (month(c)) INTERVAL ('1 month')", 6),
        ("TIMESTAMP", "RANGE (day(c)) INTERVAL ('1 day')", 6),
        ("TIMESTAMP", "RANGE (hour(c)) INTERVAL ('1 hour')", 6),
        ("TIMESTAMPTZ", "LIST (year(c)) AUTOMATIC", 1),
        ("DATE", "LIST (month(c)) AUTOMATIC", 6),
    ] {
        let db = twins(column, by, &[], &half_year);
        let made = one(&db, "SELECT count(*) FROM pg_partition_tree('t') WHERE level = 1");
        assert_eq!(made, partitions.to_string(), "{by}");
        assert_eq!(
            rows(&db, "SELECT * FROM t", &[]),
            rows(&db, "SELECT * FROM p", &[]),
            "{by}"
        );
    }

    let db = twins(
        "INT",
        "HASH (truncate(c, 10))",
        &[
            "FOR VALUES WITH (MODULUS 2, REMAINDER 0)",
            "FOR VALUES WITH (MODULUS 2, REMAINDER 1)",
        ],
        &["0", "5", "9", "-1", "-10", "NULL"],
    );
    for together in ["id IN (0, 1, 2)", "id IN (3, 4)"] {
        assert_eq!(places(&db, "t", together).len(), 1, "{together}");
    }

    // No partition for the value: the message has the key and its value.
    run(
        &db,
        "CREATE TABLE q (c TIMESTAMP) PARTITION BY RANGE (day(c), bucket(c, 4))",
    );
    let refused = db.execute("INSERT INTO q VALUES ('2026-05-01 10:00:00')").unwrap_err();
    assert_eq!(sqlstate_for_error(&refused), "23514");
    assert!(refused.to_string().contains("day(c), bucket(c, 4)"), "{refused}");
    assert!(refused.to_string().contains("2026-05-01"), "{refused}");
}

#[test]
fn edges_of_transforms() {
    // Before 1970, and the last year of four digits.
    let db = twins(
        "TIMESTAMP",
        "RANGE (year(c))",
        &[
            "FOR VALUES FROM (MINVALUE) TO (1970)",
            "FOR VALUES FROM (1970) TO (1971)",
            "FOR VALUES FROM (9999) TO (10000)",
            "DEFAULT",
        ],
        &[
            "'1969-12-31 23:59:59.999999'",
            "'1970-01-01 00:00:00'",
            "'9999-12-31 23:59:59.999999'",
            "NULL",
        ],
    );
    for number in 0..4 {
        assert_eq!(ids_in(&db, number), [number.to_string()]);
    }

    // The least value of each type is in the lowest partition, whatever N is.
    for (column, least, greatest) in [
        ("SMALLINT", i64::from(i16::MIN), i64::from(i16::MAX)),
        ("INT", i64::from(i32::MIN), i64::from(i32::MAX)),
        ("BIGINT", i64::MIN, i64::MAX),
    ] {
        let db = twins(
            column,
            "RANGE (truncate(c, 10))",
            &[
                "FOR VALUES FROM (MINVALUE) TO (-10)",
                "FOR VALUES FROM (-10) TO (0)",
                "FOR VALUES FROM (0) TO (10)",
                "FOR VALUES FROM (10) TO (MAXVALUE)",
                "DEFAULT",
            ],
            &["-11", "-10", "-1", "0", "9", "10", "NULL"],
        );
        for (id, value) in [(100, least), (101, greatest)] {
            let value = match column {
                "SMALLINT" => Value::Int2(i16::try_from(value).unwrap()),
                "INT" => Value::Int4(i32::try_from(value).unwrap()),
                _ => Value::Int8(value),
            };
            db.execute_params("INSERT INTO t VALUES ($1, $2)", &[Value::Int4(id), value.clone()])
                .unwrap();
            let found = db.query_params("SELECT id FROM t WHERE c = $1", &[value]).unwrap();
            assert_eq!(found[0].values[0], Value::Int4(id), "{column}");
        }
        assert_eq!(ids_in(&db, 0), ["0", "100"], "{column}");
        assert_eq!(ids_in(&db, 1), ["1", "2"], "{column}");
        assert_eq!(ids_in(&db, 2), ["3", "4"], "{column}");
        assert_eq!(ids_in(&db, 3), ["101", "5"], "{column}");
        assert_eq!(ids_in(&db, 4), ["6"], "{column}");
    }

    // The empty text has the empty prefix, and a character counts once however long it is.
    let db = twins(
        "TEXT",
        "LIST (truncate(c, 3))",
        &[
            "FOR VALUES IN ('')",
            "FOR VALUES IN ('ab\u{1F600}')",
            "FOR VALUES IN ('ab')",
            "DEFAULT",
        ],
        &["''", "'ab\u{1F600}'", "'ab\u{1F600}d'", "'ab'", "NULL", "'abc'"],
    );
    assert_eq!(ids_in(&db, 0), ["0"]);
    assert_eq!(ids_in(&db, 1), ["1", "2"]);
    assert_eq!(ids_in(&db, 2), ["3"]);
    assert_eq!(ids_in(&db, 3), ["4", "5"]);

    // A column that the INSERT leaves out has its default.
    let db = database();
    run(
        &db,
        "CREATE TABLE t (id INT, c TIMESTAMP DEFAULT '2026-05-02 10:00:00') PARTITION BY RANGE (day(c))",
    );
    for (number, bound) in DAYS.iter().enumerate() {
        run(&db, &format!("CREATE TABLE t_{number} PARTITION OF t {bound}"));
    }
    run(&db, "INSERT INTO t (id) VALUES (1)");
    run(&db, "INSERT INTO t VALUES (2, DEFAULT), (3, NULL)");
    assert_eq!(ids_in(&db, 1), ["1", "2"]);
    assert_eq!(ids_in(&db, 4), ["3"]);

    // One number has one bucket, however many zeros it ends with.
    run(
        &db,
        "CREATE TABLE n (c NUMERIC(10, 2)) PARTITION BY LIST (bucket(c, 64)) AUTOMATIC",
    );
    run(&db, "INSERT INTO n VALUES (1.5), (1.50), ('1.500')");
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('n') WHERE level = 1"),
        "1"
    );
}

#[test]
fn names_keep_their_meaning() {
    let db = database();
    run(
        &db,
        "CREATE FUNCTION bucket(a INT, b INT) RETURNS INT LANGUAGE sql IMMUTABLE AS 'SELECT $1 * 100 + $2'",
    );
    run(&db, "CREATE TABLE k (c INT) PARTITION BY LIST (bucket(c, 4)) AUTOMATIC");
    run(&db, "INSERT INTO k SELECT i FROM generate_series(1, 40) AS i");
    // The key is the transform, the query the function.
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('k') WHERE level = 1"),
        "4"
    );
    assert_eq!(one(&db, "SELECT bucket(3, 4)"), "304");
    assert_eq!(one(&db, "SELECT bucket(c, 4) FROM k WHERE c = 7"), "704");
    run(&db, "DROP FUNCTION bucket");
    run(&db, "INSERT INTO k VALUES (41)");
    assert_eq!(
        state(&db, "CREATE TABLE no (c INT) PARTITION BY LIST (public.bucket(c, 4))"),
        "42P17"
    );
    assert_eq!(
        state(&db, "CREATE TABLE no (c INT) PARTITION BY LIST (\"bucket\"(c, 4))"),
        "42P17"
    );

    run(
        &db,
        "CREATE TABLE t (c TIMESTAMP) PARTITION BY RANGE (day(c)) INTERVAL ('1 day')",
    );
    run(&db, "INSERT INTO t VALUES ('2026-05-17 10:45:00')");
    assert_eq!(one(&db, "SELECT day(c), month(c), year(c) FROM t"), "17|5|2026");
    assert_eq!(rows(&db, "SELECT c FROM t WHERE day(c) = 17", &[]).len(), 1);
    assert_eq!(one(&db, "SELECT truncate(1.55, 1)"), "1.5");
    assert_eq!(one(&db, "SELECT pg_get_partkeydef('t'::regclass)"), "RANGE (day(c))");
    // Within an expression the names are the functions of a query.
    run(
        &db,
        "CREATE TABLE e (c TIMESTAMP) PARTITION BY LIST (month(c) * 100 + day(c)) AUTOMATIC",
    );
    run(
        &db,
        "INSERT INTO e VALUES ('2026-05-17 10:45:00'), ('2025-05-17 00:00:00')",
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('e') WHERE level = 1"),
        "1"
    );

    // Creating a user function of the same name after the table does not alter its key.
    run(&db, "CREATE TABLE k_after (c INT) PARTITION BY LIST (bucket(c, 4)) AUTOMATIC");
    run(
        &db,
        "CREATE FUNCTION bucket(a INT, b INT) RETURNS INT LANGUAGE sql IMMUTABLE AS 'SELECT $1 * 100 + $2'",
    );
    run(&db, "INSERT INTO k_after SELECT i FROM generate_series(1, 40) AS i");
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('k_after') WHERE level = 1"),
        "4"
    );
    assert_eq!(one(&db, "SELECT bucket(3, 4)"), "304");
    assert_eq!(one(&db, "SELECT bucket(c, 4) FROM k_after WHERE c = 7"), "704");
}

/// In the MySQL form `DAY()`, `MONTH()` and `HOUR()` are numbers.
#[test]
fn mysql_names_are_numbers() {
    let db = database();
    run(
        &db,
        "CREATE TABLE m (id INT, ts TIMESTAMP) PARTITION BY RANGE (DAY(ts)) \
         (PARTITION early VALUES LESS THAN (10), PARTITION late VALUES LESS THAN MAXVALUE)",
    );
    let check = |db: &EmbeddedDatabase| {
        run(
            db,
            "INSERT INTO m VALUES (1, '2026-05-03 10:00:00'), (2, '2025-01-09 00:00:00'), (3, '2024-12-31 00:00:00')",
        );
        assert_eq!(rows(db, "SELECT id FROM early", &[]), ["1", "2"]);
        assert_eq!(rows(db, "SELECT id FROM late", &[]), ["3"]);
        run(db, "DELETE FROM m");
    };
    check(&db);
    // Also after its dump, which has the other form, was read.
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("m.sql");
    db.dump_sql(&script).unwrap();
    let copy = database();
    copy.execute_sql_script(&std::fs::read_to_string(&script).unwrap())
        .unwrap();
    check(&copy);

    run(
        &db,
        "CREATE TABLE s (id INT, ts TIMESTAMP) PARTITION BY RANGE (id) SUBPARTITION BY HASH (MONTH(ts)) \
         SUBPARTITIONS 4 (PARTITION s_low VALUES LESS THAN (10), PARTITION s_high VALUES LESS THAN MAXVALUE)",
    );
    run(
        &db,
        "INSERT INTO s VALUES (1, '2026-05-03 10:00:00'), (2, '2025-05-09 00:00:00')",
    );
    assert_eq!(places(&db, "s_low", "true").len(), 1);

    assert_eq!(
        state(
            &db,
            "CREATE TABLE no (k INT) PARTITION BY RANGE (TRUNCATE(k, 2)) (PARTITION a VALUES LESS THAN MAXVALUE)"
        ),
        "0A000"
    );
    // A year is the same number in both forms, a bucket belongs to neither.
    run(
        &db,
        "CREATE TABLE y (ts TIMESTAMP) PARTITION BY RANGE (YEAR(ts)) (PARTITION y_all VALUES LESS THAN MAXVALUE)",
    );
    run(
        &db,
        concat!(
            "CREATE TABLE b (k INT) PARTITION BY LIST (bucket(k, 2)) ",
            "(PARTITION b_0 VALUES IN (0), PARTITION b_1 VALUES IN (1))",
        ),
    );
    run(&db, "INSERT INTO b VALUES (1), (2), (3), (4), (5)");

    // A session that speaks MySQL needs no partition list for its meaning.
    run(&db, "SET sql_dialect = 'mysql'");
    run(&db, "CREATE TABLE d (ts TIMESTAMP) PARTITION BY RANGE (HOUR(ts))");
    run(&db, "SET sql_dialect = 'postgres'");
    run(&db, "CREATE TABLE f (ts TIMESTAMP) PARTITION BY RANGE (HOUR(ts))");
    assert_eq!(
        one(&db, "SELECT pg_get_partkeydef('d'::regclass)"),
        "RANGE (extract(hour FROM ts))"
    );
    assert_eq!(one(&db, "SELECT pg_get_partkeydef('f'::regclass)"), "RANGE (HOUR(ts))");

    // PARTITIONS N tail with a MySQL transform, and ALTER TABLE dialect detection.
    run(
        &db,
        "CREATE TABLE h (ts TIMESTAMP) PARTITION BY HASH (MONTH(ts)) PARTITIONS 4",
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('h') WHERE level = 1"),
        "4"
    );
    assert_eq!(
        one(&db, "SELECT pg_get_partkeydef('h'::regclass)"),
        "HASH (extract(month FROM ts))"
    );
    run(&db, "INSERT INTO h VALUES ('2026-05-03 10:00:00'), ('2026-11-09 00:00:00')");
    assert_eq!(one(&db, "SELECT count(*) FROM h"), "2");

    run(&db, "CREATE TABLE am (ts TIMESTAMP)");
    run(&db, "CREATE TABLE ap (ts TIMESTAMP)");
    run(&db, "SET sql_dialect = 'mysql'");
    run(&db, "ALTER TABLE am PARTITION BY RANGE (HOUR(ts))");
    run(&db, "SET sql_dialect = 'postgres'");
    run(&db, "ALTER TABLE ap PARTITION BY RANGE (HOUR(ts))");
    assert_eq!(
        one(&db, "SELECT pg_get_partkeydef('am'::regclass)"),
        "RANGE (extract(hour FROM ts))"
    );
    assert_eq!(one(&db, "SELECT pg_get_partkeydef('ap'::regclass)"), "RANGE (HOUR(ts))");

    // Invalid TRUNCATE() in SUBPARTITION BY fails before mutating the catalog.
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_sub (id INT, k INT) PARTITION BY RANGE (id) SUBPARTITION BY HASH (TRUNCATE(k, 2)) \
             SUBPARTITIONS 4 (PARTITION a VALUES LESS THAN (10))"
        ),
        "0A000"
    );
    assert_eq!(state(&db, "SELECT * FROM no_sub"), "42P01");

    run(&db, "CREATE TABLE alt_keep (id INT, k INT)");
    run(&db, "INSERT INTO alt_keep VALUES (1, 5)");
    assert_eq!(
        state(
            &db,
            "ALTER TABLE alt_keep PARTITION BY RANGE (id) SUBPARTITION BY HASH (TRUNCATE(k, 2)) \
             SUBPARTITIONS 4 (PARTITION a VALUES LESS THAN (10))"
        ),
        "0A000"
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM pg_partitioned_table t JOIN pg_class c ON c.oid = t.partrelid \
             WHERE c.relname = 'alt_keep'"
        ),
        "0"
    );
    assert_eq!(one(&db, "SELECT id || '|' || k FROM alt_keep"), "1|5");
    run(
        &db,
        "ALTER TABLE alt_keep PARTITION BY RANGE (id) (PARTITION alt_a VALUES LESS THAN (10))",
    );
    assert_eq!(one(&db, "SELECT count(*) FROM alt_a"), "1");

    // SUBPARTITION BY without an inline partition list or PARTITIONS N is never silently dropped.
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_sub_nolist (id INT, k INT) PARTITION BY RANGE (id) \
             SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4"
        ),
        "0A000"
    );
    assert_eq!(state(&db, "SELECT * FROM no_sub_nolist"), "42P01");
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_sub_plain (id INT, k INT) PARTITION BY RANGE (id) \
             SUBPARTITION BY HASH (k) SUBPARTITIONS 4"
        ),
        "42601"
    );
    assert_eq!(state(&db, "SELECT * FROM no_sub_plain"), "42P01");
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_sub_hash_nolist (id INT, k INT) PARTITION BY HASH (id) \
             SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4"
        ),
        "0A000"
    );
    assert_eq!(state(&db, "SELECT * FROM no_sub_hash_nolist"), "42P01");

    run(&db, "CREATE TABLE alt_keep_nolist (id INT, k INT)");
    run(&db, "INSERT INTO alt_keep_nolist VALUES (1, 5)");
    assert_eq!(
        state(
            &db,
            "ALTER TABLE alt_keep_nolist PARTITION BY RANGE (id) \
             SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4"
        ),
        "0A000"
    );
    assert_eq!(
        state(
            &db,
            "ALTER TABLE alt_keep_nolist PARTITION BY RANGE (id) \
             SUBPARTITION BY HASH (k) SUBPARTITIONS 4"
        ),
        "42601"
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM pg_partitioned_table t JOIN pg_class c ON c.oid = t.partrelid \
             WHERE c.relname = 'alt_keep_nolist'"
        ),
        "0"
    );
    assert_eq!(one(&db, "SELECT id || '|' || k FROM alt_keep_nolist"), "1|5");
    run(
        &db,
        "ALTER TABLE alt_keep_nolist PARTITION BY RANGE (id) (PARTITION alt_nolist_a VALUES LESS THAN (10))",
    );
    assert_eq!(one(&db, "SELECT count(*) FROM alt_nolist_a"), "1");

    // Trailing SUBPARTITION BY or garbage after PARTITIONS <n> or (...) is never silently dropped.
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_post_p_tr (id INT, k INT) PARTITION BY HASH (id) \
             PARTITIONS 4 SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4;"
        ),
        "0A000"
    );
    assert_eq!(state(&db, "SELECT * FROM no_post_p_tr"), "42P01");
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_post_p_plain (id INT, k INT) PARTITION BY HASH (id) \
             PARTITIONS 4 SUBPARTITION BY HASH (k) SUBPARTITIONS 4;"
        ),
        "42601"
    );
    assert_eq!(state(&db, "SELECT * FROM no_post_p_plain"), "42P01");
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_post_list_tr (id INT, k INT) PARTITION BY RANGE (id) \
             (PARTITION p0 VALUES LESS THAN (10)) SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4;"
        ),
        "0A000"
    );
    assert_eq!(state(&db, "SELECT * FROM no_post_list_tr"), "42P01");
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_post_p_garb (id INT, k INT) PARTITION BY HASH (id) PARTITIONS 4 EXTRA_GARBAGE;"
        ),
        "42601"
    );
    assert_eq!(state(&db, "SELECT * FROM no_post_p_garb"), "42P01");
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_post_list_garb (id INT, k INT) PARTITION BY RANGE (id) \
             (PARTITION p0 VALUES LESS THAN (10)) EXTRA_GARBAGE;"
        ),
        "42601"
    );
    assert_eq!(state(&db, "SELECT * FROM no_post_list_garb"), "42P01");

    run(&db, "CREATE TABLE alt_post_keep (id INT, k INT)");
    run(&db, "INSERT INTO alt_post_keep VALUES (1, 5)");
    assert_eq!(
        state(
            &db,
            "ALTER TABLE alt_post_keep PARTITION BY HASH (id) \
             PARTITIONS 4 SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4;"
        ),
        "0A000"
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM pg_partitioned_table t JOIN pg_class c ON c.oid = t.partrelid \
             WHERE c.relname = 'alt_post_keep'"
        ),
        "0"
    );
    assert_eq!(one(&db, "SELECT id || '|' || k FROM alt_post_keep"), "1|5");

    // Valid trailing semicolons, comments, and correctly-ordered SUBPARTITION BY still succeed.
    run(
        &db,
        "CREATE TABLE ok_p_semi (id INT, k INT) PARTITION BY HASH (id) PARTITIONS 4; -- ok",
    );
    run(
        &db,
        concat!(
            "CREATE TABLE ok_list_semi (id INT, k INT) PARTITION BY RANGE (id) ",
            "(PARTITION ok_p0 VALUES LESS THAN (10)) /* ok */;",
        ),
    );
    run(
        &db,
        concat!(
            "CREATE TABLE ok_sub_first (id INT, k INT) PARTITION BY HASH (id) ",
            "SUBPARTITION BY HASH (k) SUBPARTITIONS 4 PARTITIONS 2;",
        ),
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('ok_sub_first') WHERE isleaf"),
        "8"
    );

    // SQL comments (/* ... */ and -- ...) before PARTITIONS, (...), or SUBPARTITION BY
    // never bypass parse_mysql_inline or silently drop partitions.
    run(
        &db,
        "CREATE TABLE ok_cm_lead (id INT, k INT) PARTITION BY HASH (id) /* ok */ PARTITIONS 4;",
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('ok_cm_lead') WHERE isleaf"),
        "4"
    );
    run(
        &db,
        "CREATE TABLE ok_cm_line (id INT, k INT) PARTITION BY HASH (id) -- ok\n PARTITIONS 4;",
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('ok_cm_line') WHERE isleaf"),
        "4"
    );
    run(
        &db,
        "CREATE TABLE ok_cm_between (id INT, k INT) PARTITION BY HASH (id) \
         SUBPARTITION BY HASH (k) SUBPARTITIONS 4 /* ok */ PARTITIONS 2;",
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('ok_cm_between') WHERE isleaf"),
        "8"
    );
    run(&db, "CREATE TABLE alt_cm_ok (id INT, k INT)");
    run(
        &db,
        "/* leading */ ALTER TABLE alt_cm_ok /* mid */ PARTITION BY HASH (id) /* ok */ PARTITIONS 4;",
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('alt_cm_ok') WHERE isleaf"),
        "4"
    );

    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_cm_post_p_tr (id INT, k INT) PARTITION BY HASH (id) /* c */ \
             PARTITIONS 4 SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4;"
        ),
        "0A000"
    );
    assert_eq!(state(&db, "SELECT * FROM no_cm_post_p_tr"), "42P01");
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_cm_line_sub (id INT, k INT) PARTITION BY HASH (id) -- c\n \
             PARTITIONS 4 SUBPARTITION BY HASH (k) SUBPARTITIONS 4;"
        ),
        "42601"
    );
    assert_eq!(state(&db, "SELECT * FROM no_cm_line_sub"), "42P01");

    run(&db, "CREATE TABLE alt_cm_keep (id INT, k INT)");
    run(&db, "INSERT INTO alt_cm_keep VALUES (1, 5)");
    assert_eq!(
        state(
            &db,
            "ALTER TABLE alt_cm_keep PARTITION BY HASH (id) /* c */ PARTITIONS 4 \
             SUBPARTITION BY HASH (TRUNCATE(k, 2)) SUBPARTITIONS 4;"
        ),
        "0A000"
    );
    assert_eq!(
        state(
            &db,
            "ALTER TABLE alt_cm_keep PARTITION BY HASH (id) -- c\n PARTITIONS 4 \
             SUBPARTITION BY HASH (k) SUBPARTITIONS 4;"
        ),
        "42601"
    );
    assert_eq!(
        state(
            &db,
            "ALTER TABLE alt_cm_keep PARTITION BY RANGE (id) /* c */ \
             (PARTITION p0 VALUES LESS THAN (10)) EXTRA_GARBAGE;"
        ),
        "42601"
    );
    // Comment containing PARTITION BY does not falsely trigger partitioning.
    run(
        &db,
        "ALTER TABLE alt_cm_keep /* PARTITION BY RANGE (id) */ ADD COLUMN note TEXT;",
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM pg_partitioned_table t JOIN pg_class c ON c.oid = t.partrelid \
             WHERE c.relname = 'alt_cm_keep'"
        ),
        "0"
    );
    assert_eq!(one(&db, "SELECT id || '|' || k FROM alt_cm_keep"), "1|5");

    // Quoted strings and identifiers containing /* ... */ or -- or "" are preserved intact.
    run(
        &db,
        "CREATE TABLE ok_cm_lit (id INT, tag TEXT) PARTITION BY LIST (tag) \
         (PARTITION \"p\"\"0\" VALUES IN ('/* keep */', '-- keep'));",
    );
    run(&db, "INSERT INTO ok_cm_lit VALUES (1, '/* keep */'), (2, '-- keep')");
    assert_eq!(
        rows(&db, "SELECT id, tag FROM ok_cm_lit", &[]),
        vec!["1|/* keep */".to_string(), "2|-- keep".to_string()]
    );

    // Trailing tokens inside individual (PARTITION ...) items are rejected cleanly (42601).
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_per_part_range (id INT) PARTITION BY RANGE (id) \
             (PARTITION p0 VALUES LESS THAN (10) EXTRA_GARBAGE);"
        ),
        "42601"
    );
    assert_eq!(state(&db, "SELECT * FROM no_per_part_range"), "42P01");
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no_per_part_list (id INT) PARTITION BY LIST (id) \
             (PARTITION p0 VALUES IN (1, 2) EXTRA_GARBAGE);"
        ),
        "42601"
    );
    assert_eq!(state(&db, "SELECT * FROM no_per_part_list"), "42P01");
    assert_eq!(
        state(
            &db,
            "ALTER TABLE alt_cm_keep PARTITION BY RANGE (id) \
             (PARTITION p0 VALUES LESS THAN (10) (SUBPARTITION s0));"
        ),
        "42601"
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM pg_partitioned_table t JOIN pg_class c ON c.oid = t.partrelid \
             WHERE c.relname = 'alt_cm_keep'"
        ),
        "0"
    );
}

#[test]
fn commented_alter_partition_by_session_and_params() {
    use heliosdb_nano::session::IsolationLevel::ReadCommitted;

    let db = database();

    // Open session transaction with staged rows: leading comments must not bypass
    // bind_utility_to_session_transaction -> partition_refuse_move_over_staged_rows (0A000)
    // or execute ALTER TABLE ... PARTITION BY outside the session transaction.
    run(&db, "CREATE TABLE alt_sess_cm (id INT, k INT)");
    let s1 = db.create_session("s_comment_block", ReadCommitted).unwrap();
    db.execute_for_session(s1, "BEGIN").unwrap();
    db.execute_for_session(s1, "INSERT INTO alt_sess_cm VALUES (1, 10)")
        .unwrap();
    let err1 = db
        .execute_for_session(
            s1,
            "/* lead */ ALTER TABLE alt_sess_cm PARTITION BY HASH (id) PARTITIONS 4;",
        )
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&err1), "0A000");
    db.execute_for_session(s1, "ROLLBACK").unwrap();
    db.destroy_session(s1).unwrap();

    let s2 = db.create_session("s_comment_line", ReadCommitted).unwrap();
    db.execute_for_session(s2, "BEGIN").unwrap();
    db.execute_for_session(s2, "INSERT INTO alt_sess_cm VALUES (2, 20)")
        .unwrap();
    let err2 = db
        .execute_returning_for_session(
            s2,
            "-- lead\nALTER TABLE alt_sess_cm PARTITION BY HASH (id) PARTITIONS 4;",
        )
        .unwrap_err();
    assert_eq!(sqlstate_for_error(&err2), "0A000");
    db.execute_for_session(s2, "ROLLBACK").unwrap();
    db.destroy_session(s2).unwrap();

    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM pg_partitioned_table t JOIN pg_class c ON c.oid = t.partrelid \
             WHERE c.relname = 'alt_sess_cm'"
        ),
        "0"
    );
    assert_eq!(one(&db, "SELECT count(*) FROM alt_sess_cm"), "0");

    // Parameterized entry points with empty params must also strip leading comments
    // before checking for ALTER TABLE ... PARTITION BY.
    run(&db, "CREATE TABLE alt_pm (id INT, k INT)");
    run(&db, "INSERT INTO alt_pm VALUES (1, 10), (2, 20)");
    db.execute_params(
        "/* lead */ ALTER TABLE alt_pm PARTITION BY HASH (id) PARTITIONS 4;",
        &[],
    )
    .unwrap();
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('alt_pm') WHERE isleaf"),
        "4"
    );
    assert_eq!(
        rows(&db, "SELECT id, k FROM alt_pm", &[]),
        vec!["1|10".to_string(), "2|20".to_string()]
    );

    run(&db, "CREATE TABLE alt_pm_ret (id INT, k INT)");
    run(&db, "INSERT INTO alt_pm_ret VALUES (3, 30), (4, 40)");
    let (_count, ret_rows) = db
        .execute_params_returning(
            "-- lead\nALTER TABLE alt_pm_ret PARTITION BY HASH (id) PARTITIONS 4;",
            &[],
        )
        .unwrap();
    assert_eq!(ret_rows.len(), 0, "expected empty returning rows, got {ret_rows:?}");
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('alt_pm_ret') WHERE isleaf"),
        "4"
    );
    assert_eq!(
        rows(&db, "SELECT id, k FROM alt_pm_ret", &[]),
        vec!["3|30".to_string(), "4|40".to_string()]
    );
}

#[test]
fn refusals_of_transforms() {
    let db = database();
    for (item, code) in [
        ("bucket(lower(s), 4)", "0A000"),
        ("day(ts + INTERVAL '1 hour')", "0A000"),
        ("day(ts, 1)", "42P17"),
        ("day()", "42P17"),
        ("bucket(k)", "42P17"),
        ("bucket(k, 'x')", "42P17"),
        ("bucket(k, 4.0)", "42P17"),
        ("truncate(k, k)", "42P17"),
        ("bucket(k, 0)", "22023"),
        ("bucket(k, -4)", "22023"),
        ("bucket(k, 65537)", "22023"),
        ("truncate(k, 0)", "22023"),
        ("truncate(k, 2147483648)", "22023"),
        ("day(*)", "42P17"),
        ("__partition_day(ts)", "42P17"),
        ("hour(d)", "0A000"),
        ("bucket(f, 4)", "0A000"),
        ("bucket(g, 4)", "0A000"),
        ("bucket(b, 4)", "0A000"),
        ("bucket(ch, 4)", "0A000"),
        ("bucket(j, 4)", "0A000"),
        ("truncate(n, 4)", "0A000"),
        ("day(nowhere)", "42703"),
        ("truncate(s, 4) COLLATE \"en-u-ks-level2\"", "0A000"),
        ("truncate(s, 4) text_pattern_ops", "0A000"),
        ("day(ts) date_ops", "0A000"),
        ("public.bucket(k, 4)", "42P17"),
        ("\"bucket\"(k, 4)", "42P17"),
    ] {
        let columns = "k INT, s TEXT, ts TIMESTAMP, d DATE, f REAL, g DOUBLE PRECISION, b BOOLEAN, ch CHAR(4), \
                       j JSONB, n NUMERIC";
        for strategy in ["RANGE", "LIST", "HASH"] {
            let sql = format!("CREATE TABLE no ({columns}) PARTITION BY {strategy} ({item})");
            assert_eq!(state(&db, &sql), code, "{sql}");
        }
    }
    assert_eq!(state(&db, "SELECT * FROM no"), "42P01");
    // Its order is that of the bytes, which may be said.
    run(
        &db,
        "CREATE TABLE yes (s TEXT) PARTITION BY RANGE (truncate(s, 4) COLLATE \"C\")",
    );
    run(
        &db,
        "CREATE TABLE yes_day_c (ts TIMESTAMP) PARTITION BY RANGE (day(ts) COLLATE \"C\")",
    );
    run(
        &db,
        "CREATE TABLE yes_day_c_1 PARTITION OF yes_day_c FOR VALUES FROM ('2026-05-01') TO ('2026-05-02')",
    );
    run(&db, "INSERT INTO yes_day_c VALUES ('2026-05-01 10:00:00')");
    assert_eq!(one(&db, "SELECT count(*) FROM yes_day_c_1"), "1");

    // An existing table as well, which stays what it was.
    run(&db, "CREATE TABLE a (k INT, ts TIMESTAMP)");
    run(&db, "INSERT INTO a VALUES (1, '2026-05-01')");
    assert_eq!(state(&db, "ALTER TABLE a PARTITION BY RANGE (bucket(k, 0))"), "22023");
    run(&db, "ALTER TABLE a PARTITION BY RANGE (day(ts))");
    run(
        &db,
        "CREATE TABLE a_1 PARTITION OF a FOR VALUES FROM ('2026-05-01') TO ('2026-05-02')",
    );
    run(&db, "ALTER TABLE a REDISTRIBUTE");
    assert_eq!(rows(&db, "SELECT k FROM a_1", &[]), ["1"]);
    // The column behind the key stays as it is.
    assert_eq!(state(&db, "ALTER TABLE a ALTER COLUMN ts TYPE DATE"), "42P16");
    assert_eq!(state(&db, "ALTER TABLE a DROP COLUMN ts"), "0A000");
    assert_eq!(state(&db, "ALTER TABLE a RENAME COLUMN ts TO at"), "0A000");
    run(&db, "ALTER TABLE a RENAME COLUMN k TO key");
    // A bound has the type of the key, and its error the name.
    let refused = db
        .execute("CREATE TABLE a_2 PARTITION OF a FOR VALUES FROM ('x') TO ('y')")
        .unwrap_err()
        .to_string();
    assert!(refused.contains("day(ts)") && refused.contains("DATE"), "{refused}");
}

/// Do `t` and `p` give the same rows for `condition`? The answer: how many rows, and how
/// many partitions of `t` were read.
fn read(db: &EmbeddedDatabase, condition: &str, params: &[Value]) -> (usize, usize) {
    let sql = |table: &str| format!("SELECT id, c FROM {table} WHERE {condition}");
    let plain = rows(db, &sql("p"), params);
    reset_last_pruning();
    let found = rows(db, &sql("t"), params);
    assert_eq!(found, plain, "{condition}");
    let (_, scanned) = last_pruning().unwrap_or_else(|| panic!("no partitioned scan: {condition}"));
    (found.len(), scanned)
}

/// Do `t` and `p` give the same rows for `condition`, or the same error?
fn same(db: &EmbeddedDatabase, condition: &str) {
    let [found, plain] = ["t", "p"].map(|table| {
        let answer = db.query(&format!("SELECT id, c FROM {table} WHERE {condition}"), &[]);
        let mut rows: Vec<String> = match answer {
            Ok(rows) => rows.iter().map(|row| format!("{:?}", row.values)).collect(),
            Err(e) => vec![e.to_string()],
        };
        rows.sort();
        rows
    });
    assert_eq!(found, plain, "{condition}");
}

/// Each condition with the partitions it has to read, none more.
fn check(db: &EmbeddedDatabase, about: &str, conditions: &[(&str, usize)]) {
    for (condition, partitions) in conditions {
        let (_, scanned) = read(db, condition, &[]);
        assert_eq!(scanned, *partitions, "{about}: {condition}");
    }
}

#[test]
fn each_transform_prunes_the_raw_column() {
    let moments = moments();
    let moments: Vec<&str> = moments.iter().map(String::as_str).collect();
    for column in ["TIMESTAMP", "TIMESTAMPTZ"] {
        let db = twins(column, "RANGE (day(c))", DAYS, &moments);
        // DEFAULT is read by every range: a range has days without a partition.
        check(
            &db,
            column,
            &[
                ("c = '2026-05-02 10:30:00'", 1),
                ("'2026-05-02 10:30:00' = c", 1),
                ("c = TIMESTAMP '2026-05-02 10:30:00'", 1),
                ("c > '2026-05-03 10:30:00'", 3),
                ("'2026-05-03 10:30:00' < c", 3),
                ("c >= '2026-05-04'", 2),
                ("c < '2026-05-02 10:30:00'", 3),
                ("'2026-05-02 10:30:00' > c", 3),
                ("c <= '2026-05-01 23:59:59.999999'", 2),
                ("c BETWEEN '2026-05-02 10:45:00' AND '2026-05-03 00:00:00'", 3),
                // Both ends in one day name that day, and DEFAULT does not have it.
                ("c BETWEEN '2026-05-02 10:00:00' AND '2026-05-02 23:00:00'", 1),
                ("c >= '2026-05-02' AND c < '2026-05-02 12:00:00'", 1),
                ("c = '2026-05-02 10:30:00' AND c > '2026-05-03'", 0),
                ("c = '2026-07-01 00:00:00'", 1),
                ("c = DATE '2026-05-02'", 1),
                ("c >= DATE '2026-05-04'", 2),
                ("c < DATE '2026-05-02'", 3),
                ("c > DATE '2026-05-03'", 3),
                ("c <= DATE '2026-05-01'", 2),
                ("c IS NULL", 1),
                ("c = NULL", 0),
                (
                    "c IN (TIMESTAMP '2026-05-02 10:30:00', TIMESTAMP '2026-05-03 10:30:00')",
                    2,
                ),
                ("c IN ('2026-05-02 10:30:00', '2026-05-02 10:45:00', NULL)", 1),
                ("c IN (DATE '2026-05-02', DATE '2026-05-03')", 3),
                ("c IN (DATE '2026-05-02', TIMESTAMP '2026-05-02 10:30:00')", 1),
                ("c IN (DATE '2026-05-04', TIMESTAMP '2026-05-03 10:30:00')", 3),
                // Nothing is known of these.
                ("c IS NOT NULL", 5),
                ("c <> '2026-05-02 10:30:00'", 5),
                ("c NOT IN (TIMESTAMP '2026-05-02 10:30:00')", 5),
                ("c = '2026-05-02 10:30:00' OR id = 3", 5),
                ("day(c) = 2", 5),
                ("c < now() - INTERVAL '1 day'", 5),
            ],
        );
        // 10:45 is after 10:30 and of the same day.
        assert_eq!(read(&db, "c > '2026-05-04 10:30:00'", &[]).0, 3, "{column}");
        assert_eq!(
            read(
                &db,
                "c IN (TIMESTAMP '2026-05-02 10:30:00', TIMESTAMP '2026-05-02 10:45:00', NULL)",
                &[]
            ),
            (2, 1),
            "{column}"
        );
        assert_eq!(
            read(&db, "c IN ('2026-05-02 10:30:00', '2026-05-02 10:45:00', NULL)", &[]),
            (0, 1),
            "{column}"
        );
        // As parameters, whatever a client sends them as.
        let at = |text: &str| {
            let cast = format!("SELECT '{text}'::timestamp");
            db.query(&cast, &[]).unwrap()[0].values[0].clone()
        };
        let text = |text: &str| Value::String(text.to_string());
        for params in [
            [at("2026-05-02 10:30:00"), at("2026-05-02 23:00:00")],
            [text("2026-05-02 10:30:00"), text("2026-05-02 23:00:00")],
        ] {
            assert_eq!(read(&db, "c >= $1 AND c < $2", &params), (2, 1), "{column}");
            assert_eq!(read(&db, "c = $1", &params[..1]), (1, 1), "{column}");
            assert_eq!(read(&db, "$1 < c", &params[..1]).1, 4, "{column}");
        }
        assert_eq!(
            read(&db, "c IN ($1)", &[at("2026-05-02 10:30:00")]),
            (1, 1),
            "{column}"
        );
        assert_eq!(
            read(&db, "c IN ($1)", &[text("2026-05-02 10:30:00")]),
            (0, 1),
            "{column}"
        );
        // UPDATE and DELETE find the partitions the same way.
        reset_last_pruning();
        run(&db, "UPDATE t SET id = 700 WHERE c = '2026-05-02 10:30:00'");
        assert_eq!(rows(&db, "SELECT id FROM t WHERE id = 700", &[]), ["700"]);
    }

    let days: Vec<String> = (1..=4).map(|day| format!("'2026-05-{day:02}'")).collect();
    let mut days: Vec<&str> = days.iter().map(String::as_str).collect();
    days.extend(["'2026-04-30'", "NULL"]);
    let db = twins("DATE", "RANGE (day(c))", DAYS, &days);
    check(
        &db,
        "DATE",
        &[
            ("c = '2026-05-02'", 1),
            ("c > '2026-05-03'", 3),
            ("c < DATE '2026-05-02'", 3),
            ("c IN ('2026-05-02', '2026-05-04')", 2),
            ("c IN (DATE '2026-05-02', DATE '2026-05-04')", 2),
            ("c IS NULL", 1),
        ],
    );

    let months = |column| {
        twins(
            column,
            "RANGE (month(c)) INTERVAL ('1 month')",
            &[],
            &[
                "'2026-01-31'",
                "'2026-02-01'",
                "'2026-02-28'",
                "'2026-03-15'",
                "'2026-04-01'",
                "'2026-12-31'",
            ],
        )
    };
    for column in ["DATE", "TIMESTAMP", "TIMESTAMPTZ"] {
        check(
            &months(column),
            column,
            &[
                ("c = '2026-02-28'", 1),
                ("c >= '2026-02-15' AND c < '2026-04-01'", 3),
                ("c > '2026-03-20'", 3),
                ("c < '2026-02-01'", 2),
                ("c = '2025-02-28'", 0),
            ],
        );
        let db = twins(
            column,
            "LIST (year(c)) AUTOMATIC",
            &[],
            &["'1969-12-31'", "'1970-01-01'", "'2025-06-01'", "'2026-01-01'"],
        );
        check(
            &db,
            column,
            &[
                ("c = '1969-12-31'", 1),
                ("c < '1970-01-01'", 2),
                ("c >= '2025-01-01'", 2),
                ("c BETWEEN '1970-01-01' AND '2025-12-31'", 2),
            ],
        );
    }

    for column in ["TIMESTAMP", "TIMESTAMPTZ"] {
        let db = twins(
            column,
            "RANGE (hour(c)) INTERVAL ('1 hour')",
            &[],
            &[
                "'2026-05-01 09:59:59.999999'",
                "'2026-05-01 10:00:00'",
                "'2026-05-01 10:45:00'",
                "'2026-05-01 11:00:00'",
                "'2026-05-01 23:30:00'",
            ],
        );
        check(
            &db,
            column,
            &[
                ("c > '2026-05-01 10:30:00'", 3),
                ("c = '2026-05-01 10:45:00'", 1),
                ("c = DATE '2026-05-01'", 4),
                ("c < '2026-05-01 10:00:00'", 2),
                ("c IN ('2026-05-01 10:00:00', '2026-05-01 10:45:00')", 1),
            ],
        );
        assert_eq!(read(&db, "c > '2026-05-01 10:30:00'", &[]).0, 3, "{column}");
    }

    for column in ["SMALLINT", "INT", "BIGINT"] {
        let db = twins(
            column,
            "RANGE (truncate(c, 10))",
            &[
                "FOR VALUES FROM (MINVALUE) TO (-10)",
                "FOR VALUES FROM (-10) TO (0)",
                "FOR VALUES FROM (0) TO (10)",
                "FOR VALUES FROM (10) TO (MAXVALUE)",
            ],
            &["-25", "-11", "-10", "-1", "0", "1", "7", "9", "10", "25"],
        );
        check(
            &db,
            column,
            &[
                ("c = 7", 1),
                ("7 = c", 1),
                ("c > 7", 2),
                ("c <= -1", 2),
                ("c < 0", 3),
                ("c >= -10 AND c <= -1", 1),
                ("c BETWEEN 1 AND 9", 1),
                ("c IN (1, 7, 9)", 1),
                ("c IN (-25, 7)", 2),
                ("c = 7.0", 4),
                ("c <> 7", 4),
            ],
        );
    }

    for column in ["TEXT", "VARCHAR(20)"] {
        let db = twins(
            column,
            "LIST (truncate(c, 2)) AUTOMATIC",
            &[],
            &["''", "'a'", "'ab1'", "'ab2'", "'cd'", "'\u{e9}\u{e9}\u{e9}'"],
        );
        check(
            &db,
            column,
            &[
                ("c = 'ab2'", 1),
                ("c IN ('ab1', 'ab2')", 1),
                ("c IN ('ab1', 'cd')", 2),
                ("c > 'ab1'", 3),
                ("c < 'ab1'", 3),
                ("c >= 'ab' AND c <= 'ab9'", 1),
                ("c = ''", 1),
                ("upper(c) = 'AB1'", 5),
            ],
        );
    }
}

#[test]
fn bucket_finds_equal_values_of_every_type() {
    let quoted = |values: &[&str], cast: &str| -> Vec<String> {
        values.iter().map(|value| format!("'{value}'{cast}")).collect()
    };
    let numbers: Vec<String> = (-6..14).map(|n| (n * 37).to_string()).collect();
    let times: Vec<String> = (0..12).map(|n| format!("'{:02}:{:02}:00'::time", n, n * 4)).collect();
    let uuids: Vec<String> = (0..12)
        .map(|n| format!("'00000000-0000-0000-0000-{:012}'::uuid", n * 7))
        .collect();
    let bytes: Vec<String> = (0..12).map(|n| format!("'\\x{:02x}ff'::bytea", n * 9)).collect();
    let dates: Vec<String> = (1..13).map(|n| format!("'2026-{n:02}-0{}'::date", 1 + n % 9)).collect();
    let instants: Vec<String> = (1..13)
        .map(|n| format!("'2026-{n:02}-05 {n:02}:00:00.00000{}'::timestamp", n % 10))
        .collect();
    let texts = quoted(
        &["", "a", "ab", "acme", "\u{e9}", "a b", "1", "2", "3", "x", "y", "z"],
        "",
    );
    let decimals: Vec<String> = ["1.5", "0", "-2.25", "100", "7", "8", "9.125", "10", "11", "12"]
        .map(|n| format!("{n}::numeric"))
        .to_vec();
    for (column, values) in [
        ("SMALLINT", &numbers),
        ("INT", &numbers),
        ("BIGINT", &numbers),
        ("NUMERIC", &decimals),
        ("TEXT", &texts),
        ("VARCHAR(10)", &texts),
        ("BYTEA", &bytes),
        ("DATE", &dates),
        ("TIME", &times),
        ("TIMESTAMP", &instants),
        ("TIMESTAMPTZ", &instants),
        ("UUID", &uuids),
    ] {
        let values: Vec<&str> = values.iter().map(String::as_str).collect();
        let db = twins(column, "LIST (bucket(c, 4)) AUTOMATIC", &[], &values);
        let made: usize = one(&db, "SELECT count(*) FROM pg_partition_tree('t') WHERE level = 1")
            .parse()
            .unwrap();
        assert!((3..=4).contains(&made), "{column}: {made}");
        for value in &values {
            assert_eq!(read(&db, &format!("c = {value}"), &[]), (1, 1), "{column}: {value}");
        }
        let (found, scanned) = read(&db, &format!("c IN ({}, {})", values[0], values[0]), &[]);
        assert_eq!((found, scanned), (1, 1), "{column}");
        let (found, scanned) = read(&db, &format!("c IN ({}, NULL)", values[0]), &[]);
        assert_eq!((found, scanned), (1, 1), "{column}");
        let (found, _) = read(&db, &format!("c IN ({}, {})", values[0], values[1]), &[]);
        assert_eq!(found, 2, "{column}");
        // All the values there are lie in no more partitions than there are.
        assert_eq!(
            read(&db, &format!("c IN ({})", values.join(", ")), &[]).1,
            made,
            "{column}"
        );
        // Neighbours are not in neighbouring buckets.
        for condition in [
            format!("c > {}", values[3]),
            format!("c <= {}", values[3]),
            format!("c BETWEEN {} AND {}", values[2], values[3]),
        ] {
            assert_eq!(read(&db, &condition, &[]).1, made, "{column}: {condition}");
        }
        check(&db, column, &[("c IS NULL", 0), ("c IS NOT NULL", made)]);
    }
    let instants: Vec<&str> = instants.iter().map(String::as_str).collect();
    let db = twins("TIMESTAMP", "LIST (bucket(c, 64)) AUTOMATIC", &[], &instants);
    let made = one(&db, "SELECT count(*) FROM pg_partition_tree('t') WHERE level = 1");
    // A date is many moments, of any bucket.
    assert_eq!(read(&db, "c = DATE '2026-03-05'", &[]).1.to_string(), made);
    assert_eq!(read(&db, "c IN (DATE '2026-03-05')", &[]).1.to_string(), made);
}

#[test]
fn a_condition_reaches_every_element_over_its_column() {
    let db = twins(
        "TIMESTAMP",
        "RANGE (day(c), bucket(id, 4))",
        &[
            "FOR VALUES FROM ('2026-05-01', MINVALUE) TO ('2026-05-01', 2)",
            "FOR VALUES FROM ('2026-05-01', 2) TO ('2026-05-02', MINVALUE)",
            "FOR VALUES FROM ('2026-05-02', MINVALUE) TO ('2026-05-02', 2)",
            "FOR VALUES FROM ('2026-05-02', 2) TO ('2026-05-05', MINVALUE)",
            "DEFAULT",
        ],
        &moments().iter().map(String::as_str).collect::<Vec<_>>(),
    );
    check(
        &db,
        "two elements",
        &[
            ("c >= '2026-05-01 01:00:00' AND c < '2026-05-01 12:00:00' AND id = 1", 1),
            ("c = '2026-05-02 10:30:00' AND id = 5", 1),
            ("c >= '2026-05-01 01:00:00' AND c < '2026-05-01 12:00:00'", 3),
            ("id = 1", 5),
        ],
    );
    let halves = &[
        "FOR VALUES WITH (MODULUS 2, REMAINDER 0)",
        "FOR VALUES WITH (MODULUS 2, REMAINDER 1)",
    ];
    let numbers: Vec<String> = (0..20).map(|n| n.to_string()).collect();
    let numbers: Vec<&str> = numbers.iter().map(String::as_str).collect();
    // The column itself, and two transforms of it.
    let db = twins("INT", "HASH (c, bucket(c, 5), truncate(c, 10))", halves, &numbers);
    check(
        &db,
        "one column thrice",
        &[("c = 7", 1), ("c IN (7)", 1), ("c >= 7", 2)],
    );
    // Ends that meet are one value, for plain columns too.
    let db = twins("INT", "HASH (c)", halves, &numbers);
    check(
        &db,
        "plain hash",
        &[
            ("c >= 7 AND c <= 7", 1),
            ("c BETWEEN 7 AND 7", 1),
            ("c > 6 AND c < 8", 2),
        ],
    );
    let db = twins(
        "TEXT",
        "LIST (c)",
        &["FOR VALUES IN ('a')", "FOR VALUES IN ('b')", "DEFAULT"],
        &["'a'", "'b'"],
    );
    check(
        &db,
        "plain list",
        &[("c >= 'a' AND c <= 'a'", 1), ("c >= 'a' AND c < 'b'", 2)],
    );

    // Range-to-point pinning on LIST (day(c)) and HASH (day(c)), plus string IN on INT.
    let moments = moments();
    let moments: Vec<&str> = moments.iter().map(String::as_str).collect();
    let db = twins(
        "TIMESTAMP",
        "LIST (day(c))",
        &[
            "FOR VALUES IN ('2026-05-01')",
            "FOR VALUES IN ('2026-05-02')",
            "FOR VALUES IN ('2026-05-03')",
            "DEFAULT",
        ],
        &moments,
    );
    assert_eq!(
        read(&db, "c >= '2026-05-02 01:00:00' AND c < '2026-05-02 12:00:00'", &[]),
        (2, 1)
    );
    let db = twins(
        "TIMESTAMP",
        "HASH (day(c))",
        &[
            "FOR VALUES WITH (MODULUS 4, REMAINDER 0)",
            "FOR VALUES WITH (MODULUS 4, REMAINDER 1)",
            "FOR VALUES WITH (MODULUS 4, REMAINDER 2)",
            "FOR VALUES WITH (MODULUS 4, REMAINDER 3)",
        ],
        &moments,
    );
    assert_eq!(
        read(&db, "c >= '2026-05-02 01:00:00' AND c < '2026-05-02 12:00:00'", &[]),
        (2, 1)
    );
    let db = twins("INT", "HASH (c)", halves, &numbers);
    assert_eq!(read(&db, "c IN ('7')", &[]), (1, 2));
}

/// Constants whose text is read in more than one way, and NaN, which sorts greatest in PostgreSQL.
#[test]
fn constants_that_say_less_than_they_seem() {
    let values = [
        "'2026-05-01 22:30:00'",
        "'2026-05-02 00:30:00'",
        "'2026-05-02 02:30:00'",
        "now()",
        "date_trunc('day', now())",
        "NULL",
    ];
    for by in ["RANGE (day(c))", "RANGE (c)"] {
        for column in ["TIMESTAMP", "TIMESTAMPTZ"] {
            let db = twins(column, by, DAYS, &values);
            for text in [
                "2026-05-02T00:30:00+02:00",
                "2026-05-02 00:30:00+02",
                "2026-05-02T00:30:00Z",
                "today",
                "now",
                "2026-05-02 00:30",
                "nonsense",
                "",
            ] {
                for op in ["=", "<", "<=", ">", ">="] {
                    same(&db, &format!("c {op} '{text}'"));
                    same(&db, &format!("'{text}' {op} c"));
                }
                same(&db, &format!("c IN ('{text}')"));
                same(&db, &format!("c BETWEEN '{text}' AND '2026-05-04'"));
            }
            check(&db, by, &[("c = '2026-05-02 00:30:00'", 1), ("c = NULL", 0)]);
        }
    }
    // More digits than a key keeps.
    let db = twins(
        "TIMESTAMP",
        "RANGE (c)",
        &[
            "FOR VALUES FROM (MINVALUE) TO ('2026-05-01 00:00:00.000001')",
            "FOR VALUES FROM ('2026-05-01 00:00:00.000001') TO (MAXVALUE)",
        ],
        &[
            "'2026-05-01 00:00:00.0000012'",
            "'2026-05-01 00:00:00.000001'",
            "'2026-05-01 00:00:00.000002'",
        ],
    );
    for op in ["=", "<", "<=", ">", ">="] {
        for text in [
            "2026-05-01 00:00:00.0000015",
            "2026-05-01 00:00:00.000001",
            "2026-05-01 00:00:00.0000012",
        ] {
            same(&db, &format!("c {op} '{text}'"));
        }
    }

    let db = twins(
        "DOUBLE PRECISION",
        "RANGE (c)",
        &[
            "FOR VALUES FROM (MINVALUE) TO (0)",
            "FOR VALUES FROM (0) TO (10)",
            "FOR VALUES FROM (10) TO (MAXVALUE)",
        ],
        &["-1.5", "0", "5", "50", "'NaN'::float8"],
    );
    for (condition, expected_count, expected_scanned) in [
        ("c = 'NaN'::float8", 1, 1),
        ("c < 'NaN'::float8", 4, 3),
        ("c > 'NaN'::float8", 0, 1),
        ("c <= 'NaN'::float8", 5, 3),
        ("c >= 'NaN'::float8", 1, 1),
        ("c BETWEEN 1::float8 AND 'NaN'::float8", 3, 2),
        ("c IN ('NaN'::float8, 5::float8)", 2, 2),
        ("c BETWEEN 1 AND 'NaN'::float8", 3, 3),
        ("c IN ('NaN'::float8, 5)", 2, 3),
    ] {
        assert_eq!(read(&db, condition, &[]), (expected_count, expected_scanned), "{condition}");
    }
    check(&db, "floats", &[("c = 5::float8", 1), ("c < 0::float8", 1)]);

    let db = twins(
        "REAL",
        "RANGE (c)",
        &[
            "FOR VALUES FROM (MINVALUE) TO (0)",
            "FOR VALUES FROM (0) TO (10)",
            "FOR VALUES FROM (10) TO (MAXVALUE)",
        ],
        &["-1.5", "0", "5", "50", "'NaN'::float4"],
    );
    for (condition, expected_count, expected_scanned) in [
        ("c = 'NaN'::float4", 1, 1),
        ("c < 'NaN'::float4", 4, 3),
        ("c > 'NaN'::float4", 0, 1),
        ("c <= 'NaN'::float4", 5, 3),
        ("c >= 'NaN'::float4", 1, 1),
        ("c BETWEEN 1::float4 AND 'NaN'::float4", 3, 2),
        ("c IN ('NaN'::float4, 5::float4)", 2, 2),
        ("c BETWEEN 1 AND 'NaN'::float4", 3, 3),
        ("c IN ('NaN'::float4, 5)", 2, 3),
    ] {
        assert_eq!(read(&db, condition, &[]), (expected_count, expected_scanned), "{condition}");
    }
    check(&db, "float4", &[("c = 5::float4", 1), ("c < 0::float4", 1)]);
}

/// Documents with an id of their own, a partition for each day.
fn documents(db: &EmbeddedDatabase) {
    run(
        db,
        "CREATE TABLE docs (id INT PRIMARY KEY, ts TIMESTAMP, note TEXT) \
         PARTITION BY RANGE (day(ts)) INTERVAL ('1 day')",
    );
    run(
        db,
        "INSERT INTO docs SELECT i, TIMESTAMP '2026-05-01 10:00:00' + i * INTERVAL '6 hours', 'n' || i \
         FROM generate_series(0, 19) AS i",
    );
}

fn place_of(db: &EmbeddedDatabase, id: i32) -> String {
    let places = places(db, "docs", &format!("id = {id}"));
    assert_eq!(places.len(), 1, "{id}: {places:?}");
    places[0].clone()
}

#[test]
fn any_primary_key() {
    let db = database();
    documents(&db);
    assert_eq!(places(&db, "docs", "true").len(), 6);

    // The key is one key for all days.
    assert_eq!(
        state(&db, "INSERT INTO docs VALUES (3, '2026-07-01', 'again')"),
        "23505"
    );
    assert_eq!(
        state(
            &db,
            "INSERT INTO docs VALUES (50, '2026-07-01', 'a'), (50, '2026-07-02', 'b')"
        ),
        "23505"
    );
    assert_eq!(state(&db, "UPDATE docs SET id = 3 WHERE id = 19"), "23505");
    assert_eq!(
        state(&db, "UPDATE docs SET id = 3, ts = '2026-07-01' WHERE id = 19"),
        "23505"
    );
    assert_eq!(one(&db, "SELECT count(*) FROM docs"), "20");

    // The row of an upsert is where its key is, and goes where the new value says.
    let before = place_of(&db, 3);
    run(
        &db,
        "INSERT INTO docs VALUES (3, '2026-05-06', 'moved') \
         ON CONFLICT (id) DO UPDATE SET ts = excluded.ts, note = excluded.note",
    );
    assert_ne!(place_of(&db, 3), before);
    assert_eq!(
        rows(&db, "SELECT note, ts::date FROM docs WHERE id = 3", &[]),
        ["moved|'2026-05-06'"]
    );
    run(
        &db,
        "INSERT INTO docs VALUES (3, '2026-05-01', 'no') ON CONFLICT DO NOTHING",
    );
    run(
        &db,
        "INSERT INTO docs VALUES (3, '2026-05-01', 'kept') ON CONFLICT (id) DO UPDATE SET note = 'kept'",
    );
    assert_eq!(
        rows(&db, "SELECT note, ts::date FROM docs WHERE id = 3", &[]),
        ["kept|'2026-05-06'"]
    );
    // An UPDATE moves a row, and its key stays taken.
    run(&db, "UPDATE docs SET ts = ts + INTERVAL '3 days' WHERE id = 4");
    assert_eq!(state(&db, "INSERT INTO docs VALUES (4, '2026-05-02', 'x')"), "23505");
    run(&db, "DELETE FROM docs WHERE id = 4");
    run(&db, "INSERT INTO docs VALUES (4, '2026-05-02', 'x')");

    // Others may refer to it.
    run(
        &db,
        "CREATE TABLE refs (id INT PRIMARY KEY, doc INT REFERENCES docs(id))",
    );
    run(&db, "INSERT INTO refs SELECT i, i FROM generate_series(0, 19) AS i");
    assert_eq!(state(&db, "INSERT INTO refs VALUES (90, 90)"), "23503");
    assert_eq!(state(&db, "DELETE FROM docs WHERE id = 7"), "23503");
    run(&db, "UPDATE docs SET ts = '2026-05-03' WHERE id = 7");
    run(&db, "DELETE FROM refs WHERE doc = 7");
    run(&db, "DELETE FROM docs WHERE id = 7");

    // Another key, which must be one already.
    run(&db, "UPDATE docs SET note = 'same' WHERE id IN (0, 19)");
    assert_eq!(
        state(&db, "ALTER TABLE docs ADD CONSTRAINT by_note UNIQUE (note)"),
        "23505"
    );
    assert_eq!(state(&db, "CREATE UNIQUE INDEX docs_note ON docs (note)"), "23505");
    run(&db, "UPDATE docs SET note = 'other' WHERE id = 19");
    run(&db, "CREATE UNIQUE INDEX docs_note ON docs (note)");
    assert_eq!(
        state(&db, "INSERT INTO docs VALUES (60, '2026-07-01', 'same')"),
        "23505"
    );
    assert_eq!(
        state(&db, "CREATE UNIQUE INDEX some ON docs (note) WHERE id > 5"),
        "0A000"
    );

    // Ids that count up by themselves do not start again in each partition.
    run(
        &db,
        "CREATE TABLE counted (id INTEGER PRIMARY KEY, ts TIMESTAMP) PARTITION BY RANGE (day(ts)) INTERVAL ('1 day')",
    );
    for day in 1..=3 {
        run(
            &db,
            &format!("INSERT INTO counted (ts) VALUES ('2026-05-0{day}'), ('2026-05-0{day} 12:00:00')"),
        );
    }
    assert_eq!(one(&db, "SELECT count(DISTINCT id), count(*) FROM counted"), "6|6");
    // The id of a tenant is not one to count up.
    run(
        &db,
        "CREATE TABLE of_tenant (tenant INT, id INT, PRIMARY KEY (tenant, id)) PARTITION BY LIST (bucket(tenant, 4)) \
         AUTOMATIC",
    );
    assert_eq!(state(&db, "INSERT INTO of_tenant (id) VALUES (1)"), "23502");

    // Any other expression has no such keys.
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no (id INT PRIMARY KEY, s TEXT) PARTITION BY LIST (lower(s))"
        ),
        "0A000"
    );
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no (id INT PRIMARY KEY, s TEXT) PARTITION BY RANGE (bucket(id, 4), lower(s))"
        ),
        "0A000"
    );
}

#[test]
fn two_sessions_do_not_store_one_id_twice() {
    let db = database();
    documents(&db);
    let ids = 200..240;
    let stored: usize = std::thread::scope(|scope| {
        let writers: Vec<_> = (0..4)
            .map(|writer| {
                let (db, ids) = (&db, ids.clone());
                scope.spawn(move || {
                    let session = db
                        .create_session("writer", heliosdb_nano::session::IsolationLevel::ReadCommitted)
                        .unwrap();
                    ids.filter(|id| {
                        let sql = format!(
                            "INSERT INTO docs VALUES ({id}, '2026-05-0{} 01:00:00', NULL)",
                            writer + 1
                        );
                        match db.execute_for_session(session, &sql) {
                            Ok(_) => true,
                            Err(e) => {
                                assert_eq!(sqlstate_for_error(&e), "23505", "{e}");
                                false
                            }
                        }
                    })
                    .count()
                })
            })
            .collect();
        writers.into_iter().map(|writer| writer.join().unwrap()).sum()
    });
    assert_eq!(stored, 40);
    assert_eq!(
        one(&db, "SELECT count(*), count(DISTINCT id) FROM docs WHERE id >= 200"),
        "40|40"
    );
}

/// `ALTER TABLE .. PARTITION BY` a table that has keys and rows.
#[test]
fn a_table_with_keys_becomes_partitioned() {
    let db = database();
    run(
        &db,
        "CREATE TABLE docs (id INT PRIMARY KEY, ts TIMESTAMP, note TEXT UNIQUE)",
    );
    run(
        &db,
        "INSERT INTO docs VALUES (1, '2026-05-01', 'a'), (2, '2026-05-02', 'b'), (3, '2026-05-02', 'c')",
    );
    run(&db, "ALTER TABLE docs PARTITION BY RANGE (day(ts)) INTERVAL ('1 day')");
    // The keys of the rows that are in no partition yet are taken as well.
    for again in ["(1, '2026-05-09', 'x')", "(8, '2026-05-09', 'a')"] {
        assert_eq!(state(&db, &format!("INSERT INTO docs VALUES {again}")), "23505");
    }
    run(
        &db,
        "INSERT INTO docs VALUES (1, '2026-05-09', 'x') ON CONFLICT DO NOTHING",
    );
    let upsert = "INSERT INTO docs VALUES (1, '2026-05-09', 'x') ON CONFLICT (id) DO UPDATE SET note = 'x'";
    assert_eq!(state(&db, upsert), "23505");
    run(&db, "INSERT INTO docs VALUES (4, '2026-05-02', 'd')");
    assert_eq!(state(&db, "UPDATE docs SET id = 4 WHERE id = 1"), "23505");
    assert_eq!(state(&db, "UPDATE docs SET id = 1 WHERE id = 4"), "23505");
    run(&db, "DELETE FROM docs WHERE id = 4");
    run(&db, "ALTER TABLE docs REDISTRIBUTE");
    assert_eq!(places(&db, "docs", "true").len(), 2);
    assert_eq!(one(&db, "SELECT count(*) FROM docs"), "3");
    assert_eq!(state(&db, "INSERT INTO docs VALUES (1, '2026-05-09', 'x')"), "23505");
    assert_eq!(state(&db, "INSERT INTO docs VALUES (9, '2026-05-09', 'a')"), "23505");
    run(&db, "INSERT INTO docs VALUES (9, '2026-05-09', 'x')");
    // A partition that comes with rows brings no key a second time.
    run(
        &db,
        "CREATE TABLE more (id INT PRIMARY KEY, ts TIMESTAMP, note TEXT UNIQUE)",
    );
    run(&db, "INSERT INTO more VALUES (2, '2026-06-01', 'z')");
    let attach = "ALTER TABLE docs ATTACH PARTITION more FOR VALUES FROM ('2026-06-01') TO ('2026-06-02')";
    assert_eq!(state(&db, attach), "23505");
    run(&db, "UPDATE more SET id = 20");
    run(&db, attach);
    assert_eq!(state(&db, "INSERT INTO docs VALUES (20, '2026-05-01', 'y')"), "23505");
}

#[test]
fn branches_of_a_table_with_a_shared_key() {
    let db = database();
    documents(&db);
    run(
        &db,
        "CREATE TABLE free (ts TIMESTAMP, n INT) PARTITION BY RANGE (day(ts))",
    );
    run(
        &db,
        "CREATE TABLE free_1 PARTITION OF free FOR VALUES FROM ('2026-05-01') TO ('2026-05-02')",
    );
    run(&db, "CREATE BRANCH b");
    run(&db, "USE BRANCH b");
    assert_eq!(
        state(&db, "INSERT INTO docs VALUES (3, '2026-05-01', 'again')"),
        "23505"
    );
    run(&db, "INSERT INTO docs VALUES (100, '2026-05-01', 'branch')");
    run(&db, "UPDATE docs SET ts = '2026-05-05' WHERE id = 0");
    // Its partitions are main's; those of a table that shares no key are not.
    let place = "PARTITION OF docs FOR VALUES FROM ('2026-08-01') TO ('2026-08-02')";
    assert_eq!(state(&db, &format!("CREATE TABLE docs_new {place}")), "0A000");
    assert_eq!(
        state(
            &db,
            "CREATE TABLE no (id INT PRIMARY KEY, ts TIMESTAMP) PARTITION BY RANGE (day(ts))"
        ),
        "0A000"
    );
    run(
        &db,
        "CREATE TABLE free_2 PARTITION OF free FOR VALUES FROM ('2026-05-02') TO ('2026-05-03')",
    );
    run(&db, "INSERT INTO free VALUES ('2026-05-02 10:00:00', 2)");
    run(
        &db,
        "CREATE TABLE there (id INT, ts TIMESTAMP, PRIMARY KEY (id, ts)) PARTITION BY RANGE (day(ts))",
    );
    run(
        &db,
        "CREATE TABLE there_1 PARTITION OF there FOR VALUES FROM ('2026-05-02') TO ('2026-05-03')",
    );
    run(&db, "INSERT INTO there VALUES (1, '2026-05-02 10:00:00')");
    assert_eq!(
        state(&db, "INSERT INTO there VALUES (1, '2026-05-02 10:00:00')"),
        "23505"
    );
    run(&db, "USE BRANCH main");
    run(&db, "MERGE BRANCH b INTO main");
    assert_eq!(one(&db, "SELECT count(*), count(DISTINCT id) FROM docs"), "21|21");
    assert_eq!(one(&db, "SELECT count(*) FROM docs WHERE ts = '2026-05-05'"), "1");
    assert_eq!(rows(&db, "SELECT n FROM free_2", &[]), ["2"]);
    assert_eq!(rows(&db, "SELECT id FROM there_1", &[]), ["1"]);

    // Both sides stored one key, on two days.
    run(&db, "CREATE BRANCH c");
    run(&db, "USE BRANCH c");
    run(&db, "INSERT INTO docs VALUES (300, '2026-05-01', 'c')");
    run(&db, "USE BRANCH main");
    run(&db, "INSERT INTO docs VALUES (300, '2026-05-02', 'main')");
    assert!(db.execute("MERGE BRANCH c INTO main").is_err());
    assert_eq!(rows(&db, "SELECT note FROM docs WHERE id = 300", &[]), ["main"]);
}

#[test]
fn a_reference_table_follows_a_transform() {
    let db = database();
    documents(&db);
    run(
        &db,
        "CREATE TABLE parts (pid INT PRIMARY KEY, doc INT NOT NULL, CONSTRAINT of_doc FOREIGN KEY (doc) \
         REFERENCES docs(id) ON DELETE CASCADE) PARTITION BY REFERENCE (of_doc)",
    );
    run(
        &db,
        "INSERT INTO parts SELECT i, i % 20 FROM generate_series(0, 59) AS i",
    );
    run(&db, "UPDATE docs SET ts = '2026-05-05 12:00:00' WHERE id = 1");
    // The parts of a document are together, and those of a day.
    assert_eq!(one(&db, "SELECT count(*) FROM parts"), "60");
    assert_eq!(places(&db, "parts", "doc = 1").len(), 1);
    let beside = rows(&db, &format!("SELECT id FROM {}", place_of(&db, 1)), &[]);
    let mirror = &places(&db, "parts", "doc = 1")[0];
    assert_eq!(rows(&db, &format!("SELECT DISTINCT doc FROM {mirror}"), &[]), beside);
    run(&db, "DELETE FROM docs WHERE id = 1");
    assert_eq!(one(&db, "SELECT count(*) FROM parts"), "57");
    let copy = through_sql(&db);
    assert_eq!(one(&copy, "SELECT count(*) FROM parts"), "57");
    assert_eq!(state(&copy, "INSERT INTO docs VALUES (2, '2026-05-01', 'x')"), "23505");
}

/// The database that a dump in SQL of `db` makes.
fn through_sql(db: &EmbeddedDatabase) -> EmbeddedDatabase {
    let dir = tempfile::tempdir().unwrap();
    let script = dir.path().join("all.sql");
    db.dump_sql(&script).unwrap();
    let copy = database();
    let script = std::fs::read_to_string(&script).unwrap();
    copy.execute_sql_script(&script)
        .unwrap_or_else(|e| panic!("{e}\n{script}"));
    copy
}

#[test]
fn dumps_of_transforms() {
    let db = database();
    for sql in [
        "CREATE TABLE by_day (ts TIMESTAMP, n INT) PARTITION BY RANGE (day(ts))",
        "CREATE TABLE by_day_1 PARTITION OF by_day FOR VALUES FROM ('2026-05-01') TO ('2026-05-02')",
        "CREATE TABLE by_day_2 PARTITION OF by_day DEFAULT",
        "INSERT INTO by_day VALUES ('2026-05-01 10:00:00', 1), ('2026-05-02 10:00:00', 2), (NULL, 3)",
        "CREATE TABLE by_month (tz TIMESTAMPTZ, d DATE, n INT) PARTITION BY RANGE (month(tz), month(d))",
        concat!(
            "CREATE TABLE by_month_1 PARTITION OF by_month ",
            "FOR VALUES FROM ('2026-05-01', MINVALUE) TO ('2026-06-01', MINVALUE)",
        ),
        "INSERT INTO by_month VALUES ('2026-05-31 23:00:00', '2026-01-31', 1)",
        "CREATE TABLE by_hour (ts TIMESTAMP, n INT) PARTITION BY RANGE (hour(ts)) INTERVAL ('1 hour')",
        "INSERT INTO by_hour VALUES ('2026-05-01 10:30:00', 1), ('2026-05-01 11:30:00', 2)",
        "CREATE TABLE by_year (d DATE, n INT) PARTITION BY LIST (year(d)) AUTOMATIC",
        "INSERT INTO by_year VALUES ('2025-05-01', 1), ('2026-05-01', 2)",
        "CREATE TABLE by_ten (k INT, n INT) PARTITION BY RANGE (truncate(k, 10))",
        "CREATE TABLE by_ten_1 PARTITION OF by_ten FOR VALUES FROM (MINVALUE) TO (0)",
        "CREATE TABLE by_ten_2 PARTITION OF by_ten FOR VALUES FROM (0) TO (MAXVALUE)",
        "INSERT INTO by_ten VALUES (-1, 1), (0, 2), (25, 3)",
        "CREATE TABLE by_prefix (s TEXT, n INT) PARTITION BY LIST (truncate(s, 2)) AUTOMATIC",
        "INSERT INTO by_prefix VALUES ('ab1', 1), ('ab2', 2), ('cd1', 3)",
        // No spelling in PostgreSQL.
        "CREATE TABLE by_bucket (k INT, n INT) PARTITION BY LIST (bucket(k, 4)) AUTOMATIC",
        "INSERT INTO by_bucket SELECT i, i FROM generate_series(1, 30) AS i",
        // A key there is none for in PostgreSQL, at two levels.
        "CREATE TABLE keyed (id INT PRIMARY KEY, ts TIMESTAMP, k INT) PARTITION BY RANGE (month(ts))",
        "CREATE TABLE keyed_5 PARTITION OF keyed FOR VALUES FROM ('2026-05-01') TO ('2026-06-01') \
         PARTITION BY LIST (bucket(k, 2))",
        "CREATE TABLE keyed_5_0 PARTITION OF keyed_5 FOR VALUES IN (0)",
        "CREATE TABLE keyed_5_1 PARTITION OF keyed_5 FOR VALUES IN (1)",
        "CREATE TABLE keyed_rest PARTITION OF keyed DEFAULT",
        "INSERT INTO keyed SELECT i, TIMESTAMP '2026-05-20 00:00:00' + i * INTERVAL '1 day', i \
         FROM generate_series(1, 25) AS i",
        // Its own table can be partitioned there, the partition of it cannot.
        "CREATE TABLE mixed (tenant TEXT, id INT, ts TIMESTAMP, PRIMARY KEY (tenant, id)) PARTITION BY LIST (tenant)",
        "CREATE TABLE mixed_a PARTITION OF mixed FOR VALUES IN ('a') PARTITION BY RANGE (day(ts)) INTERVAL ('1 day')",
        "CREATE TABLE mixed_b PARTITION OF mixed FOR VALUES IN ('b')",
        "INSERT INTO mixed VALUES ('a', 1, '2026-05-01'), ('a', 2, '2026-05-02'), ('b', 1, '2026-05-01')",
        // A key over the column itself is no different there.
        "CREATE TABLE own (ts TIMESTAMP, n INT, PRIMARY KEY (ts)) PARTITION BY RANGE (day(ts)) INTERVAL ('1 day')",
        "INSERT INTO own VALUES ('2026-05-01 10:00:00', 1), ('2026-05-02 10:00:00', 2)",
    ] {
        run(&db, sql);
    }
    let tables = [
        "by_day",
        "by_day_1",
        "by_month",
        "by_hour",
        "by_year",
        "by_ten",
        "by_ten_1",
        "by_prefix",
        "by_bucket",
        "keyed",
        "keyed_5",
        "keyed_5_0",
        "keyed_rest",
        "mixed",
        "mixed_a",
        "own",
    ];
    let contents = |db: &EmbeddedDatabase| -> Vec<Vec<String>> {
        tables
            .iter()
            .map(|table| rows(db, &format!("SELECT * FROM {table}"), &[]))
            .collect()
    };
    let keys = |db: &EmbeddedDatabase| {
        rows(
            db,
            concat!(
                "SELECT c.relname, pg_get_partkeydef(c.oid) FROM pg_class c ",
                "JOIN pg_partitioned_table t ON t.partrelid = c.oid",
            ),
            &[],
        )
    };
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("all.dump");
    db.dump_full(&file).unwrap();
    let mut whole = database();
    whole.restore_from_dump(&file).unwrap();
    for (how, copy) in [("dump", whole), ("script", through_sql(&db))] {
        assert_eq!(contents(&copy), contents(&db), "{how}");
        assert_eq!(keys(&copy), keys(&db), "{how}");
        // They are what they were for the rows to come.
        run(&copy, "INSERT INTO by_day VALUES ('2026-05-01 23:00:00', 9)");
        assert_eq!(rows(&copy, "SELECT n FROM by_day_1", &[]), ["1", "9"], "{how}");
        run(&copy, "INSERT INTO by_hour VALUES ('2026-05-01 12:30:00', 3)");
        assert_eq!(
            state(&copy, "INSERT INTO keyed VALUES (1, '2026-09-01', 1)"),
            "23505",
            "{how}"
        );
        assert_eq!(
            state(&copy, "INSERT INTO own VALUES ('2026-05-01 10:00:00', 3)"),
            "23505",
            "{how}"
        );
    }

    // For PostgreSQL.
    let script = dir.path().join("pg.sql");
    let manager = heliosdb_nano::storage::DumpManager::new(
        dir.path().to_path_buf(),
        heliosdb_nano::storage::DumpCompressionType::None,
    );
    manager
        .create_sql_dump_with(
            &script,
            &db,
            &heliosdb_nano::storage::SqlDumpOptions {
                dialect: heliosdb_nano::storage::DumpSqlDialect::Postgres,
                ..Default::default()
            },
        )
        .unwrap();
    let script = std::fs::read_to_string(&script).unwrap();
    let statement = |table: &str| {
        let start = script
            .find(&format!("CREATE TABLE IF NOT EXISTS \"{table}\" "))
            .unwrap_or_else(|| panic!("{table} is missing in:\n{script}"));
        let end = script[start..].find(";\n").unwrap();
        script[start..start + end].to_string()
    };
    for (table, clause) in [
        ("by_day", r#" PARTITION BY RANGE (("ts"::date))"#),
        (
            "by_month",
            concat!(
                r#" PARTITION BY RANGE ((date_trunc('month', ("tz" AT TIME ZONE 'UTC'))::date), "#,
                r#"(date_trunc('month', "d"::timestamp)::date))"#,
            ),
        ),
        ("by_hour", r#" PARTITION BY RANGE ((date_trunc('hour', "ts")))"#),
        ("by_year", r#" PARTITION BY LIST ((extract(year FROM "d")::int))"#),
        ("by_ten", r#" PARTITION BY RANGE (("k" - (("k" % 10) + 10) % 10))"#),
        ("by_prefix", r#" PARTITION BY LIST (("left"("s", 2)))"#),
        ("mixed", " PARTITION BY LIST (tenant)"),
    ] {
        let ddl = statement(table);
        assert!(ddl.ends_with(clause), "{ddl}");
    }
    for table in ["by_bucket", "keyed", "mixed_a", "own"] {
        let ddl = statement(table);
        assert!(!ddl.contains("PARTITION BY"), "{ddl}");
    }
    for (table, note) in [
        (
            "by_bucket",
            "-- NOT CARRIED: PARTITION BY LIST ((bucket(k, 4))) AUTOMATIC; this is one table",
        ),
        (
            "keyed",
            "-- NOT CARRIED: PARTITION BY RANGE ((month(ts))); this is one table",
        ),
    ] {
        assert!(script.contains(note), "{table}: {script}");
    }
    // One table with all rows, and no trace of its partitions.
    for gone in ["by_bucket_", "keyed_", "own_", "mixed_a_"] {
        assert!(!script.contains(gone), "{gone} in:\n{script}");
    }
    assert!(statement("keyed").contains("PRIMARY KEY"), "{script}");
    let rows_of = |table: &str| {
        let into = format!("INSERT INTO \"{table}\" ");
        script
            .lines()
            .filter(|line| line.starts_with(&into))
            .map(|line| line.matches("), (").count() + 1)
            .sum::<usize>()
    };
    let counted: Vec<usize> = ["by_bucket", "keyed", "mixed_a", "mixed_b", "own"]
        .map(rows_of)
        .to_vec();
    assert_eq!(counted, [30, 25, 2, 1, 2]);
}

#[test]
fn lifecycle_waits_for_the_month() {
    let db = database();
    run(
        &db,
        "CREATE TABLE log (ts TIMESTAMP, n INT) PARTITION BY RANGE (month(ts)) \
         LIFECYCLE (HOT '1 day' PRECISION F32, EXPIRE '10 days')",
    );
    // The bound is in the middle of January, the rows are those of all January.
    run(
        &db,
        "CREATE TABLE log_1 PARTITION OF log FOR VALUES FROM ('2026-01-01') TO ('2026-01-15')",
    );
    run(&db, "INSERT INTO log VALUES ('2026-01-31 23:00:00', 1)");
    run(
        &db,
        "ALTER TABLE log RUN PARTITION LIFECYCLE AS OF '2026-01-31 00:00:00'",
    );
    assert_eq!(one(&db, "SELECT count(*) FROM log"), "1");
    run(
        &db,
        "ALTER TABLE log RUN PARTITION LIFECYCLE AS OF '2026-02-10 00:00:00'",
    );
    assert_eq!(one(&db, "SELECT count(*) FROM log"), "1");
    run(
        &db,
        "ALTER TABLE log RUN PARTITION LIFECYCLE AS OF '2026-02-12 00:00:00'",
    );
    assert_eq!(one(&db, "SELECT count(*) FROM log"), "0");
    assert_eq!(state(&db, "SELECT * FROM log_1"), "42P01");

    // The day of the bound itself is in the partition when a later element ends there.
    run(
        &db,
        "CREATE TABLE d (ts TIMESTAMP, k INT) PARTITION BY RANGE (day(ts), bucket(k, 16)) \
         LIFECYCLE (HOT '1 day' PRECISION F32, EXPIRE '10 days')",
    );
    run(
        &db,
        "CREATE TABLE d_1 PARTITION OF d FOR VALUES FROM ('2026-01-01', MINVALUE) TO ('2026-01-15', 16)",
    );
    run(&db, "INSERT INTO d VALUES ('2026-01-15 23:00:00', 1)");
    run(&db, "ALTER TABLE d RUN PARTITION LIFECYCLE AS OF '2026-01-25 12:00:00'");
    assert_eq!(one(&db, "SELECT count(*) FROM d"), "1");
    run(&db, "ALTER TABLE d RUN PARTITION LIFECYCLE AS OF '2026-01-26 12:00:00'");
    assert_eq!(one(&db, "SELECT count(*) FROM d"), "0");

    // Years, multiples and buckets are no times.
    let policy = "LIFECYCLE (HOT '1 day' PRECISION F32, EXPIRE '10 days')";
    for item in ["year(ts)", "truncate(k, 10)", "bucket(ts, 4)"] {
        let columns = "(ts TIMESTAMP, k INT)";
        assert_eq!(
            state(
                &db,
                &format!("CREATE TABLE no {columns} PARTITION BY RANGE ({item}) {policy}")
            ),
            "0A000",
            "{item}"
        );
        run(&db, &format!("CREATE TABLE some {columns} PARTITION BY RANGE ({item})"));
        assert_eq!(
            state(&db, &format!("ALTER TABLE some SET PARTITION {policy}")),
            "0A000",
            "{item}"
        );
        run(&db, "DROP TABLE some");
        run(&db, &format!("CREATE TABLE plain {columns}"));
        assert_eq!(
            state(&db, &format!("ALTER TABLE plain PARTITION BY RANGE ({item}) {policy}")),
            "0A000",
            "{item}"
        );
        run(&db, "DROP TABLE plain");
    }
    run(
        &db,
        "ALTER TABLE d SET PARTITION LIFECYCLE (HOT '2 days' PRECISION F32, EXPIRE '20 days')",
    );
}

fn rows_in(db: &EmbeddedDatabase, session: heliosdb_nano::session::SessionId, sql: &str) -> Vec<String> {
    let mut out: Vec<String> = db
        .query_in_session(session, sql, &[])
        .unwrap_or_else(|e| panic!("session `{sql}`: {e}"))
        .iter()
        .map(|row| row.values.iter().map(shown).collect::<Vec<_>>().join("|"))
        .collect();
    out.sort();
    out
}

struct CurveRng(u64);

impl CurveRng {
    fn next_u64(&mut self) -> u64 {
        let mut x = self.0;
        x ^= x << 13;
        x ^= x >> 7;
        x ^= x << 17;
        self.0 = x;
        x
    }

    fn below(&mut self, bound: u64) -> u64 {
        self.next_u64() % bound
    }
}

#[test]
fn every_row_is_found_by_its_key_and_by_boxes() {
    for curve in ["HILBERT", "ZORDER"] {
        let db = database();
        run(
            &db,
            &format!(
                "CREATE TABLE curve_pts (id INT PRIMARY KEY, x INT, s TEXT, n NUMERIC, ts TIMESTAMP, v INT) \
                 PARTITION BY {curve} (x, s, n, ts) WITH (auto_split_rows = 8)"
            ),
        );
        run(&db, "CREATE UNIQUE INDEX curve_pts_v_idx ON curve_pts (v)");
        run(
            &db,
            "CREATE TABLE plain_pts (id INT PRIMARY KEY, x INT, s TEXT, n NUMERIC, ts TIMESTAMP, v INT)",
        );

        let texts = ["alpha", "beta", "gamma", "élan", "omega", "zz"];
        let mut batch = Vec::new();
        for i in 0..64_i32 {
            let x = if i % 11 == 0 {
                "NULL".to_string()
            } else {
                (((i * 7) % 40) - 10).to_string()
            };
            let s = if i % 13 == 0 {
                "NULL".to_string()
            } else {
                format!("'{}'", texts[usize::try_from(i).unwrap() % texts.len()])
            };
            let n = if i % 9 == 0 {
                "NULL".to_string()
            } else {
                format!("{:.2}", f64::from((i % 25) - 5) * 1.25)
            };
            let ts = if i % 17 == 0 {
                "NULL".to_string()
            } else {
                format!("'2026-05-{:02} {:02}:00:00'", 1 + (i % 10), i % 24)
            };
            batch.push(format!("({i}, {x}, {s}, {n}, {ts}, {})", 1000 + i));
        }
        run(&db, &format!("INSERT INTO curve_pts VALUES {}", batch.join(", ")));
        run(&db, &format!("INSERT INTO plain_pts VALUES {}", batch.join(", ")));

        assert_eq!(
            state(&db, "INSERT INTO curve_pts VALUES (1, 0, 'alpha', 1.0, '2026-05-01 00:00:00', 9999)"),
            "23505",
            "{curve} PK"
        );
        assert_eq!(
            state(&db, "INSERT INTO curve_pts VALUES (999, 0, 'alpha', 1.0, '2026-05-01 00:00:00', 1001)"),
            "23505",
            "{curve} UNIQUE"
        );

        run(&db, "ALTER TABLE curve_pts REBALANCE PARTITIONS");
        let part_count: usize = one(
            &db,
            "SELECT count(*) FROM pg_partition_tree('curve_pts') WHERE level = 1",
        )
        .parse()
        .unwrap();
        assert!(part_count >= 2, "{curve} expected split after rebalance, got {part_count}");

        for probe in [
            "SELECT id, v FROM curve_pts WHERE x = 4 AND s = 'omega' ORDER BY id",
            "SELECT id, v FROM curve_pts WHERE x BETWEEN -2 AND 8 AND n >= 0 AND n <= 12 ORDER BY id",
            "SELECT id, v FROM curve_pts WHERE s >= 'beta' AND s <= 'élan' ORDER BY id",
            "SELECT id, v FROM curve_pts WHERE ts >= '2026-05-02 00:00:00' AND ts < '2026-05-05 00:00:00' ORDER BY id",
            "SELECT id, v FROM curve_pts WHERE x IN (-3, 4, 18) ORDER BY id",
            "SELECT id, v FROM curve_pts WHERE x IS NULL ORDER BY id",
        ] {
            let plain_sql = probe.replace("curve_pts", "plain_pts");
            reset_last_pruning();
            let got = rows(&db, probe, &[]);
            let pruned = last_pruning();
            let want = rows(&db, &plain_sql, &[]);
            assert_eq!(got, want, "{curve}: {probe}");
            if probe.contains("x = 4 AND s = 'omega'") && part_count > 2 {
                let (total, scanned) = pruned.expect("pruning stats");
                assert_eq!(total, part_count);
                assert!(scanned < total, "{curve}: point query did not prune ({scanned}/{total})");
            }
        }
        assert_eq!(
            rows(&db, "SELECT id, x, s, n, ts, v FROM curve_pts ORDER BY id", &[]),
            rows(&db, "SELECT id, x, s, n, ts, v FROM plain_pts ORDER BY id", &[]),
            "{curve} full table match"
        );
    }
}

#[test]
fn random_statements_match_a_plain_table() {
    for (seed, curve) in [(41_u64, "HILBERT"), (73_u64, "ZORDER")] {
        let db = database();
        run(
            &db,
            &format!(
                "CREATE TABLE rng_t (id INT PRIMARY KEY, a INT, b TEXT, c DOUBLE PRECISION, tag INT) \
                 PARTITION BY {curve} (a, b, c) WITH (auto_split_rows = 6)"
            ),
        );
        run(
            &db,
            "CREATE TABLE rng_p (id INT PRIMARY KEY, a INT, b TEXT, c DOUBLE PRECISION, tag INT)",
        );

        let mut rng = CurveRng(seed);
        let words = ["ant", "bat", "cat", "dog", "elk", "fox"];
        for step in 0..80_i64 {
            let id = i64::try_from(rng.below(40)).unwrap();
            let a_val = i64::try_from(rng.below(30)).unwrap() - 5;
            let b_val = words[usize::try_from(rng.below(words.len() as u64)).unwrap()];
            let c_val = f64::from(u32::try_from(rng.below(50)).unwrap()) / 4.0 - 2.5;
            let tag = step;
            match rng.below(5) {
                0 | 1 => {
                    for tbl in ["rng_t", "rng_p"] {
                        let sql = format!(
                            "INSERT INTO {tbl} VALUES ({id}, {a_val}, '{b_val}', {c_val}, {tag}) \
                             ON CONFLICT (id) DO UPDATE SET a = EXCLUDED.a, b = EXCLUDED.b, \
                             c = EXCLUDED.c, tag = EXCLUDED.tag"
                        );
                        run(&db, &sql);
                    }
                }
                2 => {
                    for tbl in ["rng_t", "rng_p"] {
                        run(
                            &db,
                            &format!(
                                "UPDATE {tbl} SET a = {a_val}, b = '{b_val}', tag = {tag} WHERE id = {id}"
                            ),
                        );
                    }
                }
                3 => {
                    let lo = i64::try_from(rng.below(15)).unwrap() - 5;
                    let hi = lo + i64::try_from(rng.below(6)).unwrap();
                    for tbl in ["rng_t", "rng_p"] {
                        run(&db, &format!("DELETE FROM {tbl} WHERE a BETWEEN {lo} AND {hi}"));
                    }
                }
                _ => {
                    if step % 20 == 19 {
                        run(&db, "ALTER TABLE rng_t REBALANCE PARTITIONS");
                    } else {
                        let lo = i64::try_from(rng.below(15)).unwrap() - 5;
                        let hi = lo + 8;
                        let got = rows(
                            &db,
                            &format!("SELECT id, a, b, tag FROM rng_t WHERE a BETWEEN {lo} AND {hi}"),
                            &[],
                        );
                        let want = rows(
                            &db,
                            &format!("SELECT id, a, b, tag FROM rng_p WHERE a BETWEEN {lo} AND {hi}"),
                            &[],
                        );
                        assert_eq!(got, want, "{curve} step {step}");
                    }
                }
            }
        }
        assert_eq!(
            rows(&db, "SELECT id, a, b, c, tag FROM rng_t ORDER BY id", &[]),
            rows(&db, "SELECT id, a, b, c, tag FROM rng_p ORDER BY id", &[]),
            "{curve} final state"
        );
    }
}

#[test]
fn layout_follows_growth() {
    use heliosdb_nano::session::IsolationLevel;

    let db = database();
    run(
        &db,
        "CREATE TABLE grow_t (id INT PRIMARY KEY, a INT, b INT) \
         PARTITION BY HILBERT (a, b) WITH (auto_split_rows = 10)",
    );
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('grow_t') WHERE level = 1"),
        "1"
    );
    assert_eq!(
        one(&db, "SELECT cluster_id FROM hdb_curve_partitions WHERE parent_table LIKE '%grow_t'"),
        "0"
    );

    run(&db, "INSERT INTO grow_t VALUES (0, 1, 1)");
    assert_eq!(
        one(&db, "SELECT count(*) FROM pg_partition_tree('grow_t') WHERE level = 1"),
        "1"
    );
    assert_eq!(
        one(&db, "SELECT cluster_id FROM hdb_curve_partitions WHERE parent_table LIKE '%grow_t'"),
        "0"
    );

    for chunk in 0..5_i32 {
        let vals: Vec<String> = (1..=10)
            .map(|j| {
                let id = chunk * 10 + j;
                format!("({id}, {}, {})", id * 3, (id * 7) % 100)
            })
            .collect();
        run(&db, &format!("INSERT INTO grow_t VALUES {}", vals.join(", ")));
    }

    let part_count: usize = one(
        &db,
        "SELECT count(*) FROM pg_partition_tree('grow_t') WHERE level = 1",
    )
    .parse()
    .unwrap();
    assert!(part_count > 1, "expected growth splits, got {part_count}");
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM hdb_curve_partitions WHERE parent_table LIKE '%grow_t' AND settled = false"
        ),
        "0"
    );
    assert_eq!(
        one(
            &db,
            "SELECT sum(live_rows) FROM hdb_curve_partitions WHERE parent_table LIKE '%grow_t'"
        ),
        "51"
    );
    let owner_zones = rows(
        &db,
        "SELECT zones FROM hdb_curve_partitions WHERE parent_table LIKE '%grow_t' AND zones IS NOT NULL",
        &[],
    );
    assert_eq!(owner_zones.len(), part_count);

    run(&db, "CREATE ROLE viewer LOGIN");
    let viewer = db.create_session("viewer", IsolationLevel::ReadCommitted).unwrap();
    let hidden = rows_in(
        &db,
        viewer,
        "SELECT zones FROM hdb_curve_partitions WHERE parent_table LIKE '%grow_t'",
    );
    assert!(hidden.iter().all(|z| z == "NULL"), "non-owner saw zones: {hidden:?}");
    db.destroy_session(viewer).unwrap();

    run(&db, "ALTER TABLE grow_t REBALANCE PARTITIONS");
    assert_eq!(one(&db, "SELECT count(*) FROM grow_t"), "51");
    assert_eq!(
        one(
            &db,
            "SELECT sum(live_rows) FROM hdb_curve_partitions WHERE parent_table LIKE '%grow_t'"
        ),
        "51"
    );
}

#[test]
fn readers_and_writers_during_moves() {
    use heliosdb_nano::session::IsolationLevel;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;

    let db = Arc::new(database());
    run(
        &db,
        "CREATE TABLE conc_t (id INT PRIMARY KEY, a INT, b INT, v INT) \
         PARTITION BY HILBERT (a, b) WITH (auto_split_rows = 8)",
    );
    let seed: Vec<String> = (0..60_i32)
        .map(|i| format!("({i}, {}, {}, {})", i % 20, (i * 3) % 25, i * 10))
        .collect();
    run(&db, &format!("INSERT INTO conc_t VALUES {}", seed.join(", ")));

    let done = Arc::new(AtomicBool::new(false));
    std::thread::scope(|scope| {
        let db_r = Arc::clone(&db);
        let done_r = Arc::clone(&done);
        scope.spawn(move || {
            let reader_session = db_r.create_session("reader", IsolationLevel::RepeatableRead).unwrap();
            while !done_r.load(Ordering::Relaxed) {
                db_r.begin_transaction_for_session(reader_session).unwrap();
                let row_count = rows_in(
                    &db_r,
                    reader_session,
                    "SELECT count(*) FROM conc_t WHERE id >= 0 AND id < 60",
                );
                assert_eq!(row_count, ["60"], "reader missed or duplicated base rows");
                db_r.commit_transaction_for_session(reader_session).unwrap();
            }
            db_r.destroy_session(reader_session).unwrap();
        });

        let db_w = Arc::clone(&db);
        let done_w = Arc::clone(&done);
        scope.spawn(move || {
            for i in 60..100_i32 {
                let sql = format!("INSERT INTO conc_t VALUES ({i}, {}, {}, {})", i % 19, i % 23, i);
                for _ in 0..8 {
                    match db_w.execute(&sql) {
                        Ok(_) => break,
                        Err(e) if sqlstate_for_error(&e) == "40001" => {}
                        Err(e) => panic!("writer failed: {e}"),
                    }
                }
            }
            done_w.store(true, Ordering::Relaxed);
        });

        for _ in 0..3 {
            run(&db, "ALTER TABLE conc_t REBALANCE PARTITIONS");
        }
    });

    assert_eq!(one(&db, "SELECT count(*) FROM conc_t"), "100");
    assert_eq!(
        one(&db, "SELECT count(DISTINCT id) FROM conc_t"),
        "100"
    );
    assert_eq!(
        one(
            &db,
            "SELECT count(*) FROM hdb_curve_partitions WHERE parent_table LIKE '%conc_t' AND settled = false"
        ),
        "0"
    );
}

#[test]
fn an_old_snapshot_sees_everything() {
    let db = database();
    run(
        &db,
        "CREATE TABLE snap_t (id INT PRIMARY KEY, a INT, b INT, v INT) \
         PARTITION BY ZORDER (a, b) WITH (auto_split_rows = 8)",
    );
    let seed: Vec<String> = (0..40_i32)
        .map(|i| format!("({i}, {}, {}, {i})", i * 2, 40 - i))
        .collect();
    run(&db, &format!("INSERT INTO snap_t VALUES {}", seed.join(", ")));

    let mut part_before = std::collections::HashMap::new();
    let tree_before = rows(
        &db,
        "SELECT c.relname FROM pg_partition_tree('snap_t') t JOIN pg_class c ON c.oid = t.relid WHERE t.level > 0",
        &[],
    );
    for pname in &tree_before {
        for id_str in rows(&db, &format!("SELECT id FROM \"{pname}\" WHERE id >= 20"), &[]) {
            part_before.insert(id_str, pname.clone());
        }
    }

    let old_reader = db.create_session("old_r", IsolationLevel::RepeatableRead).unwrap();
    db.begin_transaction_for_session(old_reader).unwrap();
    let expected = rows_in(&db, old_reader, "SELECT id, a, b, v FROM snap_t ORDER BY id");
    assert_eq!(expected.len(), 40);

    let old_updater = db.create_session("old_u", IsolationLevel::RepeatableRead).unwrap();
    db.begin_transaction_for_session(old_updater).unwrap();
    assert_eq!(
        rows_in(&db, old_updater, "SELECT id FROM snap_t WHERE id = 20"),
        ["20"]
    );

    let old_box_updater = db.create_session("old_bu", IsolationLevel::RepeatableRead).unwrap();
    db.begin_transaction_for_session(old_box_updater).unwrap();
    assert_eq!(
        rows_in(&db, old_box_updater, "SELECT id FROM snap_t WHERE id = 20"),
        ["20"]
    );

    std::thread::sleep(std::time::Duration::from_millis(1100));
    let ts_before = one(&db, "SELECT CURRENT_TIMESTAMP::TIMESTAMP::TEXT");
    std::thread::sleep(std::time::Duration::from_millis(1100));

    let more: Vec<String> = (40..70_i32)
        .map(|i| format!("({i}, {}, {}, {i})", i * 3, i % 15))
        .collect();
    run(&db, &format!("INSERT INTO snap_t VALUES {}", more.join(", ")));
    run(&db, "ALTER TABLE snap_t REBALANCE PARTITIONS");
    run(&db, "UPDATE snap_t SET a = a + 100 WHERE id < 20");

    let tree_after = rows(
        &db,
        "SELECT c.relname FROM pg_partition_tree('snap_t') t JOIN pg_class c ON c.oid = t.relid WHERE t.level > 0",
        &[],
    );
    let mut moved_id: Option<i32> = None;
    for pname in &tree_after {
        for id_str in rows(
            &db,
            &format!("SELECT id FROM \"{pname}\" WHERE id >= 20 AND id < 40"),
            &[],
        ) {
            if part_before.get(&id_str).is_some_and(|old_p| old_p != pname) {
                moved_id = Some(id_str.parse().unwrap());
                break;
            }
        }
        if moved_id.is_some() {
            break;
        }
    }
    let moved_id = moved_id.expect("REBALANCE PARTITIONS moved at least one row with id in 20..40");
    let moved_a = moved_id * 2;
    let moved_b = 40 - moved_id;

    assert_eq!(
        rows_in(&db, old_reader, "SELECT id, a, b, v FROM snap_t ORDER BY id"),
        expected
    );
    assert_eq!(
        rows_in(&db, old_reader, "SELECT id, v FROM snap_t WHERE a = 10 ORDER BY id"),
        ["5|5"]
    );
    db.commit_transaction_for_session(old_reader).unwrap();
    db.destroy_session(old_reader).unwrap();

    // REPEATABLE READ UPDATE on a row relocated by REBALANCE PARTITIONS must fail with 40001
    // (never silently update 0 rows).
    for (sid, predicate) in [
        (old_updater, format!("id = {moved_id}")),
        (old_box_updater, format!("a = {moved_a} AND b = {moved_b}")),
    ] {
        let upd = db.execute_for_session(sid, &format!("UPDATE snap_t SET v = v + 1 WHERE {predicate}"));
        let err = match upd {
            Ok(affected) => {
                assert_eq!(
                    affected, 1,
                    "REPEATABLE READ UPDATE must see moved row ({predicate}), not 0 rows"
                );
                db.commit_transaction_for_session(sid)
                    .expect_err("REPEATABLE READ commit on moved row must fail 40001")
            }
            Err(err) => err,
        };
        assert_eq!(sqlstate_for_error(&err), "40001", "{predicate}: {err}");
        let _ = db.rollback_transaction_for_session(sid);
        db.destroy_session(sid).unwrap();
    }
    assert_eq!(
        one(&db, &format!("SELECT v FROM snap_t WHERE id = {moved_id}")),
        moved_id.to_string()
    );

    assert_eq!(
        rows(
            &db,
            &format!("SELECT id, a, b, v FROM snap_t AS OF TIMESTAMP '{ts_before}' ORDER BY id"),
            &[]
        ),
        expected
    );
}

const KILLED_CURVE_ENV: &str = "HDB_CURVE_KILLED_DIR";

#[test]
fn the_curve_killed_process() {
    let Ok(dir) = std::env::var(KILLED_CURVE_ENV) else {
        return;
    };
    let db = EmbeddedDatabase::new(dir).unwrap();
    let start: i64 = one(&db, "SELECT COALESCE(max(id), -1) + 1 FROM crash_curve")
        .parse()
        .unwrap();
    for id in start..i64::MAX {
        let a = (id * 11) % 97;
        let b = (id * 29) % 83;
        db.execute(&format!(
            "INSERT INTO crash_curve VALUES ({id}, {a}, {b}) ON CONFLICT DO NOTHING"
        ))
        .unwrap();
        if id % 18 == 17 {
            let _ = db.execute("ALTER TABLE crash_curve REBALANCE PARTITIONS");
        }
        println!("\nwritten {id}");
    }
}

#[test]
fn killed_again_and_again() {
    use std::io::{BufRead, BufReader};

    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        run(
            &db,
            "CREATE TABLE crash_curve (id INT PRIMARY KEY, a INT, b INT) \
             PARTITION BY HILBERT (a, b) WITH (auto_split_rows = 6)",
        );
    }

    let mut acknowledged = -1_i64;
    for delta in [16_i64, 20, 20] {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args(["--exact", "the_curve_killed_process", "--nocapture", "--test-threads", "1"])
            .env(KILLED_CURVE_ENV, dir.path())
            .stdout(std::process::Stdio::piped())
            .spawn()
            .unwrap();
        let target = acknowledged + delta;
        for line in BufReader::new(child.stdout.take().unwrap()).lines() {
            if let Some(raw) = line.unwrap().strip_prefix("written ") {
                acknowledged = raw.parse().unwrap();
                if acknowledged >= target {
                    break;
                }
            }
        }
        child.kill().unwrap();
        child.wait().unwrap();
        assert!(acknowledged >= target);

        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        for id in 0..=acknowledged {
            let found = rows(&db, &format!("SELECT id FROM crash_curve WHERE id = {id}"), &[]);
            assert_eq!(found, vec![id.to_string()], "row {id} lost or duplicated");
        }
        run(&db, "ALTER TABLE crash_curve REBALANCE PARTITIONS");
        let total: i64 = one(&db, "SELECT count(*) FROM crash_curve").parse().unwrap();
        assert!(total > acknowledged);
    }
}

#[cfg(all(feature = "ha-tier1", target_os = "linux"))]
#[test]
fn standby_follows() {
    use heliosdb_nano::replication::checkpoint_transfer::{
        OnlineCheckpointExport, ReceiverStaging, TransferLimits,
    };
    use heliosdb_nano::replication::history::load_or_create_primary_history;
    use heliosdb_nano::replication::physical::{poll_source, FlushMemo, MAX_BATCH_BYTES};
    use heliosdb_nano::replication::physical_applier::{DerivedStateListener, PhysicalApplier};
    use heliosdb_nano::storage::{StorageEngine, WriteGate};
    use heliosdb_nano::Config;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::Arc;
    use std::time::Duration;

    struct SetDone<'a>(&'a AtomicBool);
    impl Drop for SetDone<'_> {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    let root = tempfile::tempdir().unwrap();
    let p_path = root.path().join("primary");
    let mut cfg = Config::default();
    cfg.storage.path = Some(p_path);
    cfg.storage.memory_only = false;
    cfg.replication.physical.enabled = true;

    let primary = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
    run(
        &primary,
        "CREATE TABLE st_curve (id INT PRIMARY KEY, a INT, b INT) \
         PARTITION BY HILBERT (a, b) WITH (auto_split_rows = 6)",
    );
    let raw = primary.storage.db();
    let history = load_or_create_primary_history(raw.path()).unwrap();
    let limits = TransferLimits::default();
    let export = OnlineCheckpointExport::create(&raw, history, root.path(), limits).unwrap();
    let mut receiver = ReceiverStaging::begin(
        &root.path().join("standby"),
        &export.manifest_bytes().unwrap(),
        history,
        limits,
    )
    .unwrap();
    for (idx, file) in export.manifest().files.iter().enumerate() {
        let mut off = 0;
        while off < file.size {
            let chunk = export.read_chunk(u32::try_from(idx).unwrap(), off, 64 * 1024).unwrap();
            receiver.append_chunk(u32::try_from(idx).unwrap(), off, &chunk).unwrap();
            off += chunk.len() as u64;
        }
    }
    let stage = receiver.finish_download(&cfg).unwrap().open(&cfg).unwrap();
    let s_path = stage.staging_path().to_path_buf();
    let mut s_cfg = cfg;
    s_cfg.storage.path = Some(s_path);
    let engine = Arc::new(
        StorageEngine::open_physical_standby(
            stage.staging_path(),
            &s_cfg,
            Arc::clone(stage.writer()),
            WriteGate::closed("physical standby"),
        )
        .unwrap(),
    );
    let standby = Arc::new(EmbeddedDatabase::with_physical_standby(s_cfg, Arc::clone(&engine)).unwrap());
    let listener: Arc<dyn DerivedStateListener> = standby.clone();
    let applier = PhysicalApplier::new(Arc::clone(&engine), Arc::clone(stage.writer()), listener).unwrap();

    let sync = || loop {
        let after = applier.writer().cursor().source_sequence();
        let batches = poll_source(&raw, history, after, MAX_BATCH_BYTES, &FlushMemo::new())
            .unwrap()
            .batches;
        if batches.is_empty() {
            break;
        }
        for batch in &batches {
            applier.apply(batch).unwrap();
        }
    };

    assert_eq!(state(&standby, "ALTER TABLE st_curve REBALANCE PARTITIONS"), "25006");

    let seed: Vec<String> = (0..30_i32).map(|i| format!("({i}, {}, {})", i % 10, i * 2)).collect();
    run(&primary, &format!("INSERT INTO st_curve VALUES {}", seed.join(", ")));
    sync();

    let mut expected_box: Vec<String> = (0..30_i32)
        .filter(|i| (2..=6).contains(&(i % 10)))
        .map(|i| i.to_string())
        .collect();
    expected_box.sort();
    let mut expected_base: Vec<String> = (0..30_i32).map(|i| i.to_string()).collect();
    expected_base.sort();

    let done = AtomicBool::new(false);
    std::thread::scope(|scope| {
        let writer = std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn_scoped(scope, || {
                let _done = SetDone(&done);
                for batch in 0..4_i32 {
                    let vals: Vec<String> = (0..10_i32)
                        .map(|j| {
                            let id = 30 + batch * 10 + j;
                            format!("({id}, {}, {})", id % 10, id * 2)
                        })
                        .collect();
                    run(&primary, &format!("INSERT INTO st_curve VALUES {}", vals.join(", ")));
                    if batch == 1 || batch == 3 {
                        run(&primary, "ALTER TABLE st_curve REBALANCE PARTITIONS");
                    }
                    std::thread::sleep(Duration::from_millis(2));
                }
            })
            .unwrap();

        let reader = std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn_scoped(scope, || {
                let standby_r = &standby;
                let rr = standby_r.create_session("st_rr", IsolationLevel::RepeatableRead).unwrap();
                let rows_retry = |sql: &str| -> Vec<String> {
                    for _ in 0..8 {
                        match standby_r.query(sql, &[]) {
                            Ok(res) => {
                                let mut out: Vec<String> = res
                                    .iter()
                                    .map(|r| r.values.iter().map(shown).collect::<Vec<_>>().join("|"))
                                    .collect();
                                out.sort();
                                return out;
                            }
                            Err(e) if sqlstate_for_error(&e) == "40001" => std::thread::yield_now(),
                            Err(e) => panic!("`{sql}`: {e}"),
                        }
                    }
                    rows(standby_r, sql, &[])
                };
                let mut turn = 0_i64;
                let mut rr_ok = 0_usize;
                while !done.load(Ordering::Acquire) || turn < 20 {
                    let pt = rows_retry(&format!(
                        "SELECT id FROM st_curve WHERE a = 3 AND b = 6 AND id > -1 - {turn}"
                    ));
                    assert_eq!(pt, ["3"], "standby point query turn {turn}");
                    let bx = rows_retry(&format!(
                        "SELECT id FROM st_curve WHERE a >= 2 AND a <= 6 AND id < 30 AND id > -1 - {turn}"
                    ));
                    assert_eq!(bx, expected_box, "standby box query turn {turn}");
                    let base = rows_retry(&format!(
                        "SELECT id FROM st_curve WHERE id >= 0 AND id < 30 AND id > -1 - {turn}"
                    ));
                    assert_eq!(base, expected_base, "standby base query turn {turn}");
                    if turn % 4 == 0 {
                        standby_r.begin_transaction_for_session(rr).unwrap();
                        let rr_res: heliosdb_nano::Result<()> = (|| {
                            let mut snap_bx: Vec<String> = standby_r
                                .query_in_session(
                                    rr,
                                    &format!(
                                        "SELECT id FROM st_curve WHERE a >= 2 AND a <= 6 \
                                         AND id < 30 AND id > -1 - {turn}"
                                    ),
                                    &[],
                                )?
                                .into_iter()
                                .map(|r| r.values.iter().map(shown).collect::<Vec<_>>().join("|"))
                                .collect();
                            snap_bx.sort();
                            assert_eq!(snap_bx, expected_box, "standby RR box turn {turn}");
                            let mut snap_cnt: Vec<String> = standby_r
                                .query_in_session(
                                    rr,
                                    &format!("SELECT count(*) FROM st_curve WHERE id > -1 - {turn}"),
                                    &[],
                                )?
                                .into_iter()
                                .map(|r| r.values.iter().map(shown).collect::<Vec<_>>().join("|"))
                                .collect();
                            snap_cnt.sort();
                            std::thread::yield_now();
                            let mut snap_cnt_after: Vec<String> = standby_r
                                .query_in_session(
                                    rr,
                                    &format!("SELECT count(*) FROM st_curve WHERE id > -1 - {turn}"),
                                    &[],
                                )?
                                .into_iter()
                                .map(|r| r.values.iter().map(shown).collect::<Vec<_>>().join("|"))
                                .collect();
                            snap_cnt_after.sort();
                            assert_eq!(snap_cnt_after, snap_cnt, "standby RR snapshot shifted at turn {turn}");
                            Ok(())
                        })();
                        match rr_res {
                            Ok(()) => {
                                standby_r.commit_transaction_for_session(rr).unwrap();
                                rr_ok += 1;
                            }
                            Err(e) if sqlstate_for_error(&e) == "40001" => {
                                let _ = standby_r.rollback_transaction_for_session(rr);
                            }
                            Err(e) => panic!("standby RR failed at turn {turn}: {e}"),
                        }
                    }
                    turn += 1;
                }
                assert!(rr_ok >= 1, "expected at least one successful standby RR turn");
                standby_r.destroy_session(rr).unwrap();
            })
            .unwrap();

        while !done.load(Ordering::Acquire) || !reader.is_finished() {
            let after = applier.writer().cursor().source_sequence();
            let batches = poll_source(&raw, history, after, MAX_BATCH_BYTES, &FlushMemo::new())
                .unwrap()
                .batches;
            if batches.is_empty() {
                std::thread::sleep(Duration::from_millis(1));
            } else {
                for batch in &batches {
                    applier.apply(batch).unwrap();
                }
            }
        }
        writer.join().unwrap();
        reader.join().unwrap();
    });

    sync();
    run(&primary, "UPDATE st_curve SET a = a + 50 WHERE id < 5");
    run(&primary, "DELETE FROM st_curve WHERE id = 29");
    sync();

    assert_eq!(
        rows(&standby, "SELECT id, a, b FROM st_curve ORDER BY id", &[]),
        rows(&primary, "SELECT id, a, b FROM st_curve ORDER BY id", &[])
    );
    assert_eq!(
        rows(&standby, "SELECT id FROM st_curve WHERE a >= 50 ORDER BY id", &[]),
        rows(&primary, "SELECT id FROM st_curve WHERE a >= 50 ORDER BY id", &[])
    );
}

#[test]
fn lifecycle_ops_and_refusals_of_curves() {
    let db = database();

    // Parser and DDL refusals.
    for (sql, code) in [
        ("CREATE TABLE c1 (a INT, b INT) PARTITION BY HILBERT (a)", "42P17"),
        ("CREATE TABLE c5 (a INT, b INT, c INT, d INT, e INT) PARTITION BY ZORDER (a, b, c, d, e)", "42P17"),
        ("CREATE TABLE cdup (a INT, b INT) PARTITION BY HILBERT (a, a)", "42P17"),
        ("CREATE TABLE csys (a INT, b INT) PARTITION BY HILBERT (a, xmin)", "42P17"),
        ("CREATE TABLE cexpr (a INT, b INT) PARTITION BY HILBERT (a, (b + 1))", "0A000"),
        ("CREATE TABLE ccol (a TEXT, b INT) PARTITION BY ZORDER (a COLLATE \"en_US\", b)", "0A000"),
        ("CREATE TABLE csmall (a INT, b INT) PARTITION BY HILBERT (a, b) WITH (auto_split_rows = 3)", "22023"),
        ("CREATE TABLE cbadopt (a INT, b INT) PARTITION BY HILBERT (a, b) WITH (bogus = 1)", "22023"),
        ("CREATE TABLE csub (a INT, b INT) PARTITION BY RANGE (a) SUBPARTITION BY HILBERT (a, b)", "0A000"),
        (
            "CREATE TABLE clife (a INT, b INT) PARTITION BY HILBERT (a, b) \
             LIFECYCLE (HOT '1 day' PRECISION F32, EXPIRE '10 days')",
            "0A000",
        ),
        ("CREATE TABLE cauto (a INT, b INT) PARTITION BY HILBERT (a, b) AUTOMATIC", "0A000"),
        ("CREATE TABLE cint (a INT, b INT) PARTITION BY HILBERT (a, b) INTERVAL ('1 day')", "0A000"),
        ("CREATE TABLE cchar (a CHAR(4), b INT) PARTITION BY HILBERT (a, b)", "0A000"),
    ] {
        assert_eq!(state(&db, sql), code, "{sql}");
    }

    run(&db, "CREATE TABLE num_t (a NUMERIC, b INT) PARTITION BY HILBERT (a, b)");
    assert_eq!(state(&db, "INSERT INTO num_t VALUES ('NaN'::numeric, 1)"), "0A000");
    assert_eq!(state(&db, "INSERT INTO num_t VALUES ('Infinity'::numeric, 1)"), "0A000");

    run(
        &db,
        "CREATE TABLE lc (id INT PRIMARY KEY, a INT, b INT) \
         PARTITION BY HILBERT (a, b) WITH (auto_split_rows = 6)",
    );
    assert_eq!(
        state(&db, "ALTER TABLE lc REBALANCE PARTITIONS USING LEIDEN"),
        "42601"
    );
    assert_eq!(state(&db, "ALTER TABLE lc REBALANCE PARTITIONS PARTITIONS 4"), "42601");
    assert_eq!(
        state(&db, "CREATE TABLE lc_bad PARTITION OF lc FOR VALUES CLUSTER 0"),
        "42809"
    );

    run(&db, "INSERT INTO lc VALUES (1, 2, 3)");
    let only_child = one(
        &db,
        "SELECT c.relname FROM pg_partition_tree('lc') t JOIN pg_class c ON c.oid = t.relid WHERE t.level = 1",
    );
    assert_eq!(
        state(&db, &format!("ALTER TABLE lc DETACH PARTITION \"{only_child}\"")),
        "42809"
    );
    assert_eq!(state(&db, &format!("DROP TABLE \"{only_child}\"")), "42809");
    assert_eq!(
        state(&db, &format!("DROP TABLE IF EXISTS \"{only_child}\" CASCADE")),
        "42809"
    );
    assert_eq!(one(&db, "SELECT count(*) FROM lc"), "1");
    run(&db, "BEGIN");
    assert_eq!(state(&db, "ALTER TABLE lc REBALANCE PARTITIONS"), "25001");
    run(&db, "ROLLBACK");

    let extra: Vec<String> = (2..=20_i32).map(|i| format!("({i}, {}, {})", i * 5, i)).collect();
    run(&db, &format!("INSERT INTO lc VALUES {}", extra.join(", ")));
    run(&db, "ALTER TABLE lc REBALANCE PARTITIONS");
    let first_child = rows(
        &db,
        "SELECT c.relname FROM pg_partition_tree('lc') t JOIN pg_class c ON c.oid = t.relid WHERE t.level = 1",
        &[],
    )[0]
    .clone();
    assert_eq!(
        state(&db, &format!("ALTER TABLE lc DETACH PARTITION \"{first_child}\"")),
        "0A000"
    );

    // Branch REBALANCE is refused (0A000); REBALANCE on main with open branches emits NOTICE;
    // MERGE BRANCH preserves curve table writes.
    run(&db, "CREATE BRANCH curve_br FROM main AS OF NOW");
    run(&db, "USE BRANCH curve_br");
    assert_eq!(state(&db, "ALTER TABLE lc REBALANCE PARTITIONS"), "0A000");
    run(&db, "INSERT INTO lc VALUES (99, 500, 500)");
    run(&db, "USE BRANCH main");
    let _ = db.take_embedded_notices();
    run(&db, "ALTER TABLE lc REBALANCE PARTITIONS");
    let notices = db.take_embedded_notices();
    assert!(
        notices.iter().any(|n| n.severity == "NOTICE"),
        "expected branch NOTICE, got {notices:?}"
    );
    run(&db, "MERGE BRANCH curve_br INTO main");
    assert_eq!(one(&db, "SELECT count(*) FROM lc WHERE id = 99"), "1");

    // Plain table conversion + RS-19 unrouted refusal + REDISTRIBUTE.
    run(&db, "CREATE TABLE conv (id INT PRIMARY KEY, a INT, b INT)");
    run(&db, "INSERT INTO conv VALUES (1, 10, 20), (2, 30, 40), (3, 50, 60), (4, 70, 80)");
    run(&db, "ALTER TABLE conv PARTITION BY ZORDER (a, b) WITH (auto_split_rows = 4)");
    assert_eq!(state(&db, "ALTER TABLE conv REBALANCE PARTITIONS"), "55000");
    run(&db, "ALTER TABLE conv REDISTRIBUTE");
    assert_eq!(one(&db, "SELECT count(*) FROM conv"), "4");

    // Dump round-trip (binary full + SQL dump + PG dialect plain fallback).
    let dir = tempfile::tempdir().unwrap();
    let full = dir.path().join("curve.dump");
    db.dump_full(&full).unwrap();
    let mut restored = database();
    restored.restore_from_dump(&full).unwrap();
    let via_sql = through_sql(&db);
    for copy in [restored, via_sql] {
        assert_eq!(
            rows(&copy, "SELECT id, a, b FROM lc ORDER BY id", &[]),
            rows(&db, "SELECT id, a, b FROM lc ORDER BY id", &[])
        );
        assert_eq!(
            rows(&copy, "SELECT id, a, b FROM conv ORDER BY id", &[]),
            rows(&db, "SELECT id, a, b FROM conv ORDER BY id", &[])
        );
    }

    let pg_sql = dir.path().join("curve_pg.sql");
    let mgr = heliosdb_nano::storage::DumpManager::new(
        dir.path().to_path_buf(),
        heliosdb_nano::storage::DumpCompressionType::None,
    );
    mgr.create_sql_dump_with(
        &pg_sql,
        &db,
        &heliosdb_nano::storage::SqlDumpOptions {
            dialect: heliosdb_nano::storage::DumpSqlDialect::Postgres,
            ..Default::default()
        },
    )
    .unwrap();
    let pg_script = std::fs::read_to_string(&pg_sql).unwrap();
    assert!(pg_script.contains("CREATE TABLE IF NOT EXISTS \"lc\""), "{pg_script}");
    assert!(
        pg_script.contains("-- NOT CARRIED: PARTITION BY HILBERT"),
        "{pg_script}"
    );
    assert!(
        !pg_script
            .lines()
            .any(|line| !line.starts_with("--") && line.contains("PARTITION BY")),
        "{pg_script}"
    );

    // REBALANCE PARTITIONS cancel (57014) + S-10 (subsequent INSERT does not hijack work).
    {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use std::time::Duration;

        run(
            &db,
            "CREATE TABLE cancel_curve (id INT PRIMARY KEY, a INT, b INT) \
             PARTITION BY HILBERT (a, b) WITH (auto_split_rows = 4)",
        );
        let init_rows: Vec<String> = (0..100_i32)
            .map(|i| format!("({i}, {}, {})", i % 5, i * 10))
            .collect();
        run(&db, &format!("INSERT INTO cancel_curve VALUES {}", init_rows.join(", ")));
        run(&db, "ALTER TABLE cancel_curve REBALANCE PARTITIONS");
        let shift_rows: Vec<String> = (100..200_i32)
            .map(|i| format!("({i}, {}, {})", 1000 + i, 5000 - i))
            .collect();
        run(&db, &format!("INSERT INTO cancel_curve VALUES {}", shift_rows.join(", ")));

        let cancel_sid = db.create_session("canceller", IsolationLevel::ReadCommitted).unwrap();
        let pid = db.session_backend_pid(cancel_sid).unwrap();
        let cancel_res = {
            let _reset = CurveFailpointReset(db.instance_id());
            let entered = Arc::new(AtomicBool::new(false));
            let cancel_sent = Arc::new(AtomicBool::new(false));
            let entered_c = Arc::clone(&entered);
            let cancel_sent_c = Arc::clone(&cancel_sent);
            set_test_failpoint_for(
                db.instance_id(),
                Some(Arc::new(move |stage| {
                    if stage == "move_before_lock" {
                        entered_c.store(true, Ordering::Release);
                        for _ in 0..2000 {
                            if cancel_sent_c.load(Ordering::Acquire) {
                                break;
                            }
                            std::thread::sleep(Duration::from_millis(5));
                        }
                    }
                    Ok(())
                })),
            );
            std::thread::scope(|scope| {
                let h = std::thread::Builder::new()
                    .stack_size(16 * 1024 * 1024)
                    .spawn_scoped(scope, || {
                        db.execute_for_session(cancel_sid, "ALTER TABLE cancel_curve REBALANCE PARTITIONS")
                    })
                    .unwrap();
                for _ in 0..2000 {
                    if entered.load(Ordering::Acquire) {
                        break;
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                assert!(entered.load(Ordering::Acquire), "move_before_lock failpoint not hit");
                db.query(&format!("SELECT pg_cancel_backend({pid})"), &[]).unwrap();
                cancel_sent.store(true, Ordering::Release);
                h.join().unwrap()
            })
        };
        assert_eq!(sqlstate_for_error(&cancel_res.unwrap_err()), "57014");
        db.destroy_session(cancel_sid).unwrap();

        assert_eq!(one(&db, "SELECT count(*) FROM cancel_curve"), "200");
        assert_eq!(one(&db, "SELECT count(DISTINCT id) FROM cancel_curve"), "200");
        let unsettled_after_cancel: i64 = one(
            &db,
            "SELECT count(*) FROM hdb_curve_partitions WHERE parent_table LIKE '%cancel_curve' AND settled = false",
        )
        .parse()
        .unwrap();
        assert!(unsettled_after_cancel > 0, "expected unsettled partitions after cancel");

        // S-10: subsequent INSERT must not hijack remaining work of cancelled REBALANCE.
        run(&db, "INSERT INTO cancel_curve VALUES (900, 10, 10)");
        assert_eq!(one(&db, "SELECT count(*) FROM cancel_curve"), "201");
        let unsettled_after_insert: i64 = one(
            &db,
            "SELECT count(*) FROM hdb_curve_partitions WHERE parent_table LIKE '%cancel_curve' AND settled = false",
        )
        .parse()
        .unwrap();
        assert_eq!(
            unsettled_after_insert, unsettled_after_cancel,
            "S-10: INSERT hijacked cancelled REBALANCE work"
        );

        run(&db, "ALTER TABLE cancel_curve REBALANCE PARTITIONS");
        assert_eq!(one(&db, "SELECT count(*) FROM cancel_curve"), "201");
        assert_eq!(one(&db, "SELECT count(DISTINCT id) FROM cancel_curve"), "201");
        assert_eq!(
            one(
                &db,
                "SELECT count(*) FROM hdb_curve_partitions WHERE parent_table LIKE '%cancel_curve' AND settled = false",
            ),
            "0"
        );
    }

    // RS-14 verification across >10 partitions: PK covering placing cols (ProbeScope),
    // PK excluding placing cols, and inbound FK (settled + unsettled).
    {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;

        run(
            &db,
            "CREATE TABLE pk_covers (tenant INT NOT NULL, ts INT NOT NULL, id INT NOT NULL, \
             v TEXT, PRIMARY KEY (tenant, ts, id)) \
             PARTITION BY HILBERT (tenant, ts) WITH (auto_split_rows = 4)",
        );
        let init_cov: Vec<String> = (0..40_i32)
            .map(|i| format!("({}, {}, {i}, 'init')", i % 8, i * 10))
            .collect();
        run(&db, &format!("INSERT INTO pk_covers VALUES {}", init_cov.join(", ")));
        let cov_parts: usize = one(
            &db,
            "SELECT count(*) FROM pg_partition_tree('pk_covers') WHERE level = 1",
        )
        .parse()
        .unwrap();
        assert!(cov_parts > 10, "expected >10 partitions for pk_covers, got {cov_parts}");
        assert_eq!(state(&db, "INSERT INTO pk_covers VALUES (7, 70, 7, 'dup')"), "23505");
        run(&db, "INSERT INTO pk_covers VALUES (0, 0, 999, 'ok')");

        run(
            &db,
            "CREATE TABLE fk_child (cid INT PRIMARY KEY, tenant INT NOT NULL, ts INT NOT NULL, \
             p_id INT NOT NULL, FOREIGN KEY (tenant, ts, p_id) REFERENCES pk_covers(tenant, ts, id))",
        );
        run(&db, "INSERT INTO fk_child VALUES (1, 7, 70, 7)");
        assert_eq!(state(&db, "INSERT INTO fk_child VALUES (2, 7, 70, 999)"), "23503");

        let shift_cov: Vec<String> = (40..80_i32)
            .map(|i| format!("({}, {}, {i}, 'shift')", 100 + i, 5000 - i * 10))
            .collect();
        run(&db, &format!("INSERT INTO pk_covers VALUES {}", shift_cov.join(", ")));
        let pause_err = {
            let _reset = CurveFailpointReset(db.instance_id());
            let hit = Arc::new(AtomicBool::new(false));
            let hit_c = Arc::clone(&hit);
            set_test_failpoint_for(
                db.instance_id(),
                Some(Arc::new(move |stage| {
                    if stage == "move_before_lock" && !hit_c.swap(true, Ordering::AcqRel) {
                        return Err(Error::query_cancelled("stop_for_rs14"));
                    }
                    Ok(())
                })),
            );
            db.execute("ALTER TABLE pk_covers REBALANCE PARTITIONS").unwrap_err()
        };
        assert_eq!(sqlstate_for_error(&pause_err), "57014");
        let cov_unsettled: i64 = one(
            &db,
            "SELECT count(*) FROM hdb_curve_partitions WHERE parent_table LIKE '%pk_covers' AND settled = false",
        )
        .parse()
        .unwrap();
        assert!(cov_unsettled > 0, "expected unsettled partitions for RS-14 check");
        assert_eq!(
            state(&db, "INSERT INTO pk_covers VALUES (5, 50, 5, 'dup_unsettled')"),
            "23505"
        );
        run(&db, "INSERT INTO fk_child VALUES (3, 5, 50, 5)");
        assert_eq!(state(&db, "INSERT INTO fk_child VALUES (4, 5, 50, 999)"), "23503");
        run(&db, "ALTER TABLE pk_covers REBALANCE PARTITIONS");
        assert_eq!(
            one(
                &db,
                "SELECT count(*) FROM hdb_curve_partitions WHERE parent_table LIKE '%pk_covers' AND settled = false",
            ),
            "0"
        );

        run(
            &db,
            "CREATE TABLE pk_id_only (id INT PRIMARY KEY, a INT NOT NULL, b INT NOT NULL) \
             PARTITION BY ZORDER (a, b) WITH (auto_split_rows = 4)",
        );
        let init_id: Vec<String> = (0..40_i32)
            .map(|i| format!("({i}, {}, {})", i * 3, (i * 7) % 100))
            .collect();
        run(&db, &format!("INSERT INTO pk_id_only VALUES {}", init_id.join(", ")));
        let id_parts: usize = one(
            &db,
            "SELECT count(*) FROM pg_partition_tree('pk_id_only') WHERE level = 1",
        )
        .parse()
        .unwrap();
        assert!(id_parts > 10, "expected >10 partitions for pk_id_only, got {id_parts}");
        assert_eq!(state(&db, "INSERT INTO pk_id_only VALUES (5, 9999, 9999)"), "23505");

        run(
            &db,
            "CREATE TABLE fk_id_child (cid INT PRIMARY KEY, pid INT NOT NULL REFERENCES pk_id_only(id))",
        );
        run(&db, "INSERT INTO fk_id_child VALUES (1, 5)");
        assert_eq!(state(&db, "INSERT INTO fk_id_child VALUES (2, 999)"), "23503");
    }
}

#[test]
fn repeatable_read_and_interrupted_rebalance_preserve_dropped_clusters() {
    for kind in ["HILBERT", "ZORDER"] {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        run(
            &db,
            &format!(
                "CREATE TABLE rr_curve (id INT PRIMARY KEY, a INT, b INT) \
                 PARTITION BY {kind} (a, b) WITH (auto_split_rows = 4)"
            ),
        );
        // 8 chunks of 10 rows followed by 80 identical-key rows so incremental splits create
        // many clusters that REBALANCE subsequently consolidates out of CurveLayout.nodes.
        for chunk in 0..8_i32 {
            let batch: Vec<String> = (0..10_i32)
                .map(|j| {
                    let i = chunk * 10 + j;
                    format!("({i}, {}, {})", i % 5, (i * 3) % 7)
                })
                .collect();
            run(&db, &format!("INSERT INTO rr_curve VALUES {}", batch.join(", ")));
        }
        let batch_dup: Vec<String> = (80..160_i32).map(|i| format!("({i}, 999, 999)")).collect();
        run(&db, &format!("INSERT INTO rr_curve VALUES {}", batch_dup.join(", ")));

        let rr = db.create_session("rr", IsolationLevel::RepeatableRead).unwrap();
        db.begin_transaction_for_session(rr).unwrap();
        assert_eq!(
            rows_in(&db, rr, "SELECT count(*) FROM rr_curve WHERE id >= 0"),
            ["160"],
            "{kind}: initial RR count"
        );

        run(&db, "ALTER TABLE rr_curve REBALANCE PARTITIONS");

        assert_eq!(
            rows_in(&db, rr, "SELECT count(*) FROM rr_curve"),
            ["160"],
            "{kind}: RR full count after REBALANCE"
        );
        assert_eq!(
            rows_in(&db, rr, "SELECT count(*) FROM rr_curve WHERE id >= 0"),
            ["160"],
            "{kind}: RR WHERE count after REBALANCE"
        );
        assert_eq!(
            rows_in(&db, rr, "SELECT id FROM rr_curve WHERE id = 1"),
            ["1"],
            "{kind}: RR point lookup after REBALANCE"
        );
        db.commit_transaction_for_session(rr).unwrap();
        db.destroy_session(rr).unwrap();
    }

    // Interrupted REBALANCE (57014) leaving `unsettled` with physical clusters absent from
    // CurveLayout.nodes must still return/update every live row on main.
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(
        &db,
        "CREATE TABLE cancel_dropped (id INT PRIMARY KEY, a INT, b INT) \
         PARTITION BY HILBERT (a, b) WITH (auto_split_rows = 4)",
    );
    for chunk in 0..8_i32 {
        let batch: Vec<String> = (0..10_i32)
            .map(|j| {
                let i = chunk * 10 + j;
                format!("({i}, {}, {})", i % 5, (i * 3) % 7)
            })
            .collect();
        run(&db, &format!("INSERT INTO cancel_dropped VALUES {}", batch.join(", ")));
    }
    let batch_dup: Vec<String> = (80..160_i32).map(|i| format!("({i}, 999, 999)")).collect();
    run(&db, &format!("INSERT INTO cancel_dropped VALUES {}", batch_dup.join(", ")));

    let cancel_sid = db.create_session("canceller_dropped", IsolationLevel::ReadCommitted).unwrap();
    let pid = db.session_backend_pid(cancel_sid).unwrap();
    let cancel_err = {
        use std::sync::atomic::{AtomicBool, Ordering};
        use std::sync::Arc;
        use std::time::Duration;
        let _reset = CurveFailpointReset(db.instance_id());
        let entered = Arc::new(AtomicBool::new(false));
        let cancel_sent = Arc::new(AtomicBool::new(false));
        let entered_c = Arc::clone(&entered);
        let cancel_sent_c = Arc::clone(&cancel_sent);
        set_test_failpoint_for(
            db.instance_id(),
            Some(Arc::new(move |stage| {
                if stage == "move_before_lock" {
                    entered_c.store(true, Ordering::Release);
                    for _ in 0..2000 {
                        if cancel_sent_c.load(Ordering::Acquire) {
                            break;
                        }
                        std::thread::sleep(Duration::from_millis(5));
                    }
                }
                Ok(())
            })),
        );
        std::thread::scope(|scope| {
            let h = std::thread::Builder::new()
                .stack_size(16 * 1024 * 1024)
                .spawn_scoped(scope, || {
                    db.execute_for_session(cancel_sid, "ALTER TABLE cancel_dropped REBALANCE PARTITIONS")
                })
                .unwrap();
            for _ in 0..2000 {
                if entered.load(Ordering::Acquire) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(entered.load(Ordering::Acquire), "move_before_lock failpoint not hit");
            db.query(&format!("SELECT pg_cancel_backend({pid})"), &[]).unwrap();
            cancel_sent.store(true, Ordering::Release);
            h.join().unwrap()
        })
        .unwrap_err()
    };
    assert_eq!(sqlstate_for_error(&cancel_err), "57014");
    db.destroy_session(cancel_sid).unwrap();

    assert_eq!(one(&db, "SELECT count(*) FROM cancel_dropped"), "160");
    assert_eq!(one(&db, "SELECT count(*) FROM cancel_dropped WHERE id >= 0"), "160");
    assert_eq!(
        db.execute("UPDATE cancel_dropped SET b = 888 WHERE id = 1").unwrap(),
        1
    );
    assert_eq!(one(&db, "SELECT b FROM cancel_dropped WHERE id = 1"), "888");
}

#[test]
fn rebalance_skewed_duplicates_preserves_balanced_clusters() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(
        &db,
        "CREATE TABLE q_skew (id INT PRIMARY KEY, a INT, b INT) \
         PARTITION BY HILBERT (a, b) WITH (auto_split_rows = 4)",
    );
    let dup_batch: Vec<String> = (0..120_i32)
        .map(|i| format!("({i}, {}, {})", i % 10, (i * 7) % 30))
        .collect();
    run(&db, &format!("INSERT INTO q_skew VALUES {}", dup_batch.join(", ")));
    let distinct_batch: Vec<String> = (120..260_i32)
        .map(|i| format!("({i}, {}, {})", 500 + i, 1000 - i))
        .collect();
    run(&db, &format!("INSERT INTO q_skew VALUES {}", distinct_batch.join(", ")));

    run(&db, "ALTER TABLE q_skew REBALANCE PARTITIONS");

    assert_eq!(one(&db, "SELECT count(*) FROM q_skew"), "260");
    assert_eq!(one(&db, "SELECT count(*) FROM q_skew WHERE id >= 0"), "260");
    let non_empty_parts: i64 = one(
        &db,
        "SELECT count(*) FROM hdb_curve_partitions WHERE parent_table LIKE '%q_skew' AND live_rows > 0",
    )
    .parse()
    .unwrap();
    let max_live: i64 = one(
        &db,
        "SELECT max(live_rows) FROM hdb_curve_partitions WHERE parent_table LIKE '%q_skew'",
    )
    .parse()
    .unwrap();
    assert!(
        non_empty_parts >= 40,
        "expected >= 40 non-empty partitions after REBALANCE, got {non_empty_parts}"
    );
    assert!(
        max_live <= 8,
        "expected max live_rows <= 2 * auto_split_rows (8), got {max_live}"
    );
}
