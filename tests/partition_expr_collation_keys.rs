//! Wave P4 (Gap A): Expression, collation, and operator-class partition keys,
//! immutability checks (42P17), pruning, moving UPDATE, DROP/RENAME COLUMN guard,
//! `pg_partitioned_table.partattrs`/`partexprs`, and `pg_get_partkeydef`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::sql::partition_plan::{last_pruning, reset_last_pruning};
use heliosdb_nano::{EmbeddedDatabase, Value};

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(i) => i64::from(*i),
        Value::Int4(i) => i64::from(*i),
        Value::Int8(i) => *i,
        other => panic!("not an integer: {other:?}"),
    }
}

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| int(&r.values[0]))
        .collect()
}

#[test]
fn expression_list_and_range_keys_route_prune_move_and_protect_columns() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE users_e (id INT NOT NULL, email TEXT NOT NULL) PARTITION BY LIST (lower(email))")
        .unwrap();
    db.execute("CREATE TABLE users_e_a PARTITION OF users_e FOR VALUES IN ('alice@x.com')")
        .unwrap();
    db.execute("CREATE TABLE users_e_b PARTITION OF users_e FOR VALUES IN ('bob@x.com')")
        .unwrap();

    db.execute("INSERT INTO users_e VALUES (1, 'ALICE@X.COM'), (2, 'Bob@X.com')")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM users_e_a"), vec![1]);
    assert_eq!(ints(&db, "SELECT id FROM users_e_b"), vec![2]);

    // Direct write violating expression bound is refused (23514).
    let err = db
        .execute("INSERT INTO users_e_a VALUES (3, 'BOB@X.COM')")
        .unwrap_err()
        .to_string();
    assert!(
        err.contains("partition constraint") || err.contains("23514"),
        "expected bound violation, got: {err}"
    );

    // Pruning matches structural expression equality.
    reset_last_pruning();
    assert_eq!(
        ints(&db, "SELECT id FROM users_e WHERE lower(email) = 'alice@x.com'"),
        vec![1]
    );
    assert_eq!(last_pruning(), Some((2, 1)));

    // UPDATE changing referenced column moves the row across partitions.
    db.execute("UPDATE users_e SET email = 'BOB@X.COM' WHERE id = 1")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM users_e_a"), Vec::<i64>::new());
    assert_eq!(ints(&db, "SELECT id FROM users_e_b ORDER BY id"), vec![1, 2]);

    // Dropping or renaming a column referenced inside the expression key is refused.
    assert!(db.execute("ALTER TABLE users_e DROP COLUMN email").is_err());
    assert!(db.execute("ALTER TABLE users_e RENAME COLUMN email TO mail").is_err());

    // pg_partitioned_table reports partattrs = '0' and populated partexprs.
    let meta = db
        .query(
            "SELECT pt.partattrs, pt.partexprs, pg_get_partkeydef(c.oid) \
             FROM pg_partitioned_table pt JOIN pg_class c ON c.oid = pt.partrelid \
             WHERE c.relname = 'users_e'",
            &[],
        )
        .unwrap();
    assert_eq!(meta.len(), 1);
    assert_eq!(meta[0].values[0], Value::String("0".into()));
    assert_eq!(meta[0].values[1], Value::String("lower(email)".into()));
    assert_eq!(meta[0].values[2], Value::String("LIST (lower(email))".into()));

    // Arithmetic expression RANGE key.
    db.execute("CREATE TABLE sums (a INT NOT NULL, b INT NOT NULL) PARTITION BY RANGE ((a + b))")
        .unwrap();
    db.execute("CREATE TABLE sums_lo PARTITION OF sums FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE sums_hi PARTITION OF sums FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO sums VALUES (3, 4), (7, 8)").unwrap();
    assert_eq!(ints(&db, "SELECT a FROM sums_lo"), vec![3]);
    assert_eq!(ints(&db, "SELECT a FROM sums_hi"), vec![7]);

    // Date EXTRACT expression RANGE key.
    db.execute("CREATE TABLE ev_y (id INT NOT NULL, ts TIMESTAMP NOT NULL) PARTITION BY RANGE (extract(year FROM ts))")
        .unwrap();
    db.execute("CREATE TABLE ev_2025 PARTITION OF ev_y FOR VALUES FROM (2025) TO (2026)")
        .unwrap();
    db.execute("CREATE TABLE ev_2026 PARTITION OF ev_y FOR VALUES FROM (2026) TO (2027)")
        .unwrap();
    db.execute("INSERT INTO ev_y VALUES (1, '2025-06-01 00:00:00'), (2, '2026-03-15 12:00:00')")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM ev_2025"), vec![1]);
    assert_eq!(ints(&db, "SELECT id FROM ev_2026"), vec![2]);
}

#[test]
fn expression_key_refuses_volatile_functions_and_pk_unique() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE FUNCTION twice(x INT) RETURNS INT AS $$ SELECT x * 2 $$ LANGUAGE sql IMMUTABLE")
        .unwrap();
    for bad_sql in [
        "CREATE TABLE v1 (id INT NOT NULL) PARTITION BY RANGE (random())",
        "CREATE TABLE v2 (id INT NOT NULL) PARTITION BY RANGE (now())",
        "CREATE TABLE v3 (id INT NOT NULL, v INT) PARTITION BY RANGE ((1 + 2))",
        "CREATE TABLE v4 (id INT PRIMARY KEY, v INT) PARTITION BY RANGE ((id + 1))",
        "CREATE TABLE v5 (id INT UNIQUE, v INT) PARTITION BY LIST (lower(id))",
        "CREATE TABLE v6 (id INT, ts TIMESTAMP) PARTITION BY RANGE (age(ts))",
        "CREATE TABLE v7 (id INT, s TEXT) PARTITION BY LIST ((s || current_user))",
        "CREATE TABLE v8 (id INT) PARTITION BY LIST (twice(id))",
    ] {
        assert!(db.execute(bad_sql).is_err(), "expected refusal for: {bad_sql}");
    }
}

#[test]
fn collation_and_pattern_ops_keys_route_and_prune() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    // Bytewise "C" collation: 'Z' (90) < 'a' (97).
    db.execute(r#"CREATE TABLE names_c (id INT NOT NULL, s TEXT NOT NULL) PARTITION BY RANGE (s COLLATE "C")"#)
        .unwrap();
    db.execute("CREATE TABLE names_c_upper PARTITION OF names_c FOR VALUES FROM ('A') TO ('[')")
        .unwrap();
    db.execute("CREATE TABLE names_c_lower PARTITION OF names_c FOR VALUES FROM ('a') TO ('{')")
        .unwrap();
    db.execute("INSERT INTO names_c VALUES (1, 'Zebra'), (2, 'alpha')")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM names_c_upper"), vec![1]);
    assert_eq!(ints(&db, "SELECT id FROM names_c_lower"), vec![2]);

    // text_pattern_ops enforces bytewise comparison too.
    db.execute("CREATE TABLE names_pat (id INT NOT NULL, s TEXT NOT NULL) PARTITION BY RANGE (s text_pattern_ops)")
        .unwrap();
    db.execute("CREATE TABLE names_pat_1 PARTITION OF names_pat FOR VALUES FROM ('A') TO ('[')")
        .unwrap();
    db.execute("CREATE TABLE names_pat_2 PARTITION OF names_pat FOR VALUES FROM ('a') TO ('{')")
        .unwrap();
    db.execute("INSERT INTO names_pat VALUES (10, 'Beta'), (20, 'beta')")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM names_pat_1"), vec![10]);
    assert_eq!(ints(&db, "SELECT id FROM names_pat_2"), vec![20]);

    // Case-insensitive ICU collation (secondary strength): 'alpha' == 'ALPHA' under LIST.
    db.execute("CREATE COLLATION ci_test (provider = icu, locale = 'und-u-ks-level2', deterministic = false)")
        .unwrap();
    db.execute("CREATE TABLE names_ci (id INT NOT NULL, s TEXT NOT NULL) PARTITION BY LIST (s COLLATE ci_test)")
        .unwrap();
    db.execute("CREATE TABLE names_ci_a PARTITION OF names_ci FOR VALUES IN ('alpha')")
        .unwrap();
    db.execute("CREATE TABLE names_ci_b PARTITION OF names_ci FOR VALUES IN ('beta')")
        .unwrap();
    db.execute("INSERT INTO names_ci VALUES (1, 'ALPHA'), (2, 'Beta')")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM names_ci_a"), vec![1]);
    assert_eq!(ints(&db, "SELECT id FROM names_ci_b"), vec![2]);

    reset_last_pruning();
    assert_eq!(ints(&db, "SELECT id FROM names_ci WHERE s = 'ALPHA'"), vec![1]);
    assert_eq!(last_pruning(), Some((2, 1)));

    // Conditions compare text byte by byte, so the order of such a key does not decide
    // which partitions a range of values is in: 'B' < 'a' although it follows 'a' in the key.
    db.execute(r#"CREATE TABLE names_en (id INT, s TEXT) PARTITION BY RANGE (s COLLATE "en-US-x-icu")"#)
        .unwrap();
    db.execute("CREATE TABLE names_en_1 PARTITION OF names_en FOR VALUES FROM ('a') TO ('m')")
        .unwrap();
    db.execute("CREATE TABLE names_en_2 PARTITION OF names_en FOR VALUES FROM ('m') TO ('zz')")
        .unwrap();
    db.execute("INSERT INTO names_en VALUES (1, 'B'), (2, 'b'), (3, 'N'), (4, 'n')")
        .unwrap();
    assert_eq!(
        ints(&db, "SELECT id FROM names_en WHERE s < 'a' ORDER BY id"),
        vec![1, 3]
    );
    assert_eq!(
        ints(&db, "SELECT id FROM names_en WHERE s BETWEEN 'A' AND 'C'"),
        vec![1]
    );
    assert_eq!(
        db.execute("UPDATE names_en SET id = 5 WHERE s < 'a' AND s > 'M'")
            .unwrap(),
        1
    );
}

#[test]
fn a_function_that_is_not_immutable_is_no_key() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE SCHEMA sc").unwrap();
    db.execute("CREATE FUNCTION sc.g(x INT) RETURNS INT LANGUAGE sql IMMUTABLE AS 'SELECT $1 + 1'")
        .unwrap();
    let refused = |key: &str, why: &str| {
        let sql = format!("CREATE TABLE e (id INT, u UUID) PARTITION BY RANGE ({key})");
        let e = db.execute(&sql).expect_err(&sql).to_string();
        assert!(e.contains(why), "{sql}: {e}");
    };
    // Immutable or not, a function of the user's own is not taken.
    refused("(sc.g(id))", "user-defined function");
    for key in [
        "(coalesce(u, uuidv7()))",
        "(coalesce(u, uuidv4()))",
        "(coalesce(u, gen_random_uuid()))",
        "(id + pg_backend_pid())",
    ] {
        refused(key, "IMMUTABLE");
    }
}

/// A key goes by the value the column holds.
#[test]
fn keys_are_the_values_of_their_columns() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE r (id INT, k REAL) PARTITION BY HASH (k)",
        "CREATE TABLE r0 PARTITION OF r FOR VALUES WITH (MODULUS 3, REMAINDER 0)",
        "CREATE TABLE r1 PARTITION OF r FOR VALUES WITH (MODULUS 3, REMAINDER 1)",
        "CREATE TABLE r2 PARTITION OF r FOR VALUES WITH (MODULUS 3, REMAINDER 2)",
        "INSERT INTO r SELECT g, g * 1.11 FROM generate_series(1, 50) g",
        "INSERT INTO r VALUES (100, 9.99)",
        "CREATE TABLE rr (id INT, k REAL) PARTITION BY RANGE (k)",
        "CREATE TABLE rr0 PARTITION OF rr FOR VALUES FROM (0) TO (0.1)",
        "CREATE TABLE rr1 PARTITION OF rr FOR VALUES FROM (0.1) TO (0.7)",
        "INSERT INTO rr VALUES (1, 0.1), (2, 0.05)",
        "UPDATE rr SET k = 0.1 WHERE id = 2",
        "CREATE TABLE v (id INT, k VARCHAR(5)) PARTITION BY LIST (k)",
        "CREATE TABLE v0 PARTITION OF v FOR VALUES IN ('a')",
        "CREATE TABLE v1 PARTITION OF v DEFAULT",
        "INSERT INTO v VALUES (1, 'a'), (2, 'b')",
        "CREATE TABLE plain (id INT, k VARCHAR(5))",
        "INSERT INTO plain VALUES (1, 'a'), (2, 'b')",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(ints(&db, "SELECT count(*) FROM r"), vec![51]);
    // 9 * 1.11 is the same number.
    assert_eq!(
        ints(&db, "SELECT id FROM r WHERE k = 9.99::real ORDER BY id"),
        vec![9, 100]
    );
    assert_eq!(ints(&db, "SELECT id FROM rr1 ORDER BY id"), vec![1, 2]);
    assert_eq!(
        ints(&db, "SELECT id FROM rr WHERE k = 0.1::real ORDER BY id"),
        vec![1, 2]
    );
    // Blanks at the end of a CHAR(n) do not count.
    for condition in ["k IN ('a'::char(3), 'b')", "k = 'a'::char(3)", "k <> 'a'::char(3)"] {
        let of = |table: &str| ints(&db, &format!("SELECT id FROM {table} WHERE {condition} ORDER BY id"));
        assert_eq!(of("v"), of("plain"), "{condition}");
    }
}
