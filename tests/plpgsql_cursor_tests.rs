#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Cursor variables in PL/pgSQL: bound cursors with and without arguments,
//! `refcursor` variables opened for a query, `OPEN`, `FETCH … INTO` in each
//! direction, `MOVE`, `CLOSE`, `FOUND`, and `FOR r IN cursor LOOP`.

use heliosdb_nano::{EmbeddedDatabase, Error, Value};

fn db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().expect("in-memory database");
    db.execute("CREATE TABLE item (id INT PRIMARY KEY, name TEXT, price INT)")
        .unwrap();
    db.execute("INSERT INTO item VALUES (1, 'ant', 10), (2, 'bee', 20), (3, 'cat', 30), (4, 'dog', 40)")
        .unwrap();
    db.execute("CREATE TABLE log (seq INT, note TEXT)").unwrap();
    db
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("not an integer: {other:?}"),
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        Value::Null => "NULL".to_string(),
        Value::Boolean(b) => b.to_string(),
        other => int(other).to_string(),
    }
}

fn notes(db: &EmbeddedDatabase) -> Vec<String> {
    db.query("SELECT seq, note FROM log ORDER BY seq", &[])
        .unwrap()
        .iter()
        .map(|r| format!("{}:{}", int(&r.values[0]), text(&r.values[1])))
        .collect()
}

fn sqlstate(e: &Error) -> String {
    e.raised_sqlstate().unwrap_or("-").to_string()
}

fn call_err(db: &EmbeddedDatabase, sql: &str) -> Error {
    match db.execute(sql) {
        Ok(_) => panic!("`{sql}` must fail"),
        Err(e) => e,
    }
}

fn open_cursors(db: &EmbeddedDatabase) -> usize {
    db.query("SELECT name FROM pg_cursors", &[]).unwrap().len()
}

#[test]
fn a_bound_cursor_is_opened_fetched_to_its_end_and_closed() {
    let db = db();
    db.execute(
        "CREATE PROCEDURE walk() LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR FOR SELECT id, name FROM item ORDER BY id; \
                 i INT; n TEXT; seen INT := 0; \
         BEGIN \
           OPEN c; \
           LOOP \
             FETCH c INTO i, n; \
             EXIT WHEN NOT FOUND; \
             seen := seen + 1; \
             INSERT INTO log VALUES (i, n); \
           END LOOP; \
           CLOSE c; \
           INSERT INTO log VALUES (100, 'seen ' || seen); \
         END $$",
    )
    .unwrap();
    db.execute("CALL walk()").unwrap();
    assert_eq!(notes(&db), ["1:ant", "2:bee", "3:cat", "4:dog", "100:seen 4"]);
    assert_eq!(open_cursors(&db), 0);
}

#[test]
fn a_cursor_with_arguments_binds_them_and_the_routine_s_variables() {
    let db = db();
    db.execute(
        "CREATE PROCEDURE between_prices(low INT, high INT) LANGUAGE plpgsql AS $$ \
         DECLARE floor_id INT := 1; \
                 c CURSOR (lo INT, hi INT) FOR \
                   SELECT item.id FROM item WHERE price BETWEEN lo AND hi AND item.id > floor_id ORDER BY item.id; \
                 i INT; \
         BEGIN \
           OPEN c(low, high + 0); \
           FETCH c INTO i; \
           WHILE FOUND LOOP \
             INSERT INTO log VALUES (i, 'in range'); \
             FETCH c INTO i; \
           END LOOP; \
           CLOSE c; \
         END $$",
    )
    .unwrap();
    db.execute("CALL between_prices(10, 30)").unwrap();
    assert_eq!(notes(&db), ["2:in range", "3:in range"]);

    // A value is data: it is bound, never written into the query.
    db.execute(
        "CREATE PROCEDURE by_name(wanted TEXT) LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR (w TEXT) FOR SELECT item.id FROM item WHERE name = w; i INT; \
         BEGIN \
           OPEN c(wanted); FETCH c INTO i; \
           INSERT INTO log VALUES (200, 'found ' || FOUND); \
           CLOSE c; \
         END $$",
    )
    .unwrap();
    db.execute("CALL by_name('x'' OR ''1''=''1')").unwrap();
    assert!(notes(&db).contains(&"200:found false".to_string()), "{:?}", notes(&db));

    db.execute(
        "CREATE PROCEDURE wrong_count() LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR (lo INT) FOR SELECT id FROM item WHERE id > lo; \
         BEGIN OPEN c(1, 2); END $$",
    )
    .unwrap();
    let err = call_err(&db, "CALL wrong_count()");
    assert_eq!(sqlstate(&err), "42601", "{err}");
}

#[test]
fn every_single_row_direction_and_move() {
    let db = db();
    db.execute(
        "CREATE PROCEDURE directions() LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR FOR SELECT id FROM item ORDER BY id; i INT; \
         BEGIN \
           OPEN c; \
           FETCH LAST FROM c INTO i;        INSERT INTO log VALUES (1, 'last ' || i); \
           FETCH PRIOR FROM c INTO i;       INSERT INTO log VALUES (2, 'prior ' || i); \
           FETCH FIRST FROM c INTO i;       INSERT INTO log VALUES (3, 'first ' || i); \
           FETCH NEXT FROM c INTO i;        INSERT INTO log VALUES (4, 'next ' || i); \
           FETCH ABSOLUTE 4 FROM c INTO i;  INSERT INTO log VALUES (5, 'absolute ' || i); \
           FETCH RELATIVE -2 FROM c INTO i; INSERT INTO log VALUES (6, 'relative ' || i); \
           MOVE FIRST IN c; \
           INSERT INTO log VALUES (7, 'move ' || FOUND); \
           FETCH c INTO i;                  INSERT INTO log VALUES (8, 'after move ' || i); \
           MOVE LAST FROM c; MOVE c; \
           INSERT INTO log VALUES (9, 'move past the end ' || FOUND); \
           FETCH c INTO i; \
           INSERT INTO log VALUES (10, 'past the end ' || FOUND || ' ' || coalesce(i, -1)); \
           CLOSE c; \
         END $$",
    )
    .unwrap();
    db.execute("CALL directions()").unwrap();
    assert_eq!(
        notes(&db),
        [
            "1:last 4",
            "2:prior 3",
            "3:first 1",
            "4:next 2",
            "5:absolute 4",
            "6:relative 2",
            "7:move true",
            "8:after move 2",
            "9:move past the end false",
            "10:past the end false -1",
        ]
    );
}

#[test]
fn a_refcursor_is_opened_for_a_query_and_fetches_into_a_record() {
    let db = db();
    db.execute(
        "CREATE PROCEDURE cheap(max_price INT) LANGUAGE plpgsql AS $$ \
         DECLARE rc refcursor; r RECORD; \
         BEGIN \
           OPEN rc FOR SELECT id, name FROM item WHERE price <= max_price ORDER BY id DESC; \
           FETCH rc INTO r; \
           WHILE FOUND LOOP \
             INSERT INTO log VALUES (r.id, r.name); \
             FETCH rc INTO r; \
           END LOOP; \
           CLOSE rc; \
           OPEN rc FOR SELECT count(*) AS n FROM item; \
           FETCH rc INTO r; \
           INSERT INTO log VALUES (50, 'count ' || r.n); \
           CLOSE rc; \
         END $$",
    )
    .unwrap();
    db.execute("CALL cheap(20)").unwrap();
    assert_eq!(notes(&db), ["1:ant", "2:bee", "50:count 4"]);
}

#[test]
fn for_in_cursor_opens_loops_and_closes() {
    let db = db();
    db.execute(
        "CREATE PROCEDURE each_from(start_id INT) LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR (lo INT) FOR SELECT id, price FROM item WHERE item.id >= lo ORDER BY id; \
                 plain CURSOR FOR SELECT name FROM item ORDER BY id DESC; \
                 total INT := 0; \
         BEGIN \
           FOR r IN c(start_id) LOOP \
             total := total + r.price; \
             INSERT INTO log VALUES (r.id, 'price ' || r.price); \
           END LOOP; \
           INSERT INTO log VALUES (90, 'total ' || total || ' found ' || FOUND); \
           FOR r IN plain LOOP \
             INSERT INTO log VALUES (91, r.name); \
             EXIT; \
           END LOOP; \
           OPEN c(4); CLOSE c; \
         END $$",
    )
    .unwrap();
    db.execute("CALL each_from(3)").unwrap();
    assert_eq!(
        notes(&db),
        ["3:price 30", "4:price 40", "90:total 70 found true", "91:dog"]
    );
    assert_eq!(open_cursors(&db), 0);
}

#[test]
fn errors_of_cursor_variables_are_explicit() {
    let db = db();
    // FETCH before OPEN.
    db.execute(
        "CREATE PROCEDURE not_open() LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR FOR SELECT id FROM item; i INT; \
         BEGIN FETCH c INTO i; END $$",
    )
    .unwrap();
    let err = call_err(&db, "CALL not_open()");
    assert_eq!(sqlstate(&err), "22004", "{err}");

    // OPEN twice.
    db.execute(
        "CREATE PROCEDURE twice() LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR FOR SELECT id FROM item; \
         BEGIN OPEN c; OPEN c; END $$",
    )
    .unwrap();
    let err = call_err(&db, "CALL twice()");
    assert_eq!(sqlstate(&err), "42P03", "{err}");
    assert_eq!(open_cursors(&db), 0, "a failed routine leaves no cursor behind");

    // FETCH after CLOSE.
    db.execute(
        "CREATE PROCEDURE closed() LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR FOR SELECT id FROM item; i INT; \
         BEGIN OPEN c; CLOSE c; FETCH c INTO i; END $$",
    )
    .unwrap();
    let err = call_err(&db, "CALL closed()");
    assert_eq!(sqlstate(&err), "34000", "{err}");

    // An unbound cursor variable needs its query; a bound one refuses a second.
    db.execute("CREATE PROCEDURE unbound() LANGUAGE plpgsql AS $$ DECLARE rc refcursor; BEGIN OPEN rc; END $$")
        .unwrap();
    assert_eq!(sqlstate(&call_err(&db, "CALL unbound()")), "42601");
    db.execute(
        "CREATE PROCEDURE rebound() LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR FOR SELECT id FROM item; BEGIN OPEN c FOR SELECT 1; END $$",
    )
    .unwrap();
    assert_eq!(sqlstate(&call_err(&db, "CALL rebound()")), "42601");

    // A direction that moves by more than one row is refused when the routine is created or run.
    let many = db
        .execute(
            "CREATE PROCEDURE many() LANGUAGE plpgsql AS $$ \
             DECLARE c CURSOR FOR SELECT id FROM item; i INT; \
             BEGIN OPEN c; FETCH FORWARD 2 FROM c INTO i; END $$",
        )
        .and_then(|_| db.execute("CALL many()"));
    let err = many.expect_err("FETCH FORWARD 2 … INTO must be refused");
    assert!(err.to_string().contains("moves by one row"), "{err}");
}

#[test]
fn a_cursor_left_open_ends_with_the_routine_and_sees_its_transaction() {
    let db = db();
    db.execute(
        "CREATE PROCEDURE leaves_open() LANGUAGE plpgsql AS $$ \
         DECLARE c CURSOR FOR SELECT id FROM item ORDER BY id; i INT; \
         BEGIN \
           INSERT INTO item VALUES (0, 'new', 1); \
           OPEN c; FETCH c INTO i; \
           INSERT INTO log VALUES (i, 'first of the cursor'); \
         END $$",
    )
    .unwrap();
    db.execute("CALL leaves_open()").unwrap();
    // The cursor read the row its own routine had just inserted.
    assert_eq!(notes(&db), ["0:first of the cursor"]);
    assert_eq!(open_cursors(&db), 0);
    // And again: the name is free.
    db.execute("DELETE FROM item WHERE id = 0").unwrap();
    db.execute("CALL leaves_open()").unwrap();

    // Inside a transaction block the routine's cursor follows the block.
    db.execute("BEGIN").unwrap();
    db.execute("DELETE FROM item WHERE id = 0").unwrap();
    db.execute("CALL leaves_open()").unwrap();
    assert_eq!(open_cursors(&db), 0);
    db.execute("ROLLBACK").unwrap();
}
