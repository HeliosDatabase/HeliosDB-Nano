//! Which table a column named in a subquery belongs to: the nearest query level that has
//! it, looking outward, whatever the level reads (a join, a partitioned table, a view, a
//! derived table, a set operation). The expected answers are those of PostgreSQL 18.4.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::{EmbeddedDatabase, Tuple, Value};

/// `so` is read by the outer queries; `k` and `id` are columns of the other tables too.
const TABLES: &[&str] = &[
    "CREATE TABLE sa (id INT NOT NULL, k TEXT, n INT)",
    "CREATE TABLE sb (id INT NOT NULL, w INT)",
    "CREATE TABLE so (id INT NOT NULL, k TEXT, m INT)",
    "CREATE TABLE sp (id INT NOT NULL, k TEXT, n INT) PARTITION BY RANGE (id)",
    "CREATE TABLE sp_1 PARTITION OF sp FOR VALUES FROM (0) TO (3)",
    "CREATE TABLE sp_2 PARTITION OF sp DEFAULT",
    "CREATE VIEW sv AS SELECT id, k AS kk, n FROM sa",
    "INSERT INTO sa VALUES (1,'b',5),(2,'b',6),(3,'c',7),(40,'a',8)",
    "INSERT INTO sp VALUES (1,'b',5),(2,'b',6),(3,'c',7),(40,'a',8)",
    "INSERT INTO sb VALUES (1,10),(2,20),(3,2),(40,30)",
    "INSERT INTO so VALUES (1,'a',1),(2,'b',2),(3,'c',3),(40,'b',4),(50,'zz',5)",
];

/// A query and its rows: columns separated by `|`, rows by `; `.
#[rustfmt::skip]
const QUERIES: &[(&str, &str)] = &[
    ("SELECT id FROM so WHERE id IN (SELECT sa.id FROM sa JOIN sb ON sa.id = sb.id WHERE k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE id NOT IN (SELECT sa.id FROM sa JOIN sb ON sa.id = sb.id WHERE k = 'b') ORDER BY id",
     "3; 40; 50"),
    ("SELECT id FROM so WHERE id IN (SELECT sa.id FROM sa, sb WHERE sa.id = sb.id AND k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE id IN (SELECT sa.id FROM sa LEFT JOIN sb ON sa.id = sb.id AND w > 10 WHERE k = 'b' AND w IS NULL) ORDER BY id",
     "1"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM sp WHERE k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM sp x WHERE x.k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM sp WHERE k = 'b') ORDER BY id",
     "1; 2; 3; 40; 50"),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM sp WHERE sp.id = so.id AND k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM sp WHERE sp.id = so.id AND sp.k = so.k) ORDER BY id",
     "2; 3"),
    ("SELECT id FROM so WHERE NOT EXISTS (SELECT 1 FROM sp WHERE id = so.id AND k = so.k) ORDER BY id",
     "1; 40; 50"),
    ("SELECT id, (SELECT count(*) FROM sp WHERE k = 'b') FROM so ORDER BY id",
     "1|2; 2|2; 3|2; 40|2; 50|2"),
    ("SELECT id, (SELECT count(*) FROM sp WHERE k = so.k) FROM so ORDER BY id",
     "1|1; 2|2; 3|1; 40|2; 50|0"),
    ("SELECT id, (SELECT max(id) FROM sp WHERE id < so.id) FROM so ORDER BY id",
     "1|NULL; 2|1; 3|2; 40|3; 50|40"),
    ("SELECT id, (SELECT max(id) FROM sp WHERE n > m) FROM so ORDER BY id",
     "1|40; 2|40; 3|40; 40|40; 50|40"),
    ("SELECT id, (SELECT max(id) FROM sp WHERE n > m + 3) FROM so ORDER BY id",
     "1|40; 2|40; 3|40; 40|40; 50|NULL"),
    ("SELECT id, (SELECT count(*) FROM sa JOIN sb ON sa.id = sb.id WHERE k = so.k) FROM so ORDER BY id",
     "1|1; 2|2; 3|1; 40|2; 50|0"),
    ("SELECT id, (SELECT count(*) FROM sa JOIN sb ON sa.id = sb.id AND w > so.id) FROM so ORDER BY id",
     "1|4; 2|3; 3|3; 40|0; 50|0"),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM sa JOIN sb ON sa.id = sb.id AND sb.id = so.id) ORDER BY id",
     "1; 2; 3; 40"),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM sa JOIN sb ON sa.id = sb.id AND n > m + 3) ORDER BY id",
     "1; 2; 3; 40"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM (SELECT id, k FROM sa) d WHERE k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM (SELECT id, n AS k FROM sa) d WHERE k = 6) ORDER BY id",
     "2"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM (SELECT id FROM sa) d WHERE k = 'b') ORDER BY id",
     "2; 40"),
    ("SELECT id FROM so WHERE id IN (SELECT d.id FROM (SELECT sa.id, k FROM sa JOIN sb ON sa.id = sb.id) d WHERE k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM (SELECT id, k FROM sa UNION ALL SELECT w, 'b' FROM sb) d WHERE k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE id IN (WITH c AS (SELECT id, k FROM sa) SELECT id FROM c WHERE k = 'b') ORDER BY id",
     "1; 2"),
    ("WITH c AS (SELECT id, k FROM sa) SELECT id FROM so WHERE id IN (SELECT id FROM c WHERE k = 'b') ORDER BY id",
     "1; 2"),
    ("WITH c AS (SELECT id, k FROM sa) SELECT id FROM so WHERE EXISTS (SELECT 1 FROM c WHERE c.id = so.id AND k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM (VALUES (1,'b'),(2,'b'),(40,'a')) AS v(id, k) WHERE k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM sv WHERE kk = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM sv WHERE k = 'b') ORDER BY id",
     "2; 40"),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM sv WHERE sv.id = so.id AND kk = k) ORDER BY id",
     "2; 3"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM sa WHERE k = 'b' UNION SELECT id FROM sa WHERE k = 'c') ORDER BY id",
     "1; 2; 3"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM sa WHERE k = so.k UNION SELECT id FROM sa WHERE n = 8) ORDER BY id",
     "2; 3; 40"),
    ("SELECT id FROM so WHERE id IN (SELECT id FROM sa WHERE k = 'b' EXCEPT SELECT id FROM sa WHERE n = so.m + 4) ORDER BY id",
     ""),
    ("SELECT id FROM so WHERE id = ANY (SELECT sa.id FROM sa JOIN sb ON sa.id = sb.id WHERE k = 'b') ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE id >= ALL (SELECT sa.id FROM sa JOIN sb ON sa.id = sb.id WHERE k = 'b') ORDER BY id",
     "2; 3; 40; 50"),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM so JOIN sb ON so.id = sb.id WHERE so.k = 'zz') ORDER BY id",
     ""),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM so x JOIN sb ON x.id = sb.id WHERE x.k = so.k AND x.id <> so.id) ORDER BY id",
     "2; 40"),
    ("SELECT id FROM so x WHERE EXISTS (SELECT 1 FROM so JOIN sb ON so.id = sb.id WHERE so.k = x.k AND x.id <> so.id) ORDER BY id",
     "2; 40"),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM sa JOIN sb ON sa.id = sb.id WHERE EXISTS (SELECT 1 FROM sp WHERE sp.id = so.id AND k = 'b')) ORDER BY id",
     "1; 2"),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM sp WHERE sp.id = so.id AND EXISTS (SELECT 1 FROM sb WHERE sb.id = so.id AND w > 10)) ORDER BY id",
     "2; 40"),
    ("SELECT id FROM so WHERE EXISTS (SELECT 1 FROM sp WHERE id = 1 AND EXISTS (SELECT 1 FROM sb WHERE sb.id = so.id AND w > n)) ORDER BY id",
     "1; 2; 40"),
    ("SELECT id, (SELECT k FROM sb WHERE sb.id = 1) FROM so ORDER BY id",
     "1|a; 2|b; 3|c; 40|b; 50|zz"),
    ("SELECT id, (SELECT k FROM sp WHERE sp.id = so.id) FROM so ORDER BY id",
     "1|b; 2|b; 3|c; 40|a; 50|NULL"),
    ("SELECT id, (SELECT m + n FROM sp WHERE sp.id = so.id) FROM so ORDER BY id",
     "1|6; 2|8; 3|10; 40|12; 50|NULL"),
    ("SELECT id, (SELECT so.k FROM sb WHERE sb.id = so.id) FROM so ORDER BY id",
     "1|a; 2|b; 3|c; 40|b; 50|NULL"),
    ("SELECT id, (SELECT max(n) + m FROM sa) FROM so ORDER BY id",
     "1|9; 2|10; 3|11; 40|12; 50|13"),
    ("SELECT id, (SELECT sum(n) FROM sa JOIN sb USING (id) WHERE k = 'b' AND w > m * 5) FROM so ORDER BY id",
     "1|11; 2|6; 3|6; 40|NULL; 50|NULL"),
    ("SELECT id, (SELECT k FROM sa WHERE sa.id <= so.id ORDER BY sa.id DESC LIMIT 1) FROM so ORDER BY id",
     "1|b; 2|b; 3|c; 40|a; 50|a"),
    ("SELECT id, (SELECT k FROM sp WHERE sp.id <= so.id ORDER BY sp.id DESC LIMIT 1) FROM so ORDER BY id",
     "1|b; 2|b; 3|c; 40|a; 50|a"),
    ("SELECT so.id, s.c FROM so, LATERAL (SELECT count(*) AS c FROM sa JOIN sb ON sa.id = sb.id WHERE k = 'b') s ORDER BY 1",
     "1|2; 2|2; 3|2; 40|2; 50|2"),
    ("SELECT so.id, s.c FROM so, LATERAL (SELECT count(*) AS c FROM sp WHERE k = 'b' AND id <= so.id) s ORDER BY 1",
     "1|1; 2|2; 3|2; 40|2; 50|2"),
    ("SELECT so.id, s.w FROM so LEFT JOIN LATERAL (SELECT w FROM sb WHERE id = so.id AND w > m) s ON true ORDER BY 1",
     "1|10; 2|20; 3|NULL; 40|30; 50|NULL"),
    ("SELECT k, count(*) FROM so GROUP BY k HAVING count(*) > (SELECT count(*) FROM sp WHERE k = 'c') ORDER BY k",
     "b|2"),
    ("SELECT k, (SELECT count(*) FROM sp WHERE sp.k = so.k) FROM so GROUP BY k ORDER BY k",
     "a|1; b|2; c|1; zz|0"),
    ("SELECT x FROM generate_series(1, 5) AS x WHERE x IN (SELECT id FROM sp WHERE k = 'b') ORDER BY x",
     "1; 2"),
    ("SELECT id FROM so WHERE id IN (SELECT m FROM generate_series(1, 5) AS m WHERE m > 2) ORDER BY id",
     "3"),
    ("SELECT id FROM so WHERE CASE WHEN EXISTS (SELECT 1 FROM sp WHERE sp.id = so.id AND k = 'b') THEN true ELSE m = 5 END ORDER BY id",
     "1; 2; 50"),
    ("SELECT id FROM so WHERE (id, k) IN (SELECT id, k FROM sp) ORDER BY id",
     "2; 3"),
    ("SELECT id FROM so WHERE k IN (SELECT k FROM sa JOIN sb ON sa.id = sb.id WHERE w > 10) ORDER BY id",
     "1; 2; 40"),
];

/// A change, and what `so` holds after it.
#[rustfmt::skip]
const CHANGES: &[(&str, &str)] = &[
    ("UPDATE so SET m = 100 WHERE id IN (SELECT id FROM sp WHERE k = 'b')",
     "1|a|100; 2|b|100; 3|c|3; 40|b|4; 50|zz|5"),
    ("UPDATE so SET m = (SELECT max(n) FROM sp WHERE sp.k = so.k)",
     "1|a|8; 2|b|6; 3|c|7; 40|b|6; 50|zz|NULL"),
    ("UPDATE so SET m = (SELECT max(n) FROM sp WHERE k = 'b') WHERE id = 1",
     "1|a|6; 2|b|2; 3|c|3; 40|b|4; 50|zz|5"),
    ("UPDATE so SET m = m + 1 WHERE EXISTS (SELECT 1 FROM sa JOIN sb ON sa.id = sb.id WHERE sa.id = so.id AND k = 'b')",
     "1|a|2; 2|b|3; 3|c|3; 40|b|4; 50|zz|5"),
    ("UPDATE so SET m = 7 WHERE EXISTS (SELECT 1 FROM sp WHERE n > m + 3)",
     "1|a|7; 2|b|7; 3|c|7; 40|b|7; 50|zz|5"),
    ("DELETE FROM so WHERE id IN (SELECT sa.id FROM sa JOIN sb ON sa.id = sb.id WHERE k = 'b')",
     "3|c|3; 40|b|4; 50|zz|5"),
    ("DELETE FROM so WHERE NOT EXISTS (SELECT 1 FROM sp WHERE id = so.id AND k = so.k)",
     "2|b|2; 3|c|3"),
    ("DELETE FROM so WHERE id NOT IN (SELECT id FROM sp WHERE n > m + 3)",
     "1|a|1; 2|b|2; 3|c|3; 40|b|4"),
];

fn database() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in TABLES {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    db
}

fn shown(rows: heliosdb_nano::Result<Vec<Tuple>>) -> String {
    let text = |value: &Value| match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    };
    let row = |row: &Tuple| row.values.iter().map(text).collect::<Vec<_>>().join("|");
    match rows {
        Ok(rows) => rows.iter().map(row).collect::<Vec<_>>().join("; "),
        Err(e) => format!("error: {e}"),
    }
}

fn wrong(answers: impl Iterator<Item = (String, &'static str, String)>) -> Vec<String> {
    answers
        .filter(|(_, expected, got)| got != expected)
        .map(|(sql, expected, got)| format!("{sql}\n  expected {expected}\n  got      {got}"))
        .collect()
}

#[test]
fn a_name_belongs_to_the_nearest_query_that_has_it() {
    let db = database();
    let text = QUERIES
        .iter()
        .map(|(sql, rows)| ((*sql).to_string(), *rows, shown(db.query(sql, &[]))));
    let params = QUERIES
        .iter()
        .map(|(sql, rows)| (format!("(params) {sql}"), *rows, shown(db.query_params(sql, &[]))));
    let wrong = wrong(text.chain(params));
    assert!(
        wrong.is_empty(),
        "{} of {}:\n{}",
        wrong.len(),
        2 * QUERIES.len(),
        wrong.join("\n")
    );
}

#[test]
fn changes_find_the_same_rows() {
    let after = |sql: &str, params: bool| {
        let db = database();
        let done = if params {
            db.execute_params(sql, &[])
        } else {
            db.execute(sql)
        };
        match done {
            Ok(_) => shown(db.query("SELECT id, k, m FROM so ORDER BY id", &[])),
            Err(e) => format!("error: {e}"),
        }
    };
    let text = CHANGES
        .iter()
        .map(|(sql, rows)| ((*sql).to_string(), *rows, after(sql, false)));
    let params = CHANGES
        .iter()
        .map(|(sql, rows)| (format!("(params) {sql}"), *rows, after(sql, true)));
    let wrong = wrong(text.chain(params));
    assert!(
        wrong.is_empty(),
        "{} of {}:\n{}",
        wrong.len(),
        2 * CHANGES.len(),
        wrong.join("\n")
    );
}
