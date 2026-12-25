//! A partitioned table answers every query as a plain table with the same rows does,
//! whatever it is partitioned by. The planner reads partitions one by one, leaves some
//! out, stops early for a `LIMIT` and joins them pairwise; none of that may show.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::cast_possible_truncation,
    clippy::cast_precision_loss,
    clippy::many_single_char_names,
    clippy::useless_format
)]

use heliosdb_nano::EmbeddedDatabase;

/// The same numbers every run.
struct Dice(u64);

impl Dice {
    fn below(&mut self, n: u64) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        (self.0 >> 33) % n
    }

    fn of<'a>(&mut self, choices: &[&'a str]) -> &'a str {
        choices[self.below(choices.len() as u64) as usize]
    }
}

const COLUMNS: &str = "id INT NOT NULL, k TEXT, n INT, day DATE, emb VECTOR(4)";

/// `(clause, partitions)`; `{}` in a partition is its number.
const LAYOUTS: &[(&str, &[&str])] = &[
    (
        "PARTITION BY RANGE (id)",
        &[
            "FOR VALUES FROM (MINVALUE) TO (30)",
            "FOR VALUES FROM (30) TO (60)",
            "FOR VALUES FROM (60) TO (61)",
            "DEFAULT",
        ],
    ),
    (
        "PARTITION BY LIST (k)",
        &["FOR VALUES IN ('a', 'b')", "FOR VALUES IN ('c', NULL)", "DEFAULT"],
    ),
    (
        "PARTITION BY HASH (id)",
        &[
            "FOR VALUES WITH (MODULUS 3, REMAINDER 0)",
            "FOR VALUES WITH (MODULUS 3, REMAINDER 1)",
            "FOR VALUES WITH (MODULUS 3, REMAINDER 2)",
        ],
    ),
    ("PARTITION BY RANGE (day) INTERVAL ('1 month')", &[]),
    (
        "PARTITION BY VECTOR (emb USING l2, CLUSTERS 5) WITH (auto_split_rows = 30)",
        &[],
    ),
    ("PARTITION BY COMMUNITY (id USING g_edges PARTITIONS 4)", &[]),
    ("PARTITION BY HILBERT (id, n) WITH (auto_split_rows = 30)", &[]),
    ("PARTITION BY ZORDER (id, n) WITH (auto_split_rows = 30)", &[]),
];

fn rows() -> Vec<String> {
    let mut dice = Dice(7);
    (0..120)
        .map(|id| {
            let k = dice.of(&["'a'", "'b'", "'c'", "'d'", "NULL"]);
            let n = if dice.below(6) == 0 {
                "NULL".to_string()
            } else {
                dice.below(12).to_string()
            };
            let day = format!("'2024-{:02}-{:02}'", 1 + dice.below(4), 1 + dice.below(28));
            let emb: Vec<String> = (0..4).map(|_| format!("{:.1}", dice.below(50) as f32 / 10.0)).collect();
            format!("({id}, {k}, {n}, {day}, '[{}]')", emb.join(","))
        })
        .collect()
}

/// Two databases, one with `t` partitioned: `u` is a plain second table in both.
fn pair(clause: &str, partitions: &[&str]) -> [EmbeddedDatabase; 2] {
    let is_community = clause.contains("COMMUNITY");
    [true, false].map(|is_part| {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        if is_community {
            db.execute("CREATE TABLE g_edges (from_node INT NOT NULL, to_node INT NOT NULL)")
                .unwrap();
            let mut edges = Vec::new();
            for i in 0..120 {
                let target = (i / 15) * 15 + ((i + 1) % 15);
                edges.push(format!("({i}, {target})"));
            }
            db.execute(&format!("INSERT INTO g_edges VALUES {}", edges.join(", ")))
                .unwrap();
        }
        let table_clause = if is_part { clause } else { "" };
        db.execute(&format!("CREATE TABLE t ({COLUMNS}) {table_clause}")).unwrap();
        if is_part {
            for (number, bound) in partitions.iter().enumerate() {
                db.execute(&format!("CREATE TABLE t_{number} PARTITION OF t {bound}"))
                    .unwrap();
            }
        }
        db.execute(&format!("CREATE TABLE u ({COLUMNS})")).unwrap();
        for some in rows().chunks(17) {
            db.execute(&format!("INSERT INTO t VALUES {}", some.join(", ")))
                .unwrap();
        }
        if is_part && is_community {
            db.execute("ALTER TABLE t REBALANCE PARTITIONS USING LEIDEN").unwrap();
        }
        db.execute("INSERT INTO u SELECT * FROM t WHERE id % 3 = 0 OR id > 100")
            .unwrap();
        db.execute("CREATE INDEX t_n ON t (n)").unwrap();
        db
    })
}

fn answer(db: &EmbeddedDatabase, sql: &str) -> String {
    match db.query(sql, &[]) {
        Ok(rows) => rows
            .iter()
            .map(|row| {
                row.values
                    .iter()
                    .map(|v| format!("{v:?}"))
                    .collect::<Vec<_>>()
                    .join(" | ")
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Err(e) => format!("error: {e}"),
    }
}

fn condition(dice: &mut Dice, depth: u32, table: &str) -> String {
    if depth > 0 && dice.below(3) > 0 {
        let left = condition(dice, depth - 1, table);
        let right = condition(dice, depth - 1, table);
        return match dice.below(4) {
            0 => format!("({left} OR {right})"),
            1 => format!("(NOT ({left}) AND {right})"),
            _ => format!("({left} AND {right})"),
        };
    }
    let compare = dice.of(&["=", "<>", "<", "<=", ">", ">="]);
    let t = table;
    let first = dice.below(3) == 0;
    // The constant may come first.
    let with = |column: &str, constant: String| {
        if first {
            format!("{constant} {compare} {t}{column}")
        } else {
            format!("{t}{column} {compare} {constant}")
        }
    };
    match dice.below(10) {
        0 | 1 => with("id", dice.below(125).to_string()),
        2 => with("n", dice.below(13).to_string()),
        3 => with("k", format!("'{}'", dice.of(&["a", "b", "c", "d", "e"]))),
        4 => format!("{t}k IS {}NULL", dice.of(&["", "NOT "])),
        5 => with(
            "day",
            format!("DATE '2024-{:02}-{:02}'", 1 + dice.below(5), 1 + dice.below(28)),
        ),
        6 => format!("{t}id BETWEEN {} AND {}", dice.below(60), 40 + dice.below(80)),
        7 => format!("{t}k IN ('{}', '{}')", dice.of(&["a", "b"]), dice.of(&["c", "d"])),
        8 => format!("{t}n % 3 = {}", dice.below(3)),
        _ => format!("{t}n IS {}NULL", dice.of(&["", "NOT "])),
    }
}

/// A query with one possible answer. `W` conditions are random, `L` a random limit.
fn queries(dice: &mut Dice) -> Vec<String> {
    let mut w = |table: &str| condition(dice, 2, table);
    let conditions: Vec<String> = (0..12).map(|_| w("")).collect();
    let of_t: Vec<String> = (0..6).map(|_| w("t.")).collect();
    let limit = |dice: &mut Dice| {
        let most = dice.below(130);
        match dice.below(3) {
            0 => format!("LIMIT {most}"),
            1 => format!("LIMIT {} OFFSET {}", dice.below(9), dice.below(30)),
            _ => format!("OFFSET {most}"),
        }
    };
    let l: Vec<String> = (0..8).map(|_| limit(dice)).collect();
    let near = format!("'[{}.5,{}.5,1,2]'", dice.below(5), dice.below(5));
    let [a, b, c, d, e, f, g, h, i, j, k, m] = conditions.as_slice() else {
        unreachable!()
    };
    vec![
        format!("SELECT * FROM t WHERE {a} ORDER BY id"),
        format!("SELECT id, n FROM t WHERE {b} ORDER BY n, id {}", l[0]),
        format!("SELECT id, k FROM t WHERE {c} ORDER BY k DESC NULLS LAST, id DESC {}", l[1]),
        format!("SELECT id FROM t WHERE {d} ORDER BY emb <-> {near}, id"),
        format!("SELECT count(*) FROM (SELECT id FROM t WHERE {e} {}) s", l[2]),
        format!("SELECT * FROM (SELECT id, k, n FROM t ORDER BY id {}) s WHERE {} ORDER BY id", l[3], f.replace("day", "DATE '2024-02-02'")),
        format!("SELECT k, count(*), sum(n), min(day), max(id) FROM t WHERE {g} GROUP BY k ORDER BY k"),
        format!("SELECT n, count(DISTINCT k) FROM t GROUP BY n HAVING count(*) > 3 ORDER BY n {}", l[4]),
        format!("SELECT DISTINCT k, n FROM t WHERE {h} ORDER BY k, n {}", l[5]),
        format!("SELECT DISTINCT ON (k) k, id FROM t WHERE {i} ORDER BY k, id DESC"),
        format!("SELECT * FROM (SELECT DISTINCT ON (k) k, id, n FROM t ORDER BY k, id) s WHERE n > 4 ORDER BY id"),
        format!("SELECT id, row_number() OVER (PARTITION BY k ORDER BY id), sum(n) OVER (ORDER BY id) FROM t WHERE {j} ORDER BY id"),
        format!("SELECT * FROM (SELECT id, k, rank() OVER (ORDER BY n, id) AS r FROM t) s WHERE k = 'a' ORDER BY id"),
        format!("SELECT t.id, u.id FROM t JOIN u ON t.id = u.id WHERE {} ORDER BY 1, 2", of_t[0]),
        format!("SELECT t.id, u.id FROM t JOIN u ON t.n = u.n AND t.k = u.k WHERE {} ORDER BY 1, 2 {}", of_t[1], l[6]),
        format!("SELECT t.id, u.id, u.k FROM t LEFT JOIN u ON t.id = u.id AND {} ORDER BY 1, 2", of_t[2]),
        format!("SELECT u.id, t.id FROM u LEFT JOIN t ON t.id = u.id AND {} WHERE t.id IS NULL ORDER BY 1", of_t[3]),
        format!("SELECT u.id, s.id FROM u LEFT JOIN (SELECT * FROM t WHERE {k}) s ON s.id = u.id ORDER BY 1, 2"),
        format!("SELECT a.id, b.id FROM t a JOIN t b ON b.id = a.id + 30 WHERE a.k = 'a' ORDER BY 1"),
        format!("SELECT id FROM t WHERE {m} AND EXISTS (SELECT 1 FROM u WHERE u.n = t.n AND u.id <> t.id) ORDER BY id"),
        format!("SELECT id FROM u WHERE id IN (SELECT id FROM t WHERE {a}) ORDER BY id"),
        format!("SELECT id FROM t WHERE {b} UNION ALL SELECT id FROM u ORDER BY id {}", l[7]),
        format!("SELECT k FROM t WHERE {c} EXCEPT SELECT k FROM u WHERE n > 6 ORDER BY k"),
        format!("SELECT id FROM t WHERE {d} INTERSECT SELECT id FROM u ORDER BY id"),
        format!("WITH s AS (SELECT k, max(id) AS top FROM t WHERE {e} GROUP BY k) SELECT t.id, t.n FROM t JOIN s ON s.top = t.id ORDER BY 1"),
        format!("SELECT id, (SELECT count(*) FROM t i WHERE i.n = t.n) FROM t WHERE {g} ORDER BY id"),
        format!("SELECT id FROM t WHERE id = {} OR id = {}", 60, 60),
        format!("SELECT max(id), min(n), avg(n), count(k) FROM t WHERE {h}"),
        format!("SELECT id FROM t ORDER BY id DESC LIMIT 3"),
        format!("SELECT id FROM t ORDER BY id LIMIT 0"),
    ]
}

/// What a statement leaves behind must be the same too.
fn changes(dice: &mut Dice, round: u32) -> Vec<String> {
    let mut w = || condition(dice, 1, "");
    let (a, b, c, d) = (w(), w(), w(), w());
    vec![
        format!("UPDATE t SET n = n + 1 WHERE {a}"),
        format!("UPDATE t SET k = 'b' WHERE {b}"),
        format!("UPDATE t SET id = id + 200 WHERE id % 10 = 3 AND {c}"),
        "UPDATE t SET day = day + INTERVAL '40 days' WHERE k = 'a'".to_string(),
        format!("UPDATE t SET emb = '[4,4,4,4]' WHERE {d}"),
        format!("DELETE FROM t WHERE n = 5 AND {a}"),
        format!(
            "INSERT INTO t SELECT id + {}, k, n, day, emb FROM t WHERE {b}",
            100_000 << round
        ),
    ]
}

fn compare(layout: usize) {
    let (clause, partitions) = LAYOUTS[layout];
    let [partitioned, plain] = pair(clause, partitions);
    let mut dice = Dice(1000 + layout as u64);
    let mut answered = 0;
    let mut check = |sql: &str| {
        let (got, want) = (answer(&partitioned, sql), answer(&plain, sql));
        assert_eq!(got, want, "{clause}\n{sql}");
        answered += usize::from(!want.starts_with("error"));
    };
    for round in 0..8 {
        for sql in queries(&mut dice) {
            check(&sql);
        }
        if round % 2 == 1 {
            for sql in changes(&mut dice, round) {
                let (got, want) = (partitioned.execute(&sql), plain.execute(&sql));
                assert_eq!(
                    got.as_ref().ok(),
                    want.as_ref().ok(),
                    "{clause}\n{sql}\n{got:?}\n{want:?}"
                );
            }
            check("SELECT * FROM t ORDER BY id, k, n");
        }
    }
    assert!(answered > 200, "only {answered} queries were answered at all");
}

#[test]
fn by_range() {
    compare(0);
}

#[test]
fn by_list() {
    compare(1);
}

#[test]
fn by_hash() {
    compare(2);
}

#[test]
fn by_interval() {
    compare(3);
}

#[test]
fn by_vector() {
    compare(4);
}

#[test]
fn by_community() {
    compare(5);
}

/// `5 < id` finds what `id > 5` finds, with and without partitions.
#[test]
fn a_constant_may_come_first() {
    let mirrored = [
        ("=", "="),
        ("<>", "<>"),
        ("<", ">"),
        ("<=", ">="),
        (">", "<"),
        (">=", "<="),
    ];
    for (clause, partitions) in LAYOUTS {
        for db in pair(clause, partitions) {
            for (op, other) in mirrored {
                for (column, constant, value) in [
                    ("id", "50", heliosdb_nano::Value::Int4(50)),
                    ("n", "6", heliosdb_nano::Value::Int4(6)),
                    ("k", "'b'", heliosdb_nano::Value::String("b".into())),
                ] {
                    let want = answer(
                        &db,
                        &format!("SELECT id FROM t WHERE {column} {other} {constant} ORDER BY id"),
                    );
                    let sql = format!("SELECT id FROM t WHERE {constant} {op} {column} ORDER BY id");
                    assert_eq!(answer(&db, &sql), want, "{clause}\n{sql}");
                    let sql = format!("SELECT id FROM t WHERE $1 {op} {column} ORDER BY id");
                    let rows = db.query_params(&sql, &[value]).unwrap();
                    let got: Vec<String> = rows.iter().map(|row| format!("{:?}", row.values[0])).collect();
                    assert_eq!(got.join("\n"), want, "{clause}\n{sql}");
                }
            }
        }
    }
}
