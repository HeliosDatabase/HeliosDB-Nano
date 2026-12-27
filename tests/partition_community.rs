//! Wave P8 (Gap S): Declarative graph-aware partitioning (`PARTITION BY COMMUNITY`
//! and `ALTER TABLE ... REBALANCE PARTITIONS USING LEIDEN | LABEL_PROPAGATION`),
//! online dual-map settling, sound partition pruning (`S-3`, `S-24`), cross-map key
//! uniqueness (`RS-14`), edge-table DDL/privilege/RLS guards, crash recovery,
//! system views, and dumps.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::cast_possible_wrap,
    clippy::cast_precision_loss,
    clippy::cast_sign_loss,
    clippy::cast_possible_truncation,
    clippy::too_many_lines,
    clippy::similar_names,
    clippy::suboptimal_flops,
    clippy::redundant_closure_for_method_calls
)]

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::Arc;
use std::time::Duration;

use heliosdb_nano::protocol::postgres::handler::sqlstate_for_error;
use heliosdb_nano::session::IsolationLevel;
use heliosdb_nano::sql::partition::{partition_hash, KeyDatum, PartitionBound};
use heliosdb_nano::sql::partition_plan::{last_pruning, reset_last_pruning};
use heliosdb_nano::storage::partition_catalog::{community_head_uncached, partitioned_table};
use heliosdb_nano::storage::partition_community::{community_drop_orphans, set_test_failpoint_for};
use heliosdb_nano::storage::{DumpCompressionType, DumpManager, DumpSqlDialect, SqlDumpOptions};
use heliosdb_nano::{DataType, EmbeddedDatabase, Error, Value};

struct FailpointReset(u64);

impl Drop for FailpointReset {
    fn drop(&mut self) {
        set_test_failpoint_for(self.0, None);
    }
}

fn sqlstate(err: &Error) -> String {
    sqlstate_for_error(err).to_string()
}

fn exec_err_code(db: &EmbeddedDatabase, sql: &str) -> String {
    let err = db
        .execute(sql)
        .expect_err(&format!("expected error for `{sql}`"));
    sqlstate(&err)
}

fn exec_session_err_code(
    db: &EmbeddedDatabase,
    sid: heliosdb_nano::session::SessionId,
    sql: &str,
) -> String {
    let err = db
        .execute_for_session(sid, sql)
        .expect_err(&format!("expected session error for `{sql}`"));
    sqlstate(&err)
}

fn int(v: &Value) -> i64 {
    match v {
        Value::Int2(i) => i64::from(*i),
        Value::Int4(i) => i64::from(*i),
        Value::Int8(i) => *i,
        other => panic!("not an integer: {other:?}"),
    }
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => panic!("not text: {other:?}"),
    }
}

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("`{sql}`: {e}"))
        .into_iter()
        .map(|r| int(&r.values[0]))
        .collect()
}

fn answer(db: &EmbeddedDatabase, sql: &str) -> String {
    match db.query(sql, &[]) {
        Ok(rows) => rows
            .into_iter()
            .map(|r| {
                r.values
                    .iter()
                    .map(|v| format!("{v:?}"))
                    .collect::<Vec<_>>()
                    .join(" | ")
            })
            .collect::<Vec<_>>()
            .join("\n"),
        Err(e) => format!("error: {}", sqlstate(&e)),
    }
}

struct Rng(u64);

impl Rng {
    fn next_u64(&mut self) -> u64 {
        self.0 = self
            .0
            .wrapping_mul(6_364_136_223_846_793_005)
            .wrapping_add(1_442_695_040_888_963_407);
        self.0
    }

    fn below(&mut self, n: u64) -> u64 {
        (self.next_u64() >> 33) % n
    }
}

fn seed_planted_graph(db: &EmbeddedDatabase, groups: usize, per_group: usize) {
    db.execute("CREATE TABLE edges (from_node INT NOT NULL, to_node INT NOT NULL, w FLOAT8)")
        .unwrap();
    let mut vals = Vec::new();
    for g in 0..groups {
        let base = g * per_group;
        for i in 0..per_group {
            let u = base + i;
            for step in 1..=4 {
                let v = base + (i + step) % per_group;
                vals.push(format!("({u}, {v}, 2.0)"));
            }
        }
        let next_base = ((g + 1) % groups) * per_group;
        vals.push(format!("({base}, {next_base}, 0.25)"));
    }
    for chunk in vals.chunks(200) {
        db.execute(&format!("INSERT INTO edges VALUES {}", chunk.join(", ")))
            .unwrap();
    }
}

fn check_invariant_i(db: &EmbeddedDatabase, table: &str, key_col: &str, key_type: &DataType) {
    let pt = partitioned_table(&db.storage, table)
        .unwrap()
        .expect("partitioned table");
    let head = community_head_uncached(&db.storage, table).unwrap();
    let n = pt
        .community_spec
        .as_ref()
        .map_or(pt.partitions.len() as u32, |s| s.partitions.max(1));

    let mut seen: std::collections::HashMap<i64, usize> = std::collections::HashMap::new();
    for p in &pt.partitions {
        let PartitionBound::Community { id: pid } = p.bound else {
            panic!("non-community partition bound: {:?}", p.bound);
        };
        let rows = db
            .query(&format!("SELECT id, {key_col} FROM {} ORDER BY id", p.name), &[])
            .unwrap_or_else(|e| panic!("scan {}: {e}", p.name));
        let pid_is_stray = head.strays.contains(&pid);
        for row in rows {
            let rid = int(&row.values[0]);
            *seen.entry(rid).or_insert(0) += 1;
            if !pid_is_stray {
                let datum = KeyDatum::from_value(&row.values[1], key_type).unwrap();
                let h = partition_hash(std::slice::from_ref(&datum));
                let home = head.home(&db.storage, h, n).unwrap();
                let prev = head.prev_home(&db.storage, h, n).unwrap();
                let valid = pid == home || (head.unsettled.contains(&pid) && prev == Some(pid));
                assert!(
                    valid,
                    "invariant I violated in {}: pid={pid} home={home} prev={prev:?} unsettled={:?}",
                    p.name, head.unsettled
                );
            }
        }
    }
    for (rid, cnt) in &seen {
        assert_eq!(*cnt, 1, "row_id {rid} duplicated/missing across partitions: {cnt}");
    }
}

#[test]
fn syntax_and_refusals() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE edges (from_node INT, to_node INT, weight FLOAT8)")
        .unwrap();
    db.execute("CREATE VIEW v_edges AS SELECT from_node, to_node FROM edges")
        .unwrap();
    db.execute("CREATE SEQUENCE seq_edges").unwrap();

    // Key type validation -> 0A000.
    for bad_type in ["FLOAT8", "BOOLEAN", "DATE", "TIMESTAMP"] {
        assert_eq!(
            exec_err_code(
                &db,
                &format!(
                    "CREATE TABLE bad_ty (id {bad_type}) \
                     PARTITION BY COMMUNITY (id USING edges)"
                ),
            ),
            "0A000"
        );
    }

    // Missing / non-table / temp edges relation.
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m1 (id INT) PARTITION BY COMMUNITY (id USING no_such_edges)",
        ),
        "42P01"
    );
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m2 (id INT) PARTITION BY COMMUNITY (id USING v_edges)",
        ),
        "42809"
    );
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m3 (id INT) PARTITION BY COMMUNITY (id USING seq_edges)",
        ),
        "42809"
    );
    db.execute("CREATE TEMP TABLE tmp_e (from_node INT, to_node INT)")
        .unwrap();
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m4 (id INT) PARTITION BY COMMUNITY (id USING tmp_e)",
        ),
        "0A000"
    );

    // Engine-owned _hdb_graph_* table refusal on DDL.
    assert_eq!(
        exec_err_code(&db, "ALTER TABLE _hdb_graph_communities REBALANCE PARTITIONS USING LEIDEN"),
        "42501"
    );

    // Edge column auto-detection failure / ambiguity -> 42703.
    db.execute("CREATE TABLE e_weird (a INT, b INT)").unwrap();
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m5 (id INT) PARTITION BY COMMUNITY (id USING e_weird)",
        ),
        "42703"
    );
    db.execute("CREATE TABLE e_ambig (from_node INT, to_node INT, src INT, dst INT)")
        .unwrap();
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m6 (id INT) PARTITION BY COMMUNITY (id USING e_ambig)",
        ),
        "42703"
    );
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m7 (id INT) PARTITION BY COMMUNITY (id USING edges (from_node, missing_col))",
        ),
        "42703"
    );

    // Endpoint type mismatch / non-numeric weight -> 42804.
    db.execute("CREATE TABLE e_badw (from_node INT, to_node INT, label TEXT)")
        .unwrap();
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m8 (id TEXT) PARTITION BY COMMUNITY (id USING edges)",
        ),
        "42804"
    );
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m9 (id INT) PARTITION BY COMMUNITY (id USING e_badw (from_node, to_node, label))",
        ),
        "42804"
    );

    // PARTITIONS out of range & rebalance_memory_mb setting checks -> 22023.
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m10 (id INT) PARTITION BY COMMUNITY (id USING edges PARTITIONS 1)",
        ),
        "22023"
    );
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m11 (id INT) PARTITION BY COMMUNITY (id USING edges PARTITIONS 1025)",
        ),
        "22023"
    );
    assert_eq!(exec_err_code(&db, "SET helios.rebalance_memory_mb = 8"), "22023");
    assert_eq!(exec_err_code(&db, "SET helios.rebalance_memory_mb = 'abc'"), "22023");

    // SUBPARTITION BY COMMUNITY / LIFECYCLE refused -> 0A000.
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m12 (id INT, grp INT) PARTITION BY LIST (grp) \
             SUBPARTITION BY COMMUNITY (id USING edges)",
        ),
        "0A000"
    );
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE m13 (id INT) PARTITION BY COMMUNITY (id USING edges) \
             LIFECYCLE (COLD AFTER '7 days')",
        ),
        "0A000"
    );

    // Verify refused CREATEs left zero catalog entries.
    assert!(db.query("SELECT * FROM bad_ty", &[]).is_err());
    assert!(db.query("SELECT * FROM m10", &[]).is_err());

    // Valid table creation using explicit 2nd candidate pair + weight.
    db.execute("CREATE TABLE edges_pair (src INT, dst INT, score NUMERIC, extra TEXT)")
        .unwrap();
    db.execute("INSERT INTO edges_pair VALUES (1, 2, 3.5, 'ok'), (2, 3, 1.0, 'ok')")
        .unwrap();
    db.execute(
        "CREATE TABLE nodes (id INT PRIMARY KEY, v TEXT) \
         PARTITION BY COMMUNITY (id USING edges_pair (src, dst, score) PARTITIONS 4)",
    )
    .unwrap();
    db.execute("INSERT INTO nodes VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .unwrap();

    // Direct child DDL, DETACH, SET LIFECYCLE, and REDISTRIBUTE refused.
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE nodes_custom PARTITION OF nodes DEFAULT",
        ),
        "42809"
    );
    assert_eq!(
        exec_err_code(&db, "ALTER TABLE nodes DETACH PARTITION nodes_community_0"),
        "0A000"
    );
    assert_eq!(
        exec_err_code(&db, "DROP TABLE nodes_community_0"),
        "0A000"
    );
    assert_eq!(
        exec_err_code(&db, "ALTER TABLE nodes SET PARTITION LIFECYCLE (COLD '1 day')"),
        "0A000"
    );
    assert_eq!(exec_err_code(&db, "ALTER TABLE nodes REDISTRIBUTE"), "55000");

    // RS-18: REBALANCE requires USING LEIDEN | LABEL_PROPAGATION on COMMUNITY.
    assert_eq!(exec_err_code(&db, "ALTER TABLE nodes REBALANCE PARTITIONS"), "42601");
    assert_eq!(
        exec_err_code(&db, "ALTER TABLE nodes REBALANCE PARTITIONS USING UNKNOWN_ALGO"),
        "42601"
    );
    // Unpartitioned / non-community REBALANCE -> 42809.
    assert_eq!(
        exec_err_code(&db, "ALTER TABLE edges_pair REBALANCE PARTITIONS USING LEIDEN"),
        "42809"
    );

    // Transaction block refusal (25001).
    let sid = db.create_session("tx", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(sid, "BEGIN").unwrap();
    assert_eq!(
        exec_session_err_code(
            &db,
            sid,
            "ALTER TABLE nodes REBALANCE PARTITIONS USING LEIDEN",
        ),
        "25001"
    );
    db.execute_for_session(sid, "ROLLBACK").unwrap();

    // RS-19: ALTER TABLE ... PARTITION BY COMMUNITY leaves unrouted rows, refuses REDISTRIBUTE (55000),
    // and REBALANCE sweeps unrouted rows cleanly.
    db.execute("CREATE TABLE late_nodes (id INT NOT NULL, label TEXT)")
        .unwrap();
    db.execute("INSERT INTO late_nodes VALUES (1, 'x'), (2, 'y'), (3, 'z')")
        .unwrap();
    db.execute(
        "ALTER TABLE late_nodes PARTITION BY COMMUNITY (id USING edges_pair (src, dst) PARTITIONS 4)",
    )
    .unwrap();
    assert_eq!(exec_err_code(&db, "ALTER TABLE late_nodes REDISTRIBUTE"), "55000");
    db.execute("ALTER TABLE late_nodes REBALANCE PARTITIONS USING LABEL_PROPAGATION")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM late_nodes ORDER BY id"), vec![1, 2, 3]);

    // Edge-table DDL guards: DROP TABLE alone -> 2BP01, DROP/RENAME/TYPE on edge cols -> 0A000.
    assert_eq!(exec_err_code(&db, "DROP TABLE edges_pair"), "2BP01");
    assert_eq!(exec_err_code(&db, "DROP TABLE edges_pair CASCADE"), "2BP01");
    assert_eq!(exec_err_code(&db, "ALTER TABLE edges_pair DROP COLUMN src"), "0A000");
    assert_eq!(
        exec_err_code(&db, "ALTER TABLE edges_pair RENAME COLUMN dst TO dst2"),
        "0A000"
    );
    assert_eq!(
        exec_err_code(&db, "ALTER TABLE edges_pair ALTER COLUMN score TYPE INT"),
        "0A000"
    );
    assert_eq!(
        exec_err_code(&db, "ALTER TABLE nodes ALTER COLUMN id TYPE BIGINT"),
        "0A000"
    );
    // Unrelated columns on edge table CAN be dropped/renamed/altered.
    db.execute("ALTER TABLE edges_pair RENAME COLUMN extra TO extra2")
        .unwrap();
    db.execute("ALTER TABLE edges_pair DROP COLUMN extra2").unwrap();

    // Schema CASCADE drop removes both parent and edges atomically (`handle_drop_tables` fix).
    db.execute("CREATE SCHEMA g_sc").unwrap();
    db.execute("CREATE TABLE g_sc.ed (from_node INT, to_node INT)")
        .unwrap();
    db.execute("CREATE TABLE g_sc.nd (id INT) PARTITION BY COMMUNITY (id USING g_sc.ed PARTITIONS 2)")
        .unwrap();
    db.execute("DROP SCHEMA g_sc CASCADE").unwrap();
    assert!(db.query("SELECT * FROM g_sc.nd", &[]).is_err());

    // Drop dependent tables together works.
    db.execute("DROP TABLE nodes, late_nodes, edges_pair").unwrap();
}

#[test]
fn privileges_and_rls_on_edges_table() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE USER alice").unwrap();
    db.execute("CREATE USER bob").unwrap();
    db.execute("GRANT CREATE ON SCHEMA public TO bob").unwrap();
    db.execute("CREATE TABLE pub_edges (from_node INT NOT NULL, to_node INT NOT NULL, w FLOAT8)")
        .unwrap();
    db.execute("INSERT INTO pub_edges VALUES (1, 2, 1.0), (2, 3, 1.0)")
        .unwrap();
    db.execute("GRANT SELECT (from_node, to_node) ON pub_edges TO bob")
        .unwrap();

    let bob = db.create_session("bob", IsolationLevel::ReadCommitted).unwrap();
    db.execute_for_session(bob, "SET ROLE bob").unwrap();
    // Missing REFERENCES privilege on edges -> 42501.
    assert_eq!(
        exec_session_err_code(
            &db,
            bob,
            "CREATE TABLE bob_n1 (id INT) PARTITION BY COMMUNITY (id USING pub_edges PARTITIONS 2)",
        ),
        "42501"
    );

    db.execute("GRANT REFERENCES ON pub_edges TO bob").unwrap();
    // Missing column SELECT on weight column `w` -> 42501.
    assert_eq!(
        exec_session_err_code(
            &db,
            bob,
            "CREATE TABLE bob_n2 (id INT) PARTITION BY COMMUNITY (id USING pub_edges (from_node, to_node, w))",
        ),
        "42501"
    );

    // Granted SELECT (from_node, to_node) + REFERENCES succeeds.
    db.execute_for_session(
        bob,
        "CREATE TABLE bob_nodes (id INT) PARTITION BY COMMUNITY (id USING pub_edges (from_node, to_node) PARTITIONS 2)",
    )
    .unwrap();
    db.execute_for_session(
        bob,
        "ALTER TABLE bob_nodes REBALANCE PARTITIONS USING LEIDEN",
    )
    .unwrap();

    // Revoking SELECT later blocks REBALANCE (42501).
    db.execute("REVOKE SELECT (from_node, to_node) ON pub_edges FROM bob")
        .unwrap();
    assert_eq!(
        exec_session_err_code(
            &db,
            bob,
            "ALTER TABLE bob_nodes REBALANCE PARTITIONS USING LEIDEN",
        ),
        "42501"
    );

    // RLS enabled on edges table is refused (0A000).
    db.execute("ALTER TABLE pub_edges ENABLE ROW LEVEL SECURITY")
        .unwrap();
    assert_eq!(
        exec_err_code(
            &db,
            "CREATE TABLE rls_fail (id INT) PARTITION BY COMMUNITY (id USING pub_edges (from_node, to_node))",
        ),
        "0A000"
    );
}

#[test]
fn matches_a_plain_table() {
    let seed: u64 = 0x517c_c1b7_2722_0a95;
    println!("Seed = {seed}");

    for (kind, col_type, make_lit, make_arr) in [
        (
            "int",
            "INT",
            Box::new(|i: usize| format!("{}", (i % 90) + 1)) as Box<dyn Fn(usize) -> String>,
            Box::new(|ids: &[usize]| {
                let s: Vec<String> = ids.iter().map(|i| format!("{}", (i % 90) + 1)).collect();
                Value::String(format!("{{{}}}", s.join(",")))
            }) as Box<dyn Fn(&[usize]) -> Value>,
        ),
        (
            "text",
            "TEXT",
            Box::new(|i: usize| format!("'node_{:03}'", (i % 90) + 1)),
            Box::new(|ids: &[usize]| {
                let s: Vec<String> = ids.iter().map(|i| format!("node_{:03}", (i % 90) + 1)).collect();
                Value::String(format!("{{{}}}", s.join(",")))
            }),
        ),
        (
            "uuid",
            "UUID",
            Box::new(|i: usize| format!("'00000000-0000-4000-8000-{:012x}'", (i % 90) + 1)),
            Box::new(|ids: &[usize]| {
                let s: Vec<String> = ids
                    .iter()
                    .map(|i| format!("00000000-0000-4000-8000-{:012x}", (i % 90) + 1))
                    .collect();
                Value::String(format!("{{{}}}", s.join(",")))
            }),
        ),
    ] {
        let part_db = EmbeddedDatabase::new_in_memory().unwrap();
        let plain_db = EmbeddedDatabase::new_in_memory().unwrap();

        for db in [&part_db, &plain_db] {
            db.execute(&format!(
                "CREATE TABLE g_edges (from_node {col_type}, to_node {col_type})"
            ))
            .unwrap();
            let mut ev = Vec::new();
            for i in 1..=90_usize {
                let next = ((i - 1) / 10) * 10 + (i % 10) + 1;
                ev.push(format!("({}, {})", make_lit(i), make_lit(next)));
            }
            db.execute(&format!("INSERT INTO g_edges VALUES {}", ev.join(", ")))
                .unwrap();
            db.execute(&format!(
                "CREATE TABLE side (eid {col_type}, tag TEXT)"
            ))
            .unwrap();
        }

        part_db
            .execute(&format!(
                "CREATE TABLE t (id INT PRIMARY KEY, eid {col_type}, val INT, note TEXT) \
                 PARTITION BY COMMUNITY (eid USING g_edges PARTITIONS 6)"
            ))
            .unwrap();
        plain_db
            .execute(&format!(
                "CREATE TABLE t (id INT PRIMARY KEY, eid {col_type}, val INT, note TEXT)"
            ))
            .unwrap();

        let mut init_rows = Vec::new();
        for i in 1..=120_usize {
            let eid = if i % 19 == 0 { "NULL".to_string() } else { make_lit(i) };
            let val = if i % 11 == 0 {
                "NULL".to_string()
            } else {
                format!("{}", (i * 7) % 50)
            };
            init_rows.push(format!("({i}, {eid}, {val}, 'init_{i}')"));
        }
        let ins_sql = format!("INSERT INTO t VALUES {}", init_rows.join(", "));
        part_db.execute(&ins_sql).unwrap();
        plain_db.execute(&ins_sql).unwrap();

        let mut side_rows = Vec::new();
        for i in 1..=30_usize {
            side_rows.push(format!("({}, 's_{i}')", make_lit(i * 3)));
        }
        let side_sql = format!("INSERT INTO side VALUES {}", side_rows.join(", "));
        part_db.execute(&side_sql).unwrap();
        plain_db.execute(&side_sql).unwrap();

        let seed_kind = kind.bytes().fold(seed, |acc, b| acc.rotate_left(7) ^ u64::from(b));
        let mut rng = Rng(seed_kind);
        let mut next_pk = 200_usize;
        for step in 0..720_usize {
            if step == 180 {
                part_db
                    .execute("ALTER TABLE t REBALANCE PARTITIONS USING LEIDEN")
                    .unwrap();
            } else if step == 420 {
                part_db
                    .execute("ALTER TABLE t REBALANCE PARTITIONS USING LABEL_PROPAGATION")
                    .unwrap();
            }
            let choice = rng.below(10);
            match choice {
                0..=2 => {
                    // Single point / small IN query.
                    let k = 1 + (rng.below(6) as usize);
                    let list: Vec<String> = (0..k).map(|_| make_lit((rng.below(90) + 1) as usize)).collect();
                    let sql = format!("SELECT id, val, note FROM t WHERE eid IN ({}) ORDER BY id", list.join(", "));
                    assert_eq!(answer(&part_db, &sql), answer(&plain_db, &sql), "{kind} step {step}: {sql}");
                }
                3 => {
                    // = ANY($1) parameterized query (`S-24`).
                    let len = 1 + (rng.below(12) as usize);
                    let ids: Vec<usize> = (0..len).map(|_| (rng.below(90) + 1) as usize).collect();
                    let arr = make_arr(&ids);
                    let sql = "SELECT id, val FROM t WHERE eid = ANY($1) ORDER BY id";
                    let got = part_db.query_params(sql, std::slice::from_ref(&arr)).unwrap();
                    let want = plain_db.query_params(sql, &[arr]).unwrap();
                    assert_eq!(got.len(), want.len(), "{kind} step {step} ANY($1)");
                    for (g, w) in got.iter().zip(want.iter()) {
                        assert_eq!(g.values, w.values, "{kind} step {step} ANY($1) vals");
                    }
                }
                4 => {
                    // Large IN(600) + NULL + range + aggregate + join.
                    let big: Vec<String> = (1..=600_usize).map(&make_lit).collect();
                    let sql1 = format!("SELECT count(*), sum(val) FROM t WHERE eid IN ({})", big.join(", "));
                    assert_eq!(answer(&part_db, &sql1), answer(&plain_db, &sql1), "{kind} big IN");
                    let sql2 = "SELECT id FROM t WHERE eid IS NULL ORDER BY id";
                    assert_eq!(answer(&part_db, sql2), answer(&plain_db, sql2), "{kind} IS NULL");
                    let sql3 = "SELECT t.id, side.tag FROM t JOIN side ON t.eid = side.eid ORDER BY t.id, side.tag";
                    assert_eq!(answer(&part_db, sql3), answer(&plain_db, sql3), "{kind} join");
                }
                5 | 6 => {
                    // INSERT or ON CONFLICT upsert.
                    next_pk += 1;
                    let pk = next_pk;
                    let eid = if rng.below(10) == 0 {
                        "NULL".to_string()
                    } else {
                        make_lit((rng.below(90) + 1) as usize)
                    };
                    let sql = if rng.below(2) == 0 {
                        format!("INSERT INTO t VALUES ({pk}, {eid}, {}, 'ins_{pk}')", rng.below(80))
                    } else {
                        let upd_pk = (rng.below(120) + 1) as usize;
                        format!(
                            "INSERT INTO t VALUES ({upd_pk}, {eid}, {}, 'ups_{step}') \
                             ON CONFLICT (id) DO UPDATE SET eid = EXCLUDED.eid, note = EXCLUDED.note",
                            rng.below(80)
                        )
                    };
                    assert_eq!(
                        part_db.execute(&sql).is_ok(),
                        plain_db.execute(&sql).is_ok(),
                        "{kind} step {step}: {sql}"
                    );
                }
                7 | 8 => {
                    // UPDATE (entity key or non-key).
                    let target_id = (rng.below(120) + 1) as usize;
                    let sql = if rng.below(2) == 0 {
                        format!(
                            "UPDATE t SET eid = {}, note = 'upd_{step}' WHERE id = {target_id}",
                            make_lit((rng.below(90) + 1) as usize)
                        )
                    } else {
                        format!("UPDATE t SET val = COALESCE(val, 0) + 1 WHERE id = {target_id}")
                    };
                    part_db.execute(&sql).unwrap();
                    plain_db.execute(&sql).unwrap();
                }
                _ => {
                    // DELETE one id.
                    let target_id = (rng.below(120) + 1) as usize;
                    let sql = format!("DELETE FROM t WHERE id = {target_id}");
                    part_db.execute(&sql).unwrap();
                    plain_db.execute(&sql).unwrap();
                }
            }
        }
        let final_q = "SELECT id, eid, val, note FROM t ORDER BY id";
        assert_eq!(
            answer(&part_db, final_q),
            answer(&plain_db, final_q),
            "{kind} final equivalence mismatch"
        );
    }
}

#[test]
fn pruning_is_sound_while_partitions_are_unsettled() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let _reset = FailpointReset(db.instance_id());
    seed_planted_graph(&db, 4, 8);
    db.execute(
        "CREATE TABLE nodes (id INT PRIMARY KEY, grp INT, v TEXT) \
         PARTITION BY COMMUNITY (id USING edges PARTITIONS 4)",
    )
    .unwrap();
    for id in 0..32_i64 {
        db.execute(&format!("INSERT INTO nodes VALUES ({id}, {}, 'v_{id}')", id / 8))
            .unwrap();
    }

    // Hold a REPEATABLE READ snapshot BEFORE rebalance starts (`settled_at` test).
    let rr_sid = db
        .create_session("rr_reader", IsolationLevel::RepeatableRead)
        .unwrap();
    db.begin_transaction_for_session(rr_sid).unwrap();
    let before_rows: Vec<(i64, String)> = db
        .query_in_session(rr_sid, "SELECT id, v FROM nodes WHERE id = 5", &[])
        .unwrap()
        .into_iter()
        .map(|r| (int(&r.values[0]), text(&r.values[1])))
        .collect();
    assert_eq!(before_rows, vec![(5, "v_5".to_string())]);

    // Stop after publish, then after each settle batch (`S-3`), verifying every entity.
    let stage_hits = Arc::new(AtomicUsize::new(0));
    let stage_hits_clone = Arc::clone(&stage_hits);
    set_test_failpoint_for(
        db.instance_id(),
        Some(Arc::new(move |stage| {
            if (stage == "phase5_published" || stage == "settle_batch")
                && stage_hits_clone.fetch_add(1, Ordering::AcqRel) == 0
            {
                return Err(Error::sql_state("XX001", format!("stop_at:{stage}")));
            }
            Ok(())
        })),
    );

    let err = db
        .execute("ALTER TABLE nodes REBALANCE PARTITIONS USING LEIDEN")
        .unwrap_err();
    assert!(err.to_string().contains("stop_at:phase5_published"));
    set_test_failpoint_for(db.instance_id(), None);

    // Every partition is unsettled (`phase5_published` stopped right before Phase 6).
    check_invariant_i(&db, "nodes", "id", &DataType::Int4);
    for id in 0..32_i64 {
        reset_last_pruning();
        let rows = ints(&db, &format!("SELECT id FROM nodes WHERE id = {id}"));
        assert_eq!(rows, vec![id], "missing/duplicate entity {id}");
        let (total, kept) = last_pruning().expect("pruning recorded");
        assert_eq!(total, 4);
        assert!(kept <= 2, "unsettled single-entity lookup kept {kept} > 2 partitions");

        // Verify UPDATE & rolled-back DELETE also reach the unsettled row.
        let upd_sid = db.create_session("u", IsolationLevel::ReadCommitted).unwrap();
        db.begin_transaction_for_session(upd_sid).unwrap();
        let del_cnt = db
            .execute_for_session(upd_sid, &format!("DELETE FROM nodes WHERE id = {id}"))
            .unwrap();
        assert_eq!(del_cnt, 1);
        db.rollback_transaction_for_session(upd_sid).unwrap();
    }

    // Complete rebalance via a second run.
    db.execute("ALTER TABLE nodes REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();
    check_invariant_i(&db, "nodes", "id", &DataType::Int4);

    // Once settled, single-entity lookup prunes to 1 partition!
    reset_last_pruning();
    assert_eq!(ints(&db, "SELECT id FROM nodes WHERE id = 5"), vec![5]);
    assert_eq!(last_pruning(), Some((4, 1)));

    // Old REPEATABLE READ snapshot taken before rebalance still sees id = 5 (`settled_at` guard).
    let after_rows: Vec<(i64, String)> = db
        .query_in_session(rr_sid, "SELECT id, v FROM nodes WHERE id = 5", &[])
        .unwrap()
        .into_iter()
        .map(|r| (int(&r.values[0]), text(&r.values[1])))
        .collect();
    assert_eq!(after_rows, vec![(5, "v_5".to_string())]);
    db.commit_transaction_for_session(rr_sid).unwrap();

    // Verify S-24: large IN list touching all 4 partitions finds all rows and short-circuits cleanly.
    let all_ids: Vec<String> = (0..32).map(|i| i.to_string()).collect();
    assert_eq!(
        ints(
            &db,
            &format!("SELECT count(*) FROM nodes WHERE id IN ({})", all_ids.join(", "))
        ),
        vec![32]
    );
}

#[test]
fn readers_and_writers_during_rebalance() {
    struct StopGuard(Arc<AtomicBool>);
    impl Drop for StopGuard {
        fn drop(&mut self) {
            self.0.store(true, Ordering::Release);
        }
    }

    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let _reset = FailpointReset(db.instance_id());
    seed_planted_graph(&db, 8, 8);
    db.execute(
        "CREATE TABLE items (id INT PRIMARY KEY, eid INT NOT NULL, note TEXT) \
         PARTITION BY COMMUNITY (eid USING edges PARTITIONS 8)",
    )
    .unwrap();
    for id in 0..64_i64 {
        db.execute(&format!("INSERT INTO items VALUES ({id}, {id}, 'init')"))
            .unwrap();
    }

    let entered_p4 = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let release_p4 = Arc::new((std::sync::Mutex::new(false), std::sync::Condvar::new()));
    let entered_fp = Arc::clone(&entered_p4);
    let release_fp = Arc::clone(&release_p4);
    // Pause inside phase4_writing/settle_batch so concurrent writers/readers and 55006 overlap deterministically.
    set_test_failpoint_for(
        db.instance_id(),
        Some(Arc::new(move |stage| {
            if stage == "phase4_writing" {
                {
                    let (lock, cv) = &*entered_fp;
                    *lock.lock().unwrap() = true;
                    cv.notify_all();
                }
                let (lock, cv) = &*release_fp;
                drop(cv.wait_while(lock.lock().unwrap(), |done| !*done).unwrap());
            } else if stage == "settle_batch" {
                std::thread::sleep(Duration::from_millis(8));
            }
            Ok(())
        })),
    );

    let stop = Arc::new(AtomicBool::new(false));
    let acknowledged = Arc::new(AtomicUsize::new(64));

    std::thread::scope(|scope| {
        struct ReleaseGuard(Arc<(std::sync::Mutex<bool>, std::sync::Condvar)>);
        impl Drop for ReleaseGuard {
            fn drop(&mut self) {
                let (lock, cv) = &*self.0;
                *lock.lock().unwrap() = true;
                cv.notify_all();
            }
        }

        let _stop_guard = StopGuard(Arc::clone(&stop));
        let mut handles = Vec::new();
        for wid in 0..2_usize {
            let db = Arc::clone(&db);
            let stop = Arc::clone(&stop);
            let ack = Arc::clone(&acknowledged);
            handles.push(
                std::thread::Builder::new()
                    .stack_size(16 * 1024 * 1024)
                    .spawn_scoped(scope, move || {
                        let mut k = 0_i64;
                        while !stop.load(Ordering::Acquire) && k < 30 {
                            let pk = 1000 + (wid as i64) * 100 + k;
                            let eid = (k * 7 + wid as i64) % 64;
                            db.execute(&format!("INSERT INTO items VALUES ({pk}, {eid}, 'w')"))
                                .unwrap();
                            ack.fetch_add(1, Ordering::AcqRel);
                            k += 1;
                            std::thread::sleep(Duration::from_millis(2));
                        }
                    })
                    .unwrap(),
            );
        }

        let db_r = Arc::clone(&db);
        let stop_r = Arc::clone(&stop);
        let reader = std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn_scoped(scope, move || {
                while !stop_r.load(Ordering::Acquire) {
                    let rows = db_r.query("SELECT id FROM items ORDER BY id", &[]).unwrap();
                    let mut sorted = rows.iter().map(|r| int(&r.values[0])).collect::<Vec<_>>();
                    let total = sorted.len();
                    sorted.dedup();
                    assert_eq!(total, sorted.len(), "duplicate row seen by concurrent reader");
                    std::thread::sleep(Duration::from_millis(2));
                }
            })
            .unwrap();

        // Launch primary REBALANCE.
        let release_guard = ReleaseGuard(Arc::clone(&release_p4));
        let db_reb = Arc::clone(&db);
        let reb_h = std::thread::Builder::new()
            .stack_size(16 * 1024 * 1024)
            .spawn_scoped(scope, move || {
                db_reb
                    .execute("ALTER TABLE items REBALANCE PARTITIONS USING LEIDEN")
                    .unwrap();
            })
            .unwrap();

        // Wait deterministically until primary REBALANCE is active inside begin_command.
        {
            let (lock, cv) = &*entered_p4;
            let (guard, res) = cv
                .wait_timeout_while(lock.lock().unwrap(), Duration::from_secs(10), |entered| !*entered)
                .unwrap();
            drop(guard);
            assert!(!res.timed_out(), "REBALANCE never reached phase4_writing");
        }
        let err = db
            .execute("ALTER TABLE items REBALANCE PARTITIONS USING LEIDEN")
            .expect_err("concurrent REBALANCE must fail with 55006");
        assert_eq!(sqlstate(&err), "55006");

        drop(release_guard);
        reb_h.join().unwrap();
        stop.store(true, Ordering::Release);
        for h in handles {
            h.join().unwrap();
        }
        reader.join().unwrap();
    });

    set_test_failpoint_for(db.instance_id(), None);
    let total_rows = ints(&db, "SELECT count(*) FROM items")[0] as usize;
    assert_eq!(total_rows, acknowledged.load(Ordering::Acquire));
    check_invariant_i(&db, "items", "eid", &DataType::Int4);
}

#[test]
fn a_key_is_unique_across_the_maps() {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    let _reset = FailpointReset(db.instance_id());
    seed_planted_graph(&db, 4, 8);
    db.execute(
        "CREATE TABLE kitems (id INT PRIMARY KEY, eid INT NOT NULL, code INT UNIQUE, note TEXT) \
         PARTITION BY COMMUNITY (eid USING edges PARTITIONS 4)",
    )
    .unwrap();
    for i in 0..16_i64 {
        db.execute(&format!("INSERT INTO kitems VALUES ({i}, {i}, {}, 'init')", 100 + i))
            .unwrap();
    }

    // Freeze REBALANCE after publish while pre-existing rows sit in old hash partitions (`RS-14`).
    let hit = Arc::new(AtomicBool::new(false));
    let hit_c = Arc::clone(&hit);
    set_test_failpoint_for(
        db.instance_id(),
        Some(Arc::new(move |stage| {
            if stage == "phase5_published" && !hit_c.swap(true, Ordering::AcqRel) {
                return Err(Error::sql_state("XX001", "pause_after_publish"));
            }
            Ok(())
        })),
    );
    assert!(db
        .execute("ALTER TABLE kitems REBALANCE PARTITIONS USING LEIDEN")
        .is_err());
    set_test_failpoint_for(db.instance_id(), None);

    // Duplicate PK (id=1) routed to new home MUST collide with id=1 still sitting in old unsettled partition!
    let err_pk = db
        .execute("INSERT INTO kitems VALUES (1, 15, 9999, 'dup_pk')")
        .unwrap_err();
    assert_eq!(sqlstate(&err_pk), "23505");

    // Duplicate UNIQUE (code=102) routed to a different eid MUST collide (`RS-14` SharedKey).
    let err_uniq = db
        .execute("INSERT INTO kitems VALUES (999, 25, 102, 'dup_uniq')")
        .unwrap_err();
    assert_eq!(sqlstate(&err_uniq), "23505");

    // Settle and verify concurrent inserts with identical PK under racing threads leave at most one.
    db.execute("ALTER TABLE kitems REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();
    let results: Vec<bool> = std::thread::scope(|scope| {
        let mut hs = Vec::new();
        for t in 0..4 {
            let db = Arc::clone(&db);
            hs.push(
                std::thread::Builder::new()
                    .stack_size(16 * 1024 * 1024)
                    .spawn_scoped(scope, move || {
                        db.execute(&format!(
                            "INSERT INTO kitems VALUES (5000, {}, 5000, 'race_{t}')",
                            t * 5
                        ))
                        .is_ok()
                    })
                    .unwrap(),
            );
        }
        hs.into_iter().map(|h| h.join().unwrap()).collect()
    });
    assert_eq!(results.iter().filter(|&&ok| ok).count(), 1);
    assert_eq!(ints(&db, "SELECT count(*) FROM kitems WHERE id = 5000"), vec![1]);
}

const KILLED_COMMUNITY_ENV: &str = "HDB_COMMUNITY_KILLED_DIR";

#[test]
fn the_community_killed_process() {
    let Ok(dir) = std::env::var(KILLED_COMMUNITY_ENV) else {
        return;
    };
    let db = EmbeddedDatabase::new(dir).unwrap();
    let start = ints(&db, "SELECT COALESCE(max(id), -1) + 1 FROM crash_nodes")[0];
    for id in start..i64::MAX {
        let eid = id % 32;
        db.execute(&format!(
            "INSERT INTO crash_nodes VALUES ({id}, {eid}, 'r_{id}') ON CONFLICT DO NOTHING"
        ))
        .unwrap();
        if id % 15 == 14 {
            let _ = db.execute("ALTER TABLE crash_nodes REBALANCE PARTITIONS USING LEIDEN");
        }
        println!("\nwritten {id}");
    }
}

#[test]
fn a_killed_process_leaves_every_row_in_one_place() {
    use std::io::{BufRead, BufReader};

    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        seed_planted_graph(&db, 4, 8);
        db.execute(
            "CREATE TABLE crash_nodes (id INT PRIMARY KEY, eid INT NOT NULL, note TEXT) \
             PARTITION BY COMMUNITY (eid USING edges PARTITIONS 4)",
        )
        .unwrap();
    }

    let mut acknowledged = -1_i64;
    for delta in [20_i64, 25, 25] {
        let mut child = std::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "the_community_killed_process",
                "--nocapture",
                "--test-threads",
                "1",
            ])
            .env(KILLED_COMMUNITY_ENV, dir.path())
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
            let rows = ints(&db, &format!("SELECT id FROM crash_nodes WHERE id = {id}"));
            assert_eq!(rows, vec![id], "row {id} missing or duplicated after SIGKILL");
        }
        db.execute("ALTER TABLE crash_nodes REBALANCE PARTITIONS USING LEIDEN")
            .unwrap();
        check_invariant_i(&db, "crash_nodes", "eid", &DataType::Int4);
        assert_eq!(community_drop_orphans(&db.storage).unwrap(), 0);
    }
}

#[test]
fn the_result_is_the_same_whatever_the_order_of_edges() {
    let setup = |reverse: bool| -> EmbeddedDatabase {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE e (from_node INT NOT NULL, to_node INT NOT NULL, w FLOAT8)")
            .unwrap();
        let mut rows = Vec::new();
        for g in 0..4 {
            let base = g * 6;
            for i in 0..6 {
                let u = base + i;
                let v = base + (i + 1) % 6;
                rows.push(format!("({u}, {v}, 1.0)"));
                rows.push(format!("({v}, {u}, 1.0)"));
            }
            // Self-loop and non-positive/NULL weights mixed in.
            rows.push(format!("({base}, {base}, 10.0)"));
            rows.push(format!("({base}, {}, 0.0)", base + 1));
            rows.push(format!("({base}, {}, -2.0)", base + 1));
            rows.push(format!("({base}, {}, NULL)", base + 2));
        }
        if reverse {
            rows.reverse();
        }
        db.execute(&format!("INSERT INTO e VALUES {}", rows.join(", ")))
            .unwrap();
        db.execute(
            "CREATE TABLE t (id INT PRIMARY KEY) \
             PARTITION BY COMMUNITY (id USING e (from_node, to_node, w) PARTITIONS 4)",
        )
        .unwrap();
        for i in 0..24 {
            db.execute(&format!("INSERT INTO t VALUES ({i})")).unwrap();
        }
        db.execute("ALTER TABLE t REBALANCE PARTITIONS USING LEIDEN")
            .unwrap();
        db
    };

    let db1 = setup(false);
    let db2 = setup(true);
    let pt1 = partitioned_table(&db1.storage, "t").unwrap().unwrap();
    let pt2 = partitioned_table(&db2.storage, "t").unwrap().unwrap();
    for p in 0..4 {
        let r1 = ints(&db1, &format!("SELECT id FROM {} ORDER BY id", pt1.partitions[p].name));
        let r2 = ints(&db2, &format!("SELECT id FROM {} ORDER BY id", pt2.partitions[p].name));
        assert_eq!(r1, r2, "partition {p} differs after reversed edge insertion");
    }

    // Second LEIDEN rebalance on unchanged edges moves 0 rows.
    let moved = db1
        .execute("ALTER TABLE t REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();
    assert_eq!(moved, 0);
}

#[test]
fn system_views_resize_self_edges_cancel_oom_and_dumps() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    seed_planted_graph(&db, 8, 16);
    db.execute(
        "CREATE TABLE nodes (id INT PRIMARY KEY, note TEXT) \
         PARTITION BY COMMUNITY (id USING edges PARTITIONS 8)",
    )
    .unwrap();
    for id in 0..128_i64 {
        db.execute(&format!("INSERT INTO nodes VALUES ({id}, 'n_{id}')"))
            .unwrap();
    }
    db.execute("ALTER TABLE nodes REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();

    // System views populated cleanly.
    let view_parts = db
        .query(
            "SELECT table_name, community_partition, entities, row_count, settled \
             FROM hdb_community_partitions WHERE table_name = 'nodes' ORDER BY community_partition",
            &[],
        )
        .unwrap();
    assert_eq!(view_parts.len(), 8);
    assert!(view_parts.iter().all(|r| r.values[4] == Value::Boolean(true)));

    let reb_stats = db
        .query(
            "SELECT edges_table, partitions, phase, algorithm, nodes, edges, communities, \
                    cut_before, cut_after, unsettled_partitions \
             FROM hdb_community_rebalance WHERE table_name = 'nodes'",
            &[],
        )
        .unwrap();
    assert_eq!(reb_stats.len(), 1);
    assert_eq!(text(&reb_stats[0].values[0]), "edges");
    assert_eq!(int(&reb_stats[0].values[1]), 8);
    assert_eq!(reb_stats[0].values[2], Value::Null);
    assert_eq!(text(&reb_stats[0].values[3]), "LEIDEN");
    assert_eq!(int(&reb_stats[0].values[4]), 128);
    assert_eq!(int(&reb_stats[0].values[9]), 0);
    let (Value::Float8(cut_before), Value::Float8(cut_after)) = (&reb_stats[0].values[7], &reb_stats[0].values[8])
    else {
        panic!("expected float8 cut shares");
    };
    assert!(cut_after < cut_before, "expected cut_after ({cut_after}) < cut_before ({cut_before})");

    // S-29: grow to 10 partitions, then shrink to 4 partitions cleanly.
    db.execute("ALTER TABLE nodes REBALANCE PARTITIONS PARTITIONS 10 USING LEIDEN")
        .unwrap();
    assert_eq!(
        partitioned_table(&db.storage, "nodes")
            .unwrap()
            .unwrap()
            .partitions
            .len(),
        10
    );
    check_invariant_i(&db, "nodes", "id", &DataType::Int4);

    db.execute("ALTER TABLE nodes REBALANCE PARTITIONS PARTITIONS 4 USING LABEL_PROPAGATION")
        .unwrap();
    assert_eq!(
        partitioned_table(&db.storage, "nodes")
            .unwrap()
            .unwrap()
            .partitions
            .len(),
        4
    );
    assert_eq!(ints(&db, "SELECT count(*) FROM nodes"), vec![128]);
    check_invariant_i(&db, "nodes", "id", &DataType::Int4);

    // Self-edges (`edges == table`) + RENAME TABLE on edges and partitioned table.
    db.execute(
        "CREATE TABLE self_g (id INT NOT NULL, from_node INT NOT NULL, to_node INT NOT NULL) \
         PARTITION BY COMMUNITY (id USING self_g PARTITIONS 3)",
    )
    .unwrap();
    db.execute("INSERT INTO self_g VALUES (1, 1, 2), (2, 2, 3), (3, 3, 1)")
        .unwrap();
    db.execute("ALTER TABLE self_g REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();
    db.execute("ALTER TABLE self_g RENAME TO self_g2").unwrap();
    db.execute("ALTER TABLE self_g2 REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();
    assert_eq!(ints(&db, "SELECT id FROM self_g2 ORDER BY id"), vec![1, 2, 3]);

    // Rename separate edges table updates reverse refs cleanly.
    db.execute("ALTER TABLE edges RENAME TO edges_renamed").unwrap();
    db.execute("ALTER TABLE nodes REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();
    assert_eq!(exec_err_code(&db, "DROP TABLE edges_renamed"), "2BP01");

    // Binary + SQL + PG dumps roundtrip cleanly.
    let dir = tempfile::tempdir().unwrap();
    let bin_path = dir.path().join("comm.heliodump");
    db.dump_full(&bin_path).unwrap();
    let mut bin_restored = EmbeddedDatabase::new_in_memory().unwrap();
    bin_restored.restore_from_dump(&bin_path).unwrap();
    assert_eq!(
        ints(&bin_restored, "SELECT count(*) FROM nodes"),
        vec![128]
    );
    assert_eq!(
        exec_err_code(&bin_restored, "DROP TABLE edges_renamed"),
        "2BP01"
    );
    bin_restored
        .execute("ALTER TABLE nodes REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();

    let sql_path = dir.path().join("comm.sql");
    db.dump_sql(&sql_path).unwrap();
    let sql_text = std::fs::read_to_string(&sql_path).unwrap();
    assert!(sql_text.contains("PARTITION BY COMMUNITY"));
    let sql_restored = EmbeddedDatabase::new_in_memory().unwrap();
    sql_restored.execute_sql_script(&sql_text).unwrap();
    assert_eq!(
        ints(&sql_restored, "SELECT count(*) FROM nodes"),
        vec![128]
    );

    let pg_path = dir.path().join("comm_pg.sql");
    let mgr = DumpManager::new(dir.path().to_path_buf(), DumpCompressionType::None);
    mgr.create_sql_dump_with(
        &pg_path,
        &db,
        &SqlDumpOptions {
            dialect: DumpSqlDialect::Postgres,
            ..Default::default()
        },
    )
    .unwrap();
    let pg_text = std::fs::read_to_string(&pg_path).unwrap();
    assert!(pg_text.contains("-- NOT CARRIED: PARTITION BY COMMUNITY"));

    // RS-23 & S-10: Cancel REBALANCE via pg_cancel_backend -> 57014.
    // Use a fresh table (old_map == 0) so Phase 4 cannot early-exit via same_as_current.
    {
        db.execute("CREATE TABLE cancel_edges (from_node INT NOT NULL, to_node INT NOT NULL)")
            .unwrap();
        let mut ce = Vec::new();
        for g in 0..4_i64 {
            let base = g * 8;
            for i in 0..8_i64 {
                for j in (i + 1)..8_i64 {
                    ce.push(format!("({}, {})", base + i, base + j));
                }
            }
        }
        db.execute(&format!("INSERT INTO cancel_edges VALUES {}", ce.join(", ")))
            .unwrap();
        db.execute(
            "CREATE TABLE cancel_nodes (id INT PRIMARY KEY) \
             PARTITION BY COMMUNITY (id USING cancel_edges PARTITIONS 4)",
        )
        .unwrap();
        let cn: Vec<String> = (0..32_i64).map(|i| format!("({i})")).collect();
        db.execute(&format!("INSERT INTO cancel_nodes VALUES {}", cn.join(", ")))
            .unwrap();

        let _reset = FailpointReset(db.instance_id());
        let entered = Arc::new(AtomicBool::new(false));
        let cancel_sent = Arc::new(AtomicBool::new(false));
        let entered_c = Arc::clone(&entered);
        let cancel_sent_c = Arc::clone(&cancel_sent);
        set_test_failpoint_for(
            db.instance_id(),
            Some(Arc::new(move |stage| {
                if stage == "phase4_writing" {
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
        let cancel_sid = db
            .create_session("canceller", IsolationLevel::ReadCommitted)
            .unwrap();
        let pid = db.session_backend_pid(cancel_sid).unwrap();
        let cancel_res = std::thread::scope(|scope| {
            let h = std::thread::Builder::new()
                .stack_size(16 * 1024 * 1024)
                .spawn_scoped(scope, || {
                    db.execute_for_session(
                        cancel_sid,
                        "ALTER TABLE cancel_nodes REBALANCE PARTITIONS USING LEIDEN",
                    )
                })
                .unwrap();
            for _ in 0..2000 {
                if entered.load(Ordering::Acquire) {
                    break;
                }
                std::thread::sleep(Duration::from_millis(5));
            }
            assert!(entered.load(Ordering::Acquire), "phase4_writing failpoint not hit");
            db.query(&format!("SELECT pg_cancel_backend({pid})"), &[])
                .unwrap();
            cancel_sent.store(true, Ordering::Release);
            h.join().unwrap()
        });
        set_test_failpoint_for(db.instance_id(), None);
        assert_eq!(sqlstate(&cancel_res.unwrap_err()), "57014");
        assert!(community_drop_orphans(&db.storage).unwrap() > 0);
    }

    // Memory limit check -> 54000.
    let oom_db = EmbeddedDatabase::new_in_memory().unwrap();
    oom_db.execute("SET helios.rebalance_memory_mb = 16").unwrap();
    oom_db
        .execute("CREATE TABLE big_e (from_node INT, to_node INT)")
        .unwrap();
    oom_db
        .execute("CREATE TABLE big_n (id INT) PARTITION BY COMMUNITY (id USING big_e PARTITIONS 2)")
        .unwrap();
    // 16 MB = 16_777_216 bytes; 40 bytes/edge + 64 bytes/node -> ~250k edges triggers 54000 cleanly.
    // Use an in-memory multi-insert chunk (~260k rows) to exercise the exact 54000 gate.
    for batch in 0..26_i64 {
        let base = batch * 10_000;
        let vals: Vec<String> = (0..10_000_i64)
            .map(|i| {
                let u = base + i;
                format!("({u}, {})", u + 1)
            })
            .collect();
        oom_db
            .execute(&format!("INSERT INTO big_e VALUES {}", vals.join(",")))
            .unwrap();
    }
    assert_eq!(
        exec_err_code(&oom_db, "ALTER TABLE big_n REBALANCE PARTITIONS USING LABEL_PROPAGATION"),
        "54000"
    );
}

#[test]
fn hops_stay_local() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE edges (from_node INT NOT NULL, to_node INT NOT NULL, w FLOAT8)")
        .unwrap();
    let mut edge_vals = Vec::with_capacity(64 * (32 * 8 + 1));
    for g in 0..64_usize {
        let base = g * 32;
        for i in 0..32_usize {
            let u = base + i;
            for step in 1..=8_usize {
                let v = base + (i + step) % 32;
                edge_vals.push(format!("({u}, {v}, 2.0)"));
            }
        }
        let next_base = ((g + 1) % 64) * 32;
        edge_vals.push(format!("({base}, {next_base}, 0.25)"));
    }
    for chunk in edge_vals.chunks(500) {
        db.execute(&format!("INSERT INTO edges VALUES {}", chunk.join(", ")))
            .unwrap();
    }

    db.execute(
        "CREATE TABLE nodes (id INT PRIMARY KEY) \
         PARTITION BY COMMUNITY (id USING edges PARTITIONS 8)",
    )
    .unwrap();
    let node_vals: Vec<String> = (0..2048_i64).map(|id| format!("({id})")).collect();
    for chunk in node_vals.chunks(256) {
        db.execute(&format!("INSERT INTO nodes VALUES {}", chunk.join(", ")))
            .unwrap();
    }

    // Measure hop-1 neighbor pruning under initial hash placement (before REBALANCE).
    let hop1_bridge = ints(&db, "SELECT to_node FROM edges WHERE from_node = 0 ORDER BY to_node");
    assert_eq!(hop1_bridge.len(), 9);
    let in_bridge: String = hop1_bridge
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    reset_last_pruning();
    assert_eq!(
        ints(
            &db,
            &format!("SELECT id FROM nodes WHERE id IN ({in_bridge}) ORDER BY id")
        ),
        hop1_bridge
    );
    let (hash_total, hash_kept) = last_pruning().expect("hash pruning recorded");
    assert_eq!(hash_total, 8);
    assert!(hash_kept >= 3, "expected hash placement to scatter across >=3 partitions, got {hash_kept}");

    // Rebalance with LEIDEN and verify hop-1 queries stay within <= 2 of 8 partitions.
    db.execute("ALTER TABLE nodes REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();
    check_invariant_i(&db, "nodes", "id", &DataType::Int4);

    reset_last_pruning();
    assert_eq!(
        ints(
            &db,
            &format!("SELECT id FROM nodes WHERE id IN ({in_bridge}) ORDER BY id")
        ),
        hop1_bridge
    );
    let (leiden_total, leiden_kept) = last_pruning().expect("leiden pruning recorded");
    assert_eq!(leiden_total, 8);
    assert!(
        leiden_kept <= 2 && leiden_kept < hash_kept,
        "expected LEIDEN hop-1 pruning <= 2 of 8 and < hash ({hash_kept}), got {leiden_kept}"
    );

    // Interior node (no inter-group edges) reads a single partition after LEIDEN.
    let hop1_interior = ints(&db, "SELECT to_node FROM edges WHERE from_node = 1 ORDER BY to_node");
    let in_interior: String = hop1_interior
        .iter()
        .map(ToString::to_string)
        .collect::<Vec<_>>()
        .join(", ");
    reset_last_pruning();
    assert_eq!(
        ints(
            &db,
            &format!("SELECT id FROM nodes WHERE id IN ({in_interior}) ORDER BY id")
        ),
        hop1_interior
    );
    assert_eq!(last_pruning(), Some((8, 1)));
}

#[test]
fn as_of_query_reads_historical_community_rows_across_rebalance() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    seed_planted_graph(&db, 4, 8);
    db.execute(
        "CREATE TABLE nodes (id INT PRIMARY KEY, v TEXT) \
         PARTITION BY COMMUNITY (id USING edges PARTITIONS 4)",
    )
    .unwrap();
    let rows: Vec<String> = (0..32_i64).map(|i| format!("({i}, 'v_{i}')")).collect();
    db.execute(&format!("INSERT INTO nodes VALUES {}", rows.join(", ")))
        .unwrap();

    let before_scn = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    db.execute("DELETE FROM nodes WHERE id % 4 = 3").unwrap();
    db.execute("UPDATE nodes SET v = 'updated' WHERE id % 8 = 1")
        .unwrap();
    db.execute("ALTER TABLE nodes REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();

    assert_eq!(
        ints(&db, &format!("SELECT id FROM nodes AS OF SCN {before_scn} ORDER BY id")),
        (0..32_i64).collect::<Vec<_>>()
    );
    for id in [1_i64, 3, 5, 9] {
        reset_last_pruning();
        let past = db
            .query(
                &format!("SELECT v FROM nodes AS OF SCN {before_scn} WHERE id = {id}"),
                &[],
            )
            .unwrap();
        assert_eq!(past.len(), 1);
        assert_eq!(text(&past[0].values[0]), format!("v_{id}"));
        assert_eq!(last_pruning(), Some((4, 4)));
    }

    reset_last_pruning();
    let cur = db.query("SELECT v FROM nodes WHERE id = 1", &[]).unwrap();
    assert_eq!(cur.len(), 1);
    assert_eq!(text(&cur[0].values[0]), "updated");
    assert_eq!(last_pruning(), Some((4, 1)));

    // Dropping the last partitioned table must clean up all partmap: keys automatically.
    db.execute("DROP TABLE nodes").unwrap();
    assert!(!db.storage.has_partitions());
    assert_eq!(community_drop_orphans(&db.storage).unwrap(), 0);
}

#[test]
fn any_text_array_prunes_integer_numeric_and_boolean_keys() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    seed_planted_graph(&db, 8, 8);
    db.execute(
        "CREATE TABLE nodes (id INT PRIMARY KEY, eid INT NOT NULL) \
         PARTITION BY COMMUNITY (eid USING edges PARTITIONS 8)",
    )
    .unwrap();
    let rows: Vec<String> = (0..64_i64).map(|i| format!("({i}, {i})")).collect();
    db.execute(&format!("INSERT INTO nodes VALUES {}", rows.join(", ")))
        .unwrap();
    db.execute("ALTER TABLE nodes REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();

    // PG text-encoded array parameter (`OID 25`, `Value::String("{1,2}")`) must prune like `ARRAY[1,2]`.
    reset_last_pruning();
    assert_eq!(
        ints(&db, "SELECT id FROM nodes WHERE eid = ANY(ARRAY[1, 2]) ORDER BY id"),
        vec![1, 2]
    );
    let (arr_total, arr_kept) = last_pruning().expect("ARRAY pruning recorded");
    assert_eq!(arr_total, 8);
    assert_eq!(arr_kept, 1, "clique members 1,2 should prune to 1 partition");

    reset_last_pruning();
    let got_param = db
        .query_params(
            "SELECT id FROM nodes WHERE eid = ANY($1) ORDER BY id",
            &[Value::String("{1,2}".to_string())],
        )
        .unwrap();
    assert_eq!(
        got_param.iter().map(|r| int(&r.values[0])).collect::<Vec<_>>(),
        vec![1, 2]
    );
    assert_eq!(last_pruning(), Some((8, 1)));

    reset_last_pruning();
    assert_eq!(
        ints(&db, "SELECT id FROM nodes WHERE eid = ANY('{1,2}'::int[]) ORDER BY id"),
        vec![1, 2]
    );
    assert_eq!(last_pruning(), Some((8, 1)));

    // Empty / NULL-only arrays prune to 0 partitions and return 0 rows.
    reset_last_pruning();
    let empty_rows = db
        .query_params(
            "SELECT id FROM nodes WHERE eid = ANY($1)",
            &[Value::String("{}".to_string())],
        )
        .unwrap();
    assert_eq!(empty_rows.len(), 0);
    assert_eq!(last_pruning(), Some((8, 0)));

    // Unparseable element must fall back safely without dropping valid matching rows.
    reset_last_pruning();
    let got_mixed = db
        .query_params(
            "SELECT id FROM nodes WHERE eid = ANY($1) ORDER BY id",
            &[Value::String("{1,not_an_int}".to_string())],
        )
        .unwrap();
    assert_eq!(
        got_mixed.iter().map(|r| int(&r.values[0])).collect::<Vec<_>>(),
        vec![1]
    );
    assert_eq!(last_pruning(), Some((8, 8)));

    // NUMERIC and BOOLEAN range/list keys also prune with PG text-encoded arrays.
    db.execute("CREATE TABLE num_p (k NUMERIC NOT NULL) PARTITION BY RANGE (k)")
        .unwrap();
    db.execute("CREATE TABLE num_p_lo PARTITION OF num_p FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE num_p_hi PARTITION OF num_p FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("INSERT INTO num_p VALUES (2.5), (15.5)").unwrap();
    reset_last_pruning();
    assert_eq!(
        db.query_params(
            "SELECT k FROM num_p WHERE k = ANY($1)",
            &[Value::String("{2.5}".to_string())],
        )
        .unwrap()
        .len(),
        1
    );
    assert_eq!(last_pruning(), Some((2, 1)));

    db.execute("CREATE TABLE bool_p (flag BOOLEAN NOT NULL) PARTITION BY LIST (flag)")
        .unwrap();
    db.execute("CREATE TABLE bool_p_t PARTITION OF bool_p FOR VALUES IN (true)")
        .unwrap();
    db.execute("CREATE TABLE bool_p_f PARTITION OF bool_p FOR VALUES IN (false)")
        .unwrap();
    db.execute("INSERT INTO bool_p VALUES (true), (false)").unwrap();
    reset_last_pruning();
    assert_eq!(
        db.query_params(
            "SELECT flag FROM bool_p WHERE flag = ANY($1)",
            &[Value::String("{t}".to_string())],
        )
        .unwrap()
        .len(),
        1
    );
    assert_eq!(last_pruning(), Some((2, 1)));
}

#[test]
fn self_edged_community_guards_edge_columns_and_allows_payload() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE self_g (id INT PRIMARY KEY, from_node INT, to_node INT, weight FLOAT8, payload INT) \
         PARTITION BY COMMUNITY (id USING self_g PARTITIONS 4)",
    )
    .unwrap();
    db.execute("INSERT INTO self_g VALUES (1, 1, 2, 1.0, 10), (2, 2, 3, 1.0, 20), (3, 3, 1, 1.0, 30)")
        .unwrap();

    for ddl in [
        "ALTER TABLE self_g DROP COLUMN id",
        "ALTER TABLE self_g RENAME COLUMN id TO id2",
        "ALTER TABLE self_g ALTER COLUMN id TYPE BIGINT",
        "ALTER TABLE self_g DROP COLUMN from_node",
        "ALTER TABLE self_g RENAME COLUMN from_node TO f2",
        "ALTER TABLE self_g ALTER COLUMN from_node TYPE BIGINT",
        "ALTER TABLE self_g DROP COLUMN to_node",
        "ALTER TABLE self_g RENAME COLUMN to_node TO t2",
        "ALTER TABLE self_g ALTER COLUMN to_node TYPE BIGINT",
        "ALTER TABLE self_g DROP COLUMN weight",
        "ALTER TABLE self_g RENAME COLUMN weight TO w2",
        "ALTER TABLE self_g ALTER COLUMN weight TYPE TEXT",
    ] {
        let err = db.execute(ddl).expect_err(ddl);
        assert_eq!(sqlstate(&err), "0A000", "{ddl}: {err}");
    }

    // Non-edge payload columns remain freely alterable and droppable.
    db.execute("ALTER TABLE self_g ALTER COLUMN payload TYPE BIGINT")
        .unwrap();
    db.execute("ALTER TABLE self_g RENAME COLUMN payload TO note_num")
        .unwrap();
    db.execute("ALTER TABLE self_g DROP COLUMN note_num").unwrap();

    db.execute("ALTER TABLE self_g REBALANCE PARTITIONS USING LEIDEN")
        .unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM self_g"), vec![3]);
}
