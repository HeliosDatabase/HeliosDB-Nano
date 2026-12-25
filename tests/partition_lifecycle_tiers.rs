//! Wave P6 (Gap O): Partition lifecycle / tiered quantization (`HOT` -> `WARM` -> `COLD` -> `EXPIRE`),
//! `hdb_partition_tiers`, manual `SET PARTITION TIER`, vector queries across tiers, and
//! `DROP PARTITION LIFECYCLE`.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::{EmbeddedDatabase, Value};

fn vec_literal(seed: usize, dim: usize) -> String {
    let parts: Vec<String> = (0..dim)
        .map(|i| {
            let v = if i == seed % dim { 1.0_f32 } else { 0.01_f32 };
            format!("{v:.3}")
        })
        .collect();
    format!("[{}]", parts.join(","))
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

#[derive(Debug)]
struct TierRow {
    partition: String,
    tier: String,
    precision: String,
    vec_idx_count: i64,
    vec_ram_bytes: i64,
    policy: Option<String>,
}

fn tier_rows(db: &EmbeddedDatabase, parent: &str) -> Vec<TierRow> {
    db.query(
        &format!(
            "SELECT partition_name, tier, precision, vector_index_count, vector_ram_bytes, policy
             FROM hdb_partition_tiers
             WHERE parent_table = '{parent}'
             ORDER BY partition_name"
        ),
        &[],
    )
    .unwrap()
    .into_iter()
    .map(|r| TierRow {
        partition: text(&r.values[0]),
        tier: text(&r.values[1]),
        precision: text(&r.values[2]),
        vec_idx_count: int(&r.values[3]),
        vec_ram_bytes: int(&r.values[4]),
        policy: match &r.values[5] {
            Value::Null => None,
            Value::String(s) => Some(s.clone()),
            other => panic!("unexpected policy value: {other:?}"),
        },
    })
    .collect()
}

#[test]
fn lifecycle_hot_warm_cold_expire_transitions_and_vector_queries() {
    let dir = tempfile::tempdir().unwrap();
    let db = EmbeddedDatabase::new(dir.path()).unwrap();

    db.execute(
        "CREATE TABLE agent_mem (
            id INT NOT NULL,
            day DATE NOT NULL,
            emb VECTOR(32),
            PRIMARY KEY (id, day)
        ) PARTITION BY RANGE (day) INTERVAL ('1 day')
          LIFECYCLE (HOT '7 days' PRECISION F32, WARM '30 days' PRECISION PQ_I8, COLD '90 days' SMFI_ONLY, EXPIRE '180 days')",
    )
    .unwrap();
    db.execute("CREATE INDEX agent_mem_emb_idx ON agent_mem USING hnsw (emb)")
        .unwrap();

    // Four date buckets relative to AS OF '2026-12-01':
    // - 2026-11-30 (age ~0d): HOT
    // - 2026-10-15 (age ~46d): WARM (PQ_I8 / quantized)
    // - 2026-08-01 (age ~121d): COLD (SMFI_ONLY, HNSW unloaded)
    // - 2026-04-01 (age ~243d): EXPIRED (dropped O(1))
    let inserts = [
        (1, "2026-11-30", vec_literal(0, 32)),
        (2, "2026-10-15", vec_literal(1, 32)),
        (3, "2026-08-01", vec_literal(2, 32)),
        (4, "2026-04-01", vec_literal(3, 32)),
    ];
    for (id, day, lit) in &inserts {
        db.execute(&format!(
            "INSERT INTO agent_mem VALUES ({id}, '{day}', CAST('{lit}' AS VECTOR(32)))"
        ))
        .unwrap();
    }

    let before = tier_rows(&db, "agent_mem");
    assert_eq!(before.len(), 4);
    assert!(before.iter().all(|r| r.tier == "HOT"));
    assert!(before.iter().all(|r| r.policy.is_some()));

    // Execute lifecycle sweep as of 2026-12-01.
    let changed = db
        .execute("ALTER TABLE agent_mem RUN PARTITION LIFECYCLE AS OF '2026-12-01 00:00:00'")
        .unwrap();
    assert_eq!(changed, 3, "expected WARM + COLD + EXPIRE transitions");

    let after = tier_rows(&db, "agent_mem");
    assert_eq!(after.len(), 3, "expired partition must be dropped");

    let hot = after.iter().find(|r| r.tier == "HOT").expect("hot partition");
    let warm = after.iter().find(|r| r.tier == "WARM").expect("warm partition");
    let cold = after.iter().find(|r| r.tier == "COLD").expect("cold partition");

    assert_eq!(hot.precision, "F32");
    assert_eq!(hot.vec_idx_count, 1);
    assert!(hot.vec_ram_bytes > 0);

    assert_eq!(warm.precision, "PQ_I8");
    assert_eq!(warm.vec_idx_count, 1);
    assert!(warm.vec_ram_bytes > 0);

    assert_eq!(cold.precision, "SMFI_ONLY");
    assert_eq!(cold.vec_idx_count, 0);
    assert_eq!(cold.vec_ram_bytes, 0);

    // Expired row is gone; HOT, WARM, and COLD rows remain readable via SQL and vector order-by.
    let remaining: Vec<i64> = db
        .query("SELECT id FROM agent_mem ORDER BY id", &[])
        .unwrap()
        .into_iter()
        .map(|r| int(&r.values[0]))
        .collect();
    assert_eq!(remaining, vec![1, 2, 3]);

    // Vector search across remaining partitions still returns the warm and cold rows.
    let warm_q = vec_literal(1, 32);
    let warm_top = db
        .query(
            &format!("SELECT id FROM agent_mem WHERE day = '2026-10-15' ORDER BY emb <=> CAST('{warm_q}' AS VECTOR(32)) LIMIT 1"),
            &[],
        )
        .unwrap();
    assert_eq!(int(&warm_top[0].values[0]), 2);

    let cold_q = vec_literal(2, 32);
    let cold_top = db
        .query(
            &format!("SELECT id FROM agent_mem WHERE day = '2026-08-01' ORDER BY emb <=> CAST('{cold_q}' AS VECTOR(32)) LIMIT 1"),
            &[],
        )
        .unwrap();
    assert_eq!(int(&cold_top[0].values[0]), 3);

    // Re-running the sweep is idempotent.
    let rerun = db
        .execute("ALTER TABLE agent_mem RUN PARTITION LIFECYCLE AS OF '2026-12-01 00:00:00'")
        .unwrap();
    assert_eq!(rerun, 0);

    // Manual promotion of COLD back to HOT F32 restores the live HNSW graph.
    db.execute(&format!(
        "ALTER TABLE \"{}\" SET PARTITION TIER HOT PRECISION F32",
        cold.partition
    ))
    .unwrap();
    let promoted = tier_rows(&db, "agent_mem");
    let promoted_row = promoted
        .iter()
        .find(|r| r.partition == cold.partition)
        .expect("promoted row");
    assert_eq!(promoted_row.tier, "HOT");
    assert_eq!(promoted_row.precision, "F32");
    assert_eq!(promoted_row.vec_idx_count, 1);
    assert!(promoted_row.vec_ram_bytes > 0);

    // DROP PARTITION LIFECYCLE clears the parent policy.
    db.execute("ALTER TABLE agent_mem DROP PARTITION LIFECYCLE")
        .unwrap();
    let cleared = tier_rows(&db, "agent_mem");
    assert!(cleared.iter().all(|r| r.policy.is_none()));
}

/// A table that is partitioned later has the policy of its clause as well.
#[test]
fn a_table_partitioned_later_keeps_its_policy() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE late (id INT, day DATE NOT NULL)",
        "INSERT INTO late VALUES (1, '2026-01-05'), (2, '2026-11-20')",
        "ALTER TABLE late PARTITION BY RANGE (day) LIFECYCLE (HOT '7 days' PRECISION F32, EXPIRE '180 days')",
        "CREATE TABLE late_jan PARTITION OF late FOR VALUES FROM ('2026-01-01') TO ('2026-02-01')",
        "CREATE TABLE late_nov PARTITION OF late FOR VALUES FROM ('2026-11-01') TO ('2026-12-01')",
        "ALTER TABLE late REDISTRIBUTE",
        "ALTER TABLE late RUN PARTITION LIFECYCLE AS OF '2026-12-01 00:00:00'",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let left = db.query("SELECT id FROM late", &[]).unwrap();
    assert_eq!(left.len(), 1);
    assert_eq!(int(&left[0].values[0]), 2);
}
