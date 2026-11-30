#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Integration tests for Design B reference tables (`HD003`, `hdb.reference_broadcast`,
//! `hdb_table_digest`, `hdb_reference_expect`), canonical `hdb_shard*` dictionary views,
//! and the unified `shard` CLI / `\shard` REPL administrative commands.

use std::process::Command;

use heliosdb_nano::{EmbeddedDatabase, Value};

#[test]
fn reference_and_local_tables_broadcast_digest_and_expect() {
    let shard_a = EmbeddedDatabase::new_in_memory().unwrap();
    shard_a
        .execute("ALTER SYSTEM SET CLUSTER ID = 'aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee'")
        .unwrap();
    shard_a.execute("ALTER SYSTEM SET SHARD ID = 'shard-a'").unwrap();
    shard_a
        .execute("ALTER SHARD MAP SET VERSION 1 OWNED (0..=8191)")
        .unwrap();

    let shard_b = EmbeddedDatabase::new_in_memory().unwrap();
    shard_b
        .execute("ALTER SYSTEM SET CLUSTER ID = 'aaaaaaaa-bbbb-4ccc-8ddd-eeeeeeeeeeee'")
        .unwrap();
    shard_b.execute("ALTER SYSTEM SET SHARD ID = 'shard-b'").unwrap();
    shard_b
        .execute("ALTER SHARD MAP SET VERSION 1 OWNED (8192..=16383)")
        .unwrap();

    for db in [&shard_a, &shard_b] {
        // Ordinary table without SHARD KEY defaults to `reference` on a sharded node (Design B).
        db.execute("CREATE TABLE currencies (code TEXT PRIMARY KEY, rate NUMERIC(10, 4) NOT NULL)")
            .unwrap();
        db.execute("CREATE TABLE job_queue (id BIGINT PRIMARY KEY, payload TEXT) SHARD LOCAL")
            .unwrap();
    }

    // `SHARD LOCAL` table accepts direct writes freely on any shard.
    shard_a
        .execute("INSERT INTO job_queue VALUES (1, 'local-task')")
        .unwrap();

    // Direct writes to `currencies` (INSERT, UPDATE, DELETE, TRUNCATE) fail with HD003!
    let err = shard_a
        .execute("INSERT INTO currencies VALUES ('USD', 1.0000)")
        .unwrap_err();
    assert!(err.is_reference_write_refused(), "expected HD003, got {err:?}");
    assert_eq!(
        err.shard_detail_pairs(),
        vec![("reference_version".to_string(), "0".to_string())]
    );
    assert!(shard_a
        .execute("TRUNCATE TABLE currencies")
        .unwrap_err()
        .is_reference_write_refused());

    // Broadcast transaction #1 on both shards (inserted in DIFFERENT row orders to test order-independence!).
    shard_a.execute("BEGIN").unwrap();
    shard_a.execute("SET LOCAL hdb.reference_broadcast = on").unwrap();
    shard_a.execute("SELECT hdb_reference_expect('currencies', 0)").unwrap();
    shard_a
        .execute("INSERT INTO currencies VALUES ('USD', 1.0000), ('EUR', 1.0850)")
        .unwrap();
    shard_a.execute("COMMIT").unwrap();

    // After COMMIT, `SET LOCAL` reverted -> direct write fails again with `reference_version=1`!
    let err_after = shard_a
        .execute("DELETE FROM currencies WHERE code = 'EUR'")
        .unwrap_err();
    assert!(err_after.is_reference_write_refused());
    assert_eq!(
        err_after.shard_detail_pairs(),
        vec![("reference_version".to_string(), "1".to_string())]
    );

    shard_b.execute("BEGIN").unwrap();
    shard_b.execute("SET LOCAL hdb.reference_broadcast = on").unwrap();
    shard_b.execute("SELECT hdb_reference_expect('currencies', 0)").unwrap();
    shard_b
        .execute("INSERT INTO currencies VALUES ('EUR', 1.0850), ('USD', 1.0000)")
        .unwrap();
    shard_b.execute("COMMIT").unwrap();

    // Compare `hdb_table_digest` across both shards -> identical `"2:<hex16>"`!
    let d_a = shard_a.query("SELECT hdb_table_digest('currencies')", &[]).unwrap()[0].values[0].clone();
    let d_b = shard_b.query("SELECT hdb_table_digest('currencies')", &[]).unwrap()[0].values[0].clone();
    assert_eq!(d_a, d_b, "order-independent reference digest must match across shards");
    let Value::String(digest_str) = d_a else {
        panic!("expected text digest");
    };
    assert!(digest_str.starts_with("2:"), "unexpected digest: {digest_str}");

    // `hdb_reference_expect` succeeds for matching version `1` AND matching digest string,
    // and raises HD003 when either mismatches!
    shard_a
        .query("SELECT hdb_reference_expect('currencies', 1)", &[])
        .unwrap();
    shard_a
        .query(
            &format!("SELECT hdb_reference_expect('currencies', '{digest_str}')"),
            &[],
        )
        .unwrap();

    let mismatch_ver = shard_a
        .query("SELECT hdb_reference_expect('currencies', 0)", &[])
        .unwrap_err();
    assert!(mismatch_ver.is_reference_write_refused());

    let mismatch_dig = shard_a
        .query("SELECT hdb_reference_expect('currencies', '2:0000000000000000')", &[])
        .unwrap_err();
    assert!(mismatch_dig.is_reference_write_refused());

    // Non-superuser role cannot enable `hdb.reference_broadcast` or `hdb.allow_foreign_slots` (`42501`).
    shard_a.execute("CREATE ROLE app_reader LOGIN").unwrap();
    let s_app = shard_a
        .create_session("postgres", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    shard_a.execute_for_session(s_app, "SET ROLE app_reader").unwrap();
    let deny1 = shard_a
        .execute_for_session(s_app, "SET hdb.reference_broadcast = on")
        .unwrap_err();
    assert_eq!(deny1.raised_sqlstate(), Some("42501"));
    let deny2 = shard_a
        .execute_for_session(s_app, "SET hdb.allow_foreign_slots = on")
        .unwrap_err();
    assert_eq!(deny2.raised_sqlstate(), Some("42501"));
}

#[test]
fn shard_dictionary_views_on_unsharded_and_sharded_nodes() {
    let unsharded = EmbeddedDatabase::new_in_memory().unwrap();
    let u_shards = unsharded
        .query("SELECT first_slot, last_slot, slot_count, state FROM hdb_shards", &[])
        .unwrap();
    assert_eq!(u_shards.len(), 1);
    assert_eq!(
        u_shards[0].values,
        vec![
            Value::Int4(0),
            Value::Int4(16383),
            Value::Int4(16384),
            Value::String("unsharded".into()),
        ]
    );

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("ALTER SYSTEM SET CLUSTER ID = '12345678-1234-4234-8234-1234567890ab'")
        .unwrap();
    db.execute("ALTER SYSTEM SET SHARD ID = 'shard-01'").unwrap();
    db.execute("ALTER SHARD MAP SET VERSION 5 OWNED (0..=4095, 8192..=12287)")
        .unwrap();
    db.execute(
        "CREATE TABLE events (tenant_id UUID NOT NULL, seq BIGINT NOT NULL, body TEXT, PRIMARY KEY (tenant_id, seq)) SHARD KEY (tenant_id, seq)",
    )
    .unwrap();
    db.execute("CREATE TABLE countries (code TEXT PRIMARY KEY)").unwrap();
    db.execute("CREATE TABLE scratch (id INT PRIMARY KEY) SHARD LOCAL")
        .unwrap();

    // 1. All 6 views appear in `hdb_dictionary`.
    for view_name in [
        "hdb_shard_identity",
        "hdb_shards",
        "hdb_shard_keys",
        "hdb_shard_tables",
        "hdb_shard_moves",
        "hdb_shard_rebalancer",
    ] {
        let d = db
            .query(
                &format!("SELECT name FROM hdb_dictionary WHERE name = '{view_name}'"),
                &[],
            )
            .unwrap();
        assert_eq!(d.len(), 1, "{view_name} must be listed in hdb_dictionary");
    }

    // 2. `hdb_shard_identity`
    let ident = db
        .query(
            "SELECT cluster_id, shard_id, shard_map_version, writable, map_confirmed FROM hdb_shard_identity",
            &[],
        )
        .unwrap();
    assert_eq!(ident.len(), 1);
    assert_eq!(
        ident[0].values[0],
        Value::String("12345678-1234-4234-8234-1234567890ab".into())
    );
    assert_eq!(ident[0].values[1], Value::String("shard-01".into()));
    assert_eq!(ident[0].values[2], Value::Int8(5));
    assert_eq!(ident[0].values[3], Value::Boolean(true));
    assert_eq!(ident[0].values[4], Value::Boolean(true));

    // 3. `hdb_shards` covers all 16,384 slots across 4 ranges (0..4095 owned, 4096..8191 absent, 8192..12287 owned, 12288..16383 absent).
    let shards = db
        .query(
            "SELECT first_slot, last_slot, slot_count, state FROM hdb_shards ORDER BY first_slot",
            &[],
        )
        .unwrap();
    assert_eq!(shards.len(), 4);
    let total_slots: i32 = shards
        .iter()
        .map(|r| match r.values[2] {
            Value::Int4(n) => n,
            _ => 0,
        })
        .sum();
    assert_eq!(total_slots, 16_384);

    // 4. `hdb_shard_keys`
    let keys = db
        .query(
            "SELECT table_name, ordinal, column_name, key_family, hash FROM hdb_shard_keys ORDER BY ordinal",
            &[],
        )
        .unwrap();
    assert_eq!(keys.len(), 2);
    assert_eq!(
        keys[0].values,
        vec![
            Value::String("events".into()),
            Value::Int4(1),
            Value::String("tenant_id".into()),
            Value::String("uuid".into()),
            Value::String("partition_hash_v1".into()),
        ]
    );
    assert_eq!(
        keys[1].values,
        vec![
            Value::String("events".into()),
            Value::Int4(2),
            Value::String("seq".into()),
            Value::String("integer".into()),
            Value::String("partition_hash_v1".into()),
        ]
    );

    // 5. `hdb_shard_tables`
    let tbls = db
        .query(
            "SELECT table_name, class, shard_key, content_version FROM hdb_shard_tables ORDER BY table_name",
            &[],
        )
        .unwrap();
    assert_eq!(tbls.len(), 3);
    assert_eq!(tbls[0].values[0], Value::String("countries".into()));
    assert_eq!(tbls[0].values[1], Value::String("reference".into()));
    assert_eq!(tbls[0].values[3], Value::Int8(0));
    assert_eq!(tbls[1].values[0], Value::String("events".into()));
    assert_eq!(tbls[1].values[1], Value::String("sharded".into()));
    assert_eq!(tbls[1].values[2], Value::String("tenant_id, seq".into()));
    assert_eq!(tbls[2].values[0], Value::String("scratch".into()));
    assert_eq!(tbls[2].values[1], Value::String("local".into()));

    // 6. `hdb_shard_moves` & `hdb_shard_rebalancer`
    assert!(db.query("SELECT * FROM hdb_shard_moves", &[]).unwrap().is_empty());
    let reb = db
        .query("SELECT enabled, status FROM hdb_shard_rebalancer", &[])
        .unwrap();
    assert_eq!(reb.len(), 1);
    assert_eq!(reb[0].values[0], Value::Boolean(false));
    assert_eq!(reb[0].values[1], Value::String("disabled".into()));
}

#[test]
fn cli_and_repl_shard_commands_surface() {
    // Exercise every `heliosdb-nano shard <verb>` CLI subcommand and common admin flags
    // (`--data-dir`, `--socket`, `--format`, `--role`, `--yes`).
    let dir = tempfile::TempDir::new().unwrap();
    let nonexistent_sock = dir.path().join("no-such-admin.sock");
    let verbs: &[(&str, &[&str])] = &[
        ("identity", &[]),
        ("map", &[]),
        ("keys", &[]),
        ("tables", &[]),
        ("moves", &[]),
        ("rebalancer", &[]),
        ("slot", &["orders", "42"]),
        ("set-id", &["shard-a"]),
        ("reset-id", &[]),
        ("set-map", &["1", "0-8191"]),
        ("confirm-map", &[]),
        ("import", &["0", "1023", "127.0.0.1:19000"]),
        ("finalize", &["0", "1023"]),
        ("abort", &["0", "1023"]),
        ("drop-range", &["0", "1023"]),
        ("drop-range-force", &["0", "1023"]),
        ("rebalance-enable", &[]),
        ("rebalance-disable", &[]),
        ("rebalance-check", &[]),
        ("rebalance-step", &[]),
    ];

    for (verb, positional) in verbs {
        let out = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
            .arg("shard")
            .arg(verb)
            .arg("--data-dir")
            .arg(dir.path())
            .arg("--socket")
            .arg(&nonexistent_sock)
            .arg("--format")
            .arg("json")
            .arg("--role")
            .arg("heliosdb")
            .arg("--yes")
            .args(*positional)
            .output()
            .unwrap();
        // Exit code 3 = EXIT_NO_SERVER (command parsed cleanly and attempted admin socket connection).
        assert_eq!(
            out.status.code(),
            Some(3),
            "shard {verb} should parse all flags cleanly and exit 3 when no server is running; stderr={}",
            String::from_utf8_lossy(&out.stderr)
        );
    }
}
