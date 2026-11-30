#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! End-to-end 2-node TCP `NSHRD001` integration tests for online slot-range moves:
//! - Token-authenticated `move_listen` on ephemeral ports (`127.0.0.1:0`)
//! - Automatic target schema + index creation & `42P16` mismatch refusal
//! - Hidden rows while `importing`, concurrent OLTP `INSERT`/`UPDATE`/key-updates/`DELETE`
//! - `EXPORT SHARD RANGE ... FINALIZE VERSION <v> VERIFY` with zero lost/duplicate rows
//! - `HD001` redirect hint on old owner, `DROP SHARD RANGE` retention check + `FORCE`
//! - `ABORT` cleanup and crash recovery (`handover` -> `exporting`)

use std::collections::BTreeMap;
use std::path::Path;
use std::time::{Duration, Instant};

use heliosdb_nano::shard::hash::slot_of;
use heliosdb_nano::shard::map::{read_map_from_db, SlotState, SHARD_MAP_KEY};
use heliosdb_nano::shard::moves::records::{move_record_key, read_move_record, MoveSide, MoveState};
use heliosdb_nano::sql::partition::KeyDatum;
use heliosdb_nano::{Config, EmbeddedDatabase, Value};
use uuid::Uuid;

fn slot_for_id(id: i64) -> u16 {
    slot_of(&[KeyDatum::Int(id)])
}

fn write_token_file(dir: &Path, name: &str, byte: u8) -> std::path::PathBuf {
    let p = dir.join(name);
    std::fs::write(&p, [byte; 32]).unwrap();
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        std::fs::set_permissions(&p, std::fs::Permissions::from_mode(0o600)).unwrap();
    }
    p
}

fn open_shard_node(
    dir: &Path,
    cluster_id: &str,
    shard_id: &str,
    listen: bool,
    token_path: Option<&Path>,
) -> EmbeddedDatabase {
    let mut cfg = Config::default();
    cfg.storage.path = Some(dir.to_path_buf());
    cfg.storage.memory_only = false;
    cfg.shard.cluster_id = Some(cluster_id.to_string());
    cfg.shard.shard_id = Some(shard_id.to_string());
    if listen {
        cfg.shard.move_listen = Some("127.0.0.1:0".to_string());
    }
    cfg.shard.move_token_file = token_path.map(Path::to_path_buf);
    cfg.shard.move_batch_rows = 32;
    cfg.shard.drop_retention_secs = 3600;
    EmbeddedDatabase::with_config(cfg).unwrap()
}

#[test]
fn online_move_with_concurrent_oltp_verify_and_drop_range() {
    let tmp = tempfile::tempdir().unwrap();
    let cluster_id = Uuid::new_v4().to_string();
    let token_path = write_token_file(tmp.path(), "move.token", 0x5A);

    let shard_a = open_shard_node(&tmp.path().join("a"), &cluster_id, "shard-a", true, Some(&token_path));
    let shard_b = open_shard_node(&tmp.path().join("b"), &cluster_id, "shard-b", true, Some(&token_path));

    let move_addr_a = shard_a.shard_move_listen_addr().expect("shard_a move listener bound");

    shard_a
        .execute("ALTER SHARD MAP SET VERSION 1 OWNED (0..=16383)")
        .unwrap();
    shard_b.execute("ALTER SHARD MAP SET VERSION 1 OWNED ()").unwrap();

    // Create sharded table + secondary index ONLY on `shard_a` (auto-created on `shard_b` during IMPORT!).
    shard_a
        .execute("CREATE TABLE orders (id BIGINT PRIMARY KEY, customer TEXT, amount BIGINT) SHARD KEY (id)")
        .unwrap();
    shard_a
        .execute("CREATE INDEX idx_orders_customer ON orders (customer)")
        .unwrap();

    let mut expected: BTreeMap<i64, (String, i64)> = BTreeMap::new();
    for id in 1..=200i64 {
        let cust = format!("cust_{}", id % 17);
        let amt = id * 10;
        shard_a
            .execute(&format!("INSERT INTO orders VALUES ({id}, '{cust}', {amt})"))
            .unwrap();
        expected.insert(id, (cust, amt));
    }

    // Start online move of upper half `8192..=16383` from `shard_a` -> `shard_b`!
    shard_b
        .execute(&format!("IMPORT SHARD RANGE (8192, 16383) FROM '{move_addr_a}'"))
        .unwrap();

    // While importing (before FINALIZE), `shard_b` must hide imported rows from unkeyed scans and reject keyed reads with HD001!
    let hidden_scan = shard_b.query("SELECT id FROM orders", &[]).unwrap();
    assert!(
        hidden_scan.is_empty(),
        "importing rows must remain hidden before takeover"
    );

    let mut sample_upper_id = 1i64;
    while slot_for_id(sample_upper_id) < 8192 {
        sample_upper_id += 1;
    }
    let imp_err = shard_b
        .query(&format!("SELECT * FROM orders WHERE id = {sample_upper_id}"), &[])
        .unwrap_err();
    assert!(imp_err.is_shard_slot_refused());

    // Drive concurrent OLTP writes on `shard_a` touching `8192..=16383` AND `0..=8191` while copy/catch-up runs!
    for id in 201..=260i64 {
        let cust = format!("live_{}", id % 11);
        let amt = id * 5;
        shard_a
            .execute(&format!("INSERT INTO orders VALUES ({id}, '{cust}', {amt})"))
            .unwrap();
        expected.insert(id, (cust, amt));
    }
    // Update existing rows in both halves
    for id in (2..=180i64).step_by(3) {
        let new_amt = id * 100 + 7;
        shard_a
            .execute(&format!("UPDATE orders SET amount = {new_amt} WHERE id = {id}"))
            .unwrap();
        if let Some(entry) = expected.get_mut(&id) {
            entry.1 = new_amt;
        }
    }
    // Delete every 7th row
    for id in (7..=210i64).step_by(7) {
        shard_a.execute(&format!("DELETE FROM orders WHERE id = {id}")).unwrap();
        expected.remove(&id);
    }
    // Key-changing UPDATE: move one row from `8192..=16383` into `0..=8191`, and another from `0..=8191` into `8192..=16383`!
    let old_upper = *expected.keys().find(|&&k| slot_for_id(k) >= 8192).unwrap();
    let mut new_lower = 10_000i64;
    while slot_for_id(new_lower) >= 8192 || expected.contains_key(&new_lower) {
        new_lower += 1;
    }
    shard_a
        .execute(&format!("UPDATE orders SET id = {new_lower} WHERE id = {old_upper}"))
        .unwrap();
    let moved_val_1 = expected.remove(&old_upper).unwrap();
    expected.insert(new_lower, moved_val_1);

    let old_lower = *expected
        .keys()
        .find(|&&k| k != new_lower && slot_for_id(k) < 8192)
        .unwrap();
    let mut new_upper = 20_000i64;
    while slot_for_id(new_upper) < 8192 || expected.contains_key(&new_upper) {
        new_upper += 1;
    }
    shard_a
        .execute(&format!("UPDATE orders SET id = {new_upper} WHERE id = {old_lower}"))
        .unwrap();
    let moved_val_2 = expected.remove(&old_lower).unwrap();
    expected.insert(new_upper, moved_val_2);

    // Wait briefly until target reaches `catching_up`
    let wait_deadline = Instant::now() + Duration::from_secs(10);
    loop {
        let rows = shard_b.query("SELECT state FROM hdb_shard_moves", &[]).unwrap();
        if rows
            .first()
            .is_some_and(|r| r.values[0] == Value::String("catching_up".into()))
        {
            break;
        }
        assert!(
            Instant::now() < wait_deadline,
            "target did not reach catching_up in time: {rows:?}"
        );
        std::thread::sleep(Duration::from_millis(20));
    }

    // Finalize with `VERSION 2` and `VERIFY`!
    let fin_rows = shard_a
        .query(
            "EXPORT SHARD RANGE (8192, 16383) TO 'shard-b' FINALIZE VERSION 2 TIMEOUT 10000 VERIFY",
            &[],
        )
        .unwrap();
    assert_eq!(fin_rows.len(), 1);
    assert_eq!(fin_rows[0].values[1], Value::Int4(8192));
    assert_eq!(fin_rows[0].values[2], Value::Int4(16383));
    assert_eq!(fin_rows[0].values[4], Value::Int8(2));
    assert_eq!(fin_rows[0].values[5], Value::String("shard-b".into()));

    // Wait until target marks takeover `done` (typically <20ms)
    let done_deadline = Instant::now() + Duration::from_secs(5);
    loop {
        let rows = shard_b.query("SELECT state FROM hdb_shard_moves", &[]).unwrap();
        if rows
            .first()
            .is_some_and(|r| r.values[0] == Value::String("done".into()))
        {
            break;
        }
        assert!(Instant::now() < done_deadline, "target did not reach done in time");
        std::thread::sleep(Duration::from_millis(15));
    }

    // 1. Old owner `shard_a` must refuse `new_upper` with `HD001` and hint `owner_shard_id=shard-b`!
    let redirect_err = shard_a
        .query(&format!("SELECT * FROM orders WHERE id = {new_upper}"), &[])
        .unwrap_err();
    assert!(redirect_err.is_shard_slot_refused());
    match &redirect_err {
        heliosdb_nano::Error::Raised { hint: Some(h), .. } => {
            assert!(
                h.contains("owner_shard_id=shard-b"),
                "expected owner_shard_id=shard-b in hint, got {h}"
            );
        }
        other => panic!("expected Raised HD001 with hint, got {other:?}"),
    }

    // 2. Verify zero lost and zero duplicate rows across `shard_a` (`0..=8191`) + `shard_b` (`8192..=16383`)!
    let rows_a = shard_a
        .query("SELECT id, customer, amount FROM orders ORDER BY id", &[])
        .unwrap();
    let rows_b = shard_b
        .query("SELECT id, customer, amount FROM orders ORDER BY id", &[])
        .unwrap();

    let mut actual: BTreeMap<i64, (String, i64)> = BTreeMap::new();
    for r in &rows_a {
        let Value::Int8(id) = r.values[0] else {
            panic!("expected Int8")
        };
        assert!(slot_for_id(id) < 8192, "shard_a returned row in moved range: {id}");
        let Value::String(ref c) = r.values[1] else {
            panic!("expected String")
        };
        let Value::Int8(amt) = r.values[2] else {
            panic!("expected Int8")
        };
        assert!(actual.insert(id, (c.clone(), amt)).is_none(), "duplicate id {id}");
    }
    for r in &rows_b {
        let Value::Int8(id) = r.values[0] else {
            panic!("expected Int8")
        };
        assert!(
            slot_for_id(id) >= 8192,
            "shard_b returned row outside moved range: {id}"
        );
        let Value::String(ref c) = r.values[1] else {
            panic!("expected String")
        };
        let Value::Int8(amt) = r.values[2] else {
            panic!("expected Int8")
        };
        assert!(actual.insert(id, (c.clone(), amt)).is_none(), "duplicate id {id}");
    }
    assert_eq!(actual, expected, "exact ground-truth row set must match across shards");

    // 3. Secondary index on `shard_b` was created and maintained!
    let idx_probe = shard_b
        .query("SELECT id FROM orders WHERE customer = 'cust_1'", &[])
        .unwrap();
    assert!(!idx_probe.is_empty());

    // 4. `hdb_shard_moves` metrics & non-admin redaction check
    let src_moves = shard_a
        .query(
            "SELECT state, target_done, rows_copied, freeze_ms FROM hdb_shard_moves",
            &[],
        )
        .unwrap();
    assert_eq!(src_moves[0].values[0], Value::String("exported".into()));
    assert_eq!(src_moves[0].values[1], Value::Boolean(true));

    shard_b.execute("CREATE ROLE reader_b LOGIN").unwrap();
    let s_reader = shard_b
        .create_session("postgres", heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    shard_b.execute_for_session(s_reader, "SET ROLE reader_b").unwrap();
    let redacted = shard_b
        .query_params_for_session(s_reader, "SELECT peer_address, last_error FROM hdb_shard_moves", &[])
        .unwrap();
    assert_eq!(redacted[0].values, vec![Value::Null, Value::Null]);

    // 5. `DROP SHARD RANGE` refuses before `drop_retention` without `FORCE`, then purges with `FORCE`!
    let retention_err = shard_a.execute("DROP SHARD RANGE (8192, 16383)").unwrap_err();
    assert_eq!(retention_err.raised_sqlstate(), Some("55000"));

    shard_a.execute("DROP SHARD RANGE (8192, 16383) FORCE").unwrap();
    // Map version stays 2, and `allow_foreign_slots` on `shard_a` now sees 0 retained rows!
    shard_a.execute("SET hdb.allow_foreign_slots = on").unwrap();
    let after_drop = shard_a.query("SELECT id FROM orders", &[]).unwrap();
    assert_eq!(
        after_drop.len(),
        rows_a.len(),
        "retained rows must be physically purged"
    );
    let map_ver_a = shard_a
        .query("SELECT shard_map_version FROM hdb_shard_identity", &[])
        .unwrap();
    assert_eq!(map_ver_a[0].values[0], Value::Int8(2));
}

#[test]
fn schema_mismatch_and_wrong_token_refused_cleanly() {
    let tmp = tempfile::tempdir().unwrap();
    let cluster_id = Uuid::new_v4().to_string();
    let tok_good = write_token_file(tmp.path(), "good.token", 0x11);
    let tok_bad = write_token_file(tmp.path(), "bad.token", 0x22);

    let shard_a = open_shard_node(&tmp.path().join("a"), &cluster_id, "shard-a", true, Some(&tok_good));
    let shard_b_bad_tok = open_shard_node(&tmp.path().join("b_bad"), &cluster_id, "shard-b", false, Some(&tok_bad));
    let shard_c_mismatch = open_shard_node(
        &tmp.path().join("c_mis"),
        &cluster_id,
        "shard-c",
        false,
        Some(&tok_good),
    );

    let addr_a = shard_a.shard_move_listen_addr().unwrap();
    shard_a
        .execute("ALTER SHARD MAP SET VERSION 1 OWNED (0..=16383)")
        .unwrap();
    shard_a
        .execute("CREATE TABLE items (id BIGINT PRIMARY KEY, price BIGINT) SHARD KEY (id)")
        .unwrap();

    shard_b_bad_tok
        .execute("ALTER SHARD MAP SET VERSION 1 OWNED ()")
        .unwrap();
    let auth_err = shard_b_bad_tok
        .execute(&format!("IMPORT SHARD RANGE (0, 1023) FROM '{addr_a}'"))
        .unwrap_err();
    assert_eq!(auth_err.raised_sqlstate(), Some("28P01"));

    // Incompatible schema on `shard_c_mismatch` (`price TEXT` instead of `BIGINT`) -> `42P16`!
    shard_c_mismatch
        .execute("ALTER SHARD MAP SET VERSION 1 OWNED ()")
        .unwrap();
    shard_c_mismatch
        .execute("CREATE TABLE items (id BIGINT PRIMARY KEY, price TEXT) SHARD KEY (id)")
        .unwrap();
    let schema_err = shard_c_mismatch
        .execute(&format!("IMPORT SHARD RANGE (0, 1023) FROM '{addr_a}'"))
        .unwrap_err();
    assert_eq!(schema_err.raised_sqlstate(), Some("42P16"));

    // Verify `shard_a` was cleanly rolled back from `exporting` -> `owned`!
    let a_states = shard_a.query("SELECT state FROM hdb_shards", &[]).unwrap();
    assert_eq!(a_states.len(), 1);
    assert_eq!(a_states[0].values[0], Value::String("owned".into()));
}

#[test]
fn abort_move_and_crash_recovery_handover_to_exporting() {
    let tmp = tempfile::tempdir().unwrap();
    let cluster_id = Uuid::new_v4().to_string();

    let dir_a = tmp.path().join("a");
    let dir_b = tmp.path().join("b");
    let shard_a = open_shard_node(&dir_a, &cluster_id, "shard-a", true, None);
    let shard_b = open_shard_node(&dir_b, &cluster_id, "shard-b", false, None);
    let addr_a = shard_a.shard_move_listen_addr().unwrap();

    shard_a
        .execute("ALTER SHARD MAP SET VERSION 1 OWNED (0..=16383)")
        .unwrap();
    shard_b.execute("ALTER SHARD MAP SET VERSION 1 OWNED ()").unwrap();
    shard_a
        .execute("CREATE TABLE events (id BIGINT PRIMARY KEY, body TEXT) SHARD KEY (id)")
        .unwrap();
    for i in 1..=50i64 {
        shard_a
            .execute(&format!("INSERT INTO events VALUES ({i}, 'ev_{i}')"))
            .unwrap();
    }

    shard_b
        .execute(&format!("IMPORT SHARD RANGE (0, 4095) FROM '{addr_a}'"))
        .unwrap();
    std::thread::sleep(Duration::from_millis(80));

    // Abort from target via unified `ALTER SHARD MOVE (0, 4095) ABORT`!
    shard_b.execute("ALTER SHARD MOVE (0, 4095) ABORT").unwrap();

    // Target must purge partial copy and return to `absent`; source must return to `owned`!
    let b_shards = shard_b.query("SELECT state FROM hdb_shards", &[]).unwrap();
    assert_eq!(b_shards[0].values[0], Value::String("absent".into()));
    shard_b.execute("SET hdb.allow_foreign_slots = on").unwrap();
    assert!(shard_b.query("SELECT id FROM events", &[]).unwrap().is_empty());

    let wait_src = Instant::now() + Duration::from_secs(5);
    loop {
        let a_shards = shard_a.query("SELECT state FROM hdb_shards", &[]).unwrap();
        if a_shards.len() == 1 && a_shards[0].values[0] == Value::String("owned".into()) {
            break;
        }
        assert!(Instant::now() < wait_src, "source did not process abort notification");
        std::thread::sleep(Duration::from_millis(20));
    }

    // Crash recovery test (§12.8): simulate a source crash during `handover` BEFORE commit point!
    let fake_move_id = Uuid::new_v4();
    {
        let mut map = read_map_from_db(shard_a.storage.db().as_ref()).unwrap().unwrap();
        map.ranges[0].state = SlotState::Handover;
        map.ranges[0].move_id = Some(fake_move_id);
        shard_a
            .storage
            .write_gate()
            .put(
                shard_a.storage.db().as_ref(),
                SHARD_MAP_KEY,
                map.encode().unwrap(),
                None,
            )
            .unwrap();
        let fake_rec = heliosdb_nano::shard::moves::MoveRecord {
            move_id: fake_move_id,
            side: MoveSide::Source,
            first_slot: 0,
            last_slot: 16383,
            state: MoveState::Handover,
            peer_shard_id: Some("shard-b".into()),
            peer_node_id: None,
            peer_addresses: Vec::new(),
            peer_epoch: Some(1),
            started_at: 100,
            updated_at: 100,
            rows_copied: 10,
            bytes_copied: 100,
            pending_changes_cached: 0,
            source_position: None,
            handover_position: None,
            shard_map_version_after: None,
            standby_acknowledged: false,
            target_done: false,
            last_error: None,
            freeze_ms: None,
            no_server_ms: None,
            copy_ms: None,
            catchup_ms: None,
            handover_ms: None,
            abort_reason: None,
            table_cursors: BTreeMap::new(),
            acked_dirty_seq: 0,
        };
        shard_a
            .storage
            .write_gate()
            .put(
                shard_a.storage.db().as_ref(),
                move_record_key(fake_move_id),
                fake_rec.encode().unwrap(),
                None,
            )
            .unwrap();
    }
    drop(shard_a);
    drop(shard_b);

    // Reopen `shard_a` and verify both `shard:map` and `shard:move:` reverted from `handover` -> `exporting`!
    let reopened_a = open_shard_node(&dir_a, &cluster_id, "shard-a", true, None);
    let states_reopen = reopened_a.query("SELECT state FROM hdb_shards", &[]).unwrap();
    assert_eq!(states_reopen[0].values[0], Value::String("exporting".into()));
    let recovered_rec = read_move_record(reopened_a.storage.db().as_ref(), fake_move_id)
        .unwrap()
        .unwrap();
    assert_eq!(recovered_rec.state, MoveState::Exporting);
}
