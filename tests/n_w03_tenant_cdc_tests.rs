#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::tenant::{CdcRetentionPolicy, ChangeType, IsolationMode, TenantContext};
use heliosdb_nano::EmbeddedDatabase;
use tempfile::TempDir;

#[test]
fn n_w03_tenant_cdc_survives_restart_and_respects_retention_and_clear() {
    let temp = TempDir::new().unwrap();
    let tenant_id;

    {
        let db = EmbeddedDatabase::new(temp.path()).unwrap();
        let tenant = db
            .tenant_manager
            .register_tenant("acme".to_string(), IsolationMode::SharedSchema);
        tenant_id = tenant.id;
        db.tenant_manager.set_current_context(TenantContext {
            tenant_id: tenant.id,
            user_id: "alice".to_string(),
            roles: Vec::new(),
            isolation_mode: IsolationMode::SharedSchema,
        });
        db.execute("CREATE TABLE orders (id INT PRIMARY KEY, tenant_id TEXT, amount INT)")
            .unwrap();

        db.execute("INSERT INTO orders VALUES (1, 't', 100)").unwrap();
        db.execute("UPDATE orders SET amount = 200 WHERE id = 1").unwrap();
        db.execute("DELETE FROM orders WHERE id = 1").unwrap();

        let log = db.tenant_manager.get_cdc_log(tenant_id).expect("cdc log present");
        assert!(log.changes.len() >= 3);
    }

    // Reopen: CDC events must survive restart via TDE-sealed meta:tcdc: records.
    {
        let db = EmbeddedDatabase::new(temp.path()).unwrap();
        let log = db
            .tenant_manager
            .get_cdc_log(tenant_id)
            .expect("persisted cdc log reloaded");
        assert!(log.changes.len() >= 3);

        // Enforce tight retention cap and record additional events.
        db.tenant_manager.set_cdc_retention_policy(CdcRetentionPolicy {
            max_events_per_tenant: 2,
            max_bytes_per_tenant: 1024 * 1024,
            ttl_secs: None,
        });
        db.tenant_manager.record_change_event(
            ChangeType::Insert,
            "orders".to_string(),
            "k_cap_1".to_string(),
            None,
            Some("v1".to_string()),
            tenant_id,
            None,
        );
        db.tenant_manager.record_change_event(
            ChangeType::Insert,
            "orders".to_string(),
            "k_cap_2".to_string(),
            None,
            Some("v2".to_string()),
            tenant_id,
            None,
        );

        let pruned = db.tenant_manager.get_cdc_log(tenant_id).unwrap();
        assert_eq!(pruned.changes.len(), 2, "retention policy must cap retained events");
        assert_eq!(pruned.changes[0].row_key, "k_cap_1");
        assert_eq!(pruned.changes[1].row_key, "k_cap_2");
    }

    // Reopen again: pruned keys must stay deleted on disk too.
    {
        let db = EmbeddedDatabase::new(temp.path()).unwrap();
        let reloaded = db.tenant_manager.get_cdc_log(tenant_id).unwrap();
        assert_eq!(reloaded.changes.len(), 2);
        assert_eq!(reloaded.changes[1].row_key, "k_cap_2");

        db.tenant_manager.clear_cdc_log(tenant_id).unwrap();
        assert!(db.tenant_manager.get_cdc_log(tenant_id).unwrap().changes.is_empty());
    }

    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    let after_clear = db.tenant_manager.get_cdc_log(tenant_id);
    assert!(after_clear.is_none_or(|l| l.changes.is_empty()));
}

#[test]
fn n_w03_rollback_never_persists_phantom_cdc_events() {
    let temp = TempDir::new().unwrap();
    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    let tenant = db
        .tenant_manager
        .register_tenant("rollback_tenant".to_string(), IsolationMode::SharedSchema);
    db.tenant_manager.set_current_context(TenantContext {
        tenant_id: tenant.id,
        user_id: "bob".to_string(),
        roles: Vec::new(),
        isolation_mode: IsolationMode::SharedSchema,
    });
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, tenant_id TEXT)")
        .unwrap();

    db.execute("BEGIN").unwrap();
    db.execute(&format!("INSERT INTO items VALUES (10, '{}')", tenant.id))
        .unwrap();
    db.execute("ROLLBACK").unwrap();

    let log = db.tenant_manager.get_cdc_log(tenant.id);
    assert!(
        log.is_none_or(|l| l.changes.is_empty()),
        "rolled-back transaction must produce zero CDC events"
    );
}

#[test]
fn n_w03_cdc_retention_enforces_max_bytes_across_restart_and_ttl_secs() {
    let temp = TempDir::new().unwrap();
    let tenant_id;

    {
        let db = EmbeddedDatabase::new(temp.path()).unwrap();
        let tenant = db
            .tenant_manager
            .register_tenant("bytes_ttl_tenant".to_string(), IsolationMode::SharedSchema);
        tenant_id = tenant.id;

        // Enforce byte-budget retention (each event ~240 bytes -> max 1 fits under 300 bytes).
        db.tenant_manager.set_cdc_retention_policy(CdcRetentionPolicy {
            max_events_per_tenant: 100,
            max_bytes_per_tenant: 300,
            ttl_secs: None,
        });

        let payload = "x".repeat(100);
        for key in ["k_bytes_1", "k_bytes_2", "k_bytes_3"] {
            db.tenant_manager.record_change_event(
                ChangeType::Insert,
                "orders".to_string(),
                key.to_string(),
                None,
                Some(payload.clone()),
                tenant_id,
                None,
            );
        }

        let log = db.tenant_manager.get_cdc_log(tenant_id).unwrap();
        assert_eq!(log.changes.len(), 1, "max_bytes_per_tenant must prune older events");
        assert_eq!(log.changes[0].row_key, "k_bytes_3");
    }

    // Reopen: byte-pruned meta:tcdc keys must stay deleted on disk.
    {
        let db = EmbeddedDatabase::new(temp.path()).unwrap();
        let reloaded = db.tenant_manager.get_cdc_log(tenant_id).unwrap();
        assert_eq!(reloaded.changes.len(), 1);
        assert_eq!(reloaded.changes[0].row_key, "k_bytes_3");

        // Enforce TTL retention: wait >1s so prior event expires, then write fresh event.
        db.tenant_manager.set_cdc_retention_policy(CdcRetentionPolicy {
            max_events_per_tenant: 100,
            max_bytes_per_tenant: 1024 * 1024,
            ttl_secs: Some(1),
        });
        std::thread::sleep(std::time::Duration::from_millis(1100));
        db.tenant_manager.record_change_event(
            ChangeType::Insert,
            "orders".to_string(),
            "k_ttl_fresh".to_string(),
            None,
            Some("fresh".to_string()),
            tenant_id,
            None,
        );

        let after_ttl = db.tenant_manager.get_cdc_log(tenant_id).unwrap();
        assert_eq!(after_ttl.changes.len(), 1, "expired event must be pruned by ttl_secs");
        assert_eq!(after_ttl.changes[0].row_key, "k_ttl_fresh");
    }
}

#[cfg(feature = "encryption")]
#[test]
fn n_w03_encrypted_tcdc_records_are_sealed_ciphertext_on_disk() {
    const KEY_ENV: &str = "HELIOS_N_W03_TDE_TEST_KEY";
    const KEY_HEX: &str = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
    const SECRET_MARKER: &str = "SUPER_SECRET_TCDC_PLAINTEXT_MARKER_98765";

    std::env::set_var(KEY_ENV, KEY_HEX);
    let temp = TempDir::new().unwrap();
    let mut cfg = heliosdb_nano::Config::default();
    cfg.storage.memory_only = false;
    cfg.storage.path = Some(temp.path().to_path_buf());
    cfg.storage.compression = heliosdb_nano::config::CompressionType::None;
    cfg.storage.direct_redo_lgwr = Some(false);
    cfg.encryption.enabled = true;
    cfg.encryption.key_source = heliosdb_nano::KeySource::Environment(KEY_ENV.to_string());

    let tenant_id;
    {
        let db = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        let tenant = db
            .tenant_manager
            .register_tenant("tde_cdc_tenant".to_string(), IsolationMode::SharedSchema);
        tenant_id = tenant.id;
        db.tenant_manager.set_current_context(TenantContext {
            tenant_id,
            user_id: "alice".to_string(),
            roles: Vec::new(),
            isolation_mode: IsolationMode::SharedSchema,
        });
        db.execute("CREATE TABLE secrets (id INT PRIMARY KEY, tenant_id TEXT, secret_note TEXT)")
            .unwrap();
        db.execute(&format!(
            "INSERT INTO secrets VALUES (1, '{tenant_id}', '{SECRET_MARKER}')"
        ))
        .unwrap();
        db.execute(&format!(
            "UPDATE secrets SET secret_note = '{SECRET_MARKER}_UPD' WHERE id = 1"
        ))
        .unwrap();
        let log = db.tenant_manager.get_cdc_log(tenant_id).unwrap();
        assert!(log.changes.len() >= 2);
        db.storage.flush().unwrap();
    }

    {
        let mut opts = rocksdb::Options::default();
        opts.create_if_missing(false);
        let raw = rocksdb::DB::open_for_read_only(&opts, temp.path(), false).unwrap();
        let needle = SECRET_MARKER.as_bytes();
        let mut tcdc_count = 0usize;
        for item in raw.iterator(rocksdb::IteratorMode::Start) {
            let (key, value) = item.unwrap();
            if key.starts_with(b"meta:tcdc:") {
                tcdc_count += 1;
                assert!(
                    !value.windows(needle.len()).any(|w| w == needle),
                    "meta:tcdc: record contained plaintext marker on disk"
                );
            }
        }
        assert!(tcdc_count >= 2, "expected >=2 meta:tcdc: records on disk, found {tcdc_count}");
    }

    let reopened = EmbeddedDatabase::with_config(cfg).unwrap();
    let reloaded = reopened.tenant_manager.get_cdc_log(tenant_id).unwrap();
    assert!(reloaded.changes.len() >= 2);
    assert!(
        reloaded
            .changes
            .iter()
            .any(|ev| ev.new_values.as_deref().is_some_and(|v| v.contains(SECRET_MARKER))),
        "reopened encrypted DB must decrypt meta:tcdc: records cleanly"
    );

    std::env::remove_var(KEY_ENV);
}

#[test]
fn f19_t1_03_repl_free_plan_charges_1_qps_per_statement_and_persists_delete_cdc() {
    use std::io::Write;
    use std::process::{Command, Stdio};

    let temp = TempDir::new().unwrap();
    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let script = "\
\\tenant create tenant_alpha free
\\tenant use tenant_alpha
\\tenant quota
CREATE TABLE cdc_orders (id INT PRIMARY KEY, amount INT);
\\tenant quota
INSERT INTO cdc_orders VALUES (1, 100);
\\tenant quota
UPDATE cdc_orders SET amount = 200 WHERE id = 1;
\\tenant quota
DELETE FROM cdc_orders WHERE id = 1;
\\tenant quota
\\tenant cdc show
\\q
";

    let mut child = Command::new(bin)
        .args(["repl", "-d", temp.path().to_str().unwrap()])
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .spawn()
        .expect("spawn heliosdb-nano repl");
    child.stdin.as_mut().unwrap().write_all(script.as_bytes()).unwrap();
    let out = child.wait_with_output().unwrap();
    let stdout = String::from_utf8_lossy(&out.stdout);
    let stderr = String::from_utf8_lossy(&out.stderr);

    assert!(out.status.success(), "repl failed: stdout={stdout}\nstderr={stderr}");
    assert!(
        !stderr.contains("Tenant quota exceeded") && !stderr.contains("Query rate limit exceeded"),
        "free plan must not over-charge QPS: stderr={stderr}\nstdout={stdout}"
    );
    for expected in ["0 / 10", "1 / 10", "2 / 10", "3 / 10", "4 / 10"] {
        assert!(
            stdout.contains(expected),
            "expected quota progression '{expected}' in stdout:\n{stdout}"
        );
    }

    let db = EmbeddedDatabase::new(temp.path()).unwrap();
    let tenant = db
        .tenant_manager
        .list_tenants()
        .into_iter()
        .find(|t| t.name == "tenant_alpha")
        .expect("tenant_alpha persisted");
    let log = db.tenant_manager.get_cdc_log(tenant.id).expect("cdc log persisted");
    assert!(log.changes.iter().any(|c| c.change_type == ChangeType::Insert));
    assert!(log.changes.iter().any(|c| c.change_type == ChangeType::Update));
    assert!(log.changes.iter().any(|c| c.change_type == ChangeType::Delete));
}
