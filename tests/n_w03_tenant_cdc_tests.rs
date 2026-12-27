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
