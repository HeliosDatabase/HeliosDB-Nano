//! The shell's `\tenant rls create | list | delete` work on the stored
//! policies: what the shell creates is listed in `pg_policies` and can be
//! dropped with SQL, and `\tenant rls delete` really deletes.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::repl::MetaCommand;
use heliosdb_nano::EmbeddedDatabase;

fn run(db: &EmbeddedDatabase, line: &str) {
    MetaCommand::parse(line)
        .unwrap_or_else(|| panic!("`{line}` is not a shell command"))
        .execute(db, false, None)
        .unwrap_or_else(|e| panic!("`{line}`: {e}"));
}

fn listed(db: &EmbeddedDatabase, table: &str) -> Vec<String> {
    db.query(
        &format!("SELECT policyname FROM pg_policies WHERE tablename = '{table}' ORDER BY policyname"),
        &[],
    )
    .unwrap()
    .iter()
    .map(|row| match &row.values[0] {
        heliosdb_nano::Value::String(name) => name.clone(),
        other => panic!("policyname is {other:?}"),
    })
    .collect()
}

#[test]
fn the_shell_creates_lists_and_really_deletes_a_policy() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE items (id INT PRIMARY KEY, tenant_id TEXT)")
        .unwrap();
    run(
        &db,
        "\\tenant rls create items isolation tenant_id=current_tenant() ALL",
    );
    run(
        &db,
        "\\tenant rls create items readers tenant_id=current_tenant() SELECT",
    );
    assert_eq!(db.tenant_manager.get_rls_policies("items").len(), 2);
    assert_eq!(listed(&db, "items"), ["isolation", "readers"]);
    run(&db, "\\tenant rls list items");

    run(&db, "\\tenant rls delete items readers");
    assert_eq!(listed(&db, "items"), ["isolation"]);
    let left = db.tenant_manager.get_rls_policies("items");
    assert_eq!(left.len(), 1);
    assert_eq!(left[0].name, "isolation");
    // Deleting it again, or a policy that never was, changes nothing.
    run(&db, "\\tenant rls delete items readers");
    run(&db, "\\tenant rls delete items no_such_policy");
    run(&db, "\\tenant rls delete no_such_table isolation");
    assert_eq!(listed(&db, "items"), ["isolation"]);

    // The same stored policy from the other side: SQL drops what the shell
    // made, and the shell deletes what SQL made.
    db.execute("DROP POLICY isolation ON items").unwrap();
    assert!(db.tenant_manager.get_rls_policies("items").is_empty());
    db.execute("CREATE POLICY by_sql ON items USING (tenant_id = 'a')")
        .unwrap();
    assert_eq!(db.tenant_manager.get_rls_policies("items").len(), 1);
    run(&db, "\\tenant rls delete items by_sql");
    assert!(listed(&db, "items").is_empty());
    assert!(db.tenant_manager.get_rls_policies("items").is_empty());
}

#[test]
fn a_policy_deleted_in_the_shell_stays_deleted_after_a_restart() {
    let dir = tempfile::TempDir::new().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute("CREATE TABLE items (id INT PRIMARY KEY, tenant_id TEXT)")
            .unwrap();
        run(
            &db,
            "\\tenant rls create items isolation tenant_id=current_tenant() ALL",
        );
        run(
            &db,
            "\\tenant rls create items readers tenant_id=current_tenant() SELECT",
        );
        run(&db, "\\tenant rls delete items isolation");
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    assert_eq!(listed(&db, "items"), ["readers"]);
}
