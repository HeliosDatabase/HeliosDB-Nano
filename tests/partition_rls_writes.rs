//! Wave P2 (Gap E): Row-level security write policies through a partitioned parent.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use heliosdb_nano::session::{IsolationLevel, SessionId};
use heliosdb_nano::{EmbeddedDatabase, Value};

fn ints(db: &EmbeddedDatabase, sess: SessionId, sql: &str) -> Vec<i64> {
    db.query_params_for_session(sess, sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|r| match r.values[0] {
            Value::Int2(i) => i64::from(i),
            Value::Int4(i) => i64::from(i),
            Value::Int8(i) => i,
            ref other => panic!("expected int, got {other:?}"),
        })
        .collect()
}

#[test]
fn rls_write_policies_on_partitioned_parent_enforce_insert_update_delete_and_ignore_child_policies() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE ROLE app_user LOGIN").unwrap();
    db.execute("CREATE TABLE items (id INT NOT NULL, tenant TEXT NOT NULL, v INT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE items_1 PARTITION OF items FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE items_2 PARTITION OF items FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db.execute("GRANT SELECT, INSERT, UPDATE, DELETE ON items, items_1, items_2 TO app_user")
        .unwrap();

    // Parent policies allow only tenant = 'a'.
    db.execute("ALTER TABLE items ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY p_sel ON items FOR SELECT USING (tenant = 'a')")
        .unwrap();
    db.execute("CREATE POLICY p_ins ON items FOR INSERT WITH CHECK (tenant = 'a')")
        .unwrap();
    db.execute("CREATE POLICY p_upd ON items FOR UPDATE USING (tenant = 'a') WITH CHECK (tenant = 'a')")
        .unwrap();
    db.execute("CREATE POLICY p_del ON items FOR DELETE USING (tenant = 'a')")
        .unwrap();

    // Child has a restrictive policy that must be IGNORED when writing through parent.
    db.execute("ALTER TABLE items_1 ENABLE ROW LEVEL SECURITY").unwrap();
    db.execute("CREATE POLICY c_deny ON items_1 FOR ALL USING (false) WITH CHECK (false)")
        .unwrap();

    // Seed both tenants as owner (bypasses RLS).
    db.execute("INSERT INTO items VALUES (1, 'a', 10), (2, 'b', 20), (11, 'a', 30)")
        .unwrap();

    let sess = db
        .create_session("rls_part", IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(sess, "SET ROLE app_user").unwrap();

    // INSERT allowed tenant succeeds through parent (ignoring child's deny policy).
    db.execute_for_session(sess, "INSERT INTO items VALUES (3, 'a', 40)")
        .unwrap();
    // INSERT disallowed tenant fails with RLS violation.
    let err = db
        .execute_for_session(sess, "INSERT INTO items VALUES (4, 'b', 50)")
        .unwrap_err()
        .to_string();
    assert!(err.contains("row-level security"), "{err}");

    // UPDATE filters invisible rows silently; moving allowed row across partitions succeeds!
    assert_eq!(
        db.execute_for_session(sess, "UPDATE items SET id = 12, v = 99 WHERE id IN (1, 2)")
            .unwrap(),
        1
    );
    // Moving allowed row to disallowed tenant fails WITH CHECK and leaves row intact in items_1/items_2.
    let err = db
        .execute_for_session(sess, "UPDATE items SET tenant = 'b' WHERE id = 3")
        .unwrap_err()
        .to_string();
    assert!(err.contains("row-level security"), "{err}");
    assert_eq!(
        ints(&db, sess, "SELECT id FROM items ORDER BY id"),
        vec![3, 11, 12]
    );

    // DELETE removes only tenant 'a' rows.
    assert_eq!(
        db.execute_for_session(sess, "DELETE FROM items WHERE id IN (2, 3)")
            .unwrap(),
        1
    );
    let _ = sess;

    // Tenant 'b' row (id = 2) was untouched!
    let all = db
        .query("SELECT id FROM items ORDER BY id", &[])
        .unwrap()
        .into_iter()
        .map(|r| match r.values[0] {
            Value::Int4(i) => i,
            _ => panic!(),
        })
        .collect::<Vec<_>>();
    assert_eq!(all, vec![2, 11, 12]);
}
