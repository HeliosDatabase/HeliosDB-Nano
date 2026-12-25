//! Wave P7 (Gap Q): `PARTITION BY REFERENCE (fk)` hierarchical co-location,
//! child routing without duplicating parent partition key columns, FK error enforcement,
//! cross-partition `UPDATE`, partition-wise `JOIN` pruning, atomic O(1) parent partition
//! drop cascading mirrored reference partitions, and reopen persistence.
//! Below that: what a REFERENCE table relies on (one parent row per key, children that
//! follow it), what may not be done to either table, and dumps, merges and concurrency.
#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::too_many_lines
)]

use heliosdb_nano::{EmbeddedDatabase, Value};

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
        other => panic!("not a string: {other:?}"),
    }
}

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|r| int(&r.values[0]))
        .collect()
}

fn strings(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .into_iter()
        .map(|r| text(&r.values[0]))
        .collect()
}

fn child_names(db: &EmbeddedDatabase, parent: &str) -> Vec<String> {
    strings(
        db,
        &format!(
            "SELECT c.relname FROM pg_partition_tree('{parent}') t \
             JOIN pg_class c ON c.oid = t.relid \
             WHERE t.level > 0 ORDER BY c.relname"
        ),
    )
}

#[test]
fn reference_partitioning_colocates_children_prunes_joins_and_drops_o1() {
    let dir = tempfile::tempdir().unwrap();
    let docs_acme: String;
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute(
            "CREATE TABLE docs (
                id INT NOT NULL,
                tenant_id TEXT NOT NULL,
                title TEXT,
                PRIMARY KEY (id, tenant_id)
            ) PARTITION BY LIST (tenant_id) AUTOMATIC",
        )
        .unwrap();
        // Child table has NO tenant_id column — inherits placement strictly via FK!
        db.execute(
            "CREATE TABLE chunks (
                chunk_id INT PRIMARY KEY,
                doc_id INT NOT NULL,
                body TEXT,
                CONSTRAINT fk_chunks_doc FOREIGN KEY (doc_id) REFERENCES docs(id)
            ) PARTITION BY REFERENCE (fk_chunks_doc)",
        )
        .unwrap();

        db.execute("INSERT INTO docs VALUES (1, 'acme', 'Acme Spec'), (2, 'beta', 'Beta Notes')")
            .unwrap();
        let doc_parts = child_names(&db, "docs");
        assert_eq!(doc_parts.len(), 2);
        let chunk_parts = child_names(&db, "chunks");
        assert_eq!(chunk_parts.len(), 2, "chunks must mirror docs partitions automatically");

        docs_acme = doc_parts
            .iter()
            .find(|p| ints(&db, &format!("SELECT id FROM \"{p}\"")) == vec![1])
            .expect("acme docs partition")
            .clone();
        let docs_beta = doc_parts
            .iter()
            .find(|p| ints(&db, &format!("SELECT id FROM \"{p}\"")) == vec![2])
            .expect("beta docs partition")
            .clone();

        db.execute("INSERT INTO chunks VALUES (10, 1, 'acme-chunk-a'), (20, 2, 'beta-chunk-b')")
            .unwrap();
        assert_eq!(ints(&db, "SELECT chunk_id FROM chunks ORDER BY chunk_id"), vec![10, 20]);

        // Verify physical co-location inside mirrored partitions.
        let acme_chunk_part = chunk_parts
            .iter()
            .find(|p| p.contains(&docs_acme))
            .expect("mirrored acme chunk partition");
        let beta_chunk_part = chunk_parts
            .iter()
            .find(|p| p.contains(&docs_beta))
            .expect("mirrored beta chunk partition");
        assert_eq!(
            ints(&db, &format!("SELECT chunk_id FROM \"{acme_chunk_part}\"")),
            vec![10]
        );
        assert_eq!(
            ints(&db, &format!("SELECT chunk_id FROM \"{beta_chunk_part}\"")),
            vec![20]
        );

        // Missing parent doc_id rejected with FK violation.
        let err = db
            .execute("INSERT INTO chunks VALUES (30, 999, 'orphan')")
            .unwrap_err()
            .to_string();
        assert!(
            err.to_lowercase().contains("foreign key"),
            "expected FK violation for orphan doc_id, got: {err}"
        );

        // UPDATE chunks SET doc_id moves the chunk from acme mirror to beta mirror.
        db.execute("UPDATE chunks SET doc_id = 2 WHERE chunk_id = 10").unwrap();
        assert_eq!(
            ints(&db, &format!("SELECT chunk_id FROM \"{acme_chunk_part}\"")),
            Vec::<i64>::new()
        );
        assert_eq!(
            ints(
                &db,
                &format!("SELECT chunk_id FROM \"{beta_chunk_part}\" ORDER BY chunk_id")
            ),
            vec![10, 20]
        );
        // Move chunk 10 back to doc 1 ('acme') for join + drop checks.
        db.execute("UPDATE chunks SET doc_id = 1 WHERE chunk_id = 10").unwrap();

        // Partition-wise JOIN pruning: EXPLAIN must mention acme partitions and omit beta partitions.
        let explain = strings(
            &db,
            "EXPLAIN SELECT d.title, c.body FROM docs d JOIN chunks c ON c.doc_id = d.id WHERE d.tenant_id = 'acme'",
        )
        .join("\n");
        assert!(
            explain.contains(&docs_acme),
            "expected {docs_acme} in EXPLAIN:\n{explain}"
        );
        assert!(
            explain.contains(acme_chunk_part),
            "expected {acme_chunk_part} in EXPLAIN:\n{explain}"
        );
        assert!(
            !explain.contains(&docs_beta),
            "did not expect {docs_beta} in EXPLAIN:\n{explain}"
        );
        assert!(
            !explain.contains(beta_chunk_part),
            "did not expect {beta_chunk_part} in EXPLAIN:\n{explain}"
        );

        let joined = db
            .query(
                "SELECT d.title, c.body FROM docs d JOIN chunks c ON c.doc_id = d.id WHERE d.tenant_id = 'acme'",
                &[],
            )
            .unwrap();
        assert_eq!(joined.len(), 1);
        assert_eq!(text(&joined[0].values[0]), "Acme Spec");
        assert_eq!(text(&joined[0].values[1]), "acme-chunk-a");

        // O(1) DROP TABLE on docs_acme atomically cascades mirrored chunks_ref_docs_acme!
        db.execute(&format!("DROP TABLE \"{docs_acme}\"")).unwrap();
        assert_eq!(child_names(&db, "docs").len(), 1);
        assert_eq!(child_names(&db, "chunks").len(), 1);
        assert_eq!(ints(&db, "SELECT id FROM docs"), vec![2]);
        assert_eq!(ints(&db, "SELECT chunk_id FROM chunks"), vec![20]);
    }

    // Reopen persistence: new parent tenant auto-mirrors onto chunks.
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    db.execute("INSERT INTO docs VALUES (3, 'gamma', 'Gamma Doc')").unwrap();
    db.execute("INSERT INTO chunks VALUES (30, 3, 'gamma-chunk')").unwrap();
    assert_eq!(child_names(&db, "docs").len(), 2);
    assert_eq!(child_names(&db, "chunks").len(), 2);
    assert_eq!(ints(&db, "SELECT chunk_id FROM chunks ORDER BY chunk_id"), vec![20, 30]);
}

fn error_of(db: &EmbeddedDatabase, sql: &str) -> String {
    match db.execute(sql) {
        Ok(n) => panic!("{sql}: expected an error, got {n}"),
        Err(e) => e.to_string(),
    }
}

/// `docs` by tenant, `chunks` after `docs`: two documents and two chunks of each in every
/// one of the tenants a, b and c.
fn library(db: &EmbeddedDatabase) {
    for sql in [
        "CREATE TABLE docs (id INT NOT NULL, tenant TEXT NOT NULL, title TEXT, PRIMARY KEY (id, tenant)) \
         PARTITION BY LIST (tenant) AUTOMATIC",
        "CREATE TABLE chunks (chunk_id INT PRIMARY KEY, doc_id INT NOT NULL, body TEXT, \
         CONSTRAINT of_doc FOREIGN KEY (doc_id) REFERENCES docs(id) ON DELETE CASCADE ON UPDATE CASCADE) \
         PARTITION BY REFERENCE (of_doc)",
        "INSERT INTO docs VALUES (1, 'a', 'a1'), (2, 'a', 'a2'), (3, 'b', 'b3'), (4, 'b', 'b4'), (5, 'c', 'c5'), \
         (6, 'c', 'c6')",
        "INSERT INTO chunks SELECT id * 10 + n, id, title || n FROM docs, generate_series(1, 2) AS n",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    check_together(db, 12);
}

/// Each of the `rows` chunks is in the partition that mirrors the one of its document.
fn check_together(db: &EmbeddedDatabase, rows: i64) {
    assert_eq!(ints(db, "SELECT count(*) FROM chunks"), vec![rows]);
    let docs = child_names(db, "docs");
    let mut found = 0;
    for mirror in child_names(db, "chunks") {
        let of = ints(db, &format!("SELECT DISTINCT doc_id FROM \"{mirror}\" ORDER BY doc_id"));
        found += ints(db, &format!("SELECT count(*) FROM \"{mirror}\""))[0];
        if of.is_empty() {
            continue;
        }
        let home: Vec<&String> = docs
            .iter()
            .filter(|leaf| {
                let here = ints(db, &format!("SELECT id FROM \"{leaf}\""));
                of.iter().all(|id| here.contains(id))
            })
            .collect();
        assert_eq!(home.len(), 1, "the documents {of:?} of {mirror} are in one partition");
    }
    assert_eq!(found, rows);
    // The join partition by partition finds what a join of everything finds.
    let joined = "SELECT c.chunk_id FROM docs d JOIN chunks c ON c.doc_id = d.id ORDER BY c.chunk_id";
    assert_eq!(
        ints(db, joined),
        ints(db, "SELECT chunk_id FROM chunks ORDER BY chunk_id")
    );
}

#[test]
fn keys_are_unique_across_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    for sql in [
        // A document of another tenant with a number that identifies one already.
        "INSERT INTO docs VALUES (1, 'b', 'again')",
        "INSERT INTO docs VALUES (9, 'a', 'x'), (9, 'c', 'y')",
        "UPDATE docs SET id = 1 WHERE id = 3",
        "INSERT INTO chunks VALUES (11, 3, 'again')",
        "INSERT INTO chunks VALUES (70, 1, 'x'), (70, 5, 'y')",
        "UPDATE chunks SET chunk_id = 11 WHERE chunk_id = 31",
        "UPDATE chunks SET chunk_id = 11, doc_id = 5 WHERE chunk_id = 31",
    ] {
        let e = error_of(&db, sql).to_lowercase();
        assert!(e.contains("duplicate key"), "{sql}: {e}");
    }
    // Written by the name of its partition, a document obeys the same rule.
    let in_b = child_names(&db, "docs")
        .into_iter()
        .find(|leaf| ints(&db, &format!("SELECT id FROM \"{leaf}\" ORDER BY id")) == vec![3, 4])
        .unwrap();
    let e = error_of(&db, &format!("INSERT INTO \"{in_b}\" VALUES (1, 'b', 'again')")).to_lowercase();
    assert!(e.contains("duplicate key"), "{e}");
    db.execute(&format!("INSERT INTO \"{in_b}\" VALUES (8, 'b', 'new')"))
        .unwrap();
    db.execute("INSERT INTO chunks VALUES (81, 8, 'of the new one')")
        .unwrap();
    check_together(&db, 13);

    db.execute("INSERT INTO chunks VALUES (11, 3, 'x'), (12, 3, 'x'), (99, 3, 'x') ON CONFLICT DO NOTHING")
        .unwrap();
    db.execute("INSERT INTO chunks VALUES (21, 5, 'x') ON CONFLICT (chunk_id) DO UPDATE SET doc_id = excluded.doc_id")
        .unwrap();
    assert_eq!(ints(&db, "SELECT doc_id FROM chunks WHERE chunk_id = 21"), vec![5]);
    check_together(&db, 14);
}

#[test]
fn children_follow_the_row_they_reference() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    db.execute("UPDATE docs SET tenant = 'c' WHERE id = 1").unwrap();
    check_together(&db, 12);
    // To a partition that does not exist yet, with several rows, by parameters.
    db.execute("UPDATE docs SET tenant = 'new' WHERE id IN (2, 3)").unwrap();
    check_together(&db, 12);
    db.execute_params(
        "UPDATE docs SET tenant = $1 WHERE id = $2",
        &[Value::String("a".into()), Value::Int4(4)],
    )
    .unwrap();
    check_together(&db, 12);
    // The number changes too, and the foreign key carries it on.
    db.execute("UPDATE docs SET tenant = 'b', id = 50 WHERE id = 5")
        .unwrap();
    assert_eq!(
        ints(&db, "SELECT chunk_id FROM chunks WHERE doc_id = 50 ORDER BY chunk_id"),
        vec![51, 52]
    );
    check_together(&db, 12);
    db.execute("INSERT INTO docs VALUES (6, 'c', 'x') ON CONFLICT (id, tenant) DO UPDATE SET tenant = 'a'")
        .unwrap();
    check_together(&db, 12);
    // Taken back together.
    let before = ints(&db, "SELECT count(*) FROM docs WHERE tenant = 'a'");
    db.execute("BEGIN").unwrap();
    db.execute("UPDATE docs SET tenant = 'a'").unwrap();
    check_together(&db, 12);
    db.execute("ROLLBACK").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM docs WHERE tenant = 'a'"), before);
    check_together(&db, 12);
    db.execute("DELETE FROM docs WHERE id = 1").unwrap();
    check_together(&db, 10);
}

#[test]
fn joins_keep_the_rows_a_condition_does_not_concern() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    let left = "SELECT c.chunk_id, d.title FROM chunks c \
                LEFT JOIN (SELECT id, title FROM docs WHERE tenant = 'a') d ON d.id = c.doc_id ORDER BY c.chunk_id";
    let rows = db.query(left, &[]).unwrap();
    assert_eq!(rows.len(), 12);
    assert_eq!(rows.iter().filter(|r| matches!(r.values[1], Value::Null)).count(), 8);
    let left = "SELECT d.id FROM docs d LEFT JOIN chunks c ON c.doc_id = d.id AND d.tenant = 'a' \
                WHERE c.chunk_id IS NULL ORDER BY d.id";
    assert_eq!(ints(&db, left), vec![3, 4, 5, 6]);
    let anti =
        "SELECT id FROM docs d WHERE NOT EXISTS (SELECT 1 FROM chunks c WHERE c.doc_id = d.id AND c.body LIKE 'a%') \
                ORDER BY id";
    assert_eq!(ints(&db, anti), vec![3, 4, 5, 6]);
    // Another join of the two tables is not the reference.
    let other = "SELECT count(*) FROM docs d JOIN chunks c ON c.chunk_id = d.id * 10 + 1 WHERE d.tenant = 'b'";
    assert_eq!(ints(&db, other), vec![2]);
    let other = "SELECT count(*) FROM docs d JOIN chunks c ON c.doc_id = d.id + 2 WHERE d.tenant = 'a'";
    assert_eq!(ints(&db, other), vec![4]);
}

#[test]
fn what_would_break_the_reference_is_refused() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    let mirror = child_names(&db, "chunks")[0].clone();
    let refused = [
        format!("INSERT INTO \"{mirror}\" VALUES (900, 1, 'x')"),
        format!("UPDATE \"{mirror}\" SET body = 'x'"),
        "ALTER TABLE chunks ALTER COLUMN doc_id DROP NOT NULL".to_string(),
        "ALTER TABLE chunks DROP CONSTRAINT of_doc".to_string(),
        "ALTER TABLE chunks RENAME COLUMN doc_id TO d".to_string(),
        "ALTER TABLE chunks DROP COLUMN doc_id".to_string(),
        "ALTER TABLE docs RENAME COLUMN id TO number".to_string(),
        "DROP TABLE docs".to_string(),
        "DROP TABLE docs CASCADE".to_string(),
        "INSERT INTO chunks VALUES (901, NULL, 'x')".to_string(),
        "UPDATE chunks SET doc_id = 77 WHERE chunk_id = 11".to_string(),
        "UPDATE chunks SET doc_id = NULL WHERE chunk_id = 11".to_string(),
    ];
    for sql in &refused {
        assert!(db.execute(sql).is_err(), "{sql}");
    }
    check_together(&db, 12);

    // Foreign keys that leave a row without a place.
    for (columns, key) in [
        ("doc_id INT", "FOREIGN KEY (doc_id) REFERENCES docs(id)"),
        (
            "doc_id INT NOT NULL",
            "FOREIGN KEY (doc_id) REFERENCES docs(id) DEFERRABLE",
        ),
        (
            "doc_id INT NOT NULL",
            "FOREIGN KEY (doc_id) REFERENCES docs(id) NOT ENFORCED",
        ),
    ] {
        let sql =
            format!("CREATE TABLE n (id INT PRIMARY KEY, {columns}, CONSTRAINT k {key}) PARTITION BY REFERENCE (k)");
        assert!(db.execute(&sql).is_err(), "{sql}");
        assert!(db.query("SELECT * FROM n", &[]).is_err(), "{sql} left a table");
    }
    let plain_parent = [
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "CREATE TABLE n (id INT PRIMARY KEY, p INT NOT NULL, CONSTRAINT k FOREIGN KEY (p) REFERENCES p(id)) \
         PARTITION BY REFERENCE (k)",
    ];
    db.execute(plain_parent[0]).unwrap();
    assert!(db.execute(plain_parent[1]).is_err());
    let trailing =
        "CREATE TABLE n (id INT PRIMARY KEY, d INT NOT NULL, CONSTRAINT k FOREIGN KEY (d) REFERENCES docs(id)) \
                    PARTITION BY REFERENCE (k) PARTITIONS 4";
    assert!(db.execute(trailing).is_err());
}

#[test]
fn a_parent_with_one_number_twice_is_refused() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE docs (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant)) \
         PARTITION BY LIST (tenant) AUTOMATIC",
    )
    .unwrap();
    db.execute("INSERT INTO docs VALUES (1, 'a'), (1, 'b')").unwrap();
    let chunks = "CREATE TABLE chunks (id INT PRIMARY KEY, doc_id INT NOT NULL, \
                  CONSTRAINT k FOREIGN KEY (doc_id) REFERENCES docs(id)) PARTITION BY REFERENCE (k)";
    let e = error_of(&db, chunks);
    assert!(e.contains("Duplicate key"), "{e}");
    assert!(db.query("SELECT * FROM chunks", &[]).is_err());
    db.execute("DELETE FROM docs WHERE tenant = 'b'").unwrap();
    db.execute(chunks).unwrap();
    db.execute("INSERT INTO chunks VALUES (1, 1)").unwrap();
    assert!(error_of(&db, "INSERT INTO docs VALUES (1, 'b')")
        .to_lowercase()
        .contains("duplicate key"));
}

#[test]
fn partitions_of_the_parent_come_and_go_with_their_mirrors() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE docs (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant)) PARTITION BY LIST (tenant)",
        "CREATE TABLE docs_a PARTITION OF docs FOR VALUES IN ('a')",
        "CREATE TABLE docs_b PARTITION OF docs FOR VALUES IN ('b')",
        "CREATE TABLE chunks (id INT PRIMARY KEY, doc_id INT NOT NULL, \
         CONSTRAINT k FOREIGN KEY (doc_id) REFERENCES docs(id)) PARTITION BY REFERENCE (k)",
        "INSERT INTO docs VALUES (1, 'a'), (2, 'b')",
        "INSERT INTO chunks VALUES (10, 1), (20, 2)",
        "CREATE TABLE docs_c PARTITION OF docs FOR VALUES IN ('c')",
        "INSERT INTO docs VALUES (3, 'c')",
        "INSERT INTO chunks VALUES (30, 3)",
        "CREATE TABLE docs_d (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant))",
        "INSERT INTO docs_d VALUES (4, 'd'), (2, 'd')",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let attach = "ALTER TABLE docs ATTACH PARTITION docs_d FOR VALUES IN ('d')";
    assert!(error_of(&db, attach).to_lowercase().contains("duplicate key"));
    db.execute("DELETE FROM docs_d WHERE id = 2").unwrap();
    db.execute(attach).unwrap();
    db.execute("INSERT INTO chunks VALUES (40, 4)").unwrap();
    assert_eq!(child_names(&db, "chunks").len(), 4);

    // Rows are referenced: the partition stays. Then not, and its mirror goes with it.
    assert!(db.execute("ALTER TABLE docs DETACH PARTITION docs_d").is_err());
    db.execute("DELETE FROM chunks WHERE id = 40").unwrap();
    db.execute("ALTER TABLE docs DETACH PARTITION docs_d").unwrap();
    assert_eq!(child_names(&db, "chunks").len(), 3);
    assert_eq!(ints(&db, "SELECT id FROM docs_d"), vec![4]);

    // New names, everywhere they are written down.
    for sql in [
        "ALTER TABLE docs_a RENAME TO docs_first",
        "ALTER TABLE docs RENAME TO papers",
        "ALTER TABLE chunks RENAME TO parts",
        "INSERT INTO papers VALUES (5, 'a')",
        "INSERT INTO parts VALUES (50, 5), (11, 1)",
        "UPDATE papers SET tenant = 'b' WHERE id = 5",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(child_names(&db, "parts").len(), 3);
    let joined = "SELECT c.id FROM papers d JOIN parts c ON c.doc_id = d.id WHERE d.tenant = 'b' ORDER BY c.id";
    assert_eq!(ints(&db, joined), vec![20, 50]);

    // Emptied and dropped with the parent's partition.
    db.execute("DROP TABLE docs_first").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM parts ORDER BY id"), vec![20, 30, 50]);
    assert_eq!(child_names(&db, "parts").len(), 2);
    db.execute("DROP TABLE papers, parts").unwrap();
    assert!(db.query("SELECT * FROM docs_b", &[]).is_err());
}

#[test]
fn the_transaction_that_makes_the_first_partitions_can_change_them() {
    let dir = tempfile::tempdir().unwrap();
    {
        let db = EmbeddedDatabase::new(dir.path()).unwrap();
        db.execute("BEGIN").unwrap();
        library(&db);
        let leaves = child_names(&db, "docs");
        db.execute(&format!("TRUNCATE \"{}\"", leaves[0])).unwrap();
        check_together(&db, 8);
        db.execute(&format!("DROP TABLE \"{}\"", leaves[1])).unwrap();
        check_together(&db, 4);
        db.execute("INSERT INTO docs VALUES (7, 'c', 'c7')").unwrap();
        db.execute("INSERT INTO chunks VALUES (71, 7, 'c71')").unwrap();
        check_together(&db, 5);
        db.execute("COMMIT").unwrap();
        check_together(&db, 5);
        db.execute(&format!("ALTER TABLE \"{}\" RENAME TO docs_of_c", leaves[2]))
            .unwrap();
    }
    let db = EmbeddedDatabase::new(dir.path()).unwrap();
    check_together(&db, 5);
    assert_eq!(ints(&db, "SELECT id FROM docs_of_c ORDER BY id"), vec![5, 6, 7]);
    db.execute("INSERT INTO docs VALUES (8, 'b', 'b8')").unwrap();
    db.execute("INSERT INTO chunks VALUES (81, 8, 'b81')").unwrap();
    check_together(&db, 6);
}

#[test]
fn a_reference_can_be_followed_further() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    db.execute(
        "CREATE TABLE notes (id SERIAL PRIMARY KEY, chunk_id INT NOT NULL, \
         CONSTRAINT of_chunk FOREIGN KEY (chunk_id) REFERENCES chunks(chunk_id) ON DELETE CASCADE) \
         PARTITION BY REFERENCE (of_chunk)",
    )
    .unwrap();
    db.execute("INSERT INTO notes (chunk_id) SELECT chunk_id FROM chunks ORDER BY chunk_id")
        .unwrap();
    assert_eq!(
        ints(&db, "SELECT id FROM notes ORDER BY id"),
        (1..=12).collect::<Vec<i64>>()
    );
    assert_eq!(child_names(&db, "notes").len(), 3);
    db.execute("UPDATE docs SET tenant = 'a' WHERE id = 6").unwrap();
    check_together(&db, 12);
    let joined =
        "SELECT count(*) FROM docs d JOIN chunks c ON c.doc_id = d.id JOIN notes n ON n.chunk_id = c.chunk_id \
                  WHERE d.tenant = 'a'";
    assert_eq!(ints(&db, joined), vec![6]);
    db.execute("DELETE FROM docs WHERE id = 6").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM notes"), vec![10]);
}

#[test]
fn a_dump_brings_both_tables_back() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    let dir = tempfile::tempdir().unwrap();
    let keys =
        "SELECT c.relname FROM pg_index i JOIN pg_class c ON c.oid = i.indexrelid WHERE i.indisunique ORDER BY 1";
    let keys_of = |db: &EmbeddedDatabase| strings(db, keys);
    let original = keys_of(&db);
    assert!(original.contains(&"docs_id_ref_key".to_string()), "{original:?}");
    let check = |copy: &EmbeddedDatabase| {
        assert_eq!(keys_of(copy), original);
        check_together(copy, 12);
        copy.execute("INSERT INTO docs VALUES (7, 'd', 'd7')").unwrap();
        copy.execute("INSERT INTO chunks VALUES (71, 7, 'x')").unwrap();
        copy.execute("UPDATE docs SET tenant = 'a' WHERE id = 7").unwrap();
        check_together(copy, 13);
        assert!(copy.execute("INSERT INTO docs VALUES (1, 'd', 'again')").is_err());
        copy.execute("DELETE FROM docs WHERE id = 1").unwrap();
        check_together(copy, 11);
    };
    let file = dir.path().join("all.dump");
    db.dump_full(&file).unwrap();
    let mut copy = EmbeddedDatabase::new_in_memory().unwrap();
    copy.restore_from_dump(&file).unwrap();
    check(&copy);

    let script = dir.path().join("all.sql");
    db.dump_sql(&script).unwrap();
    let copy = EmbeddedDatabase::new_in_memory().unwrap();
    copy.execute_sql_script(&std::fs::read_to_string(&script).unwrap())
        .unwrap();
    check(&copy);

    // Some of the tables: the one referred to stands on its own, the other does not.
    let with = |parent: &str| {
        let mut tables = child_names(&db, parent);
        tables.push(parent.to_string());
        tables
    };
    let mut copy = EmbeddedDatabase::new_in_memory().unwrap();
    let chunks = with("chunks");
    let refused = copy
        .restore_tables(&file, chunks.iter().map(String::as_str).collect())
        .unwrap_err()
        .to_string();
    assert!(refused.contains("docs"), "{refused}");
    let mut copy = EmbeddedDatabase::new_in_memory().unwrap();
    copy.restore_tables(&file, with("docs").iter().map(String::as_str).collect())
        .unwrap();
    copy.execute("INSERT INTO docs VALUES (1, 'b', 'again')").unwrap();
    copy.execute("CREATE TABLE chunks (id INT)").unwrap();
    copy.execute("DROP TABLE docs").unwrap();
}

/// The foreign key by which `chunks` is partitioned holds its rows together: it stays in the
/// partitions that mirror those of `docs`, and so do the copies of a trigger.
#[test]
fn a_dump_keeps_the_mirrors_tied_to_their_table() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    for sql in [
        "CREATE FUNCTION up() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN NEW.body := 'up'; RETURN NEW; END $$",
        "CREATE TRIGGER up BEFORE INSERT ON chunks FOR EACH ROW EXECUTE FUNCTION up()",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let check = |copy: &EmbeddedDatabase| {
        for mirror in child_names(copy, "chunks") {
            for sql in [
                format!("ALTER TABLE \"{mirror}\" DROP CONSTRAINT of_doc"),
                format!("DROP TRIGGER up ON \"{mirror}\""),
            ] {
                assert!(copy.execute(&sql).is_err(), "{sql}");
            }
        }
        copy.execute("INSERT INTO chunks VALUES (19, 1, 'x')").unwrap();
        copy.execute("DROP TRIGGER up ON chunks").unwrap();
        copy.execute("INSERT INTO chunks VALUES (18, 1, 'x')").unwrap();
        assert_eq!(
            strings(
                copy,
                "SELECT body FROM chunks WHERE chunk_id IN (18, 19) ORDER BY chunk_id"
            ),
            ["x", "up"]
        );
        copy.execute("DELETE FROM docs WHERE id = 1").unwrap();
        check_together(copy, 10);
    };
    let dir = tempfile::tempdir().unwrap();
    let file = dir.path().join("all.dump");
    db.dump_full(&file).unwrap();
    let mut copy = EmbeddedDatabase::new_in_memory().unwrap();
    copy.restore_from_dump(&file).unwrap();
    check(&copy);
    let script = dir.path().join("all.sql");
    db.dump_sql(&script).unwrap();
    let copy = EmbeddedDatabase::new_in_memory().unwrap();
    copy.execute_sql_script(&std::fs::read_to_string(&script).unwrap())
        .unwrap();
    check(&copy);
}

#[test]
fn a_branch_merges_both_tables() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    db.execute("CREATE BRANCH work").unwrap();
    db.execute("USE BRANCH work").unwrap();
    db.execute("INSERT INTO docs VALUES (7, 'a', 'a7')").unwrap();
    db.execute("INSERT INTO chunks VALUES (71, 7, 'x'), (39, 3, 'x')")
        .unwrap();
    db.execute("UPDATE docs SET tenant = 'c' WHERE id = 4").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM chunks"), vec![14]);
    db.execute("USE BRANCH main").unwrap();
    check_together(&db, 12);
    db.execute("MERGE BRANCH work INTO main").unwrap();
    check_together(&db, 14);

    // Main moves a document whose chunks the branch adds to.
    db.execute("CREATE BRANCH late").unwrap();
    db.execute("USE BRANCH late").unwrap();
    db.execute("INSERT INTO chunks VALUES (19, 1, 'late')").unwrap();
    db.execute("USE BRANCH main").unwrap();
    db.execute("UPDATE docs SET tenant = 'b' WHERE id = 1").unwrap();
    let e = error_of(&db, "MERGE BRANCH late INTO main");
    assert!(e.contains("no longer belongs"), "{e}");
    check_together(&db, 14);

    // Main moves a document, and with it a chunk that the branch deletes.
    db.execute("CREATE BRANCH drops").unwrap();
    db.execute("USE BRANCH drops").unwrap();
    db.execute("DELETE FROM chunks WHERE chunk_id = 21").unwrap();
    db.execute("USE BRANCH main").unwrap();
    db.execute("UPDATE docs SET tenant = 'c' WHERE id = 2").unwrap();
    let e = error_of(&db, "MERGE BRANCH drops INTO main");
    assert!(e.contains("changed on both sides"), "{e}");
    check_together(&db, 14);

    // The branch moves a document that main gave another chunk.
    db.execute("CREATE BRANCH moves").unwrap();
    db.execute("USE BRANCH moves").unwrap();
    db.execute("UPDATE docs SET tenant = 'a' WHERE id = 3").unwrap();
    db.execute("USE BRANCH main").unwrap();
    db.execute("INSERT INTO chunks VALUES (38, 3, 'on main')").unwrap();
    let e = error_of(&db, "MERGE BRANCH moves INTO main");
    assert!(e.contains("reference it since the branch was made"), "{e}");
    check_together(&db, 15);
}

#[test]
fn a_child_and_a_moving_parent_meet() {
    let db = std::sync::Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    library(&db);
    std::thread::scope(|scope| {
        let mover = scope.spawn(|| {
            for step in 0..60 {
                let tenant = ["a", "b", "c"][step % 3];
                loop {
                    match db.execute(&format!("UPDATE docs SET tenant = '{tenant}' WHERE id = 1")) {
                        Ok(_) => break,
                        Err(e) if e.is_retryable() => {}
                        Err(e) => panic!("moving a document: {e}"),
                    }
                }
            }
        });
        let adders: Vec<_> = (0..2)
            .map(|adder| {
                let db = &db;
                scope.spawn(move || {
                    for step in 0..60 {
                        let id = 1000 * (adder + 1) + step;
                        loop {
                            match db.execute(&format!("INSERT INTO chunks VALUES ({id}, 1, 'x')")) {
                                Ok(_) => break,
                                Err(e) if e.is_retryable() => {}
                                Err(e) => panic!("adding a chunk: {e}"),
                            }
                        }
                    }
                })
            })
            .collect();
        mover.join().unwrap();
        for adder in adders {
            adder.join().unwrap();
        }
    });
    check_together(&db, 132);
}

#[test]
fn the_key_a_reference_goes_by_is_kept_while_it_is_needed() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    let drop_key = "DROP INDEX docs_id_ref_key";
    assert!(error_of(&db, drop_key).contains("chunks"));
    let again = "INSERT INTO docs VALUES (1, 'b', 'again')";
    assert!(db.execute(again).is_err());
    // It is an index of `docs`: it goes when it is dropped, not with the other table.
    db.execute("DROP TABLE chunks").unwrap();
    assert!(db.execute(again).is_err());
    db.execute(drop_key).unwrap();
    db.execute(again).unwrap();
    let chunks = "CREATE TABLE chunks (chunk_id INT PRIMARY KEY, doc_id INT NOT NULL, body TEXT, \
                  CONSTRAINT of_doc FOREIGN KEY (doc_id) REFERENCES docs(id)) PARTITION BY REFERENCE (of_doc)";
    assert!(error_of(&db, chunks).contains("Duplicate key"));
    db.execute("DELETE FROM docs WHERE title = 'again'").unwrap();
    db.execute(chunks).unwrap();
    // A second table that refers to the same documents shares the key.
    db.execute(
        "CREATE TABLE reviews (id INT PRIMARY KEY, doc INT NOT NULL, \
         CONSTRAINT of_doc FOREIGN KEY (doc) REFERENCES docs(id)) PARTITION BY REFERENCE (of_doc)",
    )
    .unwrap();
    db.execute("INSERT INTO chunks SELECT id * 10, id, title FROM docs")
        .unwrap();
    db.execute("INSERT INTO reviews SELECT id * 100, id FROM docs").unwrap();
    db.execute("UPDATE docs SET tenant = 'c' WHERE id = 1").unwrap();
    check_together(&db, 6);
    db.execute("DROP TABLE chunks").unwrap();
    db.execute("UPDATE docs SET tenant = 'b' WHERE id = 1").unwrap();
    let joined = "SELECT count(*) FROM docs d JOIN reviews r ON r.doc = d.id WHERE d.tenant = 'b'";
    assert_eq!(ints(&db, joined), vec![3]);
    assert!(db.execute(again).is_err());
}

#[test]
fn several_columns_can_be_the_reference() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE pages (doc BIGINT, page INT, tenant TEXT NOT NULL, title TEXT, UNIQUE (tenant, doc, page)) \
         PARTITION BY LIST (tenant) AUTOMATIC",
        "INSERT INTO pages VALUES (1, 1, 'a', 'x'), (1, 2, 'a', 'x'), (2, 1, 'b', 'x'), (NULL, 1, 'b', 'no number'), \
         (NULL, 1, 'a', 'no number')",
        // The columns stand in another order, and are of another integer type.
        "CREATE TABLE marks (id INT PRIMARY KEY, page INT NOT NULL, doc INT NOT NULL, \
         CONSTRAINT on_page FOREIGN KEY (page, doc) REFERENCES pages(page, doc) ON DELETE CASCADE ON UPDATE CASCADE) \
         PARTITION BY REFERENCE (on_page)",
        "INSERT INTO marks VALUES (1, 1, 1), (2, 2, 1), (3, 1, 2), (4, 1, 2)",
        "INSERT INTO pages VALUES (NULL, 1, 'b', 'one more')",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert!(
        db.execute("INSERT INTO marks VALUES (5, 2, 2)").is_err(),
        "page 2 of document 2 does not exist"
    );
    assert!(db.execute("INSERT INTO pages VALUES (2, 1, 'c', 'again')").is_err());
    db.execute("UPDATE pages SET tenant = 'a' WHERE doc = 2").unwrap();
    db.execute("BEGIN").unwrap();
    db.execute_params(
        "UPDATE pages SET tenant = $1, page = $2 WHERE doc = $3 AND page = 2",
        &[Value::String("b".into()), Value::Int4(9), Value::Int8(1)],
    )
    .unwrap();
    db.execute("COMMIT").unwrap();
    let joined = |tenant: &str| {
        let on = "m.page = p.page AND m.doc = p.doc";
        ints(
            &db,
            &format!("SELECT m.id FROM pages p JOIN marks m ON {on} WHERE p.tenant = '{tenant}' ORDER BY m.id"),
        )
    };
    assert_eq!((joined("a"), joined("b")), (vec![1, 3, 4], vec![2]));
    db.execute("DELETE FROM pages WHERE doc = 2").unwrap();
    assert_eq!(ints(&db, "SELECT id FROM marks ORDER BY id"), vec![1, 2]);
}

#[test]
fn a_row_stays_in_a_partition_that_a_foreign_key_names() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for sql in [
        "CREATE TABLE docs (id INT NOT NULL, tenant TEXT NOT NULL, title TEXT, PRIMARY KEY (id, tenant)) \
         PARTITION BY LIST (tenant)",
        "CREATE TABLE docs_a PARTITION OF docs FOR VALUES IN ('a', 'aa')",
        "CREATE TABLE docs_b PARTITION OF docs FOR VALUES IN ('b')",
        "INSERT INTO docs VALUES (1, 'a', 'x'), (2, 'a', 'x'), (3, 'b', 'x')",
        // It means the rows of one partition, not those of the table.
        "CREATE TABLE tags (id INT PRIMARY KEY, doc INT, tenant TEXT, \
         FOREIGN KEY (doc, tenant) REFERENCES docs_a (id, tenant) ON DELETE CASCADE)",
        "INSERT INTO tags VALUES (1, 1, 'a'), (2, NULL, 'a')",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    let moves = [
        "UPDATE docs SET tenant = 'b' WHERE id = 1",
        "UPDATE docs SET tenant = 'b' WHERE id < 3",
        "INSERT INTO docs VALUES (1, 'a', 'y') ON CONFLICT (id, tenant) DO UPDATE SET tenant = 'b'",
    ];
    for sql in moves {
        assert!(error_of(&db, sql).contains("cannot move row out of partition"), "{sql}");
        assert_eq!(ints(&db, "SELECT id FROM docs_a ORDER BY id"), vec![1, 2], "{sql}");
    }
    let e = db.execute_params(moves[0], &[]).unwrap_err().to_string();
    assert!(e.contains("cannot move row out of partition"), "{e}");
    for sql in [
        "UPDATE docs SET title = 'z', tenant = 'a' WHERE id = 1",
        "UPDATE docs SET tenant = 'b' WHERE id = 2",
        "UPDATE docs SET tenant = 'a' WHERE id = 3",
        "DELETE FROM tags WHERE id = 1",
        "UPDATE docs SET tenant = 'b' WHERE id = 1",
    ] {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
    assert_eq!(ints(&db, "SELECT id FROM docs_a ORDER BY id"), vec![3]);
}

#[test]
fn emptying_the_parent_empties_its_mirrors() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    assert!(db.execute("TRUNCATE docs").is_err(), "chunks still references it");
    check_together(&db, 12);
    db.execute("BEGIN").unwrap();
    db.execute("TRUNCATE docs CASCADE").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM chunks"), vec![0]);
    db.execute("ROLLBACK").unwrap();
    check_together(&db, 12);
    // One partition: the chunks of its documents go with it and no others, CASCADE or not.
    let leaf = child_names(&db, "docs")[0].clone();
    for how in ["", " CASCADE"] {
        db.execute("BEGIN").unwrap();
        db.execute(&format!("TRUNCATE \"{leaf}\"{how}")).unwrap();
        assert_eq!(ints(&db, "SELECT count(*) FROM docs"), vec![4], "TRUNCATE{how}");
        check_together(&db, 8);
        db.execute("ROLLBACK").unwrap();
        check_together(&db, 12);
    }
    // Another table that references the documents is asked for as ever.
    db.execute("CREATE TABLE notes (id INT PRIMARY KEY, doc INT REFERENCES docs(id))")
        .unwrap();
    let refused = error_of(&db, &format!("TRUNCATE \"{leaf}\""));
    assert!(refused.contains("notes"), "{refused}");
    check_together(&db, 12);
    db.execute("DROP TABLE notes").unwrap();
    db.execute("TRUNCATE docs, chunks").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM docs"), vec![0]);
    assert_eq!(ints(&db, "SELECT count(*) FROM chunks"), vec![0]);
    db.execute("INSERT INTO docs VALUES (1, 'b', 'b1')").unwrap();
    db.execute("INSERT INTO chunks VALUES (11, 1, 'x')").unwrap();
    check_together(&db, 1);
}

// ---------------------------------------------------------------------
// Rows that follow, and the code of users that runs meanwhile
// ---------------------------------------------------------------------

fn session_as(db: &EmbeddedDatabase, role: &str) -> heliosdb_nano::session::SessionId {
    let session = db
        .create_session(role, heliosdb_nano::session::IsolationLevel::ReadCommitted)
        .unwrap();
    db.execute_for_session(session, &format!("SET ROLE {role}")).unwrap();
    session
}

fn run_all(db: &EmbeddedDatabase, statements: &[&str]) {
    for sql in statements {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

#[test]
fn a_row_that_follows_was_not_changed() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    run_all(
        &db,
        &[
            "CREATE TABLE seen (what TEXT)",
            "CREATE FUNCTION note() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO seen VALUES (TG_OP); IF TG_OP = 'DELETE' THEN RETURN NULL; END IF; RETURN NEW; END $$",
            "CREATE TRIGGER before_all BEFORE INSERT OR UPDATE OR DELETE ON chunks \
             FOR EACH ROW EXECUTE FUNCTION note()",
        ],
    );
    // A trigger that keeps rows from being deleted does not keep them behind.
    db.execute("UPDATE docs SET tenant = 'c' WHERE id = 1").unwrap();
    check_together(&db, 12);
    assert_eq!(ints(&db, "SELECT count(*) FROM seen"), vec![0]);
    let left = child_names(&db, "docs")
        .into_iter()
        .find(|leaf| ints(&db, &format!("SELECT id FROM \"{leaf}\"")) == vec![2])
        .unwrap();
    db.execute(&format!("TRUNCATE \"{left}\"")).unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM chunks WHERE doc_id = 1"), vec![2]);
    check_together(&db, 10);
}

#[test]
fn rows_follow_whoever_may_see_them() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    run_all(
        &db,
        &[
            "CREATE ROLE editor LOGIN",
            "GRANT SELECT, UPDATE ON docs TO editor",
            "GRANT SELECT, UPDATE ON chunks TO editor",
            "ALTER TABLE chunks ENABLE ROW LEVEL SECURITY",
            "CREATE POLICY first_only ON chunks USING (chunk_id % 10 = 1) WITH CHECK (chunk_id % 10 = 1)",
        ],
    );
    for leaf in child_names(&db, "docs").iter().chain(&child_names(&db, "chunks")) {
        db.execute(&format!("GRANT SELECT, INSERT, UPDATE, DELETE ON \"{leaf}\" TO editor"))
            .unwrap();
    }
    let editor = session_as(&db, "editor");
    let visible = |sql: &str| {
        db.query_params_for_session(editor, sql, &[])
            .unwrap()
            .iter()
            .map(|r| int(&r.values[0]))
            .collect::<Vec<_>>()
    };
    assert_eq!(visible("SELECT count(*) FROM chunks"), vec![6]);
    db.execute_for_session(editor, "UPDATE docs SET tenant = 'c' WHERE id = 1")
        .unwrap();
    check_together(&db, 12);
    // Also when the number changes, which the foreign key carries on.
    db.execute_for_session(editor, "UPDATE docs SET id = 40, tenant = 'a' WHERE id = 4")
        .unwrap();
    check_together(&db, 12);
    assert_eq!(ints(&db, "SELECT count(*) FROM chunks WHERE doc_id = 40"), vec![2]);
    assert_eq!(visible("SELECT count(*) FROM chunks"), vec![6]);
}

#[test]
fn a_trigger_runs_with_the_rights_of_the_user() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    run_all(
        &db,
        &[
            "CREATE ROLE editor LOGIN",
            "GRANT SELECT, UPDATE ON docs TO editor",
            "CREATE TABLE payroll (who TEXT)",
            "CREATE FUNCTION pay() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO payroll VALUES (current_user); RETURN NEW; END $$",
            "CREATE TRIGGER pays AFTER INSERT OR UPDATE ON chunks FOR EACH ROW EXECUTE FUNCTION pay()",
        ],
    );
    for leaf in child_names(&db, "docs") {
        db.execute(&format!("GRANT SELECT, INSERT, UPDATE, DELETE ON \"{leaf}\" TO editor"))
            .unwrap();
    }
    let editor = session_as(&db, "editor");
    // The foreign key changes chunks, which the editor may not; the trigger it fires may
    // do nothing the editor may not.
    let e = db
        .execute_for_session(editor, "UPDATE docs SET id = 40 WHERE id = 4")
        .unwrap_err()
        .to_string();
    assert!(e.contains("permission denied") && e.contains("payroll"), "{e}");
    assert_eq!(ints(&db, "SELECT count(*) FROM payroll"), vec![0]);
    check_together(&db, 12);
    db.execute("DROP TRIGGER pays ON chunks").unwrap();
    db.execute_for_session(editor, "UPDATE docs SET id = 40, tenant = 'c' WHERE id = 4")
        .unwrap();
    check_together(&db, 12);
}

#[test]
fn a_key_is_looked_for_in_its_own_table_only() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    run_all(
        &db,
        &[
            // The same column names, and numbers that chunks has.
            "CREATE TABLE audit (chunk_id INT PRIMARY KEY, op TEXT)",
            "CREATE TABLE pages (page_id INT PRIMARY KEY, chunk_id INT REFERENCES chunks(chunk_id) ON UPDATE CASCADE)",
            "CREATE FUNCTION log_it() RETURNS trigger LANGUAGE plpgsql AS $$ BEGIN \
             INSERT INTO audit VALUES (NEW.chunk_id - 5, TG_OP); RETURN NEW; END $$",
            "CREATE TRIGGER logs AFTER INSERT ON chunks FOR EACH ROW EXECUTE FUNCTION log_it()",
            "INSERT INTO pages VALUES (1, 11), (2, 12), (11, 31)",
        ],
    );
    db.execute("INSERT INTO chunks VALUES (16, 5, 'sixteen'), (36, 1, 'thirty-six')")
        .unwrap();
    assert_eq!(ints(&db, "SELECT chunk_id FROM audit ORDER BY chunk_id"), vec![11, 31]);
    db.execute("INSERT INTO chunks VALUES (17, 5, 'x') ON CONFLICT (chunk_id) DO UPDATE SET body = 'y'")
        .unwrap();
    assert_eq!(
        ints(&db, "SELECT chunk_id FROM audit ORDER BY chunk_id"),
        vec![11, 12, 31]
    );
    check_together(&db, 15);
    // The action of another foreign key writes to another table.
    db.execute("UPDATE chunks SET chunk_id = 111 WHERE chunk_id = 11")
        .unwrap();
    db.execute("UPDATE chunks SET chunk_id = chunk_id + 200 WHERE doc_id = 3")
        .unwrap();
    assert_eq!(
        ints(&db, "SELECT chunk_id FROM pages ORDER BY page_id"),
        vec![111, 12, 231]
    );
    check_together(&db, 15);
    let e = error_of(&db, "UPDATE chunks SET chunk_id = 12 WHERE chunk_id = 111").to_lowercase();
    assert!(e.contains("duplicate"), "{e}");
}

#[test]
fn documents_that_exchange_their_numbers_keep_their_chunks() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    let of = |id: i64| {
        ints(
            &db,
            &format!("SELECT chunk_id FROM chunks WHERE doc_id = {id} ORDER BY chunk_id"),
        )
    };
    // 1 (a) and 4 (b) change places, both in one partition afterwards.
    db.execute("UPDATE docs SET id = 5 - id, tenant = 'a' WHERE id IN (1, 4)")
        .unwrap();
    assert_eq!((of(4), of(1)), (vec![11, 12], vec![41, 42]));
    check_together(&db, 12);
    // All of them, each to the partition of the next.
    db.execute("UPDATE docs SET id = 7 - id, tenant = CASE tenant WHEN 'a' THEN 'b' WHEN 'b' THEN 'c' ELSE 'a' END")
        .unwrap();
    assert_eq!((of(3), of(6)), (vec![11, 12], vec![41, 42]));
    check_together(&db, 12);
    db.execute("BEGIN").unwrap();
    db.execute("UPDATE docs SET id = 7 - id, tenant = 'z'").unwrap();
    check_together(&db, 12);
    db.execute("ROLLBACK").unwrap();
    assert_eq!((of(3), of(6)), (vec![11, 12], vec![41, 42]));
    check_together(&db, 12);
}

#[test]
fn rows_follow_on_a_branch() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    run_all(
        &db,
        &[
            "CREATE BRANCH work",
            "USE BRANCH work",
            "UPDATE docs SET tenant = 'c' WHERE id = 1",
            "UPDATE docs SET id = 40, tenant = 'a' WHERE id = 4",
        ],
    );
    check_together(&db, 12);
    db.execute("INSERT INTO docs VALUES (2, 'a', 'x') ON CONFLICT (id, tenant) DO UPDATE SET tenant = 'b'")
        .unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM docs"), vec![6]);
    check_together(&db, 12);
    db.execute("USE BRANCH main").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM docs WHERE tenant = 'a'"), vec![2]);
    check_together(&db, 12);
}

#[test]
fn two_references_to_one_parent_are_both_carried_on() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE docs (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant)) \
             PARTITION BY LIST (tenant) AUTOMATIC",
            "CREATE TABLE links (link_id INT PRIMARY KEY, source INT NOT NULL, target INT, \
             CONSTRAINT from_doc FOREIGN KEY (source) REFERENCES docs(id) ON UPDATE CASCADE, \
             CONSTRAINT to_doc FOREIGN KEY (target) REFERENCES docs(id) ON UPDATE CASCADE) \
             PARTITION BY REFERENCE (from_doc)",
            "INSERT INTO docs VALUES (1, 'a'), (2, 'b')",
            "INSERT INTO links VALUES (1, 1, 1), (2, 1, 2), (3, 2, 1)",
            "UPDATE docs SET id = id + 10, tenant = 'c'",
        ],
    );
    let ends = |column: &str| ints(&db, &format!("SELECT {column} FROM links ORDER BY link_id"));
    assert_eq!((ends("source"), ends("target")), (vec![11, 11, 12], vec![11, 12, 11]));
    let e = error_of(&db, "UPDATE links SET target = 99 WHERE link_id = 1").to_lowercase();
    assert!(e.contains("foreign key"), "{e}");
}

#[test]
fn partitions_belong_to_the_owner_of_their_table() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE ROLE alice LOGIN",
            "CREATE ROLE bob LOGIN",
            "GRANT CREATE ON SCHEMA public TO alice",
            "GRANT CREATE ON SCHEMA public TO bob",
        ],
    );
    let alice = session_as(&db, "alice");
    let as_alice = |sql: &str| {
        db.execute_for_session(alice, sql)
            .unwrap_or_else(|e| panic!("alice: {sql}: {e}"))
    };
    for sql in [
        "CREATE TABLE docs (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant)) \
         PARTITION BY LIST (tenant) AUTOMATIC",
        "INSERT INTO docs VALUES (1, 'a'), (2, 'b')",
        "CREATE TABLE chunks (chunk_id INT PRIMARY KEY, doc_id INT NOT NULL REFERENCES docs(id)) \
         PARTITION BY REFERENCE (doc_id)",
        "INSERT INTO chunks VALUES (1, 1), (2, 2)",
        "INSERT INTO docs VALUES (3, 'c')",
        "INSERT INTO chunks VALUES (3, 3)",
        "UPDATE docs SET tenant = 'd' WHERE id = 1",
        "CREATE TABLE notes (id INT PRIMARY KEY, emb VECTOR(2)) \
         PARTITION BY VECTOR (emb USING cosine, CLUSTERS 2) WITH (auto_split_rows = 8)",
        "INSERT INTO notes SELECT n, ('[' || n || ',1]')::vector(2) FROM generate_series(1, 40) AS n",
        "UPDATE notes SET emb = '[0,1]' WHERE id < 5",
        "DELETE FROM chunks WHERE chunk_id = 2",
        "CREATE TABLE plain (k INT, v INT) PARTITION BY RANGE (k)",
        "CREATE INDEX by_v ON plain (v)",
        "CREATE TABLE plain_1 PARTITION OF plain FOR VALUES FROM (0) TO (10)",
        "INSERT INTO plain VALUES (1, 1)",
        "BEGIN",
        "CREATE TABLE more (chunk_id INT PRIMARY KEY, doc_id INT NOT NULL REFERENCES docs(id)) \
         PARTITION BY REFERENCE (doc_id)",
        "INSERT INTO more VALUES (1, 1), (2, 2)",
        "COMMIT",
        "INSERT INTO more VALUES (3, 3)",
    ] {
        as_alice(sql);
    }
    assert_eq!(ints(&db, "SELECT count(*) FROM more"), vec![3]);
    for parent in ["docs", "chunks", "notes", "more", "plain"] {
        for leaf in child_names(&db, parent) {
            // Nobody was granted a thing on it: its owner alone may do this.
            assert_eq!(
                strings(
                    &db,
                    &format!(
                        "SELECT has_table_privilege('alice', '{leaf}', 'TRUNCATE')::text || ' ' \
                         || has_table_privilege('bob', '{leaf}', 'TRUNCATE')::text"
                    )
                ),
                vec!["true false"],
                "{leaf}"
            );
        }
    }

    // What others may do with their rights on her tables.
    run_all(
        &db,
        &[
            "CREATE TABLE books (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant)) \
             PARTITION BY LIST (tenant)",
            "CREATE TABLE books_a PARTITION OF books FOR VALUES IN ('a')",
            "GRANT REFERENCES, TRUNCATE ON books TO bob",
            "GRANT TRUNCATE ON docs TO bob",
        ],
    );
    let bob = session_as(&db, "bob");
    let refused = |sql: &str| {
        let e = db
            .execute_for_session(bob, sql)
            .expect_err(&format!("bob: {sql}"))
            .to_string();
        assert!(
            e.contains("permission denied") || e.contains("must be owner"),
            "{sql}: {e}"
        );
    };
    refused(
        "CREATE TABLE reviews (id INT PRIMARY KEY, book INT NOT NULL REFERENCES books(id)) \
         PARTITION BY REFERENCE (book)",
    );
    refused("TRUNCATE docs CASCADE");
    assert_eq!(ints(&db, "SELECT count(*) FROM chunks"), vec![2]);
    db.execute("GRANT TRUNCATE ON chunks TO bob").unwrap();
    db.execute("GRANT TRUNCATE ON more TO bob").unwrap();
    db.execute_for_session(bob, "TRUNCATE docs CASCADE").unwrap();
    assert_eq!(ints(&db, "SELECT count(*) FROM chunks"), vec![0]);
}

#[test]
fn a_reference_is_found_by_column_and_keeps_its_name() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE \"Docs\" (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant)) \
             PARTITION BY LIST (tenant)",
            "CREATE TABLE docs_a PARTITION OF \"Docs\" FOR VALUES IN ('a')",
            "CREATE TABLE docs_b PARTITION OF \"Docs\" FOR VALUES IN ('b')",
            "CREATE TABLE chunks (chunk_id INT PRIMARY KEY, doc_id INT NOT NULL REFERENCES \"Docs\"(id)) \
             PARTITION BY REFERENCE (doc_id)",
            "INSERT INTO \"Docs\" VALUES (1, 'a'), (2, 'b')",
            "INSERT INTO chunks VALUES (1, 1), (2, 2)",
        ],
    );
    for sql in [
        "ALTER TABLE chunks DROP CONSTRAINT chunks_doc_id_fkey",
        "ALTER TABLE chunks ALTER CONSTRAINT chunks_doc_id_fkey NOT ENFORCED",
    ] {
        let e = error_of(&db, sql);
        assert!(e.contains("partitioned"), "{sql}: {e}");
    }
    db.execute("TRUNCATE docs_a").unwrap();
    assert_eq!(ints(&db, "SELECT chunk_id FROM chunks"), vec![2]);

    // A second table of the same name.
    run_all(
        &db,
        &[
            "CREATE SCHEMA other",
            "CREATE TABLE other.\"Docs\" (id INT NOT NULL, tenant TEXT NOT NULL, PRIMARY KEY (id, tenant)) \
             PARTITION BY LIST (tenant)",
            "CREATE TABLE other.docs_a PARTITION OF other.\"Docs\" FOR VALUES IN ('a')",
            "CREATE TABLE other.chunks (chunk_id INT PRIMARY KEY, doc_id INT NOT NULL REFERENCES other.\"Docs\"(id)) \
             PARTITION BY REFERENCE (doc_id)",
            "INSERT INTO other.\"Docs\" VALUES (1, 'a')",
            "INSERT INTO other.chunks VALUES (7, 1)",
        ],
    );
    assert_eq!(ints(&db, "SELECT chunk_id FROM other.chunks"), vec![7]);
}

#[test]
fn the_past_is_joined_with_the_past() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    let scn = db.storage.snapshot_manager().current_scn().saturating_sub(1);
    db.execute("UPDATE docs SET tenant = 'c' WHERE id = 1").unwrap();
    // Chunks as they are now, with the documents of then, and the other way round.
    for sql in [
        format!(
            "SELECT c.chunk_id FROM docs AS OF SCN {scn} d JOIN chunks c ON c.doc_id = d.id \
             WHERE d.tenant = 'a' ORDER BY c.chunk_id"
        ),
        format!(
            "SELECT c.chunk_id FROM docs d JOIN chunks AS OF SCN {scn} c ON c.doc_id = d.id \
             WHERE d.tenant = 'c' ORDER BY c.chunk_id"
        ),
    ] {
        let found = ints(&db, &sql);
        assert!(found.starts_with(&[11, 12]), "{sql}: {found:?}");
    }
}

#[test]
fn a_column_of_a_table_that_follows_changes_its_type() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    library(&db);
    run_all(
        &db,
        &[
            "ALTER TABLE chunks ALTER COLUMN body TYPE VARCHAR(40)",
            "ALTER TABLE chunks ALTER COLUMN chunk_id TYPE BIGINT",
            "INSERT INTO chunks VALUES (8000000000, 1, 'large')",
        ],
    );
    check_together(&db, 13);
}

/// The parent may be a partition with partitions, and the statement name the table above.
#[test]
fn rows_follow_inside_a_partition_with_partitions() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run_all(
        &db,
        &[
            "CREATE TABLE docs (id INT NOT NULL, region TEXT NOT NULL, n INT NOT NULL, PRIMARY KEY (id, region, n)) \
             PARTITION BY LIST (region)",
            "CREATE TABLE docs_eu PARTITION OF docs FOR VALUES IN ('eu') PARTITION BY RANGE (n)",
            "CREATE TABLE docs_eu_1 PARTITION OF docs_eu FOR VALUES FROM (0) TO (10)",
            "CREATE TABLE docs_eu_2 PARTITION OF docs_eu FOR VALUES FROM (10) TO (20)",
            "CREATE TABLE docs_us PARTITION OF docs FOR VALUES IN ('us')",
            "CREATE TABLE chunks (chunk_id INT PRIMARY KEY, doc_id INT NOT NULL REFERENCES docs_eu(id)) \
             PARTITION BY REFERENCE (doc_id)",
            "INSERT INTO docs VALUES (1, 'eu', 1), (2, 'eu', 11), (3, 'us', 1)",
            "INSERT INTO chunks VALUES (1, 1), (2, 1), (3, 2)",
        ],
    );
    let together = || {
        for mirror in child_names(&db, "chunks") {
            for id in ints(&db, &format!("SELECT DISTINCT doc_id FROM \"{mirror}\"")) {
                let leaf = ["docs_eu_1", "docs_eu_2"]
                    .into_iter()
                    .find(|leaf| ints(&db, &format!("SELECT count(*) FROM {leaf} WHERE id = {id}")) == vec![1])
                    .unwrap();
                let joined = format!("SELECT count(*) FROM {leaf} d JOIN chunks c ON c.doc_id = d.id");
                let stored = format!("SELECT count(*) FROM \"{mirror}\"");
                assert_eq!(ints(&db, &joined), ints(&db, &stored), "{mirror} and {leaf}");
            }
        }
        let all = "SELECT c.chunk_id FROM docs_eu d JOIN chunks c ON c.doc_id = d.id ORDER BY 1";
        assert_eq!(ints(&db, all), vec![1, 2, 3]);
    };
    together();
    db.execute("UPDATE docs SET n = n + 10 WHERE id = 1").unwrap();
    together();
    db.execute("UPDATE docs SET n = 20 - n").unwrap();
    together();
    let e = error_of(&db, "UPDATE docs SET region = 'us' WHERE id = 1").to_lowercase();
    assert!(e.contains("foreign key"), "{e}");
    together();
}
