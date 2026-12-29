//! v10.12 — a dump restores the whole schema.
//!
//! Before: neither the SQL nor the binary dump carried sequences, SERIAL /
//! IDENTITY columns, ordinary or UNIQUE indexes, expression indexes or views,
//! and a vector index lost its distance metric. After a restore an INSERT
//! without its key failed, a duplicate the unique index used to reject was
//! accepted, the views were gone and `nextval` restarted.
//!
//! Every case runs for BOTH formats: `dump_sql` + `execute_sql_script`, and
//! `dump_full` + `restore_from_dump`.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::cast_possible_truncation
)]

use heliosdb_nano::{EmbeddedDatabase, Value};
use tempfile::TempDir;

#[derive(Clone, Copy, Debug)]
enum Format {
    Sql,
    Binary,
}

const FORMATS: [Format; 2] = [Format::Sql, Format::Binary];

const FIXTURE: &[&str] = &[
    "CREATE SEQUENCE order_no START WITH 100",
    "CREATE TABLE orders (id SERIAL PRIMARY KEY, order_no INT8, customer TEXT, amount NUMERIC(12,2))",
    "CREATE UNIQUE INDEX orders_order_no_uq ON orders (order_no)",
    "CREATE INDEX orders_customer_idx ON orders (customer)",
    "CREATE INDEX orders_lower_customer ON orders ((lower(customer)))",
    "CREATE TABLE events (id BIGINT GENERATED ALWAYS AS IDENTITY PRIMARY KEY, note TEXT)",
    "CREATE TABLE docs (id INT PRIMARY KEY, emb VECTOR(3))",
    "CREATE INDEX docs_emb ON docs USING hnsw (emb vector_cosine_ops)",
    "INSERT INTO orders (order_no, customer, amount) VALUES (nextval('order_no'), 'ann', 12.50)",
    "INSERT INTO orders (order_no, customer, amount) VALUES (nextval('order_no'), 'bob', 7.25)",
    "INSERT INTO orders (order_no, customer, amount) VALUES (nextval('order_no'), 'cid', 99.99)",
    "INSERT INTO events (note) VALUES ('a')",
    "INSERT INTO events (note) VALUES ('b')",
    "INSERT INTO docs VALUES (1, '[1,0,0]'), (2, '[0,1,0]')",
    "CREATE VIEW big_orders AS SELECT id, customer FROM orders WHERE amount > 10",
];

struct Restored {
    db: EmbeddedDatabase,
    _dir: TempDir,
}

fn source() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().expect("source");
    for statement in FIXTURE {
        db.execute(statement)
            .unwrap_or_else(|e| panic!("fixture failed: {statement}\n  {e}"));
    }
    db
}

fn round_trip(format: Format) -> Restored {
    carried(&source(), format)
}

fn carried(src: &EmbeddedDatabase, format: Format) -> Restored {
    let dir = TempDir::new().expect("tempdir");
    let mut db = EmbeddedDatabase::new_in_memory().expect("target");
    match format {
        Format::Sql => {
            let path = dir.path().join("dump.sql");
            src.dump_sql(&path).expect("dump_sql");
            let script = std::fs::read_to_string(&path).expect("read");
            db.execute_sql_script(&script)
                .unwrap_or_else(|e| panic!("sql restore failed: {e}\n----\n{script}"));
        }
        Format::Binary => {
            let path = dir.path().join("dump.heliodump");
            src.dump_full(&path).expect("dump_full");
            db.restore_from_dump(&path).expect("binary restore");
        }
    }
    Restored { db, _dir: dir }
}

fn scalar(db: &EmbeddedDatabase, sql: &str) -> Value {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
    rows.first()
        .and_then(|r| r.values.first().cloned())
        .unwrap_or_else(|| panic!("{sql}: no rows"))
}

fn text(v: &Value) -> String {
    match v {
        Value::String(s) => s.clone(),
        other => format!("{other}"),
    }
}

fn as_i64(v: &Value) -> i64 {
    match v {
        Value::Int2(n) => i64::from(*n),
        Value::Int4(n) => i64::from(*n),
        Value::Int8(n) => *n,
        other => panic!("not an integer: {other:?}"),
    }
}

#[test]
fn unique_index_survives_and_rejects_a_duplicate() {
    for format in FORMATS {
        let r = round_trip(format);
        let err =
            r.db.execute("INSERT INTO orders (order_no, customer) VALUES (101, 'dup')")
                .expect_err("a duplicate order_no must be rejected after restore");
        assert!(
            err.to_string().to_lowercase().contains("unique") || err.to_string().contains("duplicate"),
            "{format:?}: {err}"
        );
        // Through the parameter family as well.
        let err =
            r.db.execute_params(
                "INSERT INTO orders (order_no, customer) VALUES ($1, $2)",
                &[Value::Int8(102), Value::String("dup".into())],
            )
            .expect_err("duplicate through execute_params");
        assert!(!err.to_string().is_empty(), "{format:?}");
    }
}

#[test]
fn ordinary_index_survives() {
    for format in FORMATS {
        let r = round_trip(format);
        let rows =
            r.db.query(
                "SELECT indexname, indexdef FROM pg_indexes WHERE tablename = 'orders'",
                &[],
            )
            .unwrap();
        let defs: Vec<String> = rows.iter().map(|t| text(&t.values[1])).collect();
        let names: Vec<String> = rows.iter().map(|t| text(&t.values[0])).collect();
        assert!(
            names.iter().any(|n| n == "orders_customer_idx"),
            "{format:?}: {names:?}"
        );
        assert!(
            names.iter().any(|n| n == "orders_lower_customer"),
            "{format:?}: expression index missing: {names:?} {defs:?}"
        );
    }
}

#[test]
fn sequence_continues_after_its_last_value() {
    for format in FORMATS {
        let r = round_trip(format);
        let next = as_i64(&scalar(&r.db, "SELECT nextval('order_no')"));
        assert_eq!(next, 103, "{format:?}: nextval must continue after 102");
    }
}

#[test]
fn serial_column_generates_after_restore() {
    for format in FORMATS {
        let r = round_trip(format);
        r.db.execute("INSERT INTO orders (order_no, customer) VALUES (500, 'new')")
            .unwrap_or_else(|e| panic!("{format:?}: insert without id failed: {e}"));
        let id = as_i64(&scalar(&r.db, "SELECT id FROM orders WHERE order_no = 500"));
        assert!(id > 3, "{format:?}: generated id {id} collides with restored rows");
        let count = as_i64(&scalar(&r.db, "SELECT count(*) FROM orders"));
        assert_eq!(count, 4, "{format:?}");
    }
}

#[test]
fn identity_always_column_survives() {
    for format in FORMATS {
        let r = round_trip(format);
        r.db.execute_params("INSERT INTO events (note) VALUES ($1)", &[Value::String("c".into())])
            .unwrap_or_else(|e| panic!("{format:?}: insert without identity failed: {e}"));
        let id = as_i64(&scalar(&r.db, "SELECT id FROM events WHERE note = 'c'"));
        assert!(id > 2, "{format:?}: identity restarted at {id}");
    }
}

#[test]
fn columns_with_a_sequence_of_their_own_go_on_numbering() {
    let src = EmbeddedDatabase::new_in_memory().expect("source");
    for statement in [
        "CREATE TABLE lines (a INT, b SERIAL, v TEXT, PRIMARY KEY (a, b))",
        "CREATE TABLE notes (k TEXT PRIMARY KEY, n INT GENERATED ALWAYS AS IDENTITY (START WITH 10 INCREMENT BY 5))",
        "INSERT INTO lines (a, v) VALUES (1, 'x'), (1, 'y')",
        "INSERT INTO notes (k) VALUES ('a'), ('b')",
    ] {
        src.execute(statement).unwrap_or_else(|e| panic!("{statement}: {e}"));
    }
    for format in FORMATS {
        let r = carried(&src, format);
        r.db.execute("INSERT INTO lines (a, v) VALUES (1, 'z')")
            .unwrap_or_else(|e| panic!("{format:?}: {e}"));
        r.db.execute("INSERT INTO notes (k) VALUES ('c')")
            .unwrap_or_else(|e| panic!("{format:?}: {e}"));
        assert_eq!(
            as_i64(&scalar(&r.db, "SELECT b FROM lines WHERE v = 'z'")),
            3,
            "{format:?}"
        );
        assert_eq!(as_i64(&scalar(&r.db, "SELECT min(n) FROM notes")), 10, "{format:?}");
        assert_eq!(
            as_i64(&scalar(&r.db, "SELECT n FROM notes WHERE k = 'c'")),
            20,
            "{format:?}"
        );
        let err =
            r.db.execute("INSERT INTO notes (k, n) VALUES ('d', 1)")
                .expect_err("the column is still GENERATED ALWAYS");
        assert!(err.to_string().contains("non-DEFAULT value"), "{format:?}: {err}");
        // The sequence is still the column's: it goes with the table.
        r.db.execute("DROP TABLE lines").unwrap();
        let left = scalar(
            &r.db,
            "SELECT count(*) FROM pg_sequences WHERE sequencename = 'lines_b_seq'",
        );
        assert_eq!(as_i64(&left), 0, "{format:?}");
    }
}

/// What 5.5.0 wrote: `SERIAL` without a sequence, NULL in the rows it did not number,
/// and the same numbers in two partitions.
const DUMP_OF_5_5_0: &str = r#"-- HeliosDB Nano Database Dump
-- Generated: 2026-12-24 20:26:36
-- Database: heliosdb-nano
-- Format: heliosdb-nano sql v2
-- Restore with EmbeddedDatabase::execute_sql_script, into an EMPTY database.

-- Table: evp
CREATE TABLE IF NOT EXISTS "evp" ("id" BIGSERIAL, "k" INT4 NOT NULL, "note" TEXT, PRIMARY KEY ("id", "k")) PARTITION BY RANGE ("k");
-- Table: evp1
CREATE TABLE IF NOT EXISTS "evp1" ("id" INT8, "k" INT4 NOT NULL, "note" TEXT, PRIMARY KEY ("id", "k"));
-- Table: evp2
CREATE TABLE IF NOT EXISTS "evp2" ("id" INT8, "k" INT4 NOT NULL, "note" TEXT, PRIMARY KEY ("id", "k"));
-- Table: s2
CREATE TABLE IF NOT EXISTS "s2" ("k" TEXT PRIMARY KEY, "seq" SERIAL);

-- Partitions
ALTER TABLE "evp" ATTACH PARTITION "evp1" FOR VALUES FROM (0) TO (10);
ALTER TABLE "evp" ATTACH PARTITION "evp2" FOR VALUES FROM (10) TO (20);

-- Data: evp1
INSERT INTO "evp1" ("id", "k", "note") VALUES (1, 1, 'a'), (2, 2, 'b');

-- Data: evp2
INSERT INTO "evp2" ("id", "k", "note") VALUES (1, 11, 'c');

-- Data: s2
INSERT INTO "s2" ("k", "seq") VALUES ('a', NULL), ('b', 41);
"#;

#[test]
fn a_dump_of_an_earlier_version_gets_its_sequences() {
    let db = EmbeddedDatabase::new_in_memory().expect("target");
    db.execute_sql_script(DUMP_OF_5_5_0).expect("the old dump restores");
    // The rows are what they were.
    assert_eq!(as_i64(&scalar(&db, "SELECT count(*) FROM s2 WHERE seq IS NULL")), 1);
    assert_eq!(as_i64(&scalar(&db, "SELECT count(*) FROM evp WHERE id = 1")), 2);
    db.execute("INSERT INTO s2 (k) VALUES ('c')").unwrap();
    assert_eq!(as_i64(&scalar(&db, "SELECT seq FROM s2 WHERE k = 'c'")), 42);
    db.execute("INSERT INTO evp (k, note) VALUES (3, 'd'), (13, 'e')")
        .unwrap();
    assert_eq!(as_i64(&scalar(&db, "SELECT id FROM evp WHERE note = 'd'")), 3);
    assert_eq!(as_i64(&scalar(&db, "SELECT id FROM evp WHERE note = 'e'")), 4);
}

/// 5.5.0 took an identity column of any type and wrote it into its dumps. It loads, as
/// the plain column it always was.
#[test]
fn a_dump_with_an_identity_column_that_is_no_integer_restores() {
    let db = EmbeddedDatabase::new_in_memory().expect("target");
    let header = DUMP_OF_5_5_0.split("-- Table: evp").next().unwrap_or_default();
    db.execute_sql_script(&format!(
        "{header}CREATE TABLE IF NOT EXISTS \"p\" (\"k\" TEXT PRIMARY KEY, \"n\" NUMERIC GENERATED BY DEFAULT AS IDENTITY);\n\
         INSERT INTO \"p\" (\"k\", \"n\") VALUES ('a', NULL), ('b', 1.5);\n"
    ))
    .expect("the old dump restores");
    db.execute("INSERT INTO p (k) VALUES ('c')").unwrap();
    assert_eq!(as_i64(&scalar(&db, "SELECT count(*) FROM p WHERE n IS NULL")), 2);
}

/// A table of an earlier version whose sequence was not used yet: a dump knows its place.
#[test]
fn a_dump_knows_the_place_of_a_sequence_not_used_yet() {
    let dir = TempDir::new().expect("tempdir");
    {
        let db = EmbeddedDatabase::new(dir.path()).expect("source");
        db.execute("CREATE TABLE legacy (v TEXT, n INT)").unwrap();
        db.execute("INSERT INTO legacy (v, n) VALUES ('a', NULL), ('b', 41)")
            .unwrap();
        db.storage
            .catalog()
            .register_identity_columns("legacy", &["n".to_string()])
            .unwrap();
    }
    let src = EmbeddedDatabase::new(dir.path()).expect("source");
    for format in FORMATS {
        let r = carried(&src, format);
        r.db.execute("INSERT INTO legacy (v) VALUES ('c')")
            .unwrap_or_else(|e| panic!("{format:?}: {e}"));
        assert_eq!(
            as_i64(&scalar(&r.db, "SELECT n FROM legacy WHERE v = 'c'")),
            42,
            "{format:?}"
        );
    }
}

#[test]
fn view_survives_and_returns_rows() {
    for format in FORMATS {
        let r = round_trip(format);
        let n = as_i64(&scalar(&r.db, "SELECT count(*) FROM big_orders"));
        assert_eq!(n, 2, "{format:?}");
    }
}

#[test]
fn hnsw_metric_survives() {
    for format in FORMATS {
        let r = round_trip(format);
        let def = scalar(&r.db, "SELECT indexdef FROM pg_indexes WHERE indexname = 'docs_emb'");
        assert!(format!("{def}").contains("vector_cosine_ops"), "{format:?}: {def}");
    }
}

#[test]
fn sql_dump_lists_objects_in_postgres_spelling() {
    let src = source();
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("d.sql");
    src.dump_sql(&path).unwrap();
    let script = std::fs::read_to_string(&path).unwrap();
    assert!(
        script.contains("CREATE SEQUENCE IF NOT EXISTS \"order_no\""),
        "{script}"
    );
    assert!(script.contains("SELECT setval('order_no', 102, true);"), "{script}");
    assert!(script.contains("\"id\" SERIAL PRIMARY KEY"), "{script}");
    assert!(
        script.contains("\"id\" INT8 GENERATED ALWAYS AS IDENTITY PRIMARY KEY"),
        "{script}"
    );
    assert!(
        script.contains("INSERT INTO \"events\" (\"id\", \"note\") OVERRIDING SYSTEM VALUE VALUES"),
        "{script}"
    );
    assert!(
        script.contains("CREATE UNIQUE INDEX \"orders_order_no_uq\""),
        "{script}"
    );
    assert!(script.contains("CREATE VIEW \"big_orders\" AS SELECT"), "{script}");
    // Views come last, after the indexes, which come after the data.
    let insert = script.find("INSERT INTO \"orders\"").unwrap();
    let index = script.find("CREATE UNIQUE INDEX").unwrap();
    let view = script.find("CREATE VIEW").unwrap();
    assert!(insert < index && index < view, "{script}");
}

#[test]
fn dump_from_previous_format_still_restores() {
    use heliosdb_nano::storage::dump::DumpMetadata;
    // A v2 file has no SCHM/OBJS/MANI sections: same TABL layout + ENDD + CRC32 header.
    let src = EmbeddedDatabase::new_in_memory().unwrap();
    src.execute("CREATE TABLE t (id INT PRIMARY KEY, v TEXT)").unwrap();
    src.execute("INSERT INTO t VALUES (1, 'a'), (2, 'b')").unwrap();
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("v2.heliodump");
    src.dump_full(&path).unwrap();
    let mut bytes = std::fs::read(&path).unwrap();
    assert_eq!(u32::from_le_bytes([bytes[8], bytes[9], bytes[10], bytes[11]]), 4);
    let hdr_len = u32::from_le_bytes([bytes[12], bytes[13], bytes[14], bytes[15]]) as usize;
    let mut meta: DumpMetadata = serde_json::from_slice(&bytes[16..16 + hdr_len]).unwrap();
    // Strip v4-only OBJS/MANI trailer sections so this is a genuine v2 TABL + ENDD file.
    let body_start = 12 + 8192;
    let cut = bytes[body_start..]
        .windows(4)
        .position(|w| w == b"OBJS" || w == b"MANI")
        .map(|rel| body_start + rel)
        .unwrap_or(bytes.len() - 4);
    bytes.truncate(cut);
    bytes.extend_from_slice(b"ENDD");
    bytes[8..12].copy_from_slice(&2u32.to_le_bytes());
    bytes[12..12 + 8192].fill(0);
    meta.compressed_size = bytes.len() as u64;
    meta.checksum = format!("{:08x}", crc32fast::hash(&bytes));
    let hdr_json = serde_json::to_vec(&meta).unwrap();
    bytes[12..16].copy_from_slice(&(hdr_json.len() as u32).to_le_bytes());
    bytes[16..16 + hdr_json.len()].copy_from_slice(&hdr_json);
    std::fs::write(&path, &bytes).unwrap();

    let mut db = EmbeddedDatabase::new_in_memory().unwrap();
    db.restore_from_dump(&path).expect("v2 dump restores");
    assert_eq!(as_i64(&scalar(&db, "SELECT count(*) FROM t")), 2);
}

#[test]
fn a_dump_of_a_unique_violation_is_refused_on_restore() {
    // Restore runs CREATE UNIQUE INDEX through the normal path, which
    // validates the restored rows: hand-edit a SQL dump so the data violates
    // its own unique index and the load must fail on that statement.
    let src = source();
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("d.sql");
    src.dump_sql(&path).unwrap();
    let script = std::fs::read_to_string(&path).unwrap().replace("101", "100");
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let err = db
        .execute_sql_script(&script)
        .expect_err("duplicate rows under a unique index");
    assert!(
        err.to_string().contains("orders_order_no_uq") || err.to_string().to_lowercase().contains("unique"),
        "{err}"
    );
}

// ---------------------------------------------------------------------------
// Partitions: what a partition has from the table above it stays tied to it.
// ---------------------------------------------------------------------------

fn run(db: &EmbeddedDatabase, statements: &[&str]) {
    for sql in statements {
        db.execute(sql).unwrap_or_else(|e| panic!("{sql}: {e}"));
    }
}

fn column(db: &EmbeddedDatabase, sql: &str) -> Vec<String> {
    db.query(sql, &[])
        .unwrap_or_else(|e| panic!("{sql}: {e}"))
        .iter()
        .map(|r| text(&r.values[0]))
        .collect()
}

/// `h` with partitions at two levels, an index, a trigger and a foreign key from it; one
/// copy of the index has another name, and `h0` has an index of its own.
const FAMILY: &[&str] = &[
    "CREATE TABLE h (id INT PRIMARY KEY, k TEXT) PARTITION BY RANGE (id)",
    "CREATE TABLE h0 PARTITION OF h FOR VALUES FROM (0) TO (10)",
    "CREATE TABLE h1 PARTITION OF h FOR VALUES FROM (10) TO (20) PARTITION BY RANGE (id)",
    "CREATE TABLE h1a PARTITION OF h1 FOR VALUES FROM (10) TO (20)",
    "INSERT INTO h VALUES (1, 'a'), (11, 'b')",
    "CREATE INDEX hk ON h (k)",
    "CREATE UNIQUE INDEX hu ON h (id)",
    "CREATE INDEX a_h0_own ON h0 (k, id)",
    "ALTER INDEX h0_hk RENAME TO other_name",
    "CREATE TABLE lk (id INT PRIMARY KEY, hid INT, CONSTRAINT lkf FOREIGN KEY (hid) REFERENCES h(id)) \
     PARTITION BY RANGE (id)",
    "CREATE TABLE lk1 PARTITION OF lk FOR VALUES FROM (0) TO (100)",
    "CREATE FUNCTION tf() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN NEW.k := 'trg'; RETURN NEW; END $$",
    "CREATE TRIGGER ht BEFORE INSERT ON h FOR EACH ROW EXECUTE FUNCTION tf()",
];

fn family() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(&db, FAMILY);
    db
}

const INHERITS: &str = "SELECT count(*) FROM pg_inherits";

/// The copies in `db`, which holds `FAMILY`, cannot go alone and go with what they copy.
/// `renamed` is the name of the index of `h0`.
fn copies_are_tied(db: &EmbeddedDatabase, renamed: &str, how: &str) {
    assert_eq!(column(db, INHERITS), column(&family(), INHERITS), "{how}");
    for alone in [
        format!("DROP INDEX {renamed}"),
        "DROP INDEX h1a_h1_hk".to_string(),
        "DROP INDEX h0_hu".to_string(),
        "DROP TRIGGER ht ON h0".to_string(),
        "DROP TRIGGER ht ON h1a".to_string(),
        "ALTER TABLE lk1 DROP CONSTRAINT lkf".to_string(),
    ] {
        assert!(db.execute(&alone).is_err(), "{how}: `{alone}` was accepted");
    }
    run(db, &["INSERT INTO h VALUES (3, 'q')"]);
    assert!(db.execute("INSERT INTO lk VALUES (1, 99)").is_err(), "{how}");
    run(
        db,
        &[
            "ALTER TABLE lk ALTER CONSTRAINT lkf NOT ENFORCED",
            "INSERT INTO lk VALUES (1, 99)",
            "DELETE FROM lk",
            "ALTER TABLE lk ALTER CONSTRAINT lkf ENFORCED",
            "ALTER TABLE lk DROP CONSTRAINT lkf",
            "INSERT INTO lk VALUES (2, 99)",
            "DROP TRIGGER ht ON h",
            "INSERT INTO h VALUES (4, 'q'), (14, 'q')",
            "DROP INDEX hk",
            "DROP INDEX a_h0_own",
        ],
    );
    assert_eq!(
        column(db, "SELECT k FROM h ORDER BY id"),
        ["a", "trg", "q", "b", "q"],
        "{how}"
    );
    let indexes =
        "SELECT relname FROM pg_class WHERE relkind = 'i' AND relname LIKE '%\\_hk' OR relname = 'other_name'";
    assert_eq!(column(db, indexes), Vec::<String>::new(), "{how}");
}

/// `path` without what a build before the links wrote no part of: the records after the
/// partitions, and the digests over them.
fn as_an_older_build_wrote_it(path: &std::path::Path) {
    use heliosdb_nano::storage::dump::{DumpMetadata, PartitionDump};
    let mut bytes = std::fs::read(path).unwrap();
    let len_at = |at: usize| u32::from_le_bytes(bytes[at..at + 4].try_into().unwrap()) as usize;
    let part = (0..bytes.len() - 8)
        .rev()
        .find(|at| {
            &bytes[*at..at + 4] == b"PART"
                && bytes
                    .get(at + 8 + len_at(at + 4)..at + 12 + len_at(at + 4))
                    .is_some_and(|next| [&b"OBJS"[..], &b"MANI"[..]].contains(&next))
        })
        .expect("a PART section");
    let end = part + 8 + len_at(part + 4);
    let partitions: Vec<PartitionDump> = bincode::deserialize(&bytes[part + 8..end]).unwrap();
    let only_partitions = bincode::serialize(&partitions).unwrap();
    assert!(only_partitions.len() < end - part - 8, "nothing was there to leave out");
    let mut out = bytes[..part + 4].to_vec();
    out.extend_from_slice(&(only_partitions.len() as u32).to_le_bytes());
    out.extend_from_slice(&only_partitions);
    let mut at = end;
    while &bytes[at..at + 4] != b"MANI" {
        let next = at + 8 + len_at(at + 4);
        out.extend_from_slice(&bytes[at..next]);
        at = next;
    }
    out.extend_from_slice(b"ENDD");
    let header = len_at(12);
    let mut meta: DumpMetadata = serde_json::from_slice(&bytes[16..16 + header]).unwrap();
    // The last format without the digests.
    out[8..12].copy_from_slice(&3u32.to_le_bytes());
    out[12..12 + 8192].fill(0);
    meta.compressed_size = out.len() as u64;
    meta.checksum = format!("{:08x}", crc32fast::hash(&out));
    let header = serde_json::to_vec(&meta).unwrap();
    out[12..16].copy_from_slice(&(header.len() as u32).to_le_bytes());
    out[16..16 + header.len()].copy_from_slice(&header);
    bytes = out;
    std::fs::write(path, &bytes).unwrap();
}

#[test]
fn a_binary_dump_keeps_the_copies_in_partitions_tied() {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("family.heliodump");
    let src = family();
    src.dump_full(&path).unwrap();
    let mut db = EmbeddedDatabase::new_in_memory().unwrap();
    db.restore_from_dump(&path).unwrap();
    copies_are_tied(&db, "other_name", "a new dump");
    copies_are_tied(&src, "other_name", "the source");

    as_an_older_build_wrote_it(&path);
    let mut db = EmbeddedDatabase::new_in_memory().unwrap();
    db.restore_from_dump(&path).unwrap();
    copies_are_tied(&db, "other_name", "a dump of an older build");
}

#[test]
fn a_restore_ties_only_what_is_there() {
    use heliosdb_nano::storage::{RestoreExisting, RestoreOptions};
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("family.heliodump");
    family().dump_full(&path).unwrap();

    // The partition alone: all it has is its own.
    let mut db = EmbeddedDatabase::new_in_memory().unwrap();
    db.restore_tables(&path, vec!["h0"]).unwrap();
    assert_eq!(column(&db, INHERITS), ["0"]);
    run(&db, &["DROP INDEX other_name", "DROP INDEX h0_hu"]);

    // With its table, but the triggers are not part of a restore of some tables.
    let mut db = EmbeddedDatabase::new_in_memory().unwrap();
    db.restore_tables(&path, vec!["h", "h0"]).unwrap();
    assert!(db.execute("DROP INDEX other_name").is_err());
    run(
        &db,
        &[
            "CREATE FUNCTION tf() RETURNS TRIGGER LANGUAGE plpgsql AS $$ BEGIN RETURN NEW; END $$",
            "CREATE TRIGGER ht BEFORE INSERT ON h0 FOR EACH ROW EXECUTE FUNCTION tf()",
            "DROP TRIGGER ht ON h0",
            "DROP INDEX hk",
        ],
    );
    assert!(db.execute("DROP INDEX other_name").is_err(), "it went with hk");

    // The target's own table stays, and has another index of that name.
    let mut db = EmbeddedDatabase::new_in_memory().unwrap();
    run(
        &db,
        &[
            "CREATE TABLE h (id INT PRIMARY KEY, k TEXT) PARTITION BY RANGE (id)",
            "CREATE INDEX hk ON h (id)",
        ],
    );
    let manager = db.dump_manager.clone();
    let options = RestoreOptions {
        input_path: path.clone(),
        tables: Some(vec!["h".to_string(), "h0".to_string()]),
        existing: RestoreExisting::IfNotExists,
        ..RestoreOptions::default()
    };
    manager.restore(&options, &mut db).unwrap();
    assert_eq!(column(&db, "SELECT k FROM h"), ["a"]);
    run(&db, &["DROP INDEX other_name", "DROP INDEX h0_hu"]);

    // Over the tables of the dump themselves.
    let mut db = family();
    let manager = db.dump_manager.clone();
    let options = RestoreOptions {
        input_path: path,
        existing: RestoreExisting::Clean,
        ..RestoreOptions::default()
    };
    manager.restore(&options, &mut db).unwrap();
    copies_are_tied(&db, "other_name", "--clean");
}

fn sql_dump(db: &EmbeddedDatabase, dialect: heliosdb_nano::storage::DumpSqlDialect) -> String {
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("d.sql");
    let mut options = heliosdb_nano::storage::DumpOptions {
        output_path: path.clone(),
        format: heliosdb_nano::storage::DumpOutputFormat::Sql,
        ..heliosdb_nano::storage::DumpOptions::default()
    };
    options.sql.dialect = dialect;
    db.dump_manager.dump(&options, db).unwrap();
    std::fs::read_to_string(&path).unwrap()
}

fn loaded(script: &str) -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute_sql_script(script)
        .unwrap_or_else(|e| panic!("{e}\n----\n{script}"));
    db
}

#[test]
fn a_sql_dump_leaves_out_the_copies_in_partitions() {
    use heliosdb_nano::storage::DumpSqlDialect::{Nano, Postgres};
    let src = family();
    for dialect in [Nano, Postgres] {
        let script = sql_dump(&src, dialect);
        for (once, times) in [
            ("CREATE TRIGGER ht ", 1),
            ("ADD CONSTRAINT lkf ", 1),
            ("INDEX \"hk\" ", 1),
            ("_hk\" ON", 0),
            ("_hu\" ON", 0),
            ("INDEX \"other_name\"", 0),
            ("INDEX \"a_h0_own\"", 1),
            ("-- NOT CARRIED: the names of ", 1),
        ] {
            assert_eq!(script.matches(once).count(), times, "{dialect:?} {once}\n{script}");
        }
    }
    copies_are_tied(&loaded(&sql_dump(&src, Nano)), "h0_hk", "a dump in SQL");
}

/// Copies that are not like what they copy: a trigger that is off in one partition only, a
/// foreign key of another name, and one whose name a partition's own foreign key has.
#[test]
fn a_sql_dump_loads_whatever_the_copies_are_called() {
    let src = family();
    run(
        &src,
        &[
            "ALTER TABLE h0 DISABLE TRIGGER ht",
            "CREATE TABLE plain (id INT PRIMARY KEY)",
            "CREATE TABLE lk2 (id INT PRIMARY KEY, hid INT, CONSTRAINT lkf FOREIGN KEY (hid) REFERENCES plain(id))",
            "CREATE TABLE lk3 (id INT PRIMARY KEY, hid INT, CONSTRAINT mine FOREIGN KEY (hid) REFERENCES h(id))",
            "ALTER TABLE lk ATTACH PARTITION lk2 FOR VALUES FROM (100) TO (200)",
            "ALTER TABLE lk ATTACH PARTITION lk3 FOR VALUES FROM (200) TO (300)",
            "INSERT INTO plain VALUES (1), (2)",
            "COMMENT ON INDEX other_name IS 'of a copy'",
            "COMMENT ON CONSTRAINT mine ON lk3 IS 'of a copy'",
        ],
    );
    let script = sql_dump(&src, heliosdb_nano::storage::DumpSqlDialect::Nano);
    let db = loaded(&script);
    run(&db, &["INSERT INTO h0 VALUES (3, 'q')", "INSERT INTO h VALUES (12, 'q')"]);
    assert_eq!(
        column(&db, "SELECT k FROM h WHERE k <> 'a' ORDER BY id"),
        ["q", "b", "trg"]
    );
    // Both keys of lk2 hold: 1 is in both tables, 2 only in the partition's own.
    run(&db, &["INSERT INTO lk VALUES (101, 1), (201, 3)"]);
    for orphan in ["(102, 2)", "(103, 3)", "(202, 2)"] {
        let sql = format!("INSERT INTO lk VALUES {orphan}");
        assert!(db.execute(&sql).is_err(), "{sql}\n{script}");
    }
    let header: Vec<&str> = script.lines().filter(|l| l.starts_with("-- NOT CARRIED: ")).collect();
    for lost in [
        "other_name on h0, now h0_hk",
        "mine on lk3, now lkf",
        "COMMENT ON INDEX",
        "COMMENT ON CONSTRAINT",
    ] {
        assert!(header.iter().any(|l| l.contains(lost)), "{lost}: {header:#?}");
    }
}

/// The foreign keys come after the unique indexes they may refer to.
#[test]
fn a_foreign_key_to_a_unique_index_loads() {
    let src = EmbeddedDatabase::new_in_memory().unwrap();
    run(
        &src,
        &[
            "CREATE TABLE u (a INT)",
            "CREATE UNIQUE INDEX ua ON u (a)",
            "CREATE TABLE r (x INT, CONSTRAINT r_u FOREIGN KEY (x) REFERENCES u(a))",
            "INSERT INTO u VALUES (1)",
            "INSERT INTO r VALUES (1)",
        ],
    );
    let db = loaded(&sql_dump(&src, heliosdb_nano::storage::DumpSqlDialect::Nano));
    assert!(db.execute("INSERT INTO r VALUES (2)").is_err());
}

// ---------------------------------------------------------------------------
// Rules, owners and grants.
// ---------------------------------------------------------------------------

fn ruled() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    run(
        &db,
        &[
            "CREATE TABLE kept (a INT, b TEXT)",
            "CREATE TABLE copy_of (a INT, b TEXT)",
            "CREATE RULE no_delete AS ON DELETE TO kept DO INSTEAD NOTHING",
            "CREATE RULE also AS ON INSERT TO kept WHERE NEW.a > 5 DO ALSO INSERT INTO copy_of VALUES (NEW.a, 'x;y')",
            "CREATE RULE is_off AS ON UPDATE TO kept DO INSTEAD NOTHING",
            "ALTER TABLE kept DISABLE RULE is_off",
            "INSERT INTO kept VALUES (1, 'a')",
            "CREATE ROLE app",
            "ALTER TABLE kept OWNER TO app",
            "GRANT SELECT, INSERT ON copy_of TO app",
            "GRANT UPDATE (b) ON copy_of TO app",
        ],
    );
    db
}

#[test]
fn rules_survive() {
    let check = |db: &EmbeddedDatabase, how: &str| {
        run(
            db,
            &[
                "DELETE FROM kept",
                "UPDATE kept SET b = 'new'",
                "INSERT INTO kept VALUES (4, 'n'), (6, 'y')",
            ],
        );
        assert_eq!(column(db, "SELECT b FROM kept ORDER BY a"), ["new", "n", "y"], "{how}");
        assert_eq!(column(db, "SELECT b FROM copy_of WHERE a = 6"), ["x;y"], "{how}");
    };
    let src = ruled();
    check(
        &loaded(&sql_dump(&src, heliosdb_nano::storage::DumpSqlDialect::Nano)),
        "sql",
    );
    let dir = TempDir::new().unwrap();
    let path = dir.path().join("ruled.heliodump");
    src.dump_full(&path).unwrap();
    let mut db = EmbeddedDatabase::new_in_memory().unwrap();
    db.restore_from_dump(&path).unwrap();
    check(&db, "binary");
}

#[test]
fn what_a_dump_leaves_out_of_rules_owners_and_grants_is_named() {
    use heliosdb_nano::storage::{DumpSqlDialect, RestoreOptions};
    let src = ruled();
    let named = |script: &str| -> String {
        script
            .lines()
            .filter(|l| l.starts_with("-- NOT CARRIED: "))
            .collect::<Vec<_>>()
            .join("\n")
    };
    let access = [
        "role app",
        "ALTER TABLE kept OWNER TO app",
        "GRANT INSERT, SELECT ON TABLE copy_of TO app",
        "GRANT UPDATE (b) ON copy_of TO app",
    ];
    let nano = named(&sql_dump(&src, DumpSqlDialect::Nano));
    let postgres = sql_dump(&src, DumpSqlDialect::Postgres);
    assert!(!postgres.contains("\nCREATE RULE"), "{postgres}");
    for line in access {
        assert!(nano.contains(line), "{line}\n{nano}");
        assert!(named(&postgres).contains(line), "{line}\n{postgres}");
    }
    assert!(!nano.contains("CREATE RULE"), "{nano}");
    assert_eq!(named(&postgres).matches("CREATE RULE").count(), 3, "{postgres}");

    // Some of the tables only: dumped, or restored from a dump of all.
    let dir = TempDir::new().unwrap();
    let (part, all) = (dir.path().join("part.heliodump"), dir.path().join("all.heliodump"));
    src.dump_tables(&part, vec!["kept"]).unwrap();
    src.dump_full(&all).unwrap();
    for (path, tables) in [(part, None), (all, Some(vec!["kept".to_string()]))] {
        let mut db = EmbeddedDatabase::new_in_memory().unwrap();
        let manager = db.dump_manager.clone();
        let options = RestoreOptions {
            input_path: path,
            tables,
            ..RestoreOptions::default()
        };
        let notes = manager
            .restore(&options, &mut db)
            .unwrap()
            .validation_warnings
            .join("\n");
        assert!(notes.contains("rules") && notes.contains("owners"), "{notes}");
    }
}
