//! Backup: the dump reads one snapshot, a damaged dump is refused before
//! anything is written, and `restore_tables` restores exactly the named tables.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::storage::dump::{
    CompressionType, DatabaseInterface, DumpManager, DumpSnapshot, IndexMetadata, SchemaObjects,
};
use heliosdb_nano::{EmbeddedDatabase, Result, Schema, Tuple};
use std::path::Path;
use std::sync::atomic::{AtomicBool, Ordering};
use tempfile::TempDir;

fn count(db: &EmbeddedDatabase, sql: &str) -> String {
    let rows = db.query(sql, &[]).unwrap();
    format!("{:?}", rows[0].values[0])
}

fn none_restored(db: &EmbeddedDatabase) -> bool {
    ["a", "b", "c"]
        .iter()
        .all(|t| db.query(&format!("SELECT * FROM {t}"), &[]).is_err())
}

fn three_tables(dir: &Path) -> (EmbeddedDatabase, std::path::PathBuf) {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for t in ["a", "b", "c"] {
        db.execute(&format!("CREATE TABLE {t} (id INT PRIMARY KEY, v INT)"))
            .unwrap();
        db.execute(&format!("INSERT INTO {t} VALUES (1, 100), (2, 200)"))
            .unwrap();
    }
    let path = dir.join("three.heliodump");
    db.dump_full(&path).unwrap();
    (db, path)
}

#[test]
fn restore_tables_restores_exactly_the_named_tables() {
    let dir = TempDir::new().unwrap();
    let (_src, path) = three_tables(dir.path());

    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    target.restore_tables(&path, vec!["a", "c"]).unwrap();
    assert_eq!(
        count(&target, "SELECT SUM(v) FROM a"),
        count(&target, "SELECT SUM(v) FROM c")
    );
    assert!(
        target.query("SELECT * FROM b", &[]).is_err(),
        "b was not named and must not be restored"
    );
}

#[test]
fn restore_tables_refuses_a_name_the_dump_does_not_hold() {
    let dir = TempDir::new().unwrap();
    let (_src, path) = three_tables(dir.path());

    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    let err = target.restore_tables(&path, vec!["a", "nope"]).unwrap_err().to_string();
    assert!(err.contains("not in the dump") && err.contains("nope"), "{err}");
    // Refused before anything was written.
    assert!(target.query("SELECT * FROM a", &[]).is_err());
}

#[test]
fn verify_reports_the_tables_of_a_good_dump() {
    let dir = TempDir::new().unwrap();
    let (src, path) = three_tables(dir.path());
    let mut tables = src.verify_dump(&path).unwrap();
    tables.sort();
    assert_eq!(tables, vec!["a", "b", "c"]);
}

#[test]
fn verify_accepts_the_version_1_fixture() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let v1 = Path::new(env!("CARGO_MANIFEST_DIR")).join("tests/fixtures/dump_v1_users.hdmp");
    assert_eq!(db.verify_dump(&v1).unwrap(), vec!["users"]);
}

#[test]
fn a_truncated_dump_is_refused_before_anything_is_written() {
    let dir = TempDir::new().unwrap();
    let (src, path) = three_tables(dir.path());
    let bytes = std::fs::read(&path).unwrap();
    std::fs::write(&path, &bytes[..bytes.len() - 20]).unwrap();

    let err = src.verify_dump(&path).unwrap_err().to_string();
    assert!(err.contains("truncated"), "{err}");

    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    let err = target.restore_from_dump(&path).unwrap_err().to_string();
    assert!(err.contains("truncated"), "{err}");
    assert!(none_restored(&target), "nothing may be restored from a damaged file");
}

#[test]
fn an_altered_byte_is_refused_with_the_checksum_named() {
    let dir = TempDir::new().unwrap();
    let (_src, path) = three_tables(dir.path());
    let mut bytes = std::fs::read(&path).unwrap();
    let at = bytes.len() - 12; // inside the last table's row data
    bytes[at] ^= 0x5a;
    std::fs::write(&path, &bytes).unwrap();

    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    let err = target.restore_from_dump(&path).unwrap_err().to_string();
    assert!(err.contains("CRC32 checksum mismatch"), "{err}");
    assert!(none_restored(&target), "nothing may be restored from a damaged file");
}

#[test]
fn a_section_length_running_past_the_end_names_the_section() {
    let dir = TempDir::new().unwrap();
    let (_src, path) = three_tables(dir.path());
    // Header-less copy (as an incremental dump is): the walk alone must find it.
    let mut bytes = std::fs::read(&path).unwrap();
    for b in &mut bytes[12..12 + 8192] {
        *b = 0;
    }
    let len = bytes.len();
    bytes.truncate(len - 30);
    std::fs::write(&path, &bytes).unwrap();
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let err = db.verify_dump(&path).unwrap_err().to_string();
    assert!(
        err.contains("table section '") || err.contains("schema objects section") || err.contains("manifest section"),
        "{err}"
    );
    // Also truncate before `MANI`/`OBJS` so a truncated `TABL` section is verified by name.
    bytes.truncate(8350);
    std::fs::write(&path, &bytes).unwrap();
    let err_tbl = db.verify_dump(&path).unwrap_err().to_string();
    assert!(err_tbl.contains("table section '"), "{err_tbl}");
}

/// Delegates to the database, but commits an UPDATE to every table the first
/// time any table is scanned: after the dump opened its snapshot.
struct WritesDuringDump<'a> {
    db: &'a EmbeddedDatabase,
    fired: AtomicBool,
}

impl DatabaseInterface for WritesDuringDump<'_> {
    fn list_tables(&self) -> Result<Vec<String>> {
        DatabaseInterface::list_tables(self.db)
    }
    fn get_table_schema(&self, table: &str) -> Result<Schema> {
        DatabaseInterface::get_table_schema(self.db, table)
    }
    fn scan_table(&self, table: &str) -> Result<Vec<Tuple>> {
        DatabaseInterface::scan_table(self.db, table)
    }
    fn get_table_indexes(&self, table: &str) -> Result<Vec<IndexMetadata>> {
        DatabaseInterface::get_table_indexes(self.db, table)
    }
    fn get_table_constraints(&self, table: &str) -> Result<heliosdb_nano::sql::TableConstraints> {
        DatabaseInterface::get_table_constraints(self.db, table)
    }
    fn get_schema_objects(&self) -> Result<SchemaObjects> {
        DatabaseInterface::get_schema_objects(self.db)
    }
    fn open_dump_snapshot(&self) -> Result<Option<DumpSnapshot>> {
        DatabaseInterface::open_dump_snapshot(self.db)
    }
    fn scan_table_at_dump_snapshot(&self, table: &str, snapshot: Option<&DumpSnapshot>) -> Result<Vec<Tuple>> {
        if !self.fired.swap(true, Ordering::SeqCst) {
            for t in ["a", "b", "c"] {
                self.db.execute(&format!("UPDATE {t} SET v = 999"))?;
                self.db.execute(&format!("INSERT INTO {t} VALUES (3, 300)"))?;
            }
        }
        DatabaseInterface::scan_table_at_dump_snapshot(self.db, table, snapshot)
    }
}

#[test]
fn every_table_of_a_dump_is_read_at_one_snapshot() {
    let dir = TempDir::new().unwrap();
    let (src, _) = three_tables(dir.path());
    let path = dir.path().join("snapshot.heliodump");
    let racing = WritesDuringDump {
        db: &src,
        fired: AtomicBool::new(false),
    };
    DumpManager::new(dir.path().to_path_buf(), CompressionType::Zstd)
        .create_full_dump(&path, &racing)
        .unwrap();
    assert_eq!(count(&src, "SELECT SUM(v) FROM b"), count(&src, "SELECT SUM(v) FROM a"));
    assert!(
        count(&src, "SELECT SUM(v) FROM a").contains("2298"),
        "the writes happened"
    );

    let mut target = EmbeddedDatabase::new_in_memory().unwrap();
    target.restore_from_dump(&path).unwrap();
    for t in ["a", "b", "c"] {
        assert!(
            count(&target, &format!("SELECT SUM(v) FROM {t}")).contains("300"),
            "{t}: {}",
            count(&target, &format!("SELECT SUM(v) FROM {t}"))
        );
        assert!(count(&target, &format!("SELECT COUNT(*) FROM {t}")).contains('2'));
    }
}
