#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! The temporary directory behind an in-memory database (`/dev/shm/heliosdb-nano-*` on
//! Linux) is private to its owner and goes away with the database, also when the code
//! that held the database panicked.
//!
//! The directory is found through the files this process holds open: RocksDB keeps its
//! LOCK file open for as long as the database is open. One test function does every
//! step, so no other database of this binary is open at the same time.

#[cfg(target_os = "linux")]
mod linux {
    use heliosdb_nano::EmbeddedDatabase;
    use std::collections::BTreeSet;
    use std::os::unix::fs::PermissionsExt;
    use std::path::PathBuf;

    /// The `heliosdb-nano-*` temporary directories this process has a file open in.
    fn open_store_dirs() -> BTreeSet<PathBuf> {
        let mut out = BTreeSet::new();
        for entry in std::fs::read_dir("/proc/self/fd").unwrap().flatten() {
            let Ok(target) = std::fs::read_link(entry.path()) else {
                continue;
            };
            for dir in target.ancestors() {
                let named = dir
                    .file_name()
                    .and_then(|n| n.to_str())
                    .is_some_and(|n| n.starts_with("heliosdb-nano-"));
                if named {
                    out.insert(dir.to_path_buf());
                    break;
                }
            }
        }
        out
    }

    fn the_new_dir(before: &BTreeSet<PathBuf>) -> PathBuf {
        let now = open_store_dirs();
        let new: Vec<&PathBuf> = now.difference(before).collect();
        assert_eq!(new.len(), 1, "expected one new store directory, found {new:?}");
        new[0].clone()
    }

    #[test]
    fn an_in_memory_store_directory_is_private_and_removed_with_the_database() {
        let before = open_store_dirs();

        // Private: only the owner may enter or read it.
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        db.execute("CREATE TABLE t (a INT)").unwrap();
        db.execute("INSERT INTO t VALUES (1)").unwrap();
        let dir = the_new_dir(&before);
        let mode = std::fs::metadata(&dir).unwrap().permissions().mode() & 0o777;
        assert_eq!(mode, 0o700, "{} has mode {mode:o}", dir.display());

        // Removed when the database is dropped.
        drop(db);
        assert!(!dir.exists(), "{} is still there after the drop", dir.display());

        // Removed when the code holding the database panics.
        let (tx, rx) = std::sync::mpsc::channel();
        let before = open_store_dirs();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let db = EmbeddedDatabase::new_in_memory().unwrap();
            db.execute("CREATE TABLE t (a INT)").unwrap();
            tx.send(the_new_dir(&before)).unwrap();
            panic!("a test failed while the database was open");
        }));
        assert!(outcome.is_err());
        let dir = rx.recv().unwrap();
        assert!(!dir.exists(), "{} is still there after the panic", dir.display());
    }
}
