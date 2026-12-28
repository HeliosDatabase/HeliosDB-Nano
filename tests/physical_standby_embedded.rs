//! Spec P1.4: an `EmbeddedDatabase` serves SQL from a physical standby, never
//! writes, and follows the catalog its applier applies.
//!
//! # Why
//!
//! P1.1's applier keeps the ENGINE's derived state right as the primary's
//! batches arrive. The SQL layer holds state of its own that no batch touches
//! — the function / procedure and trigger registries, the plan, parse and
//! result caches — and every write entry point of the embedded API is one
//! more way to write to a store whose only writer must be the applier.
//!
//! # What
//!
//! Each case stages a physical standby from a primary as P1.1's harness does
//! (`OnlineCheckpointExport` → `ReceiverStaging` → `LocalWriter` →
//! `StorageEngine::open_physical_standby`), serves it with
//! `EmbeddedDatabase::with_physical_standby`, and hands that database to a
//! `PhysicalApplier` as its `DerivedStateListener`.
//!
//! 1. Reads are served, including rows applied after the open, and a clean
//!    open → read → drop makes no write attempt (`WriteGate::refusals() == 0`)
//!    and leaves the directory byte-identical (a file census as in P0.3's
//!    tests).
//! 2. Every write entry point of the embedded API returns the one typed error
//!    and the gate counts no refusal: the SQL layer refused BEFORE the engine.
//! 3. `CREATE FUNCTION` / `CREATE PROCEDURE` / `CREATE VIEW` /
//!    `CREATE TRIGGER` run on the primary — and their replacement and removal —
//!    reach the standby's registries without a restart, and the standby calls
//!    the function through its own registry.
//! 4. Hydration has one owner: a second one is refused, even over a store
//!    with no index for the rebuild's own fresh-registry check to notice.
//! 5. Spec R1 §3: key rotation is refused on a physical standby (its key is
//!    its primary's), through the one rotation entry point.
//!
//! # Red before P1.4
//!
//! `with_physical_standby` did not exist. Behind it: the close path flushed
//! the standby's memtable into new files (1), vector-store writes and
//! lock-free ingestion went straight through (2), the registries kept their
//! open-time contents (3), and a second hydration of a store without an
//! index ran in silence (4).
//!
//! The harness is the minimum copied from `tests/physical_standby_derived_state.rs`
//! (staging) and `tests/physical_standby_local_namespace.rs` (the census):
//! that one serves no SQL, so its pair hydrates through the applier instead.
#![cfg(all(feature = "ha-tier1", target_os = "linux"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::replication::checkpoint_transfer::{
    OnlineCheckpointExport, PhysicalStage, ReceiverStaging, TransferLimits,
};
use heliosdb_nano::replication::history::load_or_create_primary_history;
use heliosdb_nano::replication::physical::{poll_source, FlushMemo, MAX_BATCH_BYTES};
use heliosdb_nano::replication::physical_applier::{DerivedStateListener, NoopDerivedStateListener, PhysicalApplier};
use heliosdb_nano::storage::lockfree::LockFreeIngestionConfig;
use heliosdb_nano::storage::{ArtIndexType, StorageEngine, WriteGate};
use heliosdb_nano::{Config, EmbeddedDatabase, Tuple, Value, PHYSICAL_STANDBY_WRITE_REFUSED};
use rocksdb::DB;
use sha2::{Digest, Sha256};
use std::collections::BTreeMap;
use std::fs;
use std::path::Path;
use std::sync::Arc;
use uuid::Uuid;

// ---------------------------------------------------------------------------
// Harness
// ---------------------------------------------------------------------------

/// A primary's configuration: persistent, with retained RocksDB WAL so a
/// stage can continue from its checkpoint cut. The standby opens with the
/// same configuration over its own path.
fn primary_config(path: &Path) -> Config {
    let mut config = Config::default();
    config.storage.path = Some(path.to_path_buf());
    config.storage.memory_only = false;
    config.replication.physical.enabled = true;
    config
}

/// Export a checkpoint of the live primary `source`, download it into `root`
/// and open it as a stage. (As in `tests/physical_standby_derived_state.rs`.)
fn stage(source: &DB, history: Uuid, root: &Path, config: &Config) -> PhysicalStage {
    let limits = TransferLimits::default();
    let export = OnlineCheckpointExport::create(source, history, root, limits).unwrap();
    let mut receiver = ReceiverStaging::begin(
        &root.join("standby"),
        &export.manifest_bytes().unwrap(),
        history,
        limits,
    )
    .unwrap();
    for (index, file) in export.manifest().files.iter().enumerate() {
        let mut offset = 0;
        while offset < file.size {
            let bytes = export.read_chunk(index as u32, offset, 64 * 1024).unwrap();
            receiver.append_chunk(index as u32, offset, &bytes).unwrap();
            offset += bytes.len() as u64;
        }
    }
    receiver.finish_download(config).unwrap().open(config).unwrap()
}

/// Every entry of `dir`: a file's SHA-256, or a marker for anything else.
/// (As in `tests/physical_standby_local_namespace.rs`.)
fn census(dir: &Path) -> BTreeMap<String, String> {
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let entry = entry.unwrap();
            let kind = entry.file_type().unwrap();
            let content = if kind.is_file() {
                format!("{:x}", Sha256::digest(fs::read(entry.path()).unwrap()))
            } else {
                format!("{kind:?}")
            };
            (entry.file_name().to_string_lossy().into_owned(), content)
        })
        .collect()
}

/// A primary and its physical standby, served by an `EmbeddedDatabase`.
/// Fields drop in declaration order: the applier (which holds the database
/// as its listener) first, then the database, the engine, the stage that
/// owns their RocksDB handle, the primary, and the directory last.
struct Standby {
    applier: Option<PhysicalApplier>,
    database: Option<Arc<EmbeddedDatabase>>,
    engine: Arc<StorageEngine>,
    stage: PhysicalStage,
    raw: Arc<DB>,
    primary: Option<EmbeddedDatabase>,
    history: Uuid,
    root: tempfile::TempDir,
}

impl Standby {
    /// A primary that ran `setup`, a standby staged from it right after, and
    /// the standby's engine — not yet hydrated, with no SQL layer.
    fn engine_only(setup: &[&str]) -> Self {
        let root = tempfile::tempdir().unwrap();
        let config = primary_config(&root.path().join("primary"));
        let primary = EmbeddedDatabase::with_config(config.clone()).unwrap();
        for sql in setup {
            primary
                .execute(sql)
                .unwrap_or_else(|e| panic!("primary setup `{sql}`: {e}"));
        }
        let raw = primary.storage.db();
        let history = load_or_create_primary_history(raw.path()).unwrap();
        let stage = stage(&raw, history, root.path(), &config);
        let path = stage.staging_path().to_path_buf();
        let engine = Arc::new(
            StorageEngine::open_physical_standby(
                &path,
                &primary_config(&path),
                Arc::clone(stage.writer()),
                WriteGate::closed("physical standby"),
            )
            .unwrap(),
        );
        Self {
            applier: None,
            database: None,
            engine,
            stage,
            raw,
            primary: Some(primary),
            history,
            root,
        }
    }

    /// The SQL layer over the standby's engine (it hydrates the engine).
    fn open_database(&self) -> EmbeddedDatabase {
        EmbeddedDatabase::with_physical_standby(primary_config(self.stage.staging_path()), Arc::clone(&self.engine))
            .unwrap_or_else(|e| panic!("with_physical_standby: {e}"))
    }

    /// Serve `database` and start an applier that reports to it.
    fn serve(&mut self, database: EmbeddedDatabase) {
        let database = Arc::new(database);
        let listener: Arc<dyn DerivedStateListener> = database.clone();
        let applier =
            PhysicalApplier::new(Arc::clone(&self.engine), Arc::clone(self.stage.writer()), listener).unwrap();
        self.applier = Some(applier);
        self.database = Some(database);
    }

    /// `engine_only` + `open_database` + `serve`: the production order.
    fn new(setup: &[&str]) -> Self {
        let mut standby = Self::engine_only(setup);
        let database = standby.open_database();
        standby.serve(database);
        standby
    }

    fn db(&self) -> &EmbeddedDatabase {
        self.database.as_deref().expect("the standby is served")
    }

    fn primary(&self) -> &EmbeddedDatabase {
        self.primary.as_ref().expect("the primary is open")
    }

    /// Writes the standby engine's gate refused: each one is a write the SQL
    /// layer let through.
    fn refusals(&self) -> u64 {
        self.engine.write_gate().refusals()
    }

    fn run(&self, statements: &[&str]) {
        for sql in statements {
            self.primary()
                .execute(sql)
                .unwrap_or_else(|e| panic!("primary `{sql}`: {e}"));
        }
    }

    /// Apply everything the primary has. Returns the batches applied.
    fn sync(&self) -> usize {
        let applier = self.applier.as_ref().expect("the standby is served");
        let mut applied = 0;
        loop {
            let after = applier.writer().cursor().source_sequence();
            let poll = poll_source(&self.raw, self.history, after, MAX_BATCH_BYTES, &FlushMemo::new()).unwrap();
            if poll.batches.is_empty() {
                return applied;
            }
            for batch in &poll.batches {
                applier
                    .apply(batch)
                    .unwrap_or_else(|e| panic!("applying {}..={}: {e}", batch.first_sequence(), batch.last_sequence()));
                applied += 1;
            }
        }
    }

    fn rebuilds(&self) -> u64 {
        self.applier.as_ref().expect("the standby is served").stats().rebuilds
    }
}

fn count(rows: &[Tuple]) -> i64 {
    match rows.first().and_then(|row| row.values.first()) {
        Some(Value::Int8(n)) => *n,
        Some(Value::Int4(n)) => i64::from(*n),
        other => panic!("unexpected count {other:?}"),
    }
}

fn values(rows: Vec<Tuple>) -> Vec<Vec<Value>> {
    rows.into_iter().map(|row| row.values).collect()
}

/// `result` is the standby's typed refusal, and the engine never saw it.
fn assert_refused(standby: &Standby, entry: &str, result: heliosdb_nano::Result<()>) {
    match result {
        Ok(()) => panic!("{entry} was served by a physical standby"),
        Err(e) => assert!(
            e.is_physical_standby_write_refusal() && e.to_string().contains(PHYSICAL_STANDBY_WRITE_REFUSED),
            "{entry} must be refused with the standby's typed error, not: {e}"
        ),
    }
    assert_eq!(
        standby.refusals(),
        0,
        "{entry} reached the storage engine: its write gate had to refuse it"
    );
}

// ---------------------------------------------------------------------------
// 1. Reads, and a write-free close
// ---------------------------------------------------------------------------

#[test]
fn a_standby_database_serves_reads_and_writes_nothing_from_open_to_drop() {
    let mut standby = Standby::new(&[
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT)",
        "INSERT INTO items VALUES (1, 'one', 10), (2, 'two', 20), (3, 'three', 30)",
    ]);
    assert!(standby.db().is_physical_standby());
    assert!(!standby.primary().is_physical_standby());
    assert_eq!(standby.refusals(), 0, "the open attempted a write");

    let db = standby.db();
    let total = "SELECT count(*) FROM items";
    for _ in 0..3 {
        // Repeated, so the plan and result caches are warm for the check below.
        assert_eq!(count(&db.query(total, &[]).unwrap()), 3);
    }
    assert_eq!(
        values(db.query("SELECT name FROM items WHERE id = 2", &[]).unwrap()),
        vec![vec![Value::String("two".into())]]
    );
    assert_eq!(
        values(
            db.query_params("SELECT qty FROM items WHERE id = $1", &[Value::Int4(3)])
                .unwrap()
        ),
        vec![vec![Value::Int4(30)]]
    );
    let (_, columns) = db.query_with_columns("SELECT id, name FROM items ORDER BY id").unwrap();
    assert_eq!(columns, vec!["id".to_string(), "name".to_string()]);
    db.execute("SELECT * FROM items").unwrap();
    db.explain("SELECT * FROM items WHERE id = 1").unwrap();
    let session = db.create_wire_session("standby_reader").unwrap();
    assert_eq!(count(&db.query_in_session(session, total, &[]).unwrap()), 3);
    let transaction = db.begin_transaction().unwrap();
    assert_eq!(count(&transaction.query(total, &[]).unwrap()), 3);
    transaction.commit().unwrap();
    db.dump_full(&standby.root.path().join("standby.dump")).unwrap();
    assert_eq!(standby.refusals(), 0, "a read attempted a write");

    // Rows the applier publishes after the open are read through the same
    // warm caches: their publication moves the storage generation the
    // result cache reconciles against.
    standby.run(&[
        "INSERT INTO items VALUES (4, 'four', 40)",
        "UPDATE items SET qty = 21 WHERE id = 2",
    ]);
    assert!(standby.sync() > 0);
    let db = standby.db();
    assert_eq!(count(&db.query(total, &[]).unwrap()), 4);
    assert_eq!(
        values(db.query("SELECT qty FROM items WHERE id = 2", &[]).unwrap()),
        vec![vec![Value::Int4(21)]]
    );
    assert_eq!(standby.refusals(), 0);

    // Drop: no refusal, and not a byte changed in the directory. The applied
    // batches sit in the memtable, so a close-time flush would show.
    let path = standby.stage.staging_path().to_path_buf();
    let before = census(&path);
    drop(standby.applier.take());
    let database = standby.database.take().unwrap();
    assert_eq!(Arc::strong_count(&database), 1, "the applier released its listener");
    drop(database);
    assert_eq!(standby.refusals(), 0, "the close attempted a write");
    assert_eq!(census(&path), before, "the close changed the standby's directory");
    let writer = standby.stage.writer();
    assert_eq!(
        writer.db().latest_sequence_number(),
        writer.cursor().local_sequence(),
        "something wrote to the store around its writer"
    );
}

// ---------------------------------------------------------------------------
// 2. Every write entry point refuses before the engine
// ---------------------------------------------------------------------------

#[test]
fn every_write_entry_point_is_refused_before_it_reaches_the_engine() {
    let mut standby = Standby::engine_only(&[
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT)",
        "INSERT INTO items VALUES (1, 'one', 10), (2, 'two', 20), (3, 'three', 30)",
        "CREATE SEQUENCE ticket START 7",
        "CREATE PROCEDURE add_item() LANGUAGE sql AS $$INSERT INTO items VALUES (99, 'proc', 9)$$",
        "CREATE MATERIALIZED VIEW item_names AS SELECT id, name FROM items",
    ]);
    let sequence = standby.stage.writer().db().latest_sequence_number();

    // `restore_from_dump` takes `&mut self`: before the database is shared.
    // The path does not exist — the refusal comes before the file is opened.
    let mut database = standby.open_database();
    let absent = standby.root.path().join("absent.dump");
    assert_refused(&standby, "restore_from_dump", database.restore_from_dump(&absent));
    assert_refused(
        &standby,
        "restore_tables",
        database.restore_tables(&absent, vec!["items"]),
    );
    standby.serve(database);
    let db = standby.db();

    for sql in [
        "INSERT INTO items VALUES (9, 'nine', 90)",
        "UPDATE items SET qty = 0",
        "DELETE FROM items WHERE id = 1",
        "INSERT INTO items VALUES (10, 'ten', 100) ON CONFLICT (id) DO NOTHING",
        "MERGE INTO items USING items AS s ON items.id = s.id WHEN MATCHED THEN UPDATE SET qty = 1",
        "TRUNCATE TABLE items",
        "CREATE TABLE more (id INT PRIMARY KEY)",
        "ALTER TABLE items ADD COLUMN tag TEXT",
        "CREATE INDEX items_qty_idx ON items (qty)",
        "DROP TABLE items",
        "CREATE VIEW v AS SELECT id FROM items",
        "CREATE FUNCTION f(x INT) RETURNS INT AS $$ SELECT $1 $$ LANGUAGE sql",
        "SELECT id INTO items_copy FROM items",
        "SELECT * FROM items FOR UPDATE",
        "CALL add_item()",
        "REFRESH MATERIALIZED VIEW item_names",
        "VACUUM VERSIONS",
        "ANALYZE items",
        "CREATE BRANCH dev",
        "SELECT 1; INSERT INTO items VALUES (11, 'eleven', 110)",
    ] {
        assert_refused(&standby, &format!("execute `{sql}`"), db.execute(sql).map(drop));
    }
    let error = db
        .execute("INSERT INTO items VALUES (12, 'x', 1)")
        .unwrap_err()
        .to_string();
    assert!(error.contains("INSERT"), "the refusal names the statement: {error}");

    // One call at a time, so a gate refusal is blamed on the call that caused it.
    let insert = "INSERT INTO items VALUES ($1, 'p', 1)";
    let returning = "UPDATE items SET qty = $1 RETURNING id";
    let refused = |entry: &str, result: heliosdb_nano::Result<()>| assert_refused(&standby, entry, result);
    refused("query nextval", db.query("SELECT nextval('ticket')", &[]).map(drop));
    refused(
        "query INSERT … RETURNING",
        db.query("INSERT INTO items VALUES (13, 'r', 1) RETURNING id", &[])
            .map(drop),
    );
    refused(
        "query_with_columns DELETE … RETURNING",
        db.query_with_columns("DELETE FROM items RETURNING id").map(drop),
    );
    refused(
        "execute_params",
        db.execute_params(insert, &[Value::Int4(14)]).map(drop),
    );
    refused(
        "execute_many_params",
        db.execute_many_params(insert, &[vec![Value::Int4(15)], vec![Value::Int4(16)]])
            .map(drop),
    );
    refused(
        "execute_returning",
        db.execute_returning("DELETE FROM items WHERE id = 1 RETURNING id")
            .map(drop),
    );
    refused(
        "execute_params_returning",
        db.execute_params_returning(returning, &[Value::Int4(5)]).map(drop),
    );
    refused(
        "query_params UPDATE",
        db.query_params(returning, &[Value::Int4(6)]).map(drop),
    );
    refused(
        "query_params_with_columns UPDATE",
        db.query_params_with_columns(returning, &[Value::Int4(7)]).map(drop),
    );
    refused(
        "execute_batch",
        db.execute_batch(&["SELECT 1", "INSERT INTO items VALUES (17, 'b', 1)"])
            .map(drop),
    );
    refused(
        "execute_sql_script",
        db.execute_sql_script("SELECT 1; INSERT INTO items VALUES (18, 's', 1);")
            .map(drop),
    );
    refused(
        "insert_vectors",
        db.insert_vectors("embeddings", vec![vec![0.1, 0.2]]).map(drop),
    );
    refused("create_vector_store", db.create_vector_store("embeddings", 2).map(drop));
    refused(
        "upsert_vectors",
        db.upsert_vectors("embeddings", vec![("vec_1".to_string(), vec![0.3, 0.4])]),
    );
    refused(
        "delete_vectors",
        db.delete_vectors("embeddings", vec!["vec_1".to_string()]),
    );
    refused("delete_vector_store", db.delete_vector_store("embeddings"));
    refused(
        "refresh_materialized_view",
        db.refresh_materialized_view("item_names").map(drop),
    );
    refused("create_branch", db.create_branch("dev").map(drop));
    // sprinter 6bc4a4040eb7 (B4 fix pass): binding a session writes nothing, as `USE
    // BRANCH` and a startup packet's `db@branch`: no refusal, and no write attempted.
    assert!(!db
        .switch_branch("dev")
        .is_err_and(|error| error.is_physical_standby_write_refusal()));
    refused("merge_branch", db.merge_branch("dev").map(drop));
    refused("drop_branch", db.drop_branch("dev").map(drop));
    refused("vacuum_versions", db.vacuum_versions().map(drop));
    refused(
        "enable_lockfree_ingestion",
        db.storage
            .enable_lockfree_ingestion(LockFreeIngestionConfig::for_bulk_load()),
    );

    let runtime = tokio::runtime::Builder::new_current_thread()
        .enable_all()
        .build()
        .unwrap();
    assert_refused(
        &standby,
        "start_auto_refresh",
        runtime.block_on(db.start_auto_refresh(None)),
    );
    assert!(!db.is_auto_refresh_running());

    #[cfg(feature = "code-graph")]
    assert_refused(
        &standby,
        "lsp_rename_apply",
        db.lsp_rename_apply(1, "renamed", &heliosdb_nano::code_graph::RenameApplyOptions::default())
            .map(drop),
    );

    // The session and transaction families.
    let session = db.create_wire_session("standby_writer").unwrap();
    assert_refused(
        &standby,
        "execute_for_session",
        db.execute_for_session(session, "INSERT INTO items VALUES (19, 'w', 1)")
            .map(drop),
    );
    assert_refused(
        &standby,
        "execute_in_session",
        db.execute_in_session(session, "DELETE FROM items").map(drop),
    );
    assert_refused(
        &standby,
        "execute_params_for_session",
        db.execute_params_for_session(session, insert, &[Value::Int4(20)])
            .map(drop),
    );
    let transaction = db.begin_transaction().unwrap();
    assert_refused(
        &standby,
        "Transaction::execute",
        transaction.execute("INSERT INTO items VALUES (21, 't', 1)").map(drop),
    );
    assert_refused(
        &standby,
        "Transaction::query",
        transaction.query("SELECT nextval('ticket')", &[]).map(drop),
    );
    // A refusal is raised before the statement enters the transaction, so
    // the transaction is still usable.
    assert_eq!(count(&transaction.query("SELECT count(*) FROM items", &[]).unwrap()), 3);
    transaction.rollback().unwrap();
    db.execute("BEGIN").unwrap();
    assert_refused(
        &standby,
        "execute inside BEGIN",
        db.execute("INSERT INTO items VALUES (22, 'g', 1)").map(drop),
    );
    assert_eq!(count(&db.query("SELECT count(*) FROM items", &[]).unwrap()), 3);
    db.execute("COMMIT").unwrap();

    // Nothing changed, nothing was attempted.
    assert_eq!(count(&db.query("SELECT count(*) FROM items", &[]).unwrap()), 3);
    assert!(db.query("SELECT * FROM items_copy", &[]).is_err());
    assert_eq!(standby.stage.writer().db().latest_sequence_number(), sequence);
    assert_eq!(standby.refusals(), 0);
}

// ---------------------------------------------------------------------------
// 3. Catalog changes reach the SQL layer
// ---------------------------------------------------------------------------

/// A trigger's function runs on the primary only. The standby receives the
/// rows the function wrote and changed, and does not fire the trigger again
/// when it applies them.
#[test]
fn applying_the_primarys_rows_does_not_fire_its_triggers_again() {
    let standby = Standby::new(&[
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT)",
        "CREATE TABLE audit_log (line TEXT)",
        "CREATE FUNCTION tag() RETURNS TRIGGER AS $$ BEGIN NEW.name := 'tagged'; RETURN NEW; END $$ LANGUAGE plpgsql",
        "CREATE FUNCTION audit() RETURNS TRIGGER AS $$ BEGIN INSERT INTO audit_log VALUES ('I ' || NEW.id); RETURN NEW; END $$ LANGUAGE plpgsql",
        "CREATE TRIGGER items_tag BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION tag()",
        "CREATE TRIGGER items_audit AFTER INSERT ON items FOR EACH ROW EXECUTE FUNCTION audit()",
    ]);
    standby.run(&["INSERT INTO items VALUES (1, 'one', 10), (2, 'two', 20)"]);
    assert!(standby.sync() > 0);
    let db = standby.db();
    assert!(
        db.trigger_registry.exec_info("items", "items_audit").is_some(),
        "the standby knows the trigger"
    );
    let log = "SELECT line FROM audit_log ORDER BY line";
    let on_standby = values(db.query(log, &[]).unwrap());
    assert_eq!(
        on_standby,
        vec![vec![Value::String("I 1".into())], vec![Value::String("I 2".into())]],
        "exactly the audit rows the primary's trigger wrote: none missing, none fired again"
    );
    assert_eq!(on_standby, values(standby.primary().query(log, &[]).unwrap()));
    assert_eq!(
        values(db.query("SELECT name FROM items ORDER BY id", &[]).unwrap()),
        vec![
            vec![Value::String("tagged".into())],
            vec![Value::String("tagged".into())]
        ]
    );
    assert_eq!(standby.refusals(), 0, "applying fired nothing that tried to write");
}

#[test]
fn routines_views_and_triggers_from_the_primary_are_usable_without_a_restart() {
    let mut standby = Standby::new(&[
        "CREATE TABLE items (id INT PRIMARY KEY, name TEXT, qty INT)",
        "INSERT INTO items VALUES (1, 'one', 10), (2, 'two', 20), (3, 'three', 30), (4, 'four', 40)",
    ]);
    assert!(!standby.db().function_registry.function_exists("dbl"));

    standby.run(&[
        "CREATE FUNCTION dbl(x INT) RETURNS INT AS $$ SELECT $1 * 2 $$ LANGUAGE sql",
        "CREATE FUNCTION trpl(x INT) RETURNS INT AS $$ SELECT $1 * 3 $$ LANGUAGE sql",
        "CREATE PROCEDURE add_item() LANGUAGE sql AS $$INSERT INTO items VALUES (99, 'proc', 9)$$",
        "CREATE VIEW small_items AS SELECT id, name FROM items WHERE id < 3",
        "CREATE FUNCTION tag_rewrite() RETURNS TRIGGER AS $$ BEGIN NEW.name = 'tagged'; RETURN NEW; END $$ LANGUAGE plpgsql",
        "CREATE TRIGGER items_tag BEFORE INSERT ON items FOR EACH ROW EXECUTE FUNCTION tag_rewrite()",
    ]);
    assert!(standby.sync() > 0);
    let db = standby.db();
    let functions = &db.function_registry;
    assert!(
        functions.function_exists("dbl"),
        "CREATE FUNCTION did not reach the registry"
    );
    assert!(functions.function_exists("trpl"));
    assert!(
        functions.procedure_exists("add_item"),
        "CREATE PROCEDURE did not reach the registry"
    );
    assert!(
        db.trigger_registry.trigger_exists("items", "items_tag").unwrap(),
        "CREATE TRIGGER did not reach the registry"
    );
    // Triggers run their function now: what follows the definition is the record of the
    // function it runs (it was the compiled rewrite recipe).
    assert!(
        db.trigger_registry.exec_info("items", "items_tag").is_some(),
        "the function the trigger runs did not follow its definition"
    );
    let view = "SELECT id FROM small_items ORDER BY id";
    for _ in 0..3 {
        // Repeated: the plan cache holds this statement from here on.
        assert_eq!(
            values(db.query(view, &[]).unwrap()),
            vec![vec![Value::Int4(1)], vec![Value::Int4(2)]]
        );
    }

    // Replace one function, drop the other routines and the trigger, and
    // redefine the view under the same name.
    standby.run(&[
        "CREATE OR REPLACE FUNCTION dbl(x INT) RETURNS INT AS $$ SELECT $1 * 5 $$ LANGUAGE sql",
        "DROP FUNCTION trpl",
        "DROP PROCEDURE add_item",
        "DROP TRIGGER items_tag ON items",
        "DROP VIEW small_items",
        "CREATE VIEW small_items AS SELECT id, name FROM items WHERE id < 5",
    ]);
    assert!(standby.sync() > 0);
    let db = standby.db();
    let functions = &db.function_registry;
    let body = functions
        .get_function("dbl")
        .expect("dbl survives its replacement")
        .body;
    assert!(body.contains("* 5"), "CREATE OR REPLACE kept the old body: {body}");
    assert!(
        !functions.function_exists("trpl"),
        "DROP FUNCTION did not reach the registry"
    );
    assert!(
        !functions.procedure_exists("add_item"),
        "DROP PROCEDURE did not reach the registry"
    );
    assert!(!db.trigger_registry.trigger_exists("items", "items_tag").unwrap());
    assert!(
        db.trigger_registry.exec_info("items", "items_tag").is_none(),
        "a dropped trigger's function record stayed attached"
    );
    let redefined = values(db.query(view, &[]).unwrap());
    assert_eq!(redefined, values(standby.primary().query(view, &[]).unwrap()));
    assert_eq!(redefined.len(), 4, "the standby answered from the old view definition");

    // The standby calls the function through its OWN registry: the
    // primary's (whose registry also defines `dbl`) is gone.
    let expected = values(standby.primary().query("SELECT dbl(21)", &[]).unwrap());
    drop(standby.primary.take());
    assert_eq!(values(standby.db().query("SELECT dbl(21)", &[]).unwrap()), expected);
    assert_eq!(standby.refusals(), 0);
}

// ---------------------------------------------------------------------------
// 4. One hydration
// ---------------------------------------------------------------------------

#[test]
fn a_standby_engine_is_hydrated_once_by_its_sql_layer() {
    // No table, so no index: the rebuild's own fresh-registry check cannot
    // see a second hydration here.
    let standby = Standby::engine_only(&[]);
    let database = standby.open_database();
    assert!(database.is_physical_standby());
    let applier = PhysicalApplier::new(
        Arc::clone(&standby.engine),
        Arc::clone(standby.stage.writer()),
        Arc::new(NoopDerivedStateListener),
    )
    .unwrap();
    assert!(
        applier.hydrate().is_err(),
        "the applier hydrated an engine its SQL layer had hydrated"
    );
    assert!(
        EmbeddedDatabase::with_physical_standby(
            primary_config(standby.stage.staging_path()),
            Arc::clone(&standby.engine)
        )
        .is_err(),
        "a second SQL layer hydrated the same engine"
    );

    // Only a physical standby's engine is accepted.
    let path = standby.root.path().join("plain");
    let config = primary_config(&path);
    let plain = Arc::new(StorageEngine::open(&path, &config).unwrap());
    assert!(EmbeddedDatabase::with_physical_standby(config, plain).is_err());
    assert_eq!(standby.refusals(), 0);
}

/// Spec R5.2: a column's missing value replicates in the schema's own group, and
/// the standby's applier publishes it: a row of the standby older than the column
/// reads it, whichever key arrives next, on every read path, with no row rewritten.
#[test]
fn a_standby_reads_a_columns_missing_value_and_follows_its_life() {
    let standby = Standby::new(&[
        "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
        "INSERT INTO t VALUES (1, 10), (2, 20)",
        "CREATE INDEX t_v ON t (v)",
    ]);
    // Read first, so the standby has loaded "this table has no missing values".
    assert_eq!(
        standby.db().query("SELECT * FROM t WHERE id = 1", &[]).unwrap().len(),
        1
    );
    let db = standby.db();
    let read = |sql: &str| values(db.query(sql, &[]).unwrap());

    standby.run(&["ALTER TABLE t ADD COLUMN x INT DEFAULT 5"]);
    standby.sync();
    assert_eq!(
        read("SELECT * FROM t WHERE id = 1"),
        vec![vec![Value::Int4(1), Value::Int4(10), Value::Int4(5)]],
        "the primary-key point read"
    );
    assert_eq!(
        read("SELECT id, x FROM t ORDER BY id"),
        vec![
            vec![Value::Int4(1), Value::Int4(5)],
            vec![Value::Int4(2), Value::Int4(5)]
        ],
        "the scan"
    );
    assert_eq!(
        read("SELECT x FROM t WHERE v = 20"),
        vec![vec![Value::Int4(5)]],
        "the index scan"
    );
    assert_eq!(count(&db.query("SELECT count(*) FROM t WHERE x = 5", &[]).unwrap()), 2);

    // A row changed after the column came: index maintenance decodes the narrow
    // pre-image, the new row is whole.
    standby.run(&["UPDATE t SET v = 21, x = 6 WHERE id = 2"]);
    standby.sync();
    assert_eq!(
        read("SELECT id, x FROM t WHERE v = 21"),
        vec![vec![Value::Int4(2), Value::Int4(6)]]
    );
    assert!(read("SELECT id FROM t WHERE v = 20").is_empty());

    // RENAME COLUMN carries it; DROP COLUMN and re-adding the name does not
    // resurrect it; RENAME TABLE carries it; DROP TABLE purges it.
    standby.run(&["ALTER TABLE t RENAME COLUMN x TO y"]);
    standby.sync();
    assert_eq!(read("SELECT y FROM t WHERE id = 1"), vec![vec![Value::Int4(5)]]);
    standby.run(&["ALTER TABLE t DROP COLUMN y", "ALTER TABLE t ADD COLUMN y INT"]);
    standby.sync();
    assert_eq!(read("SELECT y FROM t WHERE id = 1"), vec![vec![Value::Null]]);
    standby.run(&[
        "ALTER TABLE t ADD COLUMN z TEXT DEFAULT 'z'",
        "ALTER TABLE t RENAME TO t2",
    ]);
    standby.sync();
    assert_eq!(
        read("SELECT z FROM t2 WHERE id = 1"),
        vec![vec![Value::String("z".into())]]
    );
    standby.run(&[
        "DROP TABLE t2",
        "CREATE TABLE t2 (id INT PRIMARY KEY)",
        "INSERT INTO t2 VALUES (1)",
        "ALTER TABLE t2 ADD COLUMN z TEXT",
    ]);
    standby.sync();
    assert_eq!(read("SELECT z FROM t2 WHERE id = 1"), vec![vec![Value::Null]]);
    assert_eq!(standby.refusals(), 0);
}

/// sprinter 6bc4a4040eb7 (B4 fix pass): `USE BRANCH` on a standby binds the session
/// like the startup packet's `db@branch`, and writes nothing. What the branch reads is
/// what its primary replicated; a write on it is still refused.
#[test]
fn a_standby_session_binds_a_branch_with_use_branch() {
    let standby = Standby::new(&[
        "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
        "INSERT INTO t VALUES (1, 1)",
    ]);
    standby.run(&[
        "CREATE BRANCH r AS OF NOW",
        "USE BRANCH r",
        "UPDATE t SET v = 2 WHERE id = 1",
        "USE BRANCH main",
    ]);
    standby.sync();
    let refusals = standby.refusals();
    let db = standby.db();
    let value = |db: &EmbeddedDatabase| db.query("SELECT v FROM t", &[]).unwrap()[0].values[0].clone();
    assert_eq!(value(db), heliosdb_nano::Value::Int4(1));
    db.execute("USE BRANCH r").expect("binding a session writes nothing");
    assert_eq!(value(db), heliosdb_nano::Value::Int4(2));
    let refused = db
        .execute("UPDATE t SET v = 3 WHERE id = 1")
        .expect_err("a standby takes no write");
    assert!(refused.is_physical_standby_write_refusal(), "{refused}");
    db.execute("USE BRANCH main").unwrap();
    assert_eq!(value(db), heliosdb_nano::Value::Int4(1));
    assert_eq!(standby.refusals(), refusals, "nothing tried to write");
}

/// sprinter 6bc4a4040eb7 (B3 second fix pass): a standby receives an unfinished
/// MERGE's intent as bytes, and does nothing about it: its primary's completion
/// replicates. It writes nothing trying, and goes on serving reads.
#[test]
fn a_standby_leaves_an_unfinished_merge_to_its_primary() {
    let standby = Standby::new(&[
        "CREATE TABLE t (id INT PRIMARY KEY, v INT)",
        "INSERT INTO t VALUES (1, 1)",
        "CREATE TABLE gone (id INT PRIMARY KEY)",
    ]);
    standby.run(&[
        "CREATE BRANCH r AS OF NOW",
        "USE BRANCH r",
        "ALTER TABLE t ADD COLUMN x INT DEFAULT 5",
        "DROP TABLE gone",
        "USE BRANCH main",
    ]);
    standby.primary().storage.debug_fail_merge_after_steps(1);
    standby
        .primary()
        .execute("MERGE BRANCH r INTO main")
        .expect_err("the injected failure");
    standby.sync();

    let refusals = standby.refusals();
    let intent_key = |db: &EmbeddedDatabase| {
        let raw = db.storage.db();
        let mut read_opts = rocksdb::ReadOptions::default();
        read_opts.set_total_order_seek(true);
        let found = raw
            .iterator_opt(
                rocksdb::IteratorMode::From(b"branch:merge:", rocksdb::Direction::Forward),
                read_opts,
            )
            .next()
            .is_some_and(|item| item.unwrap().0.starts_with(b"branch:merge:"));
        found
    };
    assert!(intent_key(standby.db()), "the intent replicated");
    assert!(standby.db().storage.finish_pending_branch_merges().is_empty());
    assert_eq!(standby.refusals(), refusals, "the standby tried to write nothing");
    // B3 third fix pass: abandoning it is its primary's call too. Up front, in the
    // standard words, with no write attempted.
    let refused = standby
        .db()
        .execute("MERGE BRANCH r ABORT")
        .expect_err("a standby does not abandon its primary's merge");
    assert!(
        refused.is_physical_standby_write_refusal() && refused.to_string().contains(PHYSICAL_STANDBY_WRITE_REFUSED),
        "{refused}"
    );
    assert_eq!(standby.refusals(), refusals, "refused before the engine");
    assert!(intent_key(standby.db()), "it is still there");
    assert_eq!(standby.db().query("SELECT id FROM t", &[]).unwrap().len(), 1);

    standby.primary().execute("MERGE BRANCH r INTO main").unwrap();
    standby.sync();
    assert!(!intent_key(standby.db()), "the primary's completion replicated");
}

/// Spec R1 §3 (plan `PHYSICAL_STANDBY_REPLICATION.md` §D5): a physical
/// standby applies its primary's sealed values verbatim, so its key is its
/// primary's and is never rotated on its own. The store's one rotation entry
/// point, `StorageEngine::rotate_encryption_key`, refuses on the standby's
/// engine from its own open mode. Its primary — an embedded store no
/// replication port serves — is not refused for a standby's sake; once the
/// census of a replication source is attached to it, it is, naming the
/// standbys attached.
#[test]
fn key_rotation_is_refused_on_a_physical_standby() {
    let standby = Standby::engine_only(&["CREATE TABLE t (id INT PRIMARY KEY)"]);
    let error = standby.engine.rotate_encryption_key([9; 32]).unwrap_err().to_string();
    assert!(error.contains("is a physical standby"), "{error}");
    assert!(error.contains("recover --from-primary --full --replace"), "{error}");

    let primary = &standby.primary().storage;
    let unattached = primary.rotate_encryption_key([9; 32]).unwrap_err().to_string();
    assert!(
        !unattached.contains("standby"),
        "no replication port serves it: {unattached}"
    );
    primary.attach_replication_census(Arc::new(|| {
        vec!["node n at 127.0.0.1:41000 (streaming, applied through 7)".to_string()]
    }));
    let attached = primary.rotate_encryption_key([9; 32]).unwrap_err().to_string();
    assert!(attached.contains("serves 1 physical standby(s)"), "{attached}");
    assert!(attached.contains("node n at 127.0.0.1:41000"), "{attached}");
}

const STANDBY_ROWS: i64 = 1200;

fn standby_vector(seed: i64) -> Vec<f32> {
    (1..=16i64)
        .map(|d| {
            let rem = i16::try_from((seed * 7919 + d * 104_729 + seed * seed * d * 31) % 2003).unwrap();
            f32::from(rem) / 1000.0 - 1.0
        })
        .collect()
}

fn standby_literal(v: &[f32]) -> String {
    let parts: Vec<String> = v.iter().map(|x| format!("{x:.3}")).collect();
    format!("'[{}]'", parts.join(","))
}

fn standby_check(db: &EmbeddedDatabase, table: &str, base: i64, at: &str) {
    let ids = |sql: &str| -> Vec<i64> {
        let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("{at}: {sql}: {e}"));
        rows.iter()
            .map(|row| match row.values[0] {
                Value::Int8(id) => id,
                Value::Int4(id) => i64::from(id),
                ref other => panic!("{other:?}"),
            })
            .collect()
    };
    assert_eq!(
        ids(&format!("SELECT count(*) FROM {table}")),
        [STANDBY_ROWS],
        "{at}: {table}"
    );
    assert_eq!(
        ids(&format!("SELECT id FROM {table} WHERE id = {}", base + 77)),
        [base + 77],
        "{at}: {table}"
    );
    let mut group = ids(&format!("SELECT id FROM {table} WHERE grp = 7"));
    group.sort_unstable();
    let right: Vec<i64> = (0..STANDBY_ROWS / 50).map(|n| base + n * 50 + 7).collect();
    assert_eq!(group, right, "{at}: {table}");
    let mut hits = 0;
    for q in 0..10 {
        let to = standby_vector(1_000_000 + q);
        let distance = |id: i64| -> f32 { standby_vector(id).iter().zip(&to).map(|(a, b)| (a - b) * (a - b)).sum() };
        let mut near: Vec<(f32, i64)> = (1..=STANDBY_ROWS).map(|n| (distance(base + n), base + n)).collect();
        near.sort_by(|a, b| a.partial_cmp(b).unwrap());
        let found = ids(&format!(
            "SELECT id FROM {table} ORDER BY v <-> {} LIMIT 10",
            standby_literal(&to)
        ));
        hits += near.iter().take(10).filter(|(_, id)| found.contains(id)).count();
    }
    assert!(hits >= 85, "{at}: {table} finds {hits} of 100 nearest rows");
}

fn standby_check_ownership(standby: &Standby, table: &str, grp_index: &str, hnsw_index: &str, at: &str) {
    let art = standby.engine.art_indexes();
    assert!(art.index_exists(grp_index), "{at}: {grp_index} missing");
    assert_eq!(
        art.index_kind_and_table(grp_index).map(|(_, owner)| owner),
        Some(table.to_string()),
        "{at}: {grp_index} owner"
    );
    assert!(
        art.list_table_indexes(table)
            .iter()
            .any(|(name, _, _)| name == grp_index),
        "{at}: {table} list_table_indexes missing {grp_index}"
    );
    assert_eq!(
        art.index_entry_count(grp_index),
        Some(u64::try_from(STANDBY_ROWS).unwrap()),
        "{at}: {grp_index} entry count"
    );
    assert_eq!(
        art.pk_index_len(table),
        Some(usize::try_from(STANDBY_ROWS).unwrap()),
        "{at}: {table} pk_index_len"
    );
    let vec_idx = standby.engine.vector_indexes();
    assert!(
        vec_idx
            .indexes_on_table(table)
            .iter()
            .any(|(name, _)| name == hnsw_index),
        "{at}: {table} vector_indexes missing {hnsw_index}"
    );
    assert_eq!(
        vec_idx.get_metadata(hnsw_index).unwrap().table_name,
        table,
        "{at}: {hnsw_index} metadata table_name"
    );
}

/// Each table's rows with their nearest neighbours, by an index and by the test's own
/// arithmetic, after tables were swapped by renames on the primary.
#[test]
fn a_standbys_indexes_follow_tables_the_primary_renames() {
    let mut setup = Vec::new();
    for (table, base) in [("live", 0), ("fresh", 100_000)] {
        setup.push(format!(
            "CREATE TABLE {table} (id BIGINT PRIMARY KEY, grp INT, v VECTOR(16))"
        ));
        for from in (1..=STANDBY_ROWS).step_by(300) {
            let rows: Vec<String> = (from..from + 300)
                .map(|n| {
                    format!(
                        "({},{},{})",
                        base + n,
                        n % 50,
                        standby_literal(&standby_vector(base + n))
                    )
                })
                .collect();
            setup.push(format!("INSERT INTO {table} VALUES {}", rows.join(",")));
        }
        setup.push(format!("CREATE INDEX {table}_grp ON {table} (grp)"));
        setup.push(format!(
            "CREATE INDEX {table}_h ON {table} USING hnsw (v vector_l2_ops)"
        ));
    }
    let setup: Vec<&str> = setup.iter().map(String::as_str).collect();
    let standby = Standby::new(&setup);

    standby_check(standby.db(), "live", 0, "before");
    standby_check(standby.db(), "fresh", 100_000, "before");
    standby_check_ownership(&standby, "live", "live_grp", "live_h", "before");
    standby_check_ownership(&standby, "fresh", "fresh_grp", "fresh_h", "before");
    standby.run(&["ALTER TABLE live RENAME TO old", "ALTER TABLE fresh RENAME TO live"]);
    standby.sync();
    standby_check(standby.db(), "live", 100_000, "one by one");
    standby_check(standby.db(), "old", 0, "one by one");
    standby_check_ownership(&standby, "live", "fresh_grp", "fresh_h", "one by one");
    standby_check_ownership(&standby, "old", "live_grp", "live_h", "one by one");
    let fresh_art = standby.engine.art_indexes().list_table_indexes("fresh");
    assert!(fresh_art.is_empty(), "expected empty: {fresh_art:?}");
    let fresh_vec = standby.engine.vector_indexes().indexes_on_table("fresh");
    assert!(fresh_vec.is_empty(), "expected empty: {fresh_vec:?}");
    standby.run(&[
        "BEGIN",
        "ALTER TABLE live RENAME TO spare",
        "ALTER TABLE old RENAME TO live",
        "ALTER TABLE spare RENAME TO fresh",
        "COMMIT",
    ]);
    standby.sync();
    standby_check(standby.db(), "live", 0, "in a transaction");
    standby_check(standby.db(), "fresh", 100_000, "in a transaction");
    standby_check_ownership(&standby, "live", "live_grp", "live_h", "in a transaction");
    standby_check_ownership(&standby, "fresh", "fresh_grp", "fresh_h", "in a transaction");
    let old_art = standby.engine.art_indexes().list_table_indexes("old");
    assert!(old_art.is_empty(), "expected empty: {old_art:?}");
    let old_vec = standby.engine.vector_indexes().indexes_on_table("old");
    assert!(old_vec.is_empty(), "expected empty: {old_vec:?}");
    let spare_art = standby.engine.art_indexes().list_table_indexes("spare");
    assert!(spare_art.is_empty(), "expected empty: {spare_art:?}");
    let spare_vec = standby.engine.vector_indexes().indexes_on_table("spare");
    assert!(spare_vec.is_empty(), "expected empty: {spare_vec:?}");
    // What the primary writes afterwards goes to the right index as well.
    // No row of either table has it: the vectors repeat every 2003 seeds.
    let far = standby_vector(1500);
    standby.run(&[&format!(
        "INSERT INTO fresh VALUES (900001, 7, {})",
        standby_literal(&far)
    )]);
    standby.sync();
    let nearest = |table: &str| {
        let sql = format!(
            "SELECT id FROM {table} ORDER BY v <-> {} LIMIT 1",
            standby_literal(&far)
        );
        values(standby.db().query(&sql, &[]).unwrap())
    };
    assert_eq!(nearest("fresh"), [[Value::Int8(900_001)]]);
    assert_ne!(nearest("live"), [[Value::Int8(900_001)]]);
    assert_eq!(standby.refusals(), 0);
}

#[test]
fn standby_vector_index_follows_rename_column_and_same_txn_dml() {
    for persistent in [false, true] {
        let with_clause = if persistent { " WITH (persistent = true)" } else { "" };
        let mut setup = vec!["CREATE TABLE t (id BIGINT PRIMARY KEY, grp INT, v VECTOR(16))".to_string()];
        for from in (1..=STANDBY_ROWS).step_by(300) {
            let rows: Vec<String> = (from..from + 300)
                .map(|n| format!("({n},{},{})", n % 50, standby_literal(&standby_vector(n))))
                .collect();
            setup.push(format!("INSERT INTO t VALUES {}", rows.join(",")));
        }
        setup.push(format!(
            "CREATE INDEX t_h ON t USING hnsw (v vector_l2_ops){with_clause}"
        ));
        let setup_refs: Vec<&str> = setup.iter().map(String::as_str).collect();
        let standby = Standby::new(&setup_refs);

        standby.run(&[
            "BEGIN",
            "ALTER TABLE t RENAME COLUMN v TO v2",
            &format!(
                "INSERT INTO t VALUES (9001, 1, {})",
                standby_literal(&standby_vector(1501))
            ),
            &format!(
                "UPDATE t SET v2 = {} WHERE id = 10",
                standby_literal(&standby_vector(1502))
            ),
            "DELETE FROM t WHERE id = 11",
            "COMMIT",
        ]);
        standby.sync();

        assert_eq!(
            standby.engine.vector_indexes().indexes_on_table("t"),
            vec![("t_h".to_string(), "v2".to_string())],
            "persistent={persistent}"
        );
        let ann_id = |seed: i64| -> Vec<Vec<Value>> {
            values(
                standby
                    .db()
                    .query(
                        &format!(
                            "SELECT id FROM t ORDER BY v2 <-> {} LIMIT 1",
                            standby_literal(&standby_vector(seed))
                        ),
                        &[],
                    )
                    .unwrap(),
            )
        };
        assert_eq!(ann_id(1501), [[Value::Int8(9001)]], "persistent={persistent}");
        assert_eq!(ann_id(1502), [[Value::Int8(10)]], "persistent={persistent}");
        assert!(
            standby
                .db()
                .query("SELECT id FROM t WHERE id = 11", &[])
                .unwrap()
                .is_empty(),
            "persistent={persistent}: deleted row 11 must be absent"
        );

        // Subsequent autocommit DML must continue maintaining the renamed column's index.
        standby.run(&[&format!(
            "INSERT INTO t VALUES (9002, 2, {})",
            standby_literal(&standby_vector(1503))
        )]);
        standby.sync();
        assert_eq!(ann_id(1503), [[Value::Int8(9002)]], "persistent={persistent}");
        assert_eq!(standby.refusals(), 0);
    }
}

#[test]
fn standby_add_foreign_key_then_rename_to_registers_and_backfills_index() {
    let standby = Standby::new(&[
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "INSERT INTO p VALUES (10), (20)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT)",
        "INSERT INTO c VALUES (1, 10), (2, 20)",
    ]);

    standby.run(&[
        "BEGIN",
        "ALTER TABLE c ADD CONSTRAINT c_pid_fk FOREIGN KEY (pid) REFERENCES p(id)",
        "ALTER TABLE c RENAME TO c2",
        "COMMIT",
    ]);
    standby.sync();

    let c_art = standby.engine.art_indexes().list_table_indexes("c");
    assert!(c_art.is_empty(), "old name must have no indexes: {c_art:?}");
    let renamed_art = standby.engine.art_indexes().list_table_indexes("c2");
    assert!(
        renamed_art
            .iter()
            .any(|(name, _, _)| name == "c_pid_fk" || name == "c2_pid_fk"),
        "c2 must own FK index on standby: {renamed_art:?}"
    );
    assert_eq!(
        values(standby.db().query("SELECT id FROM c2 WHERE pid = 10", &[]).unwrap()),
        [[Value::Int4(1)]]
    );
    assert_eq!(
        values(standby.db().query("SELECT id FROM c2 WHERE pid = 20", &[]).unwrap()),
        [[Value::Int4(2)]]
    );
    assert_eq!(standby.refusals(), 0);
}

#[test]
fn standby_rename_create_same_fk_name_and_drop_readd_fk() {
    use heliosdb_nano::storage::ArtIndexType;

    let standby = Standby::new(&[
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "INSERT INTO p VALUES (10), (20)",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT, pid2 INT)",
        "INSERT INTO c VALUES (1, 10, 20)",
        "ALTER TABLE c ADD CONSTRAINT shared_fk FOREIGN KEY (pid) REFERENCES p(id)",
    ]);

    standby.run(&[
        "BEGIN",
        "ALTER TABLE c RENAME TO c2",
        "CREATE TABLE c (id INT PRIMARY KEY, pid INT, pid2 INT)",
        "ALTER TABLE c ADD CONSTRAINT shared_fk FOREIGN KEY (pid) REFERENCES p(id)",
        "INSERT INTO c VALUES (2, 20, 10)",
        "COMMIT",
    ]);
    standby.sync();

    for tbl in ["c", "c2"] {
        let idxs = standby.engine.art_indexes().list_table_indexes(tbl);
        assert!(
            idxs.iter()
                .any(|(_, kind, cols)| *kind == ArtIndexType::ForeignKey && cols == &["pid"]),
            "{tbl} must own FK index on standby: {idxs:?}"
        );
    }
    assert_eq!(
        values(standby.db().query("SELECT id FROM c WHERE pid = 20", &[]).unwrap()),
        [[Value::Int4(2)]]
    );
    assert_eq!(
        values(standby.db().query("SELECT id FROM c2 WHERE pid = 10", &[]).unwrap()),
        [[Value::Int4(1)]]
    );

    standby.run(&[
        "BEGIN",
        "ALTER TABLE c DROP CONSTRAINT shared_fk",
        "ALTER TABLE c ADD CONSTRAINT shared_fk FOREIGN KEY (pid2) REFERENCES p(id)",
        "COMMIT",
    ]);
    standby.sync();

    let c_idxs = standby.engine.art_indexes().list_table_indexes("c");
    assert!(
        c_idxs
            .iter()
            .any(|(_, kind, cols)| *kind == ArtIndexType::ForeignKey && cols == &["pid2"]),
        "standby c must have FK index on pid2: {c_idxs:?}"
    );
    assert!(
        !c_idxs
            .iter()
            .any(|(_, kind, cols)| *kind == ArtIndexType::ForeignKey && cols == &["pid"]),
        "standby c must not retain stale FK index on pid: {c_idxs:?}"
    );
    assert_eq!(
        values(standby.db().query("SELECT id FROM c WHERE pid2 = 10", &[]).unwrap()),
        [[Value::Int4(2)]]
    );
    assert_eq!(standby.refusals(), 0);
}

#[test]
fn probe_3c_standby_auto_fk_name_rename_create_and_cross_table() {
    use heliosdb_nano::storage::ArtIndexType;

    let standby = Standby::new(&[
        "CREATE TABLE p (id INT PRIMARY KEY)",
        "INSERT INTO p VALUES (10), (20)",
        "CREATE TABLE c_auto (id INT PRIMARY KEY, pid INT)",
        "INSERT INTO c_auto VALUES (1, 10)",
        "ALTER TABLE c_auto ADD FOREIGN KEY (pid) REFERENCES p(id)",
    ]);

    standby.run(&[
        "BEGIN",
        "ALTER TABLE c_auto RENAME TO c_auto2",
        "CREATE TABLE c_auto (id INT PRIMARY KEY, pid INT)",
        "ALTER TABLE c_auto ADD FOREIGN KEY (pid) REFERENCES p(id)",
        "INSERT INTO c_auto VALUES (2, 20)",
        "COMMIT",
    ]);
    standby.sync();

    for tbl in ["c_auto", "c_auto2"] {
        let idxs = standby.engine.art_indexes().list_table_indexes(tbl);
        assert!(
            idxs.iter()
                .any(|(_, k, cols)| *k == ArtIndexType::ForeignKey && cols.as_slice() == ["pid"]),
            "standby {tbl} missing auto-named FK index: {idxs:?}"
        );
    }
    assert_eq!(
        values(standby.db().query("SELECT id FROM c_auto WHERE pid = 20", &[]).unwrap()),
        [[Value::Int4(2)]]
    );
    assert_eq!(
        values(
            standby
                .db()
                .query("SELECT id FROM c_auto2 WHERE pid = 10", &[])
                .unwrap()
        ),
        [[Value::Int4(1)]]
    );
    assert_eq!(standby.refusals(), 0);
}

#[test]
fn probe_standby_rename_column_pk_unique_fk_and_genuine_drop_add() {
    use heliosdb_nano::storage::ArtIndexType;

    let standby = Standby::new(&[
        "CREATE TABLE parents (id INT PRIMARY KEY, code TEXT UNIQUE)",
        "INSERT INTO parents VALUES (1, 'c1'), (2, 'c2')",
        "CREATE TABLE children (id INT PRIMARY KEY, tag TEXT, pcode TEXT REFERENCES parents(code), CONSTRAINT ch_tag_uq UNIQUE (tag))",
        "INSERT INTO children VALUES (10, 't1', 'c1'), (20, 't2', 'c2')",
    ]);

    let initial_rebuilds = standby.rebuilds();

    // 4a. Rename PK column on children -> rebuilds must stay 0
    standby.run(&["ALTER TABLE children RENAME COLUMN id TO cid"]);
    standby.sync();
    assert_eq!(standby.rebuilds(), initial_rebuilds, "PK rename must not rebuild");
    assert_eq!(
        values(
            standby
                .db()
                .query("SELECT cid FROM children WHERE cid = 10", &[])
                .unwrap()
        ),
        [[Value::Int4(10)]]
    );

    // 4b. Rename named UNIQUE column on children -> rebuilds must stay 0
    standby.run(&["ALTER TABLE children RENAME COLUMN tag TO label"]);
    standby.sync();
    assert_eq!(standby.rebuilds(), initial_rebuilds, "UNIQUE rename must not rebuild");
    assert_eq!(
        values(
            standby
                .db()
                .query("SELECT label FROM children WHERE label = 't2'", &[])
                .unwrap()
        ),
        [[Value::String("t2".to_string())]]
    );

    // 4c. Rename parent referenced column + child FK column in ONE batch -> rebuilds must stay 0
    standby.run(&[
        "BEGIN",
        "ALTER TABLE parents RENAME COLUMN code TO p_code",
        "ALTER TABLE children RENAME COLUMN pcode TO parent_code",
        "COMMIT",
    ]);
    standby.sync();
    assert_eq!(
        standby.rebuilds(),
        initial_rebuilds,
        "in-batch parent+child FK column rename must not rebuild"
    );
    assert_eq!(
        values(
            standby
                .db()
                .query("SELECT cid FROM children WHERE parent_code = 'c2'", &[])
                .unwrap()
        ),
        [[Value::Int4(20)]]
    );

    // 4d. Genuine DROP CONSTRAINT + ADD CONSTRAINT with SAME name on DIFFERENT column -> MUST rebuild!
    standby.run(&[
        "BEGIN",
        "ALTER TABLE children DROP CONSTRAINT ch_tag_uq",
        "ALTER TABLE children ADD CONSTRAINT ch_tag_uq UNIQUE (parent_code)",
        "COMMIT",
    ]);
    standby.sync();
    assert!(
        standby.rebuilds() > initial_rebuilds,
        "DROP+ADD same constraint name on different column MUST trigger rebuild, got rebuilds={}",
        standby.rebuilds()
    );
    let ch_idxs = standby.engine.art_indexes().list_table_indexes("children");
    assert!(
        ch_idxs
            .iter()
            .any(|(_, k, cols)| *k == ArtIndexType::Unique && cols.as_slice() == ["parent_code"]),
        "standby must have rebuilt UNIQUE index on parent_code: {ch_idxs:?}"
    );
    assert!(
        !ch_idxs
            .iter()
            .any(|(_, k, cols)| *k == ArtIndexType::Unique && cols.as_slice() == ["label"]),
        "standby must not keep stale UNIQUE index on label: {ch_idxs:?}"
    );
    assert_eq!(standby.refusals(), 0);
}

#[test]
fn standby_parent_rename_then_drop_cascade_retires_child_fk_indexes() {
    let standby = Standby::new(&[
        "CREATE TABLE p_sep (id INT PRIMARY KEY)",
        "INSERT INTO p_sep VALUES (10)",
        "CREATE TABLE c_sep (id INT PRIMARY KEY, pid INT)",
        "ALTER TABLE c_sep ADD CONSTRAINT c_sep_fk FOREIGN KEY (pid) REFERENCES p_sep(id)",
        "INSERT INTO c_sep VALUES (1, 10)",
        "CREATE TABLE p_one (id INT PRIMARY KEY)",
        "INSERT INTO p_one VALUES (20)",
        "CREATE TABLE c_one (id INT PRIMARY KEY, pid INT)",
        "ALTER TABLE c_one ADD CONSTRAINT c_one_fk FOREIGN KEY (pid) REFERENCES p_one(id)",
        "INSERT INTO c_one VALUES (2, 20)",
    ]);

    // Separate sync batches: rename parent, sync, then DROP CASCADE, sync.
    standby.run(&["ALTER TABLE p_sep RENAME TO p_sep2"]);
    standby.sync();
    standby.run(&["DROP TABLE p_sep2 CASCADE"]);
    standby.sync();
    assert!(
        !standby
            .engine
            .art_indexes()
            .list_table_indexes("c_sep")
            .iter()
            .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
        "standby c_sep leaked FK ART index after separate-batch parent rename + DROP CASCADE"
    );

    // Single-transaction batch: rename parent + DROP CASCADE in one commit.
    standby.run(&[
        "BEGIN",
        "ALTER TABLE p_one RENAME TO p_one2",
        "DROP TABLE p_one2 CASCADE",
        "COMMIT",
    ]);
    standby.sync();
    assert!(
        !standby
            .engine
            .art_indexes()
            .list_table_indexes("c_one")
            .iter()
            .any(|(_, k, _)| *k == ArtIndexType::ForeignKey),
        "standby c_one leaked FK ART index after single-txn parent rename + DROP CASCADE"
    );
    assert_eq!(standby.refusals(), 0);
}

fn standby_ids(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    let mut out: Vec<i64> = db
        .query(sql, &[])
        .unwrap_or_else(|e| panic!("standby query `{sql}`: {e}"))
        .into_iter()
        .map(|row| match &row.values[0] {
            Value::Int2(n) => i64::from(*n),
            Value::Int4(n) => i64::from(*n),
            Value::Int8(n) => *n,
            other => panic!("expected integer from `{sql}`, got {other:?}"),
        })
        .collect();
    out.sort_unstable();
    out
}

fn standby_fk_names(engine: &StorageEngine, table: &str) -> Vec<String> {
    engine
        .art_indexes()
        .list_table_indexes(table)
        .into_iter()
        .filter(|(_, k, _)| *k == ArtIndexType::ForeignKey)
        .map(|(n, _, _)| n)
        .collect()
}

#[test]
fn probe4a_standby_rename_create_drop_cascade_single_txn_and_multi_batch() {
    let standby = Standby::new(&[
        "CREATE TABLE p_s (id INT PRIMARY KEY)",
        "INSERT INTO p_s VALUES (10)",
        "CREATE TABLE c_s (id INT PRIMARY KEY, pid INT)",
        "ALTER TABLE c_s ADD CONSTRAINT cs_fk FOREIGN KEY (pid) REFERENCES p_s(id)",
        "INSERT INTO c_s VALUES (1, 10)",
        "CREATE TABLE p_m (id INT PRIMARY KEY)",
        "INSERT INTO p_m VALUES (20)",
        "CREATE TABLE c_m (id INT PRIMARY KEY, pid INT)",
        "ALTER TABLE c_m ADD CONSTRAINT cm_fk FOREIGN KEY (pid) REFERENCES p_m(id)",
        "INSERT INTO c_m VALUES (2, 20)",
    ]);

    // 1. Single-transaction replay
    standby.run(&[
        "BEGIN",
        "ALTER TABLE p_s RENAME TO p_s2",
        "CREATE TABLE p_s (id INT PRIMARY KEY)",
        "INSERT INTO p_s VALUES (100)",
        "CREATE TABLE c_s2 (id INT PRIMARY KEY, pid INT)",
        "ALTER TABLE c_s2 ADD CONSTRAINT cs2_fk FOREIGN KEY (pid) REFERENCES p_s(id)",
        "INSERT INTO c_s2 VALUES (10, 100)",
        "DROP TABLE p_s2 CASCADE",
        "COMMIT",
    ]);
    standby.sync();

    assert!(
        standby_fk_names(&standby.engine, "c_s").is_empty(),
        "standby c_s leaked FK index after single-txn RENAME+CREATE+DROP CASCADE"
    );
    assert!(standby.engine.art_indexes().get_fk_info("cs_fk").is_none());
    let cs2_fks = standby_fk_names(&standby.engine, "c_s2");
    assert_eq!(cs2_fks.len(), 1, "standby c_s2 missing FK index: {cs2_fks:?}");
    assert_eq!(
        standby.engine.art_indexes().get_fk_info("cs2_fk").unwrap().ref_table,
        "p_s"
    );
    assert_eq!(standby_ids(standby.db(), "SELECT id FROM p_s"), [100]);
    assert_eq!(standby_ids(standby.db(), "SELECT id FROM c_s2 WHERE pid = 100"), [10]);
    assert!(standby.db().query("SELECT * FROM p_s2", &[]).is_err());

    // 2. Multi-batch replay (sync between each step)
    standby.run(&["ALTER TABLE p_m RENAME TO p_m2"]);
    standby.sync();
    standby.run(&[
        "CREATE TABLE p_m (id INT PRIMARY KEY)",
        "INSERT INTO p_m VALUES (200)",
        "CREATE TABLE c_m2 (id INT PRIMARY KEY, pid INT)",
        "ALTER TABLE c_m2 ADD CONSTRAINT cm2_fk FOREIGN KEY (pid) REFERENCES p_m(id)",
        "INSERT INTO c_m2 VALUES (20, 200)",
    ]);
    standby.sync();
    standby.run(&["DROP TABLE p_m2 CASCADE"]);
    standby.sync();

    assert!(
        standby_fk_names(&standby.engine, "c_m").is_empty(),
        "standby c_m leaked FK index after multi-batch RENAME+CREATE+DROP CASCADE"
    );
    assert!(standby.engine.art_indexes().get_fk_info("cm_fk").is_none());
    let multi_c_m2_fks = standby_fk_names(&standby.engine, "c_m2");
    assert_eq!(
        multi_c_m2_fks.len(),
        1,
        "standby c_m2 missing FK index: {multi_c_m2_fks:?}"
    );
    assert_eq!(
        standby.engine.art_indexes().get_fk_info("cm2_fk").unwrap().ref_table,
        "p_m"
    );
    assert_eq!(standby_ids(standby.db(), "SELECT id FROM p_m"), [200]);
    assert_eq!(standby_ids(standby.db(), "SELECT id FROM c_m2 WHERE pid = 200"), [20]);
    assert!(standby.db().query("SELECT * FROM p_m2", &[]).is_err());
    assert_eq!(standby.refusals(), 0);
}
