//! Dump Manager for HeliosDB-Lite Multi-User ACID In-Memory Mode (v3.1.0)
//!
//! Provides memory-to-disk persistence with full and incremental dumps,
//! compression, checksumming, and restore functionality.
//!
//! ## Features
//! - Full and incremental dumps with append mode
//! - Zstandard and LZ4 compression support
//! - CRC32 checksum validation
//! - Concurrent read-only restores
//! - >100MB/s throughput target
//! - Dirty state tracking for incremental dumps

use super::format::{CompressionType, DUMP_MAGIC_NUMBER, DUMP_VERSION};
// HDB-005: the SQL-text dump's one serializer. The binary paths below do not
// use it — only `create_sql_dump` does.
use super::partition_links::{LeftOutCopies, PartitionLinksDump};
use super::sql_text;
use crate::sql::partition::PartitionStrategy;
use crate::storage::ArtIndexManager;
use crate::{Error, Result, Schema, Tuple};
use parking_lot::{Mutex, RwLock};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};
use std::collections::{BTreeMap, BTreeSet, HashMap, HashSet};
use std::fs::{File, OpenOptions};
use std::io::{BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::{Instant, SystemTime};
use tracing::{debug, info, warn};

/// Dump type identifier
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DumpType {
    /// Full dump (all data)
    Full,
    /// Incremental dump (changes only)
    Incremental,
}

/// Metadata for a single dump operation
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DumpMetadata {
    /// Unique dump ID
    pub dump_id: u64,
    /// Creation timestamp
    pub created_at: SystemTime,
    /// Dump type (Full/Incremental)
    pub dump_type: DumpType,
    /// Number of tables dumped
    pub table_count: u32,
    /// Total rows dumped
    pub total_rows: u64,
    /// Compressed size in bytes
    pub compressed_size: u64,
    /// Uncompressed size in bytes
    pub uncompressed_size: u64,
    /// CRC32 checksum (hex string)
    pub checksum: String,
    /// Number of appends to this dump
    pub append_count: u32,
    /// Compression the ROW BATCHES in this file are encoded with.
    ///
    /// `None` means the file records nothing — every format-v1 file (the field
    /// did not exist), and the header-less incremental dumps whose 8 KB
    /// placeholder is never filled in. Restore falls back to frame detection
    /// there; see `DumpManager::decompress_batch`.
    ///
    /// HDB-003 1b: restore used to decompress with the RESTORING manager's
    /// configured compression, so a dump written by `dump_full_uncompressed`
    /// could not be read back by the default (zstd) manager.
    #[serde(default)]
    pub compression: Option<CompressionType>,
}

impl DumpMetadata {
    /// Create new metadata
    pub fn new(dump_id: u64, dump_type: DumpType) -> Self {
        Self {
            dump_id,
            created_at: SystemTime::now(),
            dump_type,
            table_count: 0,
            total_rows: 0,
            compressed_size: 0,
            uncompressed_size: 0,
            checksum: String::new(),
            append_count: 0,
            compression: None,
        }
    }
}

/// Index metadata for dumps
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct IndexMetadata {
    /// Index name
    pub name: String,
    /// Index type (e.g., "btree", "hash", "gin")
    pub index_type: String,
    /// Columns in index
    pub columns: Vec<String>,
    /// Is unique index
    pub is_unique: bool,
}

/// v10.12: the schema objects that live OUTSIDE a table's `Schema` and its
/// constraint record — sequences, SERIAL / IDENTITY columns, every user index
/// (ordinary, UNIQUE, expression, HNSW with its metric) and views.
///
/// Before this, a dump carried none of them: the per-table index list reported
/// vector indexes only, the dump module had no code for sequences or views, and
/// a SERIAL column came back as a plain integer. After a restore an INSERT
/// without its key failed, a duplicate the unique index used to reject was
/// accepted, the views were gone and every sequence restarted at 1.
///
/// Both formats carry the same value: the SQL writer renders it through
/// `sql_text` (sequences before the tables, `setval`, indexes after the data,
/// views last) and the binary writer (format v3) stores it as one `SCHM`
/// section before the end marker. Restore replays it AFTER the rows are in, so
/// a `CREATE UNIQUE INDEX` validates the restored rows through the normal path.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct SchemaObjects {
    /// `CREATE SEQUENCE` objects with their position.
    pub sequences: Vec<SequenceDump>,
    /// `(table, columns)` declared SERIAL or `GENERATED … AS IDENTITY`.
    pub identity_columns: Vec<(String, Vec<String>)>,
    /// Every user index, in the order it is to be recreated.
    pub indexes: Vec<IndexDump>,
    /// Plain views, in creation order (a view may read an earlier one).
    pub views: Vec<ViewDump>,
    /// Objects the dump does NOT carry, one human-readable line each
    /// (materialized views, triggers, …). Written into the SQL header and
    /// reported by restore as warnings, never dropped silently.
    pub not_carried: Vec<String>,
    /// Row-level security, per table: the statements that recreate its
    /// policies and switches. Appended last: a dump written before the field
    /// existed is read without it ([`SchemaObjects::from_dump_bytes`]).
    pub row_security: Vec<RowSecurityDump>,
    /// The `COMMENT ON` statements of the stored comments, tables before their
    /// columns. Not part of the bincode layout above (a file written before
    /// comments were stored has none): the binary writer appends them after it
    /// in the `SCHM` section, where a reader that does not know them stops.
    #[serde(skip)]
    pub comments: Vec<CommentDump>,
}

/// One stored comment, as the statement that makes it again.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CommentDump {
    /// The table the comment belongs to (its own, a column's, a constraint's).
    pub table: Option<String>,
    /// `COMMENT ON … IS '…';`
    pub statement: String,
}

/// One table's row-level security, as statements.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RowSecurityDump {
    /// The table.
    pub table: String,
    /// `CREATE POLICY …;` and `ALTER TABLE … ROW LEVEL SECURITY;`, in order.
    pub statements: Vec<String>,
}

/// [`SchemaObjects`] as written before `row_security` existed.
#[derive(Deserialize)]
struct SchemaObjectsWithoutRowSecurity {
    sequences: Vec<SequenceDump>,
    identity_columns: Vec<(String, Vec<String>)>,
    indexes: Vec<IndexDump>,
    views: Vec<ViewDump>,
    not_carried: Vec<String>,
}

/// The partitioning of one table in a dump: a partitioned table has a
/// strategy and key columns, a partition has a parent and a bound. A table can
/// be both.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct PartitionDump {
    /// The table.
    pub table: String,
    /// `RANGE`, `LIST` or `HASH`, for a partitioned table.
    pub strategy: Option<String>,
    /// Its partition key columns.
    pub key_columns: Vec<String>,
    /// The partitioned table holds rows of its own that are not in a partition.
    pub unrouted_rows: bool,
    /// The partitioned table this table is a partition of.
    pub parent: Option<String>,
    /// The partition's bound, as SQL (`FOR VALUES …` or `DEFAULT`).
    pub bound: Option<String>,
}

/// The stored partitioning records of one table in a dump, for what its [`PartitionDump`]
/// has no field for: expressions and collations in the key, the hash functions, automatic
/// partitions, a lifecycle, vector clusters, the tables that follow it by reference. They
/// come after the partitions in the `PART` section, where an older build does not read.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PartitionRecordsDump {
    /// The table.
    pub table: String,
    /// Each record's kind and value.
    pub records: Vec<(String, Vec<u8>)>,
}

/// Of the tables `selected` for a dump in SQL, those written as one table with the rows of
/// all their partitions: the ones `PARTITION BY VECTOR` or `REFERENCE`, which make their
/// partitions, and for PostgreSQL the ones it cannot partition in the same way.
fn tables_written_whole<D: DatabaseInterface>(
    db: &D,
    partitions: &[PartitionDump],
    selected: &[String],
    postgres: bool,
) -> Result<HashSet<String>> {
    let mut whole = HashSet::new();
    for table in partitions
        .iter()
        .filter(|p| p.strategy.is_some() && selected.contains(&p.table))
    {
        let makes_its_own = table
            .strategy
            .as_deref()
            .and_then(PartitionStrategy::from_keyword)
            .is_some_and(PartitionStrategy::makes_its_partitions);
        let is_whole = makes_its_own
            || (postgres
                && db.get_partition_declaration(&table.table, false)?.is_some()
                && db.get_partition_declaration(&table.table, true)?.is_none());
        if is_whole {
            whole.insert(table.table.clone());
        }
    }
    Ok(whole)
}

/// The partitions at any depth under a table of `whole`, by name, with the topmost such
/// table: the dump has their rows there, and nothing else of them.
fn partitions_written_with_their_table(
    partitions: &[PartitionDump],
    whole: &HashSet<String>,
) -> HashMap<String, String> {
    let above: HashMap<&str, &str> = partitions
        .iter()
        .filter_map(|p| Some((p.table.as_str(), p.parent.as_deref()?)))
        .collect();
    let mut within = HashMap::new();
    for table in above.keys() {
        let mut at = *table;
        // No hierarchy is deeper; a record that names a table above itself must not hang.
        for _ in 0..64 {
            let Some(parent) = above.get(at) else {
                break;
            };
            at = parent;
            if whole.contains(at) {
                within.insert((*table).to_string(), at.to_string());
            }
        }
    }
    within
}

/// Can PostgreSQL have foreign key `fk` of `table`? Only the key that a table is partitioned
/// by REFERENCE with may point to columns that nothing but an index of ours makes a key.
fn is_key_without_us<D: DatabaseInterface>(
    db: &D,
    table: &str,
    fk: &crate::sql::ForeignKeyConstraint,
    objects: &SchemaObjects,
) -> Result<bool> {
    let follows = db.get_partition_declaration(table, false)?.and_then(|d| d.foreign_key);
    if follows.as_deref() != Some(fk.name.as_str()) || fk.references_columns.is_empty() {
        return Ok(true);
    }
    let is_referenced = |columns: &[&str]| {
        columns.len() == fk.references_columns.len()
            && fk
                .references_columns
                .iter()
                .all(|r| columns.iter().any(|c| c.eq_ignore_ascii_case(r)))
    };
    let schema = db.get_table_schema(&fk.references_table)?;
    let primary: Vec<&str> = schema
        .columns
        .iter()
        .filter(|c| c.primary_key)
        .map(|c| c.name.as_str())
        .collect();
    let constraints = db.get_table_constraints(&fk.references_table)?;
    Ok(is_referenced(&primary)
        || schema.columns.iter().any(|c| c.unique && is_referenced(&[&c.name]))
        || constraints
            .unique_constraints
            .iter()
            // Each column of a composite primary key has a record of its own as well.
            .any(|u| !u.is_primary_key && is_referenced(&u.columns.iter().map(String::as_str).collect::<Vec<_>>()))
        || objects.indexes.iter().any(|i| {
            // The key of a partial index has its condition in it and matches no column.
            i.unique
                && i.table == fk.references_table
                && is_referenced(&i.key.split(',').map(|c| c.trim().trim_matches('"')).collect::<Vec<_>>())
        }))
}

/// The partitions PostgreSQL would refuse rows for, because its hash functions choose others,
/// with the table their rows are loaded through instead: the topmost one above them that is
/// partitioned by HASH with this database's own functions.
fn partitions_of_our_own_hash<D: DatabaseInterface>(
    db: &D,
    partitions: &[PartitionDump],
) -> Result<HashMap<String, String>> {
    let mut hashed: HashSet<&str> = HashSet::new();
    for table in partitions.iter().filter(|p| p.strategy.as_deref() == Some("HASH")) {
        let declared = db.get_partition_declaration(&table.table, false)?;
        if declared.and_then(|d| d.hash_mode) != Some(crate::sql::partition::PartitionHashMode::Postgres) {
            hashed.insert(&table.table);
        }
    }
    let mut through = HashMap::new();
    if hashed.is_empty() {
        return Ok(through);
    }
    let above: HashMap<&str, &str> = partitions
        .iter()
        .filter_map(|p| Some((p.table.as_str(), p.parent.as_deref()?)))
        .collect();
    for table in above.keys() {
        let mut at = *table;
        let mut topmost = None;
        while let Some(parent) = above.get(at) {
            at = parent;
            if hashed.contains(at) {
                topmost = Some(at);
            }
        }
        if let Some(topmost) = topmost {
            through.insert((*table).to_string(), topmost.to_string());
        }
    }
    Ok(through)
}

/// Shard-key or shard-local table declaration carried in a logical dump (`SHRD` section).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct ShardTableDump {
    pub table: String,
    pub key_columns: Vec<String>,
    pub is_local: bool,
}

impl SchemaObjects {
    /// Decode the schema-objects section of a dump, of this format or the one
    /// before row-level security was carried.
    pub fn from_dump_bytes(bytes: &[u8]) -> std::result::Result<Self, bincode::Error> {
        bincode::deserialize::<Self>(bytes).or_else(|current| {
            match bincode::deserialize::<SchemaObjectsWithoutRowSecurity>(bytes) {
                Ok(old) => Ok(Self {
                    sequences: old.sequences,
                    identity_columns: old.identity_columns,
                    indexes: old.indexes,
                    views: old.views,
                    not_carried: old.not_carried,
                    row_security: Vec::new(),
                    comments: Vec::new(),
                }),
                Err(_) => Err(current),
            }
        })
    }

    /// True when there is nothing to write.
    pub fn is_empty(&self) -> bool {
        self.sequences.is_empty()
            && self.identity_columns.is_empty()
            && self.indexes.is_empty()
            && self.views.is_empty()
            && self.not_carried.is_empty()
            && self.row_security.is_empty()
            && self.comments.is_empty()
    }

    /// The identity columns recorded for `table`.
    pub fn identity_for(&self, table: &str) -> &[String] {
        self.identity_columns
            .iter()
            .find(|(t, _)| t == table)
            .map(|(_, cols)| cols.as_slice())
            .unwrap_or(&[])
    }
}

/// One statement that recreates a trigger, the function a trigger runs, or a
/// trigger's disabled state.
///
/// Written after everything else and replayed last, so the restored rows do
/// not fire the triggers. The SQL dump writes the statements as they are; the
/// binary dump stores them as one `TRGS` section before the end marker, which
/// is written only when the database has triggers (a build that does not
/// know the section refuses such a file instead of restoring it without its
/// triggers).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TriggerDump {
    /// The statement, without a trailing `;`.
    pub statement: String,
    /// The statement is not PostgreSQL's spelling (an inline MySQL or SQLite
    /// trigger body): a dump for PostgreSQL lists it instead of writing it.
    pub inline_body: bool,
    /// The table and the name of the trigger, `None` for a function. Not in the file.
    #[serde(skip)]
    pub trigger: Option<(String, String)>,
}

/// One `CREATE SEQUENCE` and its current position.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct SequenceDump {
    /// Sequence name.
    pub name: String,
    /// `smallint` | `integer` | `bigint`.
    pub data_type: String,
    /// START WITH.
    pub start_value: i64,
    /// INCREMENT BY.
    pub increment_by: i64,
    /// MINVALUE.
    pub min_value: i64,
    /// MAXVALUE.
    pub max_value: i64,
    /// CACHE.
    pub cache: i64,
    /// CYCLE.
    pub cycle: bool,
    /// The value last handed out, `None` when `nextval` was never called.
    pub last_value: Option<i64>,
}

/// One user index, as the SQL that recreates it.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct IndexDump {
    /// Table the index is on.
    pub table: String,
    /// Index name.
    pub name: String,
    /// `CREATE UNIQUE INDEX`.
    pub unique: bool,
    /// Access method (`btree`, `hash`, `gin`, `hnsw`, …).
    pub method: String,
    /// The key list exactly as it goes between the parentheses, already
    /// quoted (`"a", "b"`, `lower(email)`, `"emb" vector_cosine_ops`). A partial
    /// index carries its predicate here too, after the key list:
    /// `"email") WHERE (deleted_at IS NULL`, so the statement reads
    /// `… ("email") WHERE (deleted_at IS NULL);` and the stored layout of a
    /// dump does not change.
    pub key: String,
    /// Extra `WITH (…)` options, verbatim, or empty.
    pub with_options: String,
}

/// One plain view.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ViewDump {
    /// View name.
    pub name: String,
    /// The defining SELECT, as stored.
    pub query_sql: String,
}

/// Secret material used to seal or open an `HBAK0001` encrypted backup stream.
#[derive(Clone)]
pub enum DumpEncryptionSecret {
    /// A raw 256-bit key: wraps the key of a new backup, and opens a backup wrapped under it or, from a
    /// release up to 5.5.0, sealed under it.
    Dek([u8; 32]),
    /// Operator passphrase (stretched with Argon2id per backup stream).
    Passphrase(String),
    /// The keys of a database: what its own backups are sealed and opened with.
    Keyring(crate::crypto::BackupKeyring),
}

impl std::fmt::Debug for DumpEncryptionSecret {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Dek(_) => f.write_str("DumpEncryptionSecret::Dek([REDACTED])"),
            Self::Passphrase(_) => f.write_str("DumpEncryptionSecret::Passphrase([REDACTED])"),
            Self::Keyring(keys) => write!(f, "DumpEncryptionSecret::{keys:?}"),
        }
    }
}

/// Additional options for format-v4 complete dumps and online backups.
#[derive(Debug, Clone, Default)]
pub struct DumpExtraOptions {
    /// Include `ALTER SYSTEM` persistent overrides (`heliosdb.auto.toml`).
    pub with_settings: bool,
    /// Include non-main database branches and their row/schema deltas.
    pub with_branches: bool,
    /// Include MVCC version history at or after this logical timestamp (`Some(0)` = all retained history).
    pub history_since: Option<u64>,
    /// Refresh materialized views on restore instead of carrying precomputed rows.
    pub refresh_mvs_on_restore: bool,
    /// Explicit backup encryption override (`None` = encrypt automatically when DB is encrypted).
    pub encrypt: Option<bool>,
    /// Allow writing an unsealed backup from an encrypted database (`--allow-plaintext`).
    pub allow_plaintext: bool,
    /// Omit role records (`meta:role:*`) when exporting (`--no-roles` / role-less restore tests).
    pub no_roles: bool,
    /// Explicit passphrase or key override for sealing a backup of an unencrypted database.
    pub secret: Option<DumpEncryptionSecret>,
}

/// One materialized view carried in a v4 `OBJS` dump section.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct MaterializedViewDump {
    /// Materialized view name.
    pub name: String,
    /// Serialized `MaterializedViewMetadata` record (`meta:mv:{name}`).
    pub metadata_bytes: Vec<u8>,
    /// Internal backing table name (`_mv_{name}`).
    pub data_table: String,
    /// Backing table schema.
    pub schema: Schema,
    /// Carried rows when `!refresh_on_restore`.
    pub rows: Vec<Tuple>,
    /// When `true`, restore executes `REFRESH MATERIALIZED VIEW` instead of inserting `rows`.
    pub refresh_on_restore: bool,
}

/// Format-v4 `OBJS` payload carrying all database-wide catalog objects, materialized views,
/// optional settings, optional branch deltas, and optional version history.
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct ExtendedDumpObjects {
    /// Pre-schema catalog records (`meta:schema:*`, `meta:database:*`, `meta:enum_type:*`,
    /// `meta:role:*`, `meta:role_oid_next`, `meta:tenant:*`, `meta:tenantplan:*`,
    /// `meta:function:*`, `meta:procedure:*`) as `(key, logical_plaintext_bytes)`.
    pub pre_schema_records: Vec<(Vec<u8>, Vec<u8>)>,
    /// Post-schema catalog records (`meta:acl:*`, `meta:relowner:*`, `meta:viewsec:*`, `meta:rule:*`).
    pub post_schema_records: Vec<(Vec<u8>, Vec<u8>)>,
    /// Materialized views (definitions + carried rows or refresh flag).
    pub materialized_views: Vec<MaterializedViewDump>,
    /// Optional `ALTER SYSTEM` persistent TOML content (`--with-settings`).
    pub alter_system_toml: Option<String>,
    /// Optional branch catalog & overlay records (`branch:*`, `bdata:*`, `bdel:*`, `bmeta:*`).
    pub branch_records: Vec<(Vec<u8>, Vec<u8>)>,
    /// Optional MVCC history records (`snapshot:*`, `v:*`, `v_idx:*`, `cath:*`).
    pub history_records: Vec<(Vec<u8>, Vec<u8>)>,
}

impl ExtendedDumpObjects {
    /// True when every collection is empty.
    pub fn is_empty(&self) -> bool {
        self.pre_schema_records.is_empty()
            && self.post_schema_records.is_empty()
            && self.materialized_views.is_empty()
            && self.alter_system_toml.is_none()
            && self.branch_records.is_empty()
            && self.history_records.is_empty()
    }

    /// Which of rules, owners and grants it holds. A restore of some of the tables leaves
    /// them out.
    fn rules_owners_grants(&self) -> Vec<&'static str> {
        let mut held = Vec::new();
        for (key, _) in &self.post_schema_records {
            let what = if key.starts_with(b"meta:rule:") {
                "rules"
            } else if key.starts_with(b"meta:acl:owner:") {
                "owners"
            } else if key.starts_with(b"meta:acl:") {
                "grants"
            } else {
                continue;
            };
            if !held.contains(&what) {
                held.push(what);
            }
        }
        held
    }
}

/// Dirty state tracker for incremental dumps
pub struct DirtyTracker {
    /// Last dump timestamp
    last_dump_time: Arc<Mutex<Option<Instant>>>,
    /// Dirty flag
    dirty: Arc<RwLock<bool>>,
    /// Dirty tables since last dump
    dirty_tables: Arc<RwLock<HashSet<String>>>,
}

impl DirtyTracker {
    /// Create new dirty tracker
    pub fn new() -> Self {
        Self {
            last_dump_time: Arc::new(Mutex::new(None)),
            dirty: Arc::new(RwLock::new(false)),
            dirty_tables: Arc::new(RwLock::new(HashSet::new())),
        }
    }

    /// Mark database as dirty
    pub fn mark_dirty(&self) {
        *self.dirty.write() = true;
    }

    /// Mark specific table as dirty
    pub fn mark_table_dirty(&self, table: &str) {
        self.dirty_tables.write().insert(table.to_string());
        self.mark_dirty();
    }

    /// Check if database is dirty
    pub fn is_dirty(&self) -> bool {
        *self.dirty.read()
    }

    /// Get list of dirty tables
    pub fn get_dirty_tables(&self) -> Vec<String> {
        self.dirty_tables.read().iter().cloned().collect()
    }

    /// Clear dirty state
    pub fn clear_dirty(&self) {
        *self.dirty.write() = false;
        self.dirty_tables.write().clear();
        *self.last_dump_time.lock() = Some(Instant::now());
    }

    /// Get time since last dump
    pub fn time_since_last_dump(&self) -> Option<std::time::Duration> {
        self.last_dump_time.lock().map(|t| t.elapsed())
    }
}

impl Default for DirtyTracker {
    fn default() -> Self {
        Self::new()
    }
}

/// Database interface for dump operations
pub trait DatabaseInterface: Send + Sync {
    /// List all tables
    fn list_tables(&self) -> Result<Vec<String>>;

    /// Get table schema
    fn get_table_schema(&self, table: &str) -> Result<Schema>;

    /// Scan all rows in a table
    fn scan_table(&self, table: &str) -> Result<Vec<Tuple>>;

    /// Get table indexes
    fn get_table_indexes(&self, table: &str) -> Result<Vec<IndexMetadata>>;

    /// Table-level constraints (FK / CHECK / UNIQUE) — separate from the schema in the catalog.
    ///
    /// `Schema` carries only the COLUMN flags (`primary_key`, `unique`,
    /// `nullable`); every FOREIGN KEY, CHECK and table-level UNIQUE lives in a
    /// side record (`catalog.load_table_constraints`). A dump that serialises
    /// the schema alone therefore drops them all — HDB-003.
    ///
    /// Defaulted so out-of-tree implementors keep compiling; an implementor
    /// that does not override it produces constraint-free dumps, exactly as
    /// before.
    fn get_table_constraints(&self, table: &str) -> Result<crate::sql::TableConstraints> {
        let _ = table;
        Ok(Default::default())
    }

    /// v10.12: sequences, identity columns, every user index and views.
    ///
    /// Defaulted to nothing so out-of-tree implementors keep compiling; such
    /// an implementor dumps exactly what it did before. When this reports an
    /// index, the per-table [`Self::get_table_indexes`] entry of the same name
    /// is not written a second time.
    fn get_schema_objects(&self) -> Result<SchemaObjects> {
        Ok(SchemaObjects::default())
    }

    /// The statements that recreate the triggers and the functions they run,
    /// in the order they are to be replayed. Defaulted to none.
    fn get_trigger_statements(&self) -> Result<Vec<TriggerDump>> {
        Ok(Vec::new())
    }

    /// The partitioned tables and partitions of the database. Defaulted to
    /// none, like [`Self::get_schema_objects`].
    fn get_partitions(&self) -> Result<Vec<PartitionDump>> {
        Ok(Vec::new())
    }

    /// The stored records of the partitioned tables. Defaulted to none.
    fn get_partition_records(&self) -> Result<Vec<PartitionRecordsDump>> {
        Ok(Vec::new())
    }

    /// Which indexes, triggers and foreign keys of a partition are copies of one of a table
    /// above it. Defaulted to none: a dump in SQL then has a statement for each.
    fn get_partition_links(&self) -> Result<Vec<PartitionLinksDump>> {
        Ok(Vec::new())
    }

    /// The rewrite rules, as `(table, the statements that make them again)`. A binary dump
    /// has them among the extended objects.
    fn get_rule_statements(&self) -> Result<Vec<(String, Vec<String>)>> {
        Ok(Vec::new())
    }

    /// What a dump in SQL names as left out: roles, owners and grants, each with its table
    /// if it is about one. The roles do not exist where it is loaded.
    fn get_access_lines(&self) -> Result<Vec<(Option<String>, String)>> {
        Ok(Vec::new())
    }

    /// How `table` is declared to be partitioned; `None` when it is not, or when
    /// `postgres`, which is to run the statement, has no such partitioning.
    fn get_partition_declaration(
        &self,
        table: &str,
        postgres: bool,
    ) -> Result<Option<crate::storage::partition_catalog::PartitionDeclaration>> {
        let _ = (table, postgres);
        Ok(None)
    }

    fn get_shard_tables(&self) -> Result<Vec<ShardTableDump>> {
        Ok(Vec::new())
    }

    /// Open one read snapshot for a whole dump, so every table's rows come from
    /// the same commit point. `None` (the default) reads current rows.
    fn open_dump_snapshot(&self) -> Result<Option<DumpSnapshot>> {
        Ok(None)
    }

    /// The rows of `table` at `snapshot`, or current rows when there is none.
    fn scan_table_at_dump_snapshot(&self, table: &str, snapshot: Option<&DumpSnapshot>) -> Result<Vec<Tuple>> {
        let _ = snapshot;
        self.scan_table(table)
    }

    /// Format v4: roles, grants, memberships, ownership, tenants, routines, materialized
    /// views, schemas, databases, enum types, optional settings, branches, and history.
    fn get_extended_objects(
        &self,
        _extra: &DumpExtraOptions,
        _snapshot: Option<&DumpSnapshot>,
    ) -> Result<ExtendedDumpObjects> {
        Ok(ExtendedDumpObjects::default())
    }

    /// Active Data Encryption Key when the database is encrypted at rest (`None` when unencrypted).
    fn active_backup_dek(&self) -> Option<[u8; 32]> {
        None
    }

    /// The keys this database's backups are sealed with (`None` when it is not encrypted).
    fn backup_keys(&self) -> Option<crate::crypto::BackupKeyring> {
        self.active_backup_dek().map(crate::crypto::BackupKeyring::from_key)
    }
}

/// A read snapshot held open while a dump runs ([`DatabaseInterface::open_dump_snapshot`]).
pub struct DumpSnapshot {
    /// The snapshot timestamp the rows are read at.
    pub timestamp: u64,
    /// Whatever keeps the snapshot readable (it is released on drop).
    hold: Box<dyn std::any::Any>,
}

impl DumpSnapshot {
    /// A snapshot at `timestamp`, kept readable for as long as `hold` lives.
    pub fn new(timestamp: u64, hold: Box<dyn std::any::Any>) -> Self {
        Self { timestamp, hold }
    }

    pub(crate) fn hold(&self) -> &dyn std::any::Any {
        &*self.hold
    }
}

/// Database interface for restore operations
pub trait DatabaseRestoreInterface {
    /// Create table with schema
    fn create_table(&mut self, name: &str, schema: Schema) -> Result<()>;

    /// Create index
    fn create_index(&mut self, table: &str, index: &IndexMetadata) -> Result<()>;

    /// Insert row
    fn insert_row(&mut self, table: &str, row: Tuple) -> Result<()>;

    /// Phase B of a restore: register a table's FK / CHECK / UNIQUE constraints.
    ///
    /// Called AFTER every table in the dump has been created and populated, so
    /// a child table that sorts before its parent (or a cycle) still finds its
    /// parent present. Implementors must register through the same funnel
    /// `CREATE TABLE` / `ALTER TABLE … ADD CONSTRAINT` uses, so the enforcing
    /// ART indexes exist and are backfilled from the rows already restored.
    ///
    /// Defaulted to a no-op: an implementor that does not override it restores
    /// exactly as it did before v2.
    fn restore_table_constraints(&mut self, table: &str, constraints: &crate::sql::TableConstraints) -> Result<()> {
        let _ = (table, constraints);
        Ok(())
    }

    /// Phase C of a restore: verify the restored ROWS satisfy the constraints
    /// registered in phase B.
    ///
    /// Runs for every restored table only after ALL of them have their
    /// constraints registered (an FK graph may be cyclic).
    ///
    /// Under [`RestoreValidation::Strict`] (the default) an `Err` fails the
    /// restore: a dump whose data violates its own constraints must not be
    /// reported as a valid database. Under [`RestoreValidation::Lenient`]
    /// (`heliosdb-nano restore --no-validate`, `RestoreOptions::
    /// validate_constraints = false`) the same violations are reported as
    /// warnings and the restore succeeds — which is how a backup taken from a
    /// database that legitimately holds violating rows (a `NOT ENFORCED` or
    /// `LOCK-FREE` constraint, `SET helios.fk_validation = 'audit'`) is
    /// restored through the supported command. The constraints stay registered
    /// either way, so the database still rejects NEW violations if the operator
    /// keeps the data.
    ///
    /// The error must name the violations WITHOUT a "restore validation failed"
    /// prefix: the manager aggregates every table's into ONE error under that
    /// prefix, so an operator fixing a multi-table dump sees all of them at once.
    fn validate_restored_constraints(&mut self, table: &str, validation: RestoreValidation) -> Result<()> {
        let _ = (table, validation);
        Ok(())
    }

    /// Called ONCE before a restore creates its first table, so an implementor
    /// can refuse a target state it cannot restore into — before the target
    /// directory has been half-populated.
    ///
    /// (The embedded database uses it to refuse a restore while a non-main
    /// branch is active: index state lives on main, so phase B's
    /// `ALTER TABLE … ADD CONSTRAINT … UNIQUE` would fail partway through.)
    fn begin_restore(&mut self) -> Result<()> {
        Ok(())
    }

    /// The tables the target already holds, asked once before the first
    /// write so a restore that would collide with one is refused (or, with
    /// `--clean` / `--if-not-exists`, handled) before anything changes.
    ///
    /// Defaulted to none: an implementor that does not override it restores
    /// exactly as before.
    fn existing_tables(&self) -> Result<Vec<String>> {
        Ok(Vec::new())
    }

    /// `--clean`: drop a table the dump is about to recreate.
    ///
    /// Defaulted to a refusal, so `--clean` on a target that cannot drop says
    /// so before anything is written.
    fn drop_table_for_restore(&mut self, table: &str) -> Result<()> {
        Err(Error::storage(format!(
            "this restore target cannot drop table \"{table}\" for --clean"
        )))
    }

    /// Drain the non-fatal notes phases B and C accumulated (a dangling FK
    /// parent that is in neither the dump nor the target, a CHECK expression
    /// this build cannot evaluate). They land in `RestoreReport`.
    fn take_restore_warnings(&mut self) -> Vec<String> {
        Vec::new()
    }

    /// Give the SERIAL and IDENTITY columns of a dump that has no sequences for
    /// them, one of an earlier version, something to draw from. Called once the
    /// tables, their rows and their partitions are in.
    ///
    /// Defaulted to a no-op.
    fn number_restored_columns(&mut self) -> Result<()> {
        Ok(())
    }

    /// The rows of `tables` were restored into tables that were there: the sequences of
    /// their SERIAL and IDENTITY columns go on above them.
    ///
    /// Defaulted to a no-op.
    fn raise_restored_sequences(&mut self, tables: &[String]) -> Result<()> {
        let _ = tables;
        Ok(())
    }

    /// v10.12: recreate the dump's sequences, identity columns, indexes and
    /// views. Called after every table is populated and its constraints are
    /// registered, so a UNIQUE index validates the restored rows.
    ///
    /// Defaulted: an implementor that cannot do it says so instead of
    /// restoring a database that silently lacks them.
    fn restore_schema_objects(&mut self, objects: &SchemaObjects) -> Result<()> {
        if objects.is_empty() {
            return Ok(());
        }
        Err(Error::storage(
            "this restore target cannot recreate the dump's sequences, indexes and views",
        ))
    }

    /// Recreate the dump's triggers and the functions they run. Called last,
    /// after every row is in, so the restored rows do not fire them.
    ///
    /// Defaulted: an implementor that cannot do it says so instead of
    /// restoring a database that silently lacks its triggers.
    fn restore_trigger_statements(&mut self, statements: &[TriggerDump]) -> Result<()> {
        if statements.is_empty() {
            return Ok(());
        }
        Err(Error::storage(
            "this restore target cannot recreate the dump's triggers",
        ))
    }

    /// Recreate the dump's partitioned tables: called after the tables, their
    /// rows and their constraints are restored. Defaulted like
    /// [`Self::restore_schema_objects`].
    fn restore_partitions(&mut self, partitions: &[PartitionDump]) -> Result<()> {
        if partitions.is_empty() {
            return Ok(());
        }
        Err(Error::storage(
            "this restore target cannot recreate the dump's partitioned tables",
        ))
    }

    /// Put the stored records of the partitioned tables back, after
    /// [`Self::restore_partitions`].
    fn restore_partition_records(&mut self, records: &[PartitionRecordsDump]) -> Result<()> {
        if records.is_empty() {
            return Ok(());
        }
        Err(Error::storage(
            "this restore target cannot recreate the dump's partitioned tables",
        ))
    }

    /// Put back which indexes, triggers and foreign keys of `partitions` are copies, once
    /// all of them are there: as `records` say, or by their definitions for a dump that
    /// does not. Defaulted to nothing.
    fn restore_partition_links(
        &mut self,
        partitions: &[PartitionDump],
        records: &[PartitionRecordsDump],
    ) -> Result<()> {
        let _ = (partitions, records);
        Ok(())
    }

    fn restore_shard_tables(&mut self, shard_tables: &[ShardTableDump]) -> Result<()> {
        let _ = shard_tables;
        Ok(())
    }

    /// Format v4 Phase 1 (before views/policies): restore roles, schemas, databases,
    /// enum types, tenants, and stored functions/procedures.
    fn restore_extended_pre_schema(&mut self, objects: &ExtendedDumpObjects) -> Result<()> {
        let _ = objects;
        Ok(())
    }

    /// Format v4 Phase 2 (after views/policies/triggers): restore materialized views,
    /// grants, ownership, optional settings, optional branches, and optional history.
    fn restore_extended_post_schema(&mut self, objects: &ExtendedDumpObjects, schema_only: bool) -> Result<()> {
        let _ = (objects, schema_only);
        Ok(())
    }

    /// Active Data Encryption Key on the restore target, if encrypted at rest.
    fn active_restore_dek(&self) -> Option<[u8; 32]> {
        None
    }

    /// The keys a sealed dump is opened with when none is given.
    fn restore_keys(&self) -> Option<crate::crypto::BackupKeyring> {
        self.active_restore_dek().map(crate::crypto::BackupKeyring::from_key)
    }
}

const DUMP_STATE_FILE: &str = ".helios_dump_state.json";

#[derive(Debug, Clone, Default, Serialize, Deserialize)]
struct PersistedDumpState {
    /// Per-table SHA-256 content digests captured at the most recent full or incremental dump.
    table_digests: BTreeMap<String, String>,
}

/// Dump Manager
///
/// Manages full and incremental database dumps with compression and integrity checking.
pub struct DumpManager {
    /// Dump history
    dump_history: Arc<RwLock<Vec<DumpMetadata>>>,
    /// Last dump time
    last_dump_time: Arc<Mutex<Instant>>,
    /// Dirty tracker
    dirty_tracker: Arc<DirtyTracker>,
    /// Compression type
    compression: CompressionType,
    /// Data directory
    data_dir: PathBuf,
    /// Next dump ID counter
    next_dump_id: Arc<Mutex<u64>>,
    /// Whether dump baseline state should persist to `data_dir` (disabled for in-memory DBs).
    persist_baseline: bool,
    /// In-memory mirror of the last dumped per-table content digests.
    baseline: Arc<RwLock<Option<PersistedDumpState>>>,
}

impl DumpManager {
    /// Create a new dump manager
    pub fn new(data_dir: PathBuf, compression: CompressionType) -> Self {
        Self {
            dump_history: Arc::new(RwLock::new(Vec::new())),
            last_dump_time: Arc::new(Mutex::new(Instant::now())),
            dirty_tracker: Arc::new(DirtyTracker::new()),
            compression,
            data_dir,
            next_dump_id: Arc::new(Mutex::new(1)),
            persist_baseline: true,
            baseline: Arc::new(RwLock::new(None)),
        }
    }

    /// Create an ephemeral dump manager for in-memory databases (does not persist baseline files on disk).
    pub fn new_in_memory(compression: CompressionType) -> Self {
        Self {
            dump_history: Arc::new(RwLock::new(Vec::new())),
            last_dump_time: Arc::new(Mutex::new(Instant::now())),
            dirty_tracker: Arc::new(DirtyTracker::new()),
            compression,
            data_dir: PathBuf::new(),
            next_dump_id: Arc::new(Mutex::new(1)),
            persist_baseline: false,
            baseline: Arc::new(RwLock::new(None)),
        }
    }

    pub(crate) fn sync_baseline_from(&self, other: &Self) {
        *self.baseline.write() = other.baseline.read().clone();
    }

    fn state_file_path(&self) -> Option<PathBuf> {
        if self.persist_baseline && self.data_dir.join("CURRENT").is_file() {
            Some(self.data_dir.join(DUMP_STATE_FILE))
        } else {
            None
        }
    }

    fn load_baseline(&self) -> Option<PersistedDumpState> {
        if let Some(path) = self.state_file_path() {
            if path.is_file() {
                if let Ok(bytes) = std::fs::read(&path) {
                    if let Ok(state) = serde_json::from_slice::<PersistedDumpState>(&bytes) {
                        *self.baseline.write() = Some(state.clone());
                        return Some(state);
                    }
                }
            }
        }
        self.baseline.read().clone()
    }

    fn save_baseline(&self, state: PersistedDumpState) -> Result<()> {
        if let Some(path) = self.state_file_path() {
            static BASELINE_TMP_SEQ: std::sync::atomic::AtomicU64 = std::sync::atomic::AtomicU64::new(0);
            let seq = BASELINE_TMP_SEQ.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
            let tmp_name = format!("{DUMP_STATE_FILE}.{}.{}.tmp", std::process::id(), seq);
            let tmp_path = self.data_dir.join(tmp_name);
            let json = serde_json::to_vec_pretty(&state)
                .map_err(|e| Error::storage(format!("Failed to serialize dump baseline state: {e}")))?;
            std::fs::write(&tmp_path, json)
                .map_err(|e| Error::storage(format!("Failed to write dump baseline state: {e}")))?;
            std::fs::rename(&tmp_path, &path).map_err(|e| {
                let _ = std::fs::remove_file(&tmp_path);
                Error::storage(format!("Failed to finalize dump baseline state: {e}"))
            })?;
        }
        *self.baseline.write() = Some(state);
        Ok(())
    }

    fn compute_table_digest_from_parts(
        table: &str,
        schema: &Schema,
        indexes: &[IndexMetadata],
        constraints: &crate::sql::TableConstraints,
        rows: &[Tuple],
    ) -> Result<String> {
        let mut hasher = Sha256::new();
        hasher.update((table.len() as u64).to_le_bytes());
        hasher.update(table.as_bytes());

        let schema_bytes = bincode::serialize(schema)
            .map_err(|e| Error::storage(format!("Failed to serialize schema for digest: {e}")))?;
        hasher.update((schema_bytes.len() as u64).to_le_bytes());
        hasher.update(&schema_bytes);

        let mut sorted_indexes = indexes.to_vec();
        sorted_indexes.sort_by(|a, b| {
            (&a.name, &a.index_type, &a.columns, a.is_unique).cmp(&(&b.name, &b.index_type, &b.columns, b.is_unique))
        });
        let indexes_bytes = bincode::serialize(&sorted_indexes)
            .map_err(|e| Error::storage(format!("Failed to serialize indexes for digest: {e}")))?;
        hasher.update((indexes_bytes.len() as u64).to_le_bytes());
        hasher.update(&indexes_bytes);

        let constraints_bytes = bincode::serialize(constraints)
            .map_err(|e| Error::storage(format!("Failed to serialize constraints for digest: {e}")))?;
        hasher.update((constraints_bytes.len() as u64).to_le_bytes());
        hasher.update(&constraints_bytes);

        hasher.update((rows.len() as u64).to_le_bytes());
        for row in rows {
            let row_bytes = bincode::serialize(row)
                .map_err(|e| Error::storage(format!("Failed to serialize row for digest: {e}")))?;
            hasher.update((row_bytes.len() as u64).to_le_bytes());
            hasher.update(&row_bytes);
        }

        Ok(super::verify::hex_sha256(hasher.finalize().as_slice()))
    }

    fn compute_table_digest<D: DatabaseInterface>(db: &D, table: &str) -> Result<String> {
        let schema = db.get_table_schema(table)?;
        let indexes = db.get_table_indexes(table).unwrap_or_default();
        let constraints = db.get_table_constraints(table).unwrap_or_default();
        let rows = db.scan_table(table)?;
        Self::compute_table_digest_from_parts(table, &schema, &indexes, &constraints, &rows)
    }

    /// Get next dump ID (atomic counter)
    pub fn get_next_dump_id(&self) -> u64 {
        let mut id = self.next_dump_id.lock();
        let current = *id;
        *id += 1;
        current
    }

    /// Dump database (CLI-compatible wrapper)
    ///
    /// This is a simplified interface for CLI use. For more control,
    /// use `create_full_dump` or `create_incremental_dump` directly.
    pub fn dump<D: DatabaseInterface>(&self, opts: &DumpOptions, db: &D) -> Result<DumpReport> {
        let start_time = Instant::now();

        // Dispatch based on format
        let narrows = opts.tables.is_some() || !opts.exclude_tables.is_empty();
        let metadata = match opts.format {
            DumpOutputFormat::Binary => {
                if opts.sql.data_only {
                    return Err(Error::config(
                        "a binary dump always carries the table definitions (its rows are read through them); \
                         dump everything and restore with --data-only instead",
                    ));
                }
                match opts.mode {
                    DumpMode::Full => self.create_full_dump_selected(
                        &opts.output_path,
                        db,
                        opts.tables.as_deref(),
                        &opts.exclude_tables,
                        opts.sql.schema_only,
                    )?,
                    DumpMode::Incremental => {
                        if narrows || opts.sql.schema_only {
                            return Err(Error::config(
                                "--append writes the changed tables; --tables, --exclude-table and \
                                 --schema-only apply to a full dump",
                            ));
                        }
                        self.create_incremental_dump(&opts.output_path, db, opts.append)?
                    }
                }
            }
            DumpOutputFormat::Sql => {
                let mut sql = opts.sql.clone();
                if sql.tables.is_none() {
                    sql.tables = opts.tables.clone();
                }
                if !opts.exclude_tables.is_empty() {
                    let all = db.list_tables()?;
                    Self::refuse_unknown_tables(&all, sql.tables.as_deref(), &opts.exclude_tables)?;
                    let base = sql.tables.take().unwrap_or(all);
                    sql.tables = Some(base.into_iter().filter(|t| !opts.exclude_tables.contains(t)).collect());
                }
                self.create_sql_dump_with(&opts.output_path, db, &sql)?
            }
        };

        let duration_ms = start_time.elapsed().as_millis() as u64;
        let compression_ratio = if metadata.uncompressed_size > 0 {
            metadata.compressed_size as f64 / metadata.uncompressed_size as f64
        } else {
            1.0
        };

        Ok(DumpReport {
            dump_id: metadata.dump_id.to_string(),
            tables_dumped: metadata.table_count as usize,
            rows_dumped: metadata.total_rows,
            bytes_written: metadata.compressed_size,
            bytes_uncompressed: metadata.uncompressed_size,
            duration_ms,
            compression_ratio,
        })
    }

    /// Create a SQL dump of the database — a restorable PostgreSQL script.
    ///
    /// HDB-005. Every identifier is double-quoted and every value is rendered
    /// by the shared, schema-aware serializer (`super::sql_text`), which is
    /// EXHAUSTIVE over `Value` and types each literal against its column. The
    /// v1 format this replaces wrote bare identifiers (`CREATE TABLE IF NOT
    /// EXISTS my table (`) and fell back to `format!("'{:?}'", value)` for
    /// every type it had not enumerated, so JSON, NUMERIC, UUID, BYTEA, arrays
    /// and vectors came out as Rust debug strings; it also dropped defaults,
    /// constraints and indexes entirely.
    ///
    /// ## Statement order
    ///
    /// 1. every `CREATE TABLE` **without** its foreign keys,
    /// 2. every table's `INSERT`s,
    /// 3. every index,
    /// 4. every `ALTER TABLE … ADD CONSTRAINT … FOREIGN KEY`.
    ///
    /// FKs last is what makes the file order-independent: a child table can be
    /// created and filled before its parent exists, cycles need no topological
    /// sort, and no referential check runs against a half-loaded database.
    ///
    /// Restore with `EmbeddedDatabase::execute_sql_script` into an EMPTY
    /// database — `IF NOT EXISTS` keeps a table that is already there, and the
    /// INSERTs would then collide with its rows.
    ///
    /// # Errors
    ///
    /// FAILS rather than writing a file that cannot be restored: a CHECK body
    /// or a column DEFAULT whose expression the SQL renderer cannot spell
    /// (`CASE`, an aggregate, a subquery …) stops the export naming the
    /// constraint, and an unresolved `DictRef`/`CasRef`/`ColumnarRef` stops it
    /// naming the column. A partially written file is left on disk in both
    /// cases; it is not a dump and must not be used as one.
    pub fn create_sql_dump<D: DatabaseInterface>(&self, output_path: &Path, db: &D) -> Result<DumpMetadata> {
        self.create_sql_dump_with(output_path, db, &SqlDumpOptions::default())
    }

    /// [`Self::create_sql_dump`] with a dialect, a table filter and the
    /// schema-only / data-only switches (v10.13).
    ///
    /// Atomic: the file is written to a temporary file in the target's
    /// directory and renamed over the target only when complete; on any error
    /// the temporary file is removed and the target is left as it was.
    pub fn create_sql_dump_with<D: DatabaseInterface>(
        &self,
        output_path: &Path,
        db: &D,
        options: &SqlDumpOptions,
    ) -> Result<DumpMetadata> {
        if options.schema_only && options.data_only {
            return Err(Error::config("--schema-only and --data-only cannot be used together"));
        }
        let start_time = Instant::now();
        let dump_id = self.get_next_dump_id();
        let mut metadata = DumpMetadata::new(dump_id, DumpType::Full);

        info!("Starting SQL dump {} to {}", dump_id, output_path.display());

        let file_name = output_path
            .file_name()
            .map(|n| n.to_string_lossy().into_owned())
            .unwrap_or_else(|| "dump.sql".to_string());
        let temp_path = output_path.with_file_name(format!(".{}.partial-{}", file_name, std::process::id()));
        let file =
            File::create(&temp_path).map_err(|e| Error::storage(format!("Failed to create SQL dump file: {}", e)))?;
        let mut writer = BufWriter::new(file);

        let written = Self::write_sql_dump(&mut writer, db, options, &mut metadata).and_then(|()| {
            let file = writer
                .into_inner()
                .map_err(|e| Error::storage(format!("Failed to flush writer: {}", e)))?;
            file.sync_all()
                .map_err(|e| Error::storage(format!("Failed to sync SQL dump: {}", e)))?;
            std::fs::rename(&temp_path, output_path)
                .map_err(|e| Error::storage(format!("Failed to move SQL dump into place: {}", e)))
        });
        if let Err(e) = written {
            let _ = std::fs::remove_file(&temp_path);
            return Err(e);
        }

        let file_size = std::fs::metadata(output_path)
            .map_err(|e| Error::storage(format!("Failed to get file metadata: {}", e)))?
            .len();
        metadata.compressed_size = file_size;
        metadata.uncompressed_size = file_size; // SQL is uncompressed text

        // Add to history
        self.dump_history.write().push(metadata.clone());

        debug!(
            "SQL dump {} wrote {} tables / {} rows in {} ms",
            dump_id,
            metadata.table_count,
            metadata.total_rows,
            start_time.elapsed().as_millis()
        );

        Ok(metadata)
    }

    /// The body of [`Self::create_sql_dump_with`], into any writer.
    fn write_sql_dump<D: DatabaseInterface, W: Write>(
        writer: &mut W,
        db: &D,
        options: &SqlDumpOptions,
        metadata: &mut DumpMetadata,
    ) -> Result<()> {
        let postgres = options.dialect == SqlDialect::Postgres;
        let write_ddl = !options.data_only;
        let write_data = !options.schema_only;
        let w = |e: std::io::Error| Error::storage(format!("Failed to write SQL dump: {}", e));
        let snapshot = db.open_dump_snapshot()?;

        // Header. Every line is a `--` comment, so the whole block is attached
        // to the first statement by the script splitter and stripped off again
        // by `execute_sql_script`.
        writeln!(
            writer,
            "-- HeliosDB Nano Database Dump\n\
             -- Generated: {}\n\
             -- Database: heliosdb-nano\n\
             -- Format: heliosdb-nano sql v2\n\
             {}\n\
             -- Restore with EmbeddedDatabase::execute_sql_script, into an EMPTY database.\n",
            chrono::Local::now().format("%Y-%m-%d %H:%M:%S"),
            crate::serial_columns::DUMP_WITH_SEQUENCES
        )
        .map_err(|e| Error::storage(format!("Failed to write header: {}", e)))?;
        if postgres {
            writeln!(
                writer,
                "-- Dialect: postgres. Load with: psql -v ON_ERROR_STOP=1 -f <file>, into an EMPTY database."
            )
            .map_err(w)?;
        }

        let all_tables = db.list_tables()?;
        let filtered = options.tables.is_some();
        let tables: Vec<String> = match &options.tables {
            None => all_tables,
            Some(wanted) => {
                let mut picked = Vec::with_capacity(wanted.len());
                for name in wanted {
                    match all_tables.iter().find(|t| t.eq_ignore_ascii_case(name)) {
                        Some(t) => picked.push(t.clone()),
                        None => return Err(Error::storage(format!("dump: table \"{name}\" does not exist"))),
                    }
                }
                picked
            }
        };
        let partitions = db.get_partitions()?;
        let whole = tables_written_whole(db, &partitions, &tables, postgres)?;
        let made = partitions_written_with_their_table(&partitions, &whole);
        let within_its_table = |t: &str| made.contains_key(t);
        let tables: Vec<String> = tables.iter().filter(|t| !within_its_table(t)).cloned().collect();
        metadata.table_count = tables.len() as u32;
        let in_dump = |t: &str| tables.iter().any(|x| x == t);
        let loaded_through = if postgres {
            partitions_of_our_own_hash(db, &partitions)?
        } else {
            HashMap::new()
        };

        // v10.12: sequences, identity columns, user indexes and views.
        let mut objects = db.get_schema_objects()?;
        // Triggers and their functions: written last (phase 9). They are DDL:
        // a data-only dump leaves them out, as pg_dump --data-only does.
        let mut trigger_statements = if write_ddl {
            db.get_trigger_statements()?
        } else {
            Vec::new()
        };
        let mut rules = if write_ddl {
            db.get_rule_statements()?
        } else {
            Vec::new()
        };
        // What a partition has from a table above it is not written: the statement for that
        // table makes it, and a second one fails.
        let copies = if partitions.is_empty() || !write_ddl {
            LeftOutCopies::default()
        } else {
            let links = db.get_partition_links()?;
            for partition in links.iter().filter(|l| within_its_table(&l.table)) {
                let table = &partition.table;
                let mut own: Vec<String> = Vec::new();
                for index in objects.indexes.iter().filter(|i| i.table == *table) {
                    if !partition.indexes.iter().any(|(copy, _)| *copy == index.name) {
                        own.push(format!("index {}", index.name));
                    }
                }
                for fk in db.get_table_constraints(table)?.foreign_keys {
                    if !partition.foreign_keys.iter().any(|(copy, _, _)| *copy == fk.name) {
                        own.push(format!("foreign key {}", fk.name));
                    }
                }
                for what in own {
                    objects
                        .not_carried
                        .push(format!("{what} on {table}: a partition that its table makes itself"));
                }
            }
            let mut keys: HashSet<String> = HashSet::new();
            for table in &tables {
                let schema = db.get_table_schema(table)?;
                if schema.columns.iter().any(|c| c.primary_key) {
                    keys.insert(ArtIndexManager::generated_pk_index_name(table));
                }
                let of_columns = schema.columns.iter().filter(|c| c.unique && !c.primary_key);
                keys.extend(
                    of_columns
                        .map(|c| ArtIndexManager::generated_unique_index_name(table, std::slice::from_ref(&c.name))),
                );
                for unique in db.get_table_constraints(table)?.unique_constraints {
                    keys.insert(ArtIndexManager::generated_unique_index_name(table, &unique.columns));
                }
            }
            LeftOutCopies::new(links, &in_dump, &objects.indexes, &trigger_statements, keys)
        };
        objects.indexes.retain(|i| !within_its_table(&i.table));
        objects.identity_columns.retain(|(t, _)| !within_its_table(t));
        objects.row_security.retain(|r| !within_its_table(&r.table));
        objects
            .comments
            .retain(|c| !c.table.as_deref().is_some_and(within_its_table));
        if filtered {
            let mut drawn_from: HashSet<String> = HashSet::new();
            for table in &tables {
                drawn_from.extend(crate::serial_columns::sequences_drawn_from(
                    &db.get_table_schema(table)?,
                ));
            }
            let all_sequences = objects.sequences.len();
            objects.sequences.retain(|seq| drawn_from.contains(&seq.name));
            if objects.sequences.len() < all_sequences || !objects.views.is_empty() {
                objects.not_carried.push(
                    "sequences no dumped column draws from, and views: not written by a dump restricted with --tables"
                        .to_string(),
                );
            }
            objects.views.clear();
            objects.indexes.retain(|i| in_dump(&i.table));
            objects.identity_columns.retain(|(t, _)| in_dump(t));
            objects.row_security.retain(|r| in_dump(&r.table));
            objects.comments.retain(|c| c.table.as_deref().is_some_and(in_dump));
        }
        objects.indexes.retain(|i| !copies.has_index(&i.name));
        trigger_statements.retain(|t| !(copies.has_trigger(t) && t.statement.starts_with("CREATE ")));
        Self::name_what_copies_lose(&copies, postgres, &mut objects);
        // A partition's own index before those of the tables above it, whose copies take a
        // name that is free; before them any index with a name that a copy would take.
        let above: HashMap<&str, &str> = partitions
            .iter()
            .filter_map(|p| Some((p.table.as_str(), p.parent.as_deref()?)))
            .collect();
        let depth = |table: &str| std::iter::successors(above.get(table), |t| above.get(**t)).count();
        let in_the_way = copies.indexes_in_the_way();
        // PostgreSQL names the copies in its own way: there, whatever is not on a partitioned
        // table comes first.
        objects.indexes.sort_by_key(|i| {
            let makes_copies = postgres && partitions.iter().any(|p| p.table == i.table);
            (
                makes_copies,
                !in_the_way.contains(&i.name),
                std::cmp::Reverse(depth(&i.table)),
            )
        });
        // Postgres: anything without a portable spelling is a comment.
        let mut unportable_indexes: Vec<String> = Vec::new();
        if postgres {
            objects.indexes.retain(|i| {
                let portable = !matches!(i.method.as_str(), "gin" | "gist") || i.key.contains('(');
                if !portable {
                    unportable_indexes.push(format!(
                        "-- NOT PORTABLE: {} (a {} index on a plain column needs an operator class PostgreSQL cannot infer)",
                        sql_text::sanitize_comment(&sql_text::index_dump_ddl(i)),
                        i.method
                    ));
                }
                portable
            });
            for line in &unportable_indexes {
                objects
                    .not_carried
                    .push(line.trim_start_matches("-- NOT PORTABLE: ").to_string());
            }
        }
        if filtered && !trigger_statements.is_empty() {
            objects
                .not_carried
                .push("triggers: not written by a dump restricted with --tables".to_string());
            trigger_statements.clear();
        }
        trigger_statements.retain(|t| {
            let gone = t.trigger.as_ref().is_some_and(|(table, _)| within_its_table(table));
            if gone {
                objects.not_carried.push(format!(
                    "{} (a partition that its table makes itself)",
                    t.statement.lines().next().unwrap_or_default()
                ));
            }
            !gone
        });
        // Each partition's copy has a state of its own.
        for t in &mut trigger_statements {
            let is_partitioned = |table: &str| partitions.iter().any(|p| p.table == table && p.strategy.is_some());
            if t.trigger.as_ref().is_some_and(|(table, _)| is_partitioned(table)) {
                if let Some(rest) = t.statement.strip_prefix("ALTER TABLE ") {
                    t.statement = format!("ALTER TABLE ONLY {rest}");
                }
            }
        }
        if filtered {
            rules.retain(|(table, _)| in_dump(table));
            if !rules.is_empty() {
                objects
                    .not_carried
                    .push("rules: not written by a dump restricted with --tables".to_string());
                rules.clear();
            }
        }
        // PostgreSQL looks up at once what a rule names, and a function of ours is not there.
        rules.retain(|(table, statements)| {
            let written = !postgres && !within_its_table(table);
            if !written {
                objects.not_carried.extend(statements.iter().cloned());
            }
            written
        });
        if write_ddl {
            for (table, line) in db.get_access_lines()? {
                let of_a_written_view = line.contains(" OWNER TO ")
                    && objects.row_security.iter().any(|r| {
                        Some(&r.table) == table.as_ref() && r.statements.iter().any(|s| s.contains(" OWNER TO "))
                    });
                if !of_a_written_view && (!filtered || table.as_deref().is_some_and(in_dump)) {
                    objects.not_carried.push(line);
                }
            }
        }
        if postgres {
            trigger_statements.retain(|t| {
                if t.inline_body {
                    objects.not_carried.push(format!(
                        "{} (an inline trigger body has no PostgreSQL spelling)",
                        t.statement.lines().next().unwrap_or_default()
                    ));
                }
                !t.inline_body
            });
        }
        for line in &objects.not_carried {
            writeln!(writer, "-- NOT CARRIED: {}", sql_text::sanitize_comment(line)).map_err(w)?;
        }

        let mut schemas: Vec<(String, Schema)> = Vec::with_capacity(tables.len());
        for table in &tables {
            schemas.push((table.clone(), db.get_table_schema(table)?));
        }

        if postgres && write_ddl {
            let has_vector = schemas.iter().any(|(_, s)| {
                s.columns
                    .iter()
                    .any(|c| matches!(c.data_type, crate::DataType::Vector(_)))
            });
            if has_vector {
                writeln!(writer, "CREATE EXTENSION IF NOT EXISTS vector;").map_err(w)?;
            }
        }

        // The sequences of SERIAL and IDENTITY columns. An IDENTITY column's is
        // created by the column itself.
        let column_sequences = sql_text::column_sequences(&objects, &schemas, postgres);
        let made_by_column = |name: &str| column_sequences.iter().find(|own| own.identity && own.sequence == name);
        if write_ddl && objects.sequences.iter().any(|seq| made_by_column(&seq.name).is_none()) {
            writeln!(writer, "-- Sequences").map_err(w)?;
            for seq in &objects.sequences {
                if made_by_column(&seq.name).is_none() {
                    writeln!(writer, "{}", sql_text::sequence_ddl(seq)).map_err(w)?;
                }
            }
            writeln!(writer).map_err(w)?;
        }

        // Partitioned tables: PARTITION BY on the table, ATTACH PARTITION for
        // each partition once every table exists.
        if postgres {
            // PostgreSQL gives a partition the identity of its table when it is
            // attached: a default of its own would draw from a sequence that is
            // not there yet.
            for (table, schema) in &mut schemas {
                if !partitions.iter().any(|p| p.table == *table && p.parent.is_some()) {
                    continue;
                }
                for column in &mut schema.columns {
                    let drawn = crate::serial_columns::sequence_in_default(column.default_expr.as_deref());
                    if drawn.is_some_and(|name| made_by_column(&name).is_some_and(|own| own.table != *table)) {
                        column.default_expr = None;
                    }
                }
            }
        }
        let shard_tables = db.get_shard_tables()?;
        let mut attach_statements: Vec<String> = Vec::new();
        // Tables partitioned by REFERENCE, with their statement and the table they follow:
        // they come after it, their foreign key with them, and so do their rows.
        let mut followers: Vec<(String, String, String)> = Vec::new();
        // Phase 1 — schemas. Collected FKs are held back for phase 5, with the depth of
        // their table: a partition's own before those of the tables above it, like its indexes.
        let mut deferred_foreign_keys: Vec<(usize, String)> = Vec::new();
        for (table, schema) in &schemas {
            let constraints = db.get_table_constraints(table)?;
            let declaration = db.get_partition_declaration(table, postgres)?;
            let edges_dep = declaration.as_ref().and_then(|d| d.edges_table.as_deref());
            let missing_edges = edges_dep.filter(|edges| !in_dump(edges));
            let follows = declaration
                .as_ref()
                .and_then(|d| d.foreign_key.as_ref())
                .and_then(|name| constraints.foreign_keys.iter().find(|fk| fk.name == *name))
                .filter(|fk| in_dump(&fk.references_table));
            for fk in &constraints.foreign_keys {
                if follows.is_some_and(|key| key.name == fk.name) || copies.has_foreign_key(table, &fk.name) {
                    continue;
                }
                let statement = match copies.swapped_foreign_key(table, &fk.name).filter(|_| !postgres) {
                    Some(name) => {
                        let mut fk = fk.clone();
                        fk.name = name.to_string();
                        sql_text::foreign_key_ddl(table, &fk)
                    }
                    None => sql_text::foreign_key_ddl(table, fk),
                };
                let line = if postgres && !is_key_without_us(db, table, fk, &objects)? {
                    format!(
                        "-- NOT CARRIED (in PostgreSQL its columns are not a key of the table): {}",
                        sql_text::sanitize_comment(&statement)
                    )
                } else if in_dump(&fk.references_table) {
                    statement
                } else {
                    format!(
                        "-- NOT CARRIED (references a table outside --tables): {}",
                        sql_text::sanitize_comment(&statement)
                    )
                };
                deferred_foreign_keys.push((depth(table), line));
            }
            if !write_ddl {
                continue;
            }
            writeln!(writer, "-- Table: {}", sql_text::sanitize_comment(table)).map_err(w)?;
            // `table_ddl` FAILS rather than writing a CHECK body or a DEFAULT
            // it cannot spell: a dump whose first statement does not parse
            // restores nothing at all, so the export must stop here, naming
            // the constraint, instead of producing that file (HDB-005).
            let mut ddl = sql_text::table_ddl_in_dump(
                table,
                schema,
                &constraints,
                objects.identity_for(table),
                &objects.sequences,
                postgres,
            )?;
            if let Some(partition) = partitions.iter().find(|p| p.table == *table) {
                let clause = match (&declaration, &partition.strategy) {
                    // How it is partitioned here says more than the strategy alone.
                    (Some(d), _) if missing_edges.is_some() => {
                        writeln!(
                            writer,
                            "-- NOT CARRIED: {} (edges table \"{}\" not in dump)",
                            sql_text::sanitize_comment(&d.clause),
                            sql_text::sanitize_comment(missing_edges.unwrap_or_default())
                        )
                        .map_err(w)?;
                        None
                    }
                    (None, Some(strategy)) if whole.contains(table) => {
                        let here = db.get_partition_declaration(table, false)?.map(|d| d.clause);
                        let makes_its_own = PartitionStrategy::from_keyword(strategy)
                            .is_some_and(PartitionStrategy::makes_its_partitions);
                        let clause = here
                            .filter(|_| !makes_its_own)
                            .unwrap_or_else(|| format!("PARTITION BY {strategy}"));
                        writeln!(
                            writer,
                            "-- NOT CARRIED: {}; this is one table with all rows",
                            sql_text::sanitize_comment(&clause)
                        )
                        .map_err(w)?;
                        None
                    }
                    (Some(d), _) if d.foreign_key.is_none() || follows.is_some() => Some(d.clause.clone()),
                    (None, Some(strategy))
                        if !PartitionStrategy::from_keyword(strategy)
                            .is_some_and(PartitionStrategy::makes_its_partitions) =>
                    {
                        let key: Vec<String> = partition.key_columns.iter().map(|c| sql_text::quote_ident(c)).collect();
                        Some(format!("PARTITION BY {} ({})", strategy, key.join(", ")))
                    }
                    (_, Some(strategy)) => {
                        writeln!(
                            writer,
                            "-- NOT CARRIED: PARTITION BY {strategy}; this is one table with all rows"
                        )
                        .map_err(w)?;
                        None
                    }
                    (_, None) => None,
                };
                if let Some(clause) = clause {
                    ddl = match ddl.trim_end().strip_suffix(';') {
                        Some(body) => format!("{body} {clause};"),
                        None => format!("{ddl} {clause}"),
                    };
                }
                if let Some(fk) = follows {
                    // `CREATE TABLE … (…) PARTITION BY …`: into the parentheses.
                    let at = ddl
                        .rfind(") PARTITION BY ")
                        .ok_or_else(|| Error::internal("a CREATE TABLE of the dump has no end of its columns"))?;
                    ddl.insert_str(at, &format!(",\n  {}\n", sql_text::foreign_key_clause(fk)));
                }
                // Rows are in the partition the table's own hash functions say.
                if let Some(mode) = declaration.as_ref().and_then(|d| d.hash_mode) {
                    ddl = format!("SET partition_hash_mode = '{}';\n{ddl}", mode.as_str());
                }
                if let (Some(parent), Some(bound)) = (&partition.parent, &partition.bound) {
                    if in_dump(parent) {
                        attach_statements.push(format!(
                            "ALTER TABLE {} ATTACH PARTITION {} {};",
                            sql_text::quote_table_name(parent),
                            sql_text::quote_table_name(table),
                            bound
                        ));
                    }
                }
            }
            if !postgres {
                if let Some(st) = shard_tables.iter().find(|s| s.table == *table) {
                    let clause = if !st.key_columns.is_empty() {
                        let cols: Vec<String> = st.key_columns.iter().map(|c| sql_text::quote_ident(c)).collect();
                        Some(format!(" SHARD KEY ({})", cols.join(", ")))
                    } else if st.is_local {
                        Some(" SHARD LOCAL".to_string())
                    } else {
                        None
                    };
                    if let Some(clause) = clause {
                        ddl = match ddl.trim_end().strip_suffix(';') {
                            Some(body) => format!("{body}{clause};"),
                            None => format!("{ddl}{clause}"),
                        };
                    }
                }
            }
            if edges_dep.is_some() && missing_edges.is_none() {
                ddl = format!(
                    "-- rows are placed by hash until ALTER TABLE {} REBALANCE PARTITIONS runs\n{ddl}",
                    sql_text::quote_table_name(table)
                );
            }
            match follows {
                Some(fk) => {
                    writeln!(
                        writer,
                        "-- (follows {}, see below)",
                        sql_text::sanitize_comment(&fk.references_table)
                    )
                    .map_err(w)?;
                    followers.push((table.clone(), ddl, fk.references_table.clone()));
                }
                None if missing_edges.is_none() && edges_dep.is_some_and(|e| e != table) => {
                    let edges = edges_dep.unwrap_or_default();
                    writeln!(
                        writer,
                        "-- (follows {}, see below)",
                        sql_text::sanitize_comment(edges)
                    )
                    .map_err(w)?;
                    followers.push((table.clone(), ddl, edges.to_string()));
                }
                None => {
                    writeln!(writer, "{}", ddl).map_err(w)?;
                    // PostgreSQL wants a sequence in the schema of the table that owns it.
                    for own in column_sequences
                        .iter()
                        .filter(|own| own.table == *table && !own.identity)
                    {
                        if !postgres || !table.contains('.') {
                            writeln!(writer, "{}", sql_text::sequence_owner_ddl(own)).map_err(w)?;
                        }
                    }
                }
            }
        }
        if write_ddl && !attach_statements.is_empty() {
            writeln!(writer).map_err(w)?;
            writeln!(writer, "-- Partitions").map_err(w)?;
            for statement in &attach_statements {
                writeln!(writer, "{}", statement).map_err(w)?;
            }
        }
        // Each after the table it follows, which may follow another one itself.
        let mut in_order: Vec<(String, String)> = Vec::with_capacity(followers.len());
        while !followers.is_empty() {
            let waiting: HashSet<String> = followers.iter().map(|(table, _, _)| table.clone()).collect();
            let (later, ready): (Vec<_>, Vec<_>) = followers
                .into_iter()
                .partition(|(_, _, follows)| waiting.contains(follows));
            if ready.is_empty() {
                return Err(Error::internal(
                    "tables partitioned by REFERENCE follow each other in a circle",
                ));
            }
            in_order.extend(ready.into_iter().map(|(table, ddl, _)| (table, ddl)));
            followers = later;
        }
        if !in_order.is_empty() {
            writeln!(writer, "\n-- Tables partitioned by REFERENCE").map_err(w)?;
            for (table, ddl) in &in_order {
                writeln!(writer, "{ddl}").map_err(w)?;
                for own in column_sequences
                    .iter()
                    .filter(|own| own.table == *table && !own.identity)
                {
                    if !postgres || !table.contains('.') {
                        writeln!(writer, "{}", sql_text::sequence_owner_ddl(own)).map_err(w)?;
                    }
                }
            }
            let place = |table: &String| in_order.iter().position(|(name, _)| name == table);
            schemas.sort_by_key(|(table, _)| place(table));
        }
        if write_ddl {
            writeln!(writer).map_err(w)?;
        }

        // Phase 2 — data.
        let mut total_rows = 0u64;
        if write_data {
            for (table, schema) in &schemas {
                // `DatabaseInterface::scan_table` returns MATERIALIZED values:
                // the embedded implementation goes through
                // `StorageEngine::scan_table_with_schema`, whose decode step
                // already resolves every per-column storage reference
                // (DICTIONARY / CAS / columnar) back to the stored value.
                // `sql_text::value_literal` still refuses a `DictRef`/`CasRef`/
                // `ColumnarRef` outright rather than emitting a placeholder.
                let mut rows = db.scan_table_at_dump_snapshot(table, snapshot.as_ref())?;
                for (partition, maker) in &made {
                    if maker == table {
                        rows.extend(db.scan_table_at_dump_snapshot(partition, snapshot.as_ref())?);
                    }
                }
                if rows.is_empty() {
                    continue;
                }
                total_rows += rows.len() as u64;
                writeln!(writer, "-- Data: {}", sql_text::sanitize_comment(table)).map_err(w)?;
                let target = loaded_through.get(table).filter(|t| in_dump(t)).unwrap_or(table);
                let clause = if sql_text::has_always_column(schema, objects.identity_for(target)) {
                    "OVERRIDING SYSTEM VALUE "
                } else {
                    ""
                };
                for chunk in rows.chunks(sql_text::INSERT_BATCH_ROWS) {
                    let statement = sql_text::insert_statement_batch_with(target, schema, chunk, clause)?;
                    writeln!(writer, "{}", statement).map_err(w)?;
                }
                writeln!(writer).map_err(w)?;
            }
        }
        metadata.total_rows = total_rows;

        // Phase 3 — sequence positions, now that the data is in.
        if write_data {
            for seq in &objects.sequences {
                let statement = match made_by_column(&seq.name) {
                    Some(own) if postgres => sql_text::postgres_identity_setval(own, seq),
                    _ => sql_text::sequence_setval(seq),
                };
                if let Some(statement) = statement {
                    writeln!(writer, "{}", statement).map_err(w)?;
                }
            }
            // PostgreSQL's SERIAL sequence does not move when a row brings its
            // own key: move it past the loaded keys.
            if postgres {
                for (table, schema) in &schemas {
                    let columns = crate::serial_columns::column_names(objects.identity_for(table).to_vec());
                    for column in columns {
                        let counted = schema
                            .columns
                            .iter()
                            .any(|c| c.name.eq_ignore_ascii_case(&column) && c.default_expr.is_none());
                        if counted {
                            writeln!(writer, "{}", sql_text::postgres_serial_catch_up(table, &column)).map_err(w)?;
                        }
                    }
                }
            }
        }

        if !write_ddl {
            return Ok(());
        }

        // Phase 4 — indexes, after the data so a UNIQUE index validates the
        // loaded rows. The schema objects carry every user index; a per-table
        // entry of the same name is not written twice.
        let mut wrote_index_header = false;
        for (table, _) in &schemas {
            for index in db.get_table_indexes(table)? {
                if objects.indexes.iter().any(|i| i.name == index.name)
                    || copies.has_index(&index.name)
                    || unportable_indexes
                        .iter()
                        .any(|l| l.contains(&sql_text::quote_ident(&index.name)))
                {
                    continue;
                }
                if !wrote_index_header {
                    writeln!(writer, "-- Indexes").map_err(w)?;
                    wrote_index_header = true;
                }
                writeln!(writer, "{}", sql_text::index_ddl(table, &index)).map_err(w)?;
            }
        }
        for index in &objects.indexes {
            if !wrote_index_header {
                writeln!(writer, "-- Indexes").map_err(w)?;
                wrote_index_header = true;
            }
            writeln!(writer, "{}", sql_text::index_dump_ddl(index)).map_err(w)?;
        }
        for line in &unportable_indexes {
            writeln!(writer, "{}", line).map_err(w)?;
        }

        // Phase 5 — foreign keys, once every table and row exists, and every UNIQUE index
        // one of them may refer to.
        if !deferred_foreign_keys.is_empty() {
            deferred_foreign_keys.sort_by_key(|(depth, _)| std::cmp::Reverse(*depth));
            writeln!(writer, "\n-- Foreign keys").map_err(w)?;
            for (_, statement) in &deferred_foreign_keys {
                writeln!(writer, "{}", statement).map_err(w)?;
            }
        }

        // Phase 6 — views, last: they read the tables (and earlier views).
        if !objects.views.is_empty() {
            writeln!(writer, "\n-- Views").map_err(w)?;
            for view in &objects.views {
                writeln!(writer, "{}", sql_text::view_ddl(view)).map_err(w)?;
            }
        }

        // Phase 7 — comments, once everything they describe exists.
        if !objects.comments.is_empty() {
            writeln!(writer, "\n-- Comments").map_err(w)?;
            for comment in &objects.comments {
                writeln!(writer, "{}", comment.statement).map_err(w)?;
            }
        }

        // Phase 8 — row-level security, after the rows: a restore run by a role
        // the policies apply to could otherwise not load them. The roles a
        // policy names are not in the dump and must exist where it is restored.
        if write_ddl && !objects.row_security.is_empty() {
            writeln!(writer, "\n-- Row-level security").map_err(w)?;
            for table in &objects.row_security {
                for statement in &table.statements {
                    writeln!(writer, "{statement}").map_err(w)?;
                }
            }
        }

        // Phase 9 — triggers and the functions they run, after every row: the
        // loaded rows do not fire them.
        if !trigger_statements.is_empty() {
            writeln!(writer, "\n-- Triggers").map_err(w)?;
            for trigger in &trigger_statements {
                writeln!(writer, "{};", trigger.statement).map_err(w)?;
            }
        }

        // Phase 10 — rules, after every statement they could rewrite.
        if !rules.is_empty() {
            writeln!(writer, "\n-- Rules").map_err(w)?;
            for statement in rules.iter().flat_map(|(_, statements)| statements) {
                writeln!(writer, "{statement};").map_err(w)?;
            }
        }

        Ok(())
    }

    /// Lists the names that the copies in partitions lose in a dump in SQL as not carried,
    /// with the comments on them, which would name nothing.
    fn name_what_copies_lose(copies: &LeftOutCopies, postgres: bool, objects: &mut SchemaObjects) {
        let indexes = copies.renamed_indexes(postgres);
        let foreign_keys = copies.renamed_foreign_keys();
        let mut lost: Vec<String> = Vec::new();
        if postgres && !indexes.is_empty() {
            objects.not_carried.push(
                "the names of the partitions' indexes that come with an index of their table: PostgreSQL chooses them"
                    .to_string(),
            );
        }
        for (table, index, new) in &indexes {
            if let Some(new) = new {
                lost.push(format!("index {index} on {table}, now {new}"));
            }
        }
        for (table, name, new) in &foreign_keys {
            lost.push(if postgres {
                format!("foreign key {name} on {table}")
            } else {
                format!("foreign key {name} on {table}, now {new}")
            });
        }
        if !lost.is_empty() {
            objects.not_carried.push(format!(
                "the names of these copies of an index or a foreign key of a partitioned table: {}",
                lost.join("; ")
            ));
        }
        if objects.comments.is_empty() || (indexes.is_empty() && foreign_keys.is_empty()) {
            return;
        }
        let gone: Vec<String> = indexes
            .iter()
            .map(|(_, index, _)| format!("COMMENT ON INDEX {} IS ", sql_text::quote_ident(index)))
            .chain(foreign_keys.iter().map(|(table, name, _)| {
                format!(
                    "COMMENT ON CONSTRAINT {} ON {} IS ",
                    sql_text::quote_ident(name),
                    sql_text::quote_table_name(table)
                )
            }))
            .collect();
        let not_carried = &mut objects.not_carried;
        objects.comments.retain(|comment| {
            let is_gone = gone.iter().any(|start| comment.statement.starts_with(start));
            if is_gone {
                not_carried.push(comment.statement.clone());
            }
            !is_gone
        });
    }

    /// Restore database (CLI-compatible wrapper)
    ///
    /// This is a simplified interface for CLI use. For more control,
    /// use `restore_from_dump` directly.
    pub fn restore<D: DatabaseRestoreInterface>(&self, opts: &RestoreOptions, db: &mut D) -> Result<RestoreReport> {
        self.restore_with_secret(opts, db, None)
    }

    /// [`Self::restore`] of a dump opened with `secret` instead of the target's own keys.
    pub fn restore_with_secret<D: DatabaseRestoreInterface>(
        &self,
        opts: &RestoreOptions,
        db: &mut D,
        secret: Option<&DumpEncryptionSecret>,
    ) -> Result<RestoreReport> {
        let start_time = Instant::now();

        let stats = self.restore_from_dump_stats_with_secret(
            &opts.input_path,
            db,
            RestoreValidation::from_validate_flag(opts.validate_constraints),
            &RestoreSelection::from_options(opts),
            secret,
        )?;

        let duration_ms = start_time.elapsed().as_millis() as u64;

        Ok(RestoreReport {
            tables_restored: stats.tables,
            rows_restored: stats.rows,
            constraints_restored: stats.constraints,
            validation_warnings: stats.warnings,
            duration_ms,
        })
    }

    /// Create a full dump of the database
    ///
    /// Serializes all tables, indexes, and metadata to a dump file with compression.
    ///
    /// # Arguments
    /// * `output_path` - Path to output dump file
    /// * `db` - Database interface for reading data
    ///
    /// # Returns
    /// Metadata about the created dump including size and checksum
    pub fn create_full_dump<D: DatabaseInterface>(&self, output_path: &Path, db: &D) -> Result<DumpMetadata> {
        self.create_full_dump_selected(output_path, db, None, &[], false)
    }

    /// Refuse a table name given to `--tables` / `--exclude-table` that the
    /// database (or dump) does not hold, naming what it does hold.
    fn refuse_unknown_tables(holds: &[String], only: Option<&[String]>, exclude: &[String]) -> Result<()> {
        let mut missing: Vec<&str> = only
            .into_iter()
            .flatten()
            .chain(exclude.iter())
            .filter(|t| !holds.contains(t))
            .map(String::as_str)
            .collect();
        missing.sort_unstable();
        missing.dedup();
        if missing.is_empty() {
            return Ok(());
        }
        Err(Error::query_execution(format!(
            "no such table(s): {} (the database holds: {})",
            missing.join(", "),
            holds.join(", ")
        )))
    }

    /// [`Self::create_full_dump`] of part of the database: only the tables in
    /// `only` (all when `None`) minus `exclude`, and with `schema_only` every
    /// table is written without rows. A name the database does not hold is
    /// refused before the file is created. A dump of selected tables leaves
    /// out the sequences and views (database-wide objects) and records that
    /// it did, so a restore reports it.
    pub fn create_full_dump_selected<D: DatabaseInterface>(
        &self,
        output_path: &Path,
        db: &D,
        only: Option<&[String]>,
        exclude: &[String],
        schema_only: bool,
    ) -> Result<DumpMetadata> {
        self.create_full_dump_v4(
            output_path,
            db,
            only,
            exclude,
            schema_only,
            &DumpExtraOptions::default(),
        )
    }

    /// Format-v4 full dump with complete database objects, SHA-256 manifest, and
    /// `HBAK0001` authenticated backup sealing.
    pub fn create_full_dump_v4<D: DatabaseInterface>(
        &self,
        output_path: &Path,
        db: &D,
        only: Option<&[String]>,
        exclude: &[String],
        schema_only: bool,
        extra: &DumpExtraOptions,
    ) -> Result<DumpMetadata> {
        let effective_secret: Option<DumpEncryptionSecret> = if let Some(explicit) = &extra.secret {
            if extra.encrypt == Some(false) {
                return Err(Error::config(
                    "cannot specify both encrypt = false and an encryption key/passphrase",
                ));
            }
            Some(explicit.clone())
        } else if let Some(keys) = db.backup_keys() {
            match extra.encrypt {
                Some(false) if !extra.allow_plaintext => {
                    return Err(Error::config(
                        "refusing unencrypted backup of an encrypted database without --allow-plaintext",
                    ));
                }
                Some(false) => None,
                _ => Some(DumpEncryptionSecret::Keyring(keys)),
            }
        } else if extra.encrypt == Some(true) {
            return Err(Error::config(
                "encrypt = true on an unencrypted database requires a passphrase or key file",
            ));
        } else {
            None
        };

        // When sealing is enabled, stage the unsealed dump into a sibling temp file first,
        // compute CRC32 + SHA-256 manifest, then seal it into `output_path`.
        let stage = effective_secret
            .map(|secret| super::sealed::Stage::new(output_path, secret))
            .transpose()?;
        let write_target: &Path = stage.as_ref().map_or(output_path, |stage| stage.path());

        let narrows = only.is_some() || !exclude.is_empty();
        if narrows {
            Self::refuse_unknown_tables(&db.list_tables()?, only, exclude)?;
        }
        let selected =
            |table: &str| only.is_none_or(|o| o.iter().any(|t| t == table)) && !exclude.iter().any(|t| t == table);

        let start_time = Instant::now();
        let dump_id = self.get_next_dump_id();
        let mut metadata = DumpMetadata::new(dump_id, DumpType::Full);

        info!("Starting full dump {} to {}", dump_id, output_path.display());

        // Open dump file
        let file =
            File::create(write_target).map_err(|e| Error::storage(format!("Failed to create dump file: {}", e)))?;
        let mut writer = BufWriter::with_capacity(256 * 1024, file); // 256KB buffer

        // Write magic bytes and version
        writer
            .write_all(DUMP_MAGIC_NUMBER)
            .map_err(|e| Error::storage(format!("Failed to write magic bytes: {}", e)))?;
        writer
            .write_all(&DUMP_VERSION.to_le_bytes())
            .map_err(|e| Error::storage(format!("Failed to write version: {}", e)))?;

        // Reserve space for metadata header (we'll write it later)
        let metadata_pos = writer
            .stream_position()
            .map_err(|e| Error::storage(format!("Failed to get position: {}", e)))?;
        let metadata_placeholder = vec![0u8; 8192]; // 8KB placeholder
        writer
            .write_all(&metadata_placeholder)
            .map_err(|e| Error::storage(format!("Failed to write placeholder: {}", e)))?;

        // Record the batch encoding in the header so a restore decompresses
        // with the compression the FILE was written with, not whatever the
        // restoring manager happens to be configured with (HDB-003 1b).
        metadata.compression = Some(self.compression);

        // One snapshot for every table's rows.
        let snapshot = db.open_dump_snapshot()?;

        // Get all tables
        let tables: Vec<String> = db.list_tables()?.into_iter().filter(|t| selected(t)).collect();
        metadata.table_count = tables.len() as u32;
        // v10.12 (format v3): written as one SCHM section before ENDD.
        let mut objects = db.get_schema_objects()?;
        // Triggers and their functions: one TRGS section, only when there are any.
        let mut trigger_statements = db.get_trigger_statements()?;
        if narrows {
            let mut drawn_from: HashSet<String> = HashSet::new();
            for table in &tables {
                drawn_from.extend(crate::serial_columns::sequences_drawn_from(
                    &db.get_table_schema(table)?,
                ));
            }
            let all_sequences = objects.sequences.len();
            objects.sequences.retain(|seq| drawn_from.contains(&seq.name));
            if objects.sequences.len() < all_sequences || !objects.views.is_empty() {
                objects.not_carried.push(format!(
                    "{} sequence(s) and {} view(s): this dump holds selected tables only",
                    all_sequences - objects.sequences.len(),
                    objects.views.len()
                ));
            }
            if !trigger_statements.is_empty() {
                objects
                    .not_carried
                    .push("triggers: this dump holds selected tables only".to_string());
                trigger_statements.clear();
            }
            let owned_or_granted = db
                .get_access_lines()?
                .iter()
                .any(|(table, _)| table.as_deref().is_some_and(selected));
            if owned_or_granted {
                objects
                    .not_carried
                    .push("owners and grants: this dump holds selected tables only".to_string());
            }
            if db.get_rule_statements()?.iter().any(|(table, _)| selected(table)) {
                objects
                    .not_carried
                    .push("rules: this dump holds selected tables only".to_string());
            }
            objects.views.clear();
            objects.identity_columns.retain(|(t, _)| selected(t));
            objects.indexes.retain(|i| selected(&i.table));
            objects.row_security.retain(|r| selected(&r.table));
            objects.comments.retain(|c| c.table.as_deref().is_some_and(selected));
        }

        let mut total_rows = 0u64;
        let mut uncompressed_bytes = 0u64;
        let mut dumped_digests: BTreeMap<String, String> = BTreeMap::new();

        // Dump each table
        for (idx, table) in tables.iter().enumerate() {
            debug!("Dumping table {}/{}: {}", idx + 1, tables.len(), table);

            // Write table marker
            writer
                .write_all(b"TABL")
                .map_err(|e| Error::storage(format!("Failed to write table marker: {}", e)))?;

            // Write table name
            let table_bytes = table.as_bytes();
            writer
                .write_all(&(table_bytes.len() as u32).to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write table name length: {}", e)))?;
            writer
                .write_all(table_bytes)
                .map_err(|e| Error::storage(format!("Failed to write table name: {}", e)))?;

            // Get and write schema
            let schema = db.get_table_schema(table)?;
            let schema_bytes = bincode::serialize(&schema)
                .map_err(|e| Error::storage(format!("Failed to serialize schema: {}", e)))?;
            writer
                .write_all(&(schema_bytes.len() as u32).to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write schema length: {}", e)))?;
            writer
                .write_all(&schema_bytes)
                .map_err(|e| Error::storage(format!("Failed to write schema: {}", e)))?;

            uncompressed_bytes += schema_bytes.len() as u64;

            // Get and write indexes. v3: an index the schema objects carry is
            // recreated from the SCHM section after the data instead.
            let all_indexes = db.get_table_indexes(table).unwrap_or_default();
            let mut indexes = all_indexes.clone();
            indexes.retain(|i| !objects.indexes.iter().any(|o| o.name == i.name));
            let indexes_bytes = bincode::serialize(&indexes)
                .map_err(|e| Error::storage(format!("Failed to serialize indexes: {}", e)))?;
            writer
                .write_all(&(indexes_bytes.len() as u32).to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write indexes length: {}", e)))?;
            writer
                .write_all(&indexes_bytes)
                .map_err(|e| Error::storage(format!("Failed to write indexes: {}", e)))?;

            uncompressed_bytes += indexes_bytes.len() as u64;

            // Format v2: the table's FK / CHECK / UNIQUE constraints, straight
            // after the index blob and before the row count.
            uncompressed_bytes += Self::write_table_constraints(&mut writer, db, table)?;

            // Scan and write rows (none for a schema-only dump)
            let rows = if schema_only {
                Vec::new()
            } else {
                db.scan_table_at_dump_snapshot(table, snapshot.as_ref())?
            };
            if !schema_only {
                let constraints = db.get_table_constraints(table).unwrap_or_default();
                let digest =
                    Self::compute_table_digest_from_parts(table, &schema, &all_indexes, &constraints, &rows)?;
                dumped_digests.insert(table.clone(), digest);
            }
            let row_count = rows.len() as u64;
            total_rows += row_count;

            writer
                .write_all(&row_count.to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write row count: {}", e)))?;

            // Write rows in batches for better compression
            const BATCH_SIZE: usize = 1000;
            for batch in rows.chunks(BATCH_SIZE) {
                let batch_bytes = bincode::serialize(batch)
                    .map_err(|e| Error::storage(format!("Failed to serialize batch: {}", e)))?;

                uncompressed_bytes += batch_bytes.len() as u64;

                // Compress batch
                let compressed = self.compress_data(&batch_bytes)?;

                writer
                    .write_all(&(compressed.len() as u32).to_le_bytes())
                    .map_err(|e| Error::storage(format!("Failed to write batch length: {}", e)))?;
                writer
                    .write_all(&compressed)
                    .map_err(|e| Error::storage(format!("Failed to write batch: {}", e)))?;
            }

            // Write end-of-table marker
            writer
                .write_all(&0u32.to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write EOT marker: {}", e)))?;
        }

        // Format v3: the schema objects, after every table.
        if !objects.is_empty() {
            let mut objects_bytes = bincode::serialize(&objects)
                .map_err(|e| Error::storage(format!("Failed to serialize schema objects: {}", e)))?;
            // The comments follow the schema objects' own bytes (see `comments`).
            if !objects.comments.is_empty() {
                objects_bytes.extend(
                    bincode::serialize(&objects.comments)
                        .map_err(|e| Error::storage(format!("Failed to serialize comments: {}", e)))?,
                );
            }
            writer
                .write_all(b"SCHM")
                .map_err(|e| Error::storage(format!("Failed to write schema marker: {}", e)))?;
            writer
                .write_all(&(objects_bytes.len() as u32).to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write schema objects length: {}", e)))?;
            writer
                .write_all(&objects_bytes)
                .map_err(|e| Error::storage(format!("Failed to write schema objects: {}", e)))?;
            uncompressed_bytes += objects_bytes.len() as u64;
        }
        if !trigger_statements.is_empty() {
            let bytes = bincode::serialize(&trigger_statements)
                .map_err(|e| Error::storage(format!("Failed to serialize the triggers: {}", e)))?;
            writer
                .write_all(b"TRGS")
                .map_err(|e| Error::storage(format!("Failed to write trigger marker: {}", e)))?;
            writer
                .write_all(&(bytes.len() as u32).to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write the triggers' length: {}", e)))?;
            writer
                .write_all(&bytes)
                .map_err(|e| Error::storage(format!("Failed to write the triggers: {}", e)))?;
            uncompressed_bytes += bytes.len() as u64;
        }
        // The partitioned tables and their partitions, when there are any.
        let mut partitions = db.get_partitions()?;
        if narrows {
            partitions.retain(|p| selected(&p.table));
        }
        if !partitions.is_empty() {
            let mut bytes = bincode::serialize(&partitions)
                .map_err(|e| Error::storage(format!("Failed to serialize partitions: {}", e)))?;
            let mut records = db.get_partition_records()?;
            records.retain(|r| partitions.iter().any(|p| p.table == r.table));
            bytes.extend(
                bincode::serialize(&records)
                    .map_err(|e| Error::storage(format!("Failed to serialize partition records: {}", e)))?,
            );
            writer
                .write_all(b"PART")
                .map_err(|e| Error::storage(format!("Failed to write partition marker: {}", e)))?;
            writer
                .write_all(&(bytes.len() as u32).to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write partitions length: {}", e)))?;
            writer
                .write_all(&bytes)
                .map_err(|e| Error::storage(format!("Failed to write partitions: {}", e)))?;
            uncompressed_bytes += bytes.len() as u64;
        }
        let mut shard_tables = db.get_shard_tables()?;
        if narrows {
            shard_tables.retain(|s| selected(&s.table));
        }
        if !shard_tables.is_empty() {
            let bytes = bincode::serialize(&shard_tables)
                .map_err(|e| Error::storage(format!("Failed to serialize shard declarations: {e}")))?;
            writer
                .write_all(b"SHRD")
                .map_err(|e| Error::storage(format!("Failed to write SHRD marker: {e}")))?;
            writer
                .write_all(&(bytes.len() as u32).to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write SHRD length: {e}")))?;
            writer
                .write_all(&bytes)
                .map_err(|e| Error::storage(format!("Failed to write SHRD payload: {e}")))?;
            uncompressed_bytes += bytes.len() as u64;
        }

        // Format v4: extended database objects (roles, grants, routines, MVs, tenants,
        // schemas, enums, optional settings, optional branches, optional history).
        if !narrows {
            let mut ext = db.get_extended_objects(extra, snapshot.as_ref())?;
            if schema_only {
                for mv in &mut ext.materialized_views {
                    mv.rows.clear();
                    mv.refresh_on_restore = false;
                }
            }
            if !ext.is_empty() {
                let bytes = bincode::serialize(&ext)
                    .map_err(|e| Error::storage(format!("Failed to serialize extended objects: {e}")))?;
                writer
                    .write_all(b"OBJS")
                    .map_err(|e| Error::storage(format!("Failed to write OBJS marker: {e}")))?;
                writer
                    .write_all(&(bytes.len() as u32).to_le_bytes())
                    .map_err(|e| Error::storage(format!("Failed to write OBJS length: {e}")))?;
                writer
                    .write_all(&bytes)
                    .map_err(|e| Error::storage(format!("Failed to write OBJS payload: {e}")))?;
                uncompressed_bytes += bytes.len() as u64;
            }
        }

        metadata.total_rows = total_rows;
        metadata.uncompressed_size = uncompressed_bytes;

        // Flush sections so `compute_manifest_for_prefix` can hash the exact on-disk bytes,
        // then append `MANI` + `ENDD`.
        writer
            .flush()
            .map_err(|e| Error::storage(format!("Failed to flush sections before manifest: {e}")))?;
        let pre_mani_pos = writer
            .stream_position()
            .map_err(|e| Error::storage(format!("Failed to query stream position: {e}")))?;
        let manifest = super::verify::compute_manifest_for_prefix(write_target, pre_mani_pos)?;
        let manifest_bytes = serde_json::to_vec(&manifest)
            .map_err(|e| Error::storage(format!("Failed to serialize SHA-256 manifest: {e}")))?;
        writer
            .write_all(b"MANI")
            .map_err(|e| Error::storage(format!("Failed to write MANI marker: {e}")))?;
        writer
            .write_all(&(manifest_bytes.len() as u32).to_le_bytes())
            .map_err(|e| Error::storage(format!("Failed to write MANI length: {e}")))?;
        writer
            .write_all(&manifest_bytes)
            .map_err(|e| Error::storage(format!("Failed to write MANI payload: {e}")))?;

        // Write end-of-dump marker
        writer
            .write_all(b"ENDD")
            .map_err(|e| Error::storage(format!("Failed to write end marker: {}", e)))?;

        // Flush and calculate checksum
        writer
            .flush()
            .map_err(|e| Error::storage(format!("Failed to flush writer: {}", e)))?;
        drop(writer);

        let checksum = self.calculate_checksum(write_target)?;
        metadata.checksum = checksum;

        let file_size = std::fs::metadata(write_target)
            .map_err(|e| Error::storage(format!("Failed to get file metadata: {}", e)))?
            .len();
        metadata.compressed_size = file_size;

        // Write metadata to header
        self.write_metadata_header(write_target, metadata_pos, &metadata)?;

        if let Some(stage) = &stage {
            let own_keys = if extra.secret.is_none() { db.backup_keys() } else { None };
            metadata.compressed_size = stage.seal_into(output_path, own_keys)?;
        }

        // Update history and clear dirty state
        if !schema_only {
            let mut next_state = if narrows {
                self.load_baseline().unwrap_or_default()
            } else {
                PersistedDumpState::default()
            };
            for (table, digest) in dumped_digests {
                next_state.table_digests.insert(table, digest);
            }
            self.save_baseline(next_state)?;
        }

        self.dump_history.write().push(metadata.clone());
        self.dirty_tracker.clear_dirty();
        *self.last_dump_time.lock() = Instant::now();

        let elapsed = start_time.elapsed();
        let throughput_mbps = (metadata.uncompressed_size as f64 / 1_048_576.0) / elapsed.as_secs_f64();

        info!(
            "Full dump {} completed: {} tables, {} rows, {:.2} MB in {:.2}s ({:.2} MB/s)",
            dump_id,
            metadata.table_count,
            metadata.total_rows,
            metadata.uncompressed_size as f64 / 1_048_576.0,
            elapsed.as_secs_f64(),
            throughput_mbps
        );

        Ok(metadata)
    }

    /// Create an incremental dump
    ///
    /// Dumps only the tables that have changed since the last dump.
    ///
    /// # Arguments
    /// * `output_path` - Path to output dump file
    /// * `db` - Database interface for reading data
    /// * `append` - If true, append to existing dump file; if false, create new file
    ///
    /// # Returns
    /// Metadata about the created dump
    pub fn create_incremental_dump<D: DatabaseInterface>(
        &self,
        output_path: &Path,
        db: &D,
        append: bool,
    ) -> Result<DumpMetadata> {
        // Validate the append target before scanning tables or mutating any baseline/dirty state.
        let appending = append && output_path.exists();
        let section_version = if appending {
            Self::ensure_appendable_incremental_dump(output_path)?
        } else {
            DUMP_VERSION
        };

        let existing_tables = db.list_tables()?;
        let existing_set: BTreeSet<String> = existing_tables.iter().cloned().collect();
        let mut dirty_set: BTreeSet<String> = self
            .dirty_tracker
            .get_dirty_tables()
            .into_iter()
            .filter(|t| existing_set.contains(t))
            .collect();

        let mut loaded_baseline = self.load_baseline();
        if let Some(ref baseline) = loaded_baseline {
            for table in &existing_tables {
                let digest = Self::compute_table_digest(db, table)?;
                if baseline.table_digests.get(table) != Some(&digest) {
                    dirty_set.insert(table.clone());
                }
            }
        } else if dirty_set.is_empty() && self.state_file_path().is_some() {
            for table in &existing_tables {
                dirty_set.insert(table.clone());
            }
        }

        let dirty_tables: Vec<String> = dirty_set.into_iter().collect();

        if dirty_tables.is_empty() {
            return Err(Error::storage("No dirty tables to dump"));
        }

        // The file of an encrypted database is written in the clear beside `output_path`, starting with
        // what an append continues, and sealed as a whole.
        let sealed_path = output_path;
        let stage = match db.backup_keys() {
            Some(keys) if append => Some(super::sealed::Stage::continuing(output_path, keys)?),
            Some(keys) => Some(super::sealed::Stage::new(
                output_path,
                DumpEncryptionSecret::Keyring(keys),
            )?),
            None if append && output_path.exists() && super::verify::is_sealed_backup(output_path)? => {
                return Err(Error::storage(format!(
                    "{} is an encrypted backup and this database has no encryption key to append to it with; write \
                     the incremental dump to a file of its own",
                    output_path.display()
                )));
            }
            None => None,
        };
        let output_path = stage.as_ref().map_or(output_path, |stage| stage.path());

        let start_time = Instant::now();
        let dump_id = self.get_next_dump_id();
        let mut metadata = DumpMetadata::new(dump_id, DumpType::Incremental);

        info!("Starting incremental dump {} (append={})", dump_id, append);

        // Appending keeps the EXISTING file's section shape: a format-v1 file's
        // TABL sections carry no constraint blob, and one file must not mix the
        // two shapes or the reader — which decides by the header version — will
        // mis-parse everything after the first appended section.
        let appending = append && sealed_path.exists();
        let section_version = if appending {
            Self::read_file_version(output_path).unwrap_or(DUMP_VERSION)
        } else {
            DUMP_VERSION
        };
        // Open file in append or create mode
        let file = if appending {
            OpenOptions::new()
                .append(true)
                .open(output_path)
                .map_err(|e| Error::storage(format!("Failed to open dump file: {}", e)))?
        } else {
            File::create(output_path).map_err(|e| Error::storage(format!("Failed to create dump file: {}", e)))?
        };

        let mut writer = BufWriter::with_capacity(256 * 1024, file);

        // `appending`, NOT `!append || !output_path.exists()`: `File::create`
        // above has already made the path exist, so the stale expression was
        // false on BOTH sides for `append = true` on a non-existent file and
        // skipped the header entirely — producing a file that starts with
        // `INCR` and fails every restore with "bad magic bytes".
        if !appending {
            // Write file header for new file
            writer
                .write_all(DUMP_MAGIC_NUMBER)
                .map_err(|e| Error::storage(format!("Failed to write magic bytes: {}", e)))?;
            writer
                .write_all(&DUMP_VERSION.to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write version: {}", e)))?;

            // Reserve metadata space
            let metadata_placeholder = vec![0u8; 8192];
            writer
                .write_all(&metadata_placeholder)
                .map_err(|e| Error::storage(format!("Failed to write placeholder: {}", e)))?;
        }

        // Write incremental marker
        writer
            .write_all(b"INCR")
            .map_err(|e| Error::storage(format!("Failed to write incremental marker: {}", e)))?;

        // As in `create_full_dump` — but note that this writer never fills the
        // 8 KB placeholder in, so the value only reaches the dump HISTORY, not
        // the file. Restore's frame detection covers the header-less file.
        metadata.compression = Some(self.compression);
        metadata.table_count = dirty_tables.len() as u32;

        let mut total_rows = 0u64;
        let mut uncompressed_bytes = 0u64;
        let mut updated_digests: BTreeMap<String, String> = BTreeMap::new();

        // Dump dirty tables only
        for table in &dirty_tables {
            debug!("Dumping dirty table: {}", table);

            // Write table marker
            writer
                .write_all(b"TABL")
                .map_err(|e| Error::storage(format!("Failed to write table marker: {}", e)))?;

            let table_bytes = table.as_bytes();
            writer
                .write_all(&(table_bytes.len() as u32).to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write table name length: {}", e)))?;
            writer
                .write_all(table_bytes)
                .map_err(|e| Error::storage(format!("Failed to write table name: {}", e)))?;

            let schema = db.get_table_schema(table)?;
            let schema_bytes = bincode::serialize(&schema)
                .map_err(|e| Error::storage(format!("Failed to serialize schema: {}", e)))?;
            writer
                .write_all(&(schema_bytes.len() as u32).to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write schema length: {}", e)))?;
            writer
                .write_all(&schema_bytes)
                .map_err(|e| Error::storage(format!("Failed to write schema: {}", e)))?;

            uncompressed_bytes += schema_bytes.len() as u64;

            let indexes = db.get_table_indexes(table).unwrap_or_default();
            let indexes_bytes = bincode::serialize(&indexes)
                .map_err(|e| Error::storage(format!("Failed to serialize indexes: {}", e)))?;
            writer
                .write_all(&(indexes_bytes.len() as u32).to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write indexes length: {}", e)))?;
            writer
                .write_all(&indexes_bytes)
                .map_err(|e| Error::storage(format!("Failed to write indexes: {}", e)))?;

            uncompressed_bytes += indexes_bytes.len() as u64;

            // Format v2: same TABL layout as the full writer — constraints
            // blob between the index blob and the row count. Skipped when
            // appending to a v1 file (see `section_version`).
            if section_version >= 2 {
                uncompressed_bytes += Self::write_table_constraints(&mut writer, db, table)?;
            }

            let rows = db.scan_table(table)?;
            let constraints = db.get_table_constraints(table).unwrap_or_default();
            let digest = Self::compute_table_digest_from_parts(table, &schema, &indexes, &constraints, &rows)?;
            updated_digests.insert(table.clone(), digest);
            let row_count = rows.len() as u64;
            total_rows += row_count;

            writer
                .write_all(&row_count.to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write row count: {}", e)))?;

            for batch in rows.chunks(1000) {
                let batch_bytes = bincode::serialize(batch)
                    .map_err(|e| Error::storage(format!("Failed to serialize batch: {}", e)))?;

                uncompressed_bytes += batch_bytes.len() as u64;
                let compressed = self.compress_data(&batch_bytes)?;

                writer
                    .write_all(&(compressed.len() as u32).to_le_bytes())
                    .map_err(|e| Error::storage(format!("Failed to write batch length: {}", e)))?;
                writer
                    .write_all(&compressed)
                    .map_err(|e| Error::storage(format!("Failed to write batch: {}", e)))?;
            }

            writer
                .write_all(&0u32.to_le_bytes())
                .map_err(|e| Error::storage(format!("Failed to write EOT marker: {}", e)))?;
        }

        metadata.total_rows = total_rows;
        metadata.uncompressed_size = uncompressed_bytes;
        metadata.append_count = if append { 1 } else { 0 };

        writer
            .flush()
            .map_err(|e| Error::storage(format!("Failed to flush writer: {}", e)))?;
        drop(writer);

        let checksum = self.calculate_checksum(output_path)?;
        metadata.checksum = checksum;

        let file_size = std::fs::metadata(output_path)
            .map_err(|e| Error::storage(format!("Failed to get file metadata: {}", e)))?
            .len();
        metadata.compressed_size = file_size;
        if let Some(stage) = &stage {
            metadata.compressed_size = stage.seal_into(sealed_path, db.backup_keys())?;
        }

        let mut next_state = loaded_baseline.take().unwrap_or_default();
        next_state.table_digests.retain(|t, _| existing_set.contains(t));
        for (table, digest) in updated_digests {
            next_state.table_digests.insert(table, digest);
        }
        self.save_baseline(next_state)?;

        self.dump_history.write().push(metadata.clone());
        self.dirty_tracker.clear_dirty();

        let elapsed = start_time.elapsed();
        info!(
            "Incremental dump {} completed: {} tables, {} rows in {:.2}s",
            dump_id,
            metadata.table_count,
            metadata.total_rows,
            elapsed.as_secs_f64()
        );

        Ok(metadata)
    }

    /// Restore a database from a dump file.
    ///
    /// Replays the tables, indexes, rows and — for format v2 — the FK / CHECK /
    /// UNIQUE constraints of a binary dump into `db`, in three phases:
    ///
    /// * **A** — for every `TABL` section: create the table, recreate its
    ///   indexes, insert its rows, and COLLECT its constraint record. The
    ///   constraints cannot be applied here: a child table may appear before
    ///   its parent in the file, and an FK graph may be cyclic.
    /// * **B** — after the `ENDD` marker, register every collected constraint
    ///   record ([`DatabaseRestoreInterface::restore_table_constraints`]).
    /// * **C** — with the whole graph registered, validate the restored ROWS
    ///   against it ([`DatabaseRestoreInterface::validate_restored_constraints`]).
    ///
    /// A dump whose data violates its own constraints fails the restore with a
    /// [`Error::constraint_violation`] naming EVERY offending table, constraint
    /// and key (the tables are aggregated into one error, so a multi-table
    /// dump does not have to be fixed one restore at a time) — reporting
    /// success would hand back a database that is invalid by its own rules.
    ///
    /// The failure does NOT roll anything back: the target holds every restored
    /// table and row and every registered constraint, so it rejects NEW
    /// violations while keeping the data the operator asked for. To accept such
    /// a dump deliberately — a backup of a database run with a `NOT ENFORCED` /
    /// `LOCK-FREE` constraint or `SET helios.fk_validation = 'audit'`, which
    /// legitimately holds violating rows — restore through
    /// [`Self::restore`] with `RestoreOptions::validate_constraints = false`
    /// (`heliosdb-nano restore --no-validate`): the violations are then
    /// reported as `RestoreReport::validation_warnings`.
    ///
    /// Version-1 dumps (everything written before v4.35) carry no constraint
    /// blob: they restore exactly as before, with schema, indexes and rows but
    /// no FK/CHECK/UNIQUE records. Recreate those from your DDL.
    ///
    /// # Arguments
    /// * `input_path` - Path to dump file
    /// * `db` - Database interface for writing data
    ///
    /// # Returns
    /// Ok(()) on success
    pub fn restore_from_dump<D: DatabaseRestoreInterface>(&self, input_path: &Path, db: &mut D) -> Result<()> {
        self.restore_from_dump_stats(input_path, db, RestoreValidation::Strict, &RestoreSelection::default())
            .map(|_| ())
    }

    /// Restore exactly the named tables from a dump: their definitions, rows,
    /// constraints, indexes, identity columns, policies and comments. A name the
    /// dump does not hold is refused before anything is written. Views and
    /// sequences are database-wide objects and are not part of a table restore.
    pub fn restore_tables_from_dump<D: DatabaseRestoreInterface>(
        &self,
        input_path: &Path,
        db: &mut D,
        tables: &[String],
    ) -> Result<()> {
        let selection = RestoreSelection {
            tables: Some(tables.to_vec()),
            ..RestoreSelection::default()
        };
        self.restore_from_dump_stats(input_path, db, RestoreValidation::Strict, &selection)
            .map(|_| ())
    }

    /// Verify a dump file without restoring it: the recorded checksum and every
    /// section's structure. Returns the table names it holds.
    pub fn verify_dump(&self, path: &Path) -> Result<Vec<String>> {
        super::verify::verify_dump_file(path).map(|layout| layout.tables)
    }

    /// `--clean`: drop the tables a restore is about to recreate. A table
    /// another one still references may refuse to go first, so the drops are
    /// repeated while any of them succeeds.
    fn drop_for_clean<D: DatabaseRestoreInterface>(db: &mut D, tables: &[String]) -> Result<()> {
        let mut left: Vec<&String> = tables.iter().collect();
        loop {
            let before = left.len();
            let mut last_error: Option<Error> = None;
            left.retain(|table| match db.drop_table_for_restore(table) {
                Ok(()) => false,
                Err(e) => {
                    last_error = Some(e);
                    true
                }
            });
            if left.is_empty() {
                return Ok(());
            }
            if left.len() == before {
                let names: Vec<&str> = left.iter().map(|t| t.as_str()).collect();
                let reason = last_error.map(|e| e.to_string()).unwrap_or_default();
                return Err(Error::query_execution(format!(
                    "--clean could not drop table(s) {}: {reason}",
                    names.join(", ")
                )));
            }
        }
    }

    /// [`Self::restore_from_dump`] plus the counters `restore` reports.
    ///
    /// Split out so the public entry point keeps its `Result<()>` signature
    /// while the CLI wrapper can report what was actually restored (the report
    /// used to be hard-coded to zero tables and zero rows).
    /// Restore a dump file encrypted with an explicit passphrase or key.
    pub fn restore_from_dump_with_secret<D: DatabaseRestoreInterface>(
        &self,
        input_path: &Path,
        db: &mut D,
        secret: Option<&DumpEncryptionSecret>,
    ) -> Result<()> {
        self.restore_from_dump_stats_with_secret(
            input_path,
            db,
            RestoreValidation::Strict,
            &RestoreSelection::default(),
            secret,
        )
        .map(|_| ())
    }

    fn restore_from_dump_stats<D: DatabaseRestoreInterface>(
        &self,
        input_path: &Path,
        db: &mut D,
        validation: RestoreValidation,
        selection: &RestoreSelection,
    ) -> Result<RestoreStats> {
        self.restore_from_dump_stats_with_secret(input_path, db, validation, selection, None)
    }

    fn restore_from_dump_stats_with_secret<D: DatabaseRestoreInterface>(
        &self,
        outer_path: &Path,
        db: &mut D,
        validation: RestoreValidation,
        selection: &RestoreSelection,
        explicit_secret: Option<&DumpEncryptionSecret>,
    ) -> Result<RestoreStats> {
        info!("Starting restore from {}", outer_path.display());

        if !outer_path.exists() {
            return Err(Error::storage("Dump file does not exist"));
        }
        let own_keys = db.restore_keys().map(DumpEncryptionSecret::Keyring);
        let secret_ref = explicit_secret.or(own_keys.as_ref());
        let temp_decrypted = if super::verify::is_sealed_backup(outer_path)? {
            let Some(sec) = secret_ref else {
                return Err(Error::storage(
                    "dump verification failed: backup file is encrypted (HBAK0001); supply the database key or passphrase",
                ));
            };
            Some(super::verify::decrypt_to_temp(outer_path, sec)?)
        } else {
            None
        };
        let input_path: &Path = temp_decrypted.as_ref().map(|t| t.path.as_path()).unwrap_or(outer_path);

        let (layout, latest_table_ordinal) = super::verify::verify_unsealed_dump_file_with_ordinals(input_path)?;
        if selection.schema_only && selection.data_only {
            return Err(Error::query_execution(
                "--schema-only and --data-only cannot be used together",
            ));
        }
        let only = selection.tables.as_deref();
        let named = only.into_iter().flatten().chain(selection.exclude_tables.iter());
        let mut missing: Vec<&str> = named
            .filter(|t| !layout.tables.iter().any(|d| d == *t))
            .map(String::as_str)
            .collect();
        missing.sort_unstable();
        missing.dedup();
        if !missing.is_empty() {
            return Err(Error::query_execution(format!(
                "table(s) not in the dump: {} (the dump holds: {})",
                missing.join(", "),
                layout.tables.join(", ")
            )));
        }
        let selected = |table: &str| {
            only.is_none_or(|o| o.iter().any(|t| t == table)) && !selection.exclude_tables.iter().any(|t| t == table)
        };

        // Ask the target whether it can be restored into AT ALL, before the
        // first table is created — a refusal here leaves the target untouched.
        db.begin_restore()?;

        // The dump's selected tables the target already holds. Decided here,
        // before the first write: refused, dropped (`--clean`) or kept
        // (`--if-not-exists`). A data-only restore needs every one of them.
        let existing = db.existing_tables()?;
        let mut dump_tables: Vec<&str> = layout
            .tables
            .iter()
            .map(String::as_str)
            .filter(|t| selected(t))
            .collect();
        dump_tables.sort_unstable();
        dump_tables.dedup();
        let mut kept: Vec<String> = Vec::new();
        let mut restore_notes: Vec<String> = Vec::new();
        if selection.data_only {
            let absent: Vec<&str> = dump_tables
                .iter()
                .copied()
                .filter(|t| !existing.iter().any(|e| e == t))
                .collect();
            if !absent.is_empty() {
                return Err(Error::query_execution(format!(
                    "a data-only restore loads rows into existing tables; the target lacks: {}",
                    absent.join(", ")
                )));
            }
        } else {
            let collisions: Vec<String> = dump_tables
                .iter()
                .filter(|t| existing.iter().any(|e| e == *t))
                .map(|t| (*t).to_string())
                .collect();
            if !collisions.is_empty() {
                match selection.existing {
                    RestoreExisting::Refuse => {
                        return Err(Error::query_execution(format!(
                            "the target already holds table(s) the dump creates: {}. Restore into an empty \
                             database, or use --clean (drop them first) or --if-not-exists (keep them)",
                            collisions.join(", ")
                        )));
                    }
                    RestoreExisting::Clean => Self::drop_for_clean(db, &collisions)?,
                    RestoreExisting::IfNotExists => {
                        for table in &collisions {
                            restore_notes.push(format!(
                                "table \"{table}\" already exists in the target and was kept as it is \
                                 (--if-not-exists): its definition and rows were not restored"
                            ));
                        }
                        kept = collisions;
                    }
                }
            }
        }
        let wanted = |table: &str| selected(table) && !kept.iter().any(|k| k == table);

        // Drop anything a previous (possibly failed) restore left behind, so
        // this report only carries this restore's notes.
        let _ = db.take_restore_warnings();

        // The compression the FILE records. `None` for a v1 file (the header
        // had no such field) and for a header-less incremental dump; see
        // `decompress_batch`.
        let recorded_compression = self.read_header_compression(input_path);

        // Open dump file
        let file = File::open(input_path).map_err(|e| Error::storage(format!("Failed to open dump file: {}", e)))?;
        let mut reader = BufReader::with_capacity(256 * 1024, file);

        // Read and verify magic bytes
        let mut magic = [0u8; 8];
        reader
            .read_exact(&mut magic)
            .map_err(|e| Error::storage(format!("Failed to read magic bytes: {}", e)))?;
        if &magic != DUMP_MAGIC_NUMBER {
            return Err(Error::storage("Invalid dump file: bad magic bytes"));
        }

        // Read version. Every version up to the current one is readable; only a
        // FUTURE one is refused.
        let mut version_bytes = [0u8; 4];
        reader
            .read_exact(&mut version_bytes)
            .map_err(|e| Error::storage(format!("Failed to read version: {}", e)))?;
        let version = u32::from_le_bytes(version_bytes);
        if version == 0 || version > DUMP_VERSION {
            return Err(Error::storage(format!("Unsupported dump version: {}", version)));
        }

        // Skip metadata header
        reader
            .seek(SeekFrom::Current(8192))
            .map_err(|e| Error::storage(format!("Failed to seek past metadata: {}", e)))?;

        let mut total_tables = 0;
        let mut total_rows = 0u64;
        // Phase A collects these; phases B and C run after the end marker.
        let mut pending_constraints: Vec<(String, crate::sql::TableConstraints)> = Vec::new();
        let mut restored_tables: Vec<String> = Vec::new();
        // The sequences the restored tables' defaults draw from.
        let mut drawn_from: HashSet<String> = HashSet::new();
        // Format v3's SCHM section; replayed after phase B.
        let mut schema_objects: Option<SchemaObjects> = None;
        // The TRGS section; replayed last.
        let mut trigger_statements: Vec<TriggerDump> = Vec::new();
        let mut partitions: Vec<PartitionDump> = Vec::new();
        let mut partition_records: Vec<PartitionRecordsDump> = Vec::new();
        let mut shard_tables: Vec<ShardTableDump> = Vec::new();
        let mut extended_objects: Option<ExtendedDumpObjects> = None;
        let mut next_tabl_ordinal: usize = 0;

        // Read tables until end marker
        loop {
            // Read marker
            let mut marker = [0u8; 4];
            if reader.read_exact(&mut marker).is_err() {
                break; // EOF
            }

            match &marker {
                b"ENDD" => {
                    debug!("Reached end-of-dump marker");
                    break;
                }
                b"INCR" => {
                    debug!("Found incremental marker, continuing...");
                    continue;
                }
                b"TABL" => {
                    // Table data follows
                }
                b"SCHM" if version >= 3 => {
                    let mut len_bytes = [0u8; 4];
                    reader
                        .read_exact(&mut len_bytes)
                        .map_err(|e| Error::storage(format!("Failed to read schema objects length: {}", e)))?;
                    let mut bytes = vec![0u8; u32::from_le_bytes(len_bytes) as usize];
                    reader
                        .read_exact(&mut bytes)
                        .map_err(|e| Error::storage(format!("Failed to read schema objects: {}", e)))?;
                    let mut objects = SchemaObjects::from_dump_bytes(&bytes)
                        .map_err(|e| Error::storage(format!("Failed to deserialize schema objects: {}", e)))?;
                    // What follows the schema objects' own bytes: the comments.
                    let used = bincode::serialized_size(&objects)
                        .ok()
                        .and_then(|used| usize::try_from(used).ok())
                        .unwrap_or(bytes.len());
                    if let Some(rest) = bytes.get(used..).filter(|rest| !rest.is_empty()) {
                        objects.comments = bincode::deserialize(rest)
                            .map_err(|e| Error::storage(format!("Failed to deserialize comments: {}", e)))?;
                    }
                    schema_objects = Some(objects);
                    continue;
                }
                b"TRGS" if version >= 3 => {
                    let mut len_bytes = [0u8; 4];
                    reader
                        .read_exact(&mut len_bytes)
                        .map_err(|e| Error::storage(format!("Failed to read the triggers' length: {}", e)))?;
                    let mut bytes = vec![0u8; u32::from_le_bytes(len_bytes) as usize];
                    reader
                        .read_exact(&mut bytes)
                        .map_err(|e| Error::storage(format!("Failed to read the triggers: {}", e)))?;
                    trigger_statements = bincode::deserialize(&bytes)
                        .map_err(|e| Error::storage(format!("Failed to deserialize the triggers: {}", e)))?;
                    continue;
                }
                b"PART" => {
                    let mut len_bytes = [0u8; 4];
                    reader
                        .read_exact(&mut len_bytes)
                        .map_err(|e| Error::storage(format!("Failed to read partitions length: {}", e)))?;
                    let mut bytes = vec![0u8; u32::from_le_bytes(len_bytes) as usize];
                    reader
                        .read_exact(&mut bytes)
                        .map_err(|e| Error::storage(format!("Failed to read partitions: {}", e)))?;
                    partitions = bincode::deserialize(&bytes)
                        .map_err(|e| Error::storage(format!("Failed to deserialize partitions: {}", e)))?;
                    // What follows them: the stored records, from a build that has them.
                    let used = bincode::serialized_size(&partitions)
                        .ok()
                        .and_then(|used| usize::try_from(used).ok())
                        .unwrap_or(bytes.len());
                    if let Some(rest) = bytes.get(used..).filter(|rest| !rest.is_empty()) {
                        partition_records = bincode::deserialize(rest)
                            .map_err(|e| Error::storage(format!("Failed to deserialize partition records: {}", e)))?;
                    }
                    continue;
                }
                b"SHRD" => {
                    let mut len_bytes = [0u8; 4];
                    reader
                        .read_exact(&mut len_bytes)
                        .map_err(|e| Error::storage(format!("Failed to read SHRD length: {e}")))?;
                    let mut bytes = vec![0u8; u32::from_le_bytes(len_bytes) as usize];
                    reader
                        .read_exact(&mut bytes)
                        .map_err(|e| Error::storage(format!("Failed to read SHRD payload: {e}")))?;
                    shard_tables = bincode::deserialize(&bytes)
                        .map_err(|e| Error::storage(format!("Failed to deserialize SHRD payload: {e}")))?;
                    continue;
                }
                b"OBJS" => {
                    let mut len_bytes = [0u8; 4];
                    reader
                        .read_exact(&mut len_bytes)
                        .map_err(|e| Error::storage(format!("Failed to read OBJS length: {e}")))?;
                    let len = u32::from_le_bytes(len_bytes) as usize;
                    if version >= 4 {
                        let mut bytes = vec![0u8; len];
                        reader
                            .read_exact(&mut bytes)
                            .map_err(|e| Error::storage(format!("Failed to read OBJS payload: {e}")))?;
                        let objs: ExtendedDumpObjects = bincode::deserialize(&bytes)
                            .map_err(|e| Error::storage(format!("Failed to deserialize OBJS payload: {e}")))?;
                        extended_objects = Some(objs);
                    } else {
                        reader
                            .seek_relative(len as i64)
                            .map_err(|e| Error::storage(format!("Failed to skip OBJS payload: {e}")))?;
                    }
                    continue;
                }
                b"MANI" => {
                    // Already verified by `verify_dump_file` before the first write.
                    let mut len_bytes = [0u8; 4];
                    reader
                        .read_exact(&mut len_bytes)
                        .map_err(|e| Error::storage(format!("Failed to read MANI length: {e}")))?;
                    let len = u32::from_le_bytes(len_bytes) as i64;
                    reader
                        .seek_relative(len)
                        .map_err(|e| Error::storage(format!("Failed to skip MANI payload: {e}")))?;
                    continue;
                }
                _ => {
                    return Err(Error::storage(format!("Invalid marker: {:?}", marker)));
                }
            }

            let tabl_ordinal = next_tabl_ordinal;
            next_tabl_ordinal += 1;

            // Read table name
            let mut len_bytes = [0u8; 4];
            reader
                .read_exact(&mut len_bytes)
                .map_err(|e| Error::storage(format!("Failed to read table name length: {}", e)))?;
            let table_name_len = u32::from_le_bytes(len_bytes);

            let mut table_bytes = vec![0u8; table_name_len as usize];
            reader
                .read_exact(&mut table_bytes)
                .map_err(|e| Error::storage(format!("Failed to read table name: {}", e)))?;
            let table =
                String::from_utf8(table_bytes).map_err(|e| Error::storage(format!("Invalid table name: {}", e)))?;

            debug!("Restoring table: {}", table);

            // Read schema
            let mut schema_len_bytes = [0u8; 4];
            reader
                .read_exact(&mut schema_len_bytes)
                .map_err(|e| Error::storage(format!("Failed to read schema length: {}", e)))?;
            let schema_len = u32::from_le_bytes(schema_len_bytes);

            let mut schema_bytes = vec![0u8; schema_len as usize];
            reader
                .read_exact(&mut schema_bytes)
                .map_err(|e| Error::storage(format!("Failed to read schema: {}", e)))?;
            let schema: Schema = bincode::deserialize(&schema_bytes)
                .map_err(|e| Error::storage(format!("Failed to deserialize schema: {}", e)))?;

            // Read indexes
            let mut indexes_len_bytes = [0u8; 4];
            reader
                .read_exact(&mut indexes_len_bytes)
                .map_err(|e| Error::storage(format!("Failed to read indexes length: {}", e)))?;
            let indexes_len = u32::from_le_bytes(indexes_len_bytes);

            let mut indexes_bytes = vec![0u8; indexes_len as usize];
            reader
                .read_exact(&mut indexes_bytes)
                .map_err(|e| Error::storage(format!("Failed to read indexes: {}", e)))?;
            let indexes: Vec<IndexMetadata> = bincode::deserialize(&indexes_bytes)
                .map_err(|e| Error::storage(format!("Failed to deserialize indexes: {}", e)))?;

            // Read the constraints blob — v2 and later ONLY. A v1 file has no
            // such blob, and reading one would consume the row count.
            let constraints = if version >= 2 {
                let mut constraints_len_bytes = [0u8; 4];
                reader
                    .read_exact(&mut constraints_len_bytes)
                    .map_err(|e| Error::storage(format!("Failed to read constraints length: {}", e)))?;
                let constraints_len = u32::from_le_bytes(constraints_len_bytes);

                let mut constraints_bytes = vec![0u8; constraints_len as usize];
                reader
                    .read_exact(&mut constraints_bytes)
                    .map_err(|e| Error::storage(format!("Failed to read constraints: {}", e)))?;
                bincode::deserialize(&constraints_bytes)
                    .map_err(|e| Error::storage(format!("Failed to deserialize constraints: {}", e)))?
            } else {
                crate::sql::TableConstraints::default()
            };

            // In multi-append incremental dumps, only the latest `TABL` snapshot per table is restored.
            let is_latest = latest_table_ordinal.get(&table).copied() == Some(tabl_ordinal);
            let restore_this = is_latest && wanted(table.as_str());
            // `--schema-only` reads past the rows; `--data-only` creates nothing.
            let load_rows = restore_this && !selection.schema_only;
            if restore_this && !selection.data_only {
                drawn_from.extend(crate::serial_columns::sequences_drawn_from(&schema));
                db.create_table(&table, schema)?;
                for index in indexes {
                    db.create_index(&table, &index)?;
                }
            }

            // Read row count
            let mut row_count_bytes = [0u8; 8];
            reader
                .read_exact(&mut row_count_bytes)
                .map_err(|e| Error::storage(format!("Failed to read row count: {}", e)))?;
            let row_count = u64::from_le_bytes(row_count_bytes);

            // Read batches
            let mut rows_read = 0u64;
            loop {
                let mut batch_len_bytes = [0u8; 4];
                reader
                    .read_exact(&mut batch_len_bytes)
                    .map_err(|e| Error::storage(format!("Failed to read batch length: {}", e)))?;
                let batch_len = u32::from_le_bytes(batch_len_bytes);

                if batch_len == 0 {
                    // End of table marker
                    break;
                }

                if !load_rows {
                    reader
                        .seek_relative(i64::from(batch_len))
                        .map_err(|e| Error::storage(format!("Failed to skip batch: {}", e)))?;
                    continue;
                }

                let mut batch_bytes = vec![0u8; batch_len as usize];
                reader
                    .read_exact(&mut batch_bytes)
                    .map_err(|e| Error::storage(format!("Failed to read batch: {}", e)))?;

                // Decompress batch with the compression the FILE records.
                let decompressed = self.decompress_batch(&batch_bytes, recorded_compression)?;

                // Deserialize batch
                let batch: Vec<Tuple> = bincode::deserialize(&decompressed)
                    .map_err(|e| Error::storage(format!("Failed to deserialize batch: {}", e)))?;

                rows_read += batch.len() as u64;

                // Insert rows
                for row in batch {
                    db.insert_row(&table, row)?;
                }
            }

            if !restore_this {
                continue;
            }

            if load_rows && rows_read != row_count {
                warn!(
                    "Row count mismatch for table {}: expected {}, got {}",
                    table, row_count, rows_read
                );
            }

            if !restored_tables.iter().any(|t| t == &table) {
                restored_tables.push(table.clone());
            }
            if !selection.data_only {
                pending_constraints.push((table, constraints));
            }

            total_tables += 1;
            total_rows += rows_read;
        }

        // Phase B: every table exists and is populated, so a child that sorted
        // before its parent — or a cycle — can now be wired up.
        let mut constraints_restored = 0u64;
        for (table, constraints) in &pending_constraints {
            let count = constraints.foreign_keys.len()
                + constraints.check_constraints.len()
                + constraints.unique_constraints.len();
            if count == 0 {
                continue;
            }
            db.restore_table_constraints(table, constraints)?;
            constraints_restored += count as u64;
        }

        // Format v4 Phase 1 (before views/policies): restore roles, schemas, databases,
        // enum types, tenants, and routines so views and RLS policies referencing them succeed.
        if let Some(ext) = extended_objects
            .as_ref()
            .filter(|_| !selection.data_only && !selection.narrows_tables() && kept.is_empty())
        {
            db.restore_extended_pre_schema(ext)?;
        }

        // v10.12: sequences, identity columns, indexes and views — after the
        // rows and the constraints, so a UNIQUE index validates the data.
        // A data-only restore creates none of them: they exist in the target.
        if let Some(mut objects) = schema_objects.filter(|_| !selection.data_only) {
            if selection.narrows_tables() || !kept.is_empty() {
                let all_sequences = objects.sequences.len();
                objects.sequences.retain(|seq| drawn_from.contains(&seq.name));
                if objects.sequences.len() < all_sequences || !objects.views.is_empty() {
                    restore_notes.push(format!(
                        "only part of the dump's tables was restored, so its {} sequence(s) and {} view(s) were not",
                        all_sequences - objects.sequences.len(),
                        objects.views.len()
                    ));
                }
                objects.views.clear();
                objects.not_carried.clear();
                objects.identity_columns.retain(|(t, _)| wanted(t.as_str()));
                objects.indexes.retain(|i| wanted(i.table.as_str()));
                objects.row_security.retain(|r| wanted(r.table.as_str()));
                objects.comments.retain(|c| c.table.as_deref().is_some_and(wanted));
            }
            db.restore_schema_objects(&objects)?;
        }
        // The triggers, once every row is in: restored rows do not fire them.
        if !selection.data_only && !trigger_statements.is_empty() {
            if selection.narrows_tables() || !kept.is_empty() {
                restore_notes.push("only part of the dump's tables was restored, so its triggers were not".to_string());
            } else {
                db.restore_trigger_statements(&trigger_statements)?;
            }
        }
        // The partitioned tables: the tables, their rows and their constraints
        // are in; the partition records make them one table again.
        if !selection.data_only && !partitions.is_empty() {
            partitions.retain(|p| wanted(&p.table));
            db.restore_partitions(&partitions)?;
            partition_records.retain(|r| wanted(&r.table));
            db.restore_partition_records(&partition_records)?;
            db.restore_partition_links(&partitions, &partition_records)?;
        }
        if selection.data_only {
            db.raise_restored_sequences(&restored_tables)?;
        } else {
            db.number_restored_columns()?;
        }
        if !selection.data_only && !shard_tables.is_empty() {
            shard_tables.retain(|s| wanted(&s.table));
            db.restore_shard_tables(&shard_tables)?;
        }
        if !selection.data_only && (selection.narrows_tables() || !kept.is_empty()) {
            let left_out = extended_objects
                .as_ref()
                .map(ExtendedDumpObjects::rules_owners_grants)
                .unwrap_or_default();
            if !left_out.is_empty() {
                restore_notes.push(format!(
                    "only part of the dump's tables was restored, so its {} were not",
                    left_out.join(", ")
                ));
            }
        }
        // Format v4 Phase 2: materialized views, grants/ownership, optional settings,
        // optional branches, and optional MVCC history.
        if let Some(ext) = extended_objects
            .as_ref()
            .filter(|_| !selection.data_only && !selection.narrows_tables() && kept.is_empty())
        {
            db.restore_extended_post_schema(ext, selection.schema_only)?;
        }

        // Phase C: validate the restored rows against the COMPLETE graph.
        // Every table is validated even after one fails, so an operator fixing
        // a bad dump sees all of it at once rather than one table per attempt.
        let mut validation_failures: Vec<String> = Vec::new();
        for table in &restored_tables {
            if let Err(e) = db.validate_restored_constraints(table, validation) {
                validation_failures.push(e.to_string());
            }
        }

        // Drained BEFORE the failure return: these notes are exactly the
        // diagnostics that explain a failed restore, and the next restore would
        // otherwise throw them away.
        let mut warnings = restore_notes;
        warnings.extend(db.take_restore_warnings());
        for warning in &warnings {
            warn!("Restore warning: {}", warning);
        }

        if !validation_failures.is_empty() {
            for failure in &validation_failures {
                warn!("Restore validation failure: {}", failure);
            }
            let mut message = format!("restore validation failed: {}", validation_failures.join("; "));
            if !warnings.is_empty() {
                message.push_str(&format!(
                    " ({} {}: {})",
                    warnings.len(),
                    if warnings.len() == 1 { "warning" } else { "warnings" },
                    warnings.join("; ")
                ));
            }
            // Nothing is rolled back: say so, because the target directory now
            // holds a complete restore that the caller is being told failed.
            message.push_str(
                ". The target contains the restored tables and rows; their constraints are registered and \
                 reject new violations. Restore with --no-validate to accept the data as it is.",
            );
            return Err(Error::constraint_violation(message));
        }

        info!(
            "Restore completed: {} tables, {} rows, {} constraints",
            total_tables, total_rows, constraints_restored
        );

        Ok(RestoreStats {
            tables: total_tables,
            rows: total_rows,
            constraints: constraints_restored,
            warnings,
        })
    }

    /// List all dumps in history
    pub fn list_dumps(&self) -> Vec<DumpMetadata> {
        self.dump_history.read().clone()
    }

    /// Validate dump file integrity
    pub fn validate_dump(&self, path: &Path) -> Result<()> {
        if !path.exists() {
            return Err(Error::storage("Dump file does not exist"));
        }

        let file = File::open(path).map_err(|e| Error::storage(format!("Failed to open dump file: {}", e)))?;
        let mut reader = BufReader::new(file);

        // Verify magic bytes
        let mut magic = [0u8; 8];
        reader
            .read_exact(&mut magic)
            .map_err(|e| Error::storage(format!("Failed to read magic bytes: {}", e)))?;
        if &magic != DUMP_MAGIC_NUMBER {
            return Err(Error::storage("Invalid dump file: bad magic bytes"));
        }

        // Verify version
        let mut version_bytes = [0u8; 4];
        reader
            .read_exact(&mut version_bytes)
            .map_err(|e| Error::storage(format!("Failed to read version: {}", e)))?;
        let version = u32::from_le_bytes(version_bytes);
        // Same gate as the reader (`restore_from_dump_stats`): version 0 is not
        // a version this writer ever stamped, so a file claiming it is corrupt
        // rather than old. The two checks on the same file must agree.
        if version == 0 || version > DUMP_VERSION {
            return Err(Error::storage(format!("Unsupported dump version: {}", version)));
        }

        // Verify the recorded checksum and every section's structure.
        drop(reader);
        super::verify::verify_dump_file(path)?;

        debug!("Dump file validation passed: {}", path.display());

        Ok(())
    }

    /// Get dump metadata by ID
    pub fn get_dump_metadata(&self, dump_id: u64) -> Result<DumpMetadata> {
        self.dump_history
            .read()
            .iter()
            .find(|m| m.dump_id == dump_id)
            .cloned()
            .ok_or_else(|| Error::storage(format!("Dump {} not found", dump_id)))
    }

    /// Delete old dumps, keeping only the most recent N
    pub fn delete_old_dumps(&self, keep_count: usize) -> Result<()> {
        let mut history = self.dump_history.write();

        if history.len() <= keep_count {
            return Ok(());
        }

        // Sort by creation time (newest first)
        history.sort_by(|a, b| b.created_at.cmp(&a.created_at));

        // Remove old dumps
        let removed = history.drain(keep_count..).collect::<Vec<_>>();

        info!("Removed {} old dump(s) from history", removed.len());

        Ok(())
    }

    /// Get dirty tracker
    pub fn dirty_tracker(&self) -> &Arc<DirtyTracker> {
        &self.dirty_tracker
    }

    // Helper methods

    /// Compress data based on configuration
    fn compress_data(&self, data: &[u8]) -> Result<Vec<u8>> {
        match self.compression {
            CompressionType::None => Ok(data.to_vec()),
            CompressionType::Zstd => {
                zstd::bulk::compress(data, 3).map_err(|e| Error::compression(format!("Zstd compression failed: {}", e)))
            }
            CompressionType::Gzip | CompressionType::Brotli => {
                // For now, use zstd as fallback for unsupported types
                zstd::bulk::compress(data, 3).map_err(|e| Error::compression(format!("Compression failed: {}", e)))
            }
        }
    }

    /// Write one table's constraint blob — the format-v2 `TABL` section member
    /// that sits between the index blob and the row count.
    ///
    /// Returns the uncompressed byte count so both writers can keep their
    /// `uncompressed_bytes` total honest. Length-prefixed like the schema and
    /// index blobs, so a future reader can skip it without knowing the type.
    /// Never compressed: it is a handful of bytes and the reader needs it
    /// before it knows anything about batch encoding.
    fn write_table_constraints<W: Write, D: DatabaseInterface>(writer: &mut W, db: &D, table: &str) -> Result<u64> {
        let constraints = db.get_table_constraints(table)?;
        let bytes = bincode::serialize(&constraints)
            .map_err(|e| Error::storage(format!("Failed to serialize constraints: {}", e)))?;
        writer
            .write_all(&(bytes.len() as u32).to_le_bytes())
            .map_err(|e| Error::storage(format!("Failed to write constraints length: {}", e)))?;
        writer
            .write_all(&bytes)
            .map_err(|e| Error::storage(format!("Failed to write constraints: {}", e)))?;
        Ok(bytes.len() as u64)
    }

    /// Verify that an existing `--append` target is an unsealed incremental dump
    /// (never an `HBAK0001` backup or a full dump terminated by `ENDD`) and return
    /// its format version so appended `TABL` sections match the existing layout.
    fn ensure_appendable_incremental_dump(path: &Path) -> Result<u32> {
        if super::verify::is_sealed_backup(path)? {
            return Err(Error::storage(
                "Cannot append incremental dump to an encrypted HBAK0001 backup file",
            ));
        }

        let mut file = File::open(path).map_err(|e| Error::storage(format!("Failed to open dump file: {e}")))?;
        let mut magic = [0u8; 8];
        if file.read_exact(&mut magic).is_err() || &magic != DUMP_MAGIC_NUMBER {
            return Err(Error::storage(
                "Cannot append incremental dump to an existing file that is not an incremental dump; \
                 pass a separate incremental output path with --append",
            ));
        }

        let mut version_bytes = [0u8; 4];
        if file.read_exact(&mut version_bytes).is_err() {
            return Err(Error::storage(
                "Cannot append incremental dump to a truncated dump file; \
                 pass a separate incremental output path with --append",
            ));
        }
        let version = u32::from_le_bytes(version_bytes);
        if version == 0 || version > DUMP_VERSION {
            return Err(Error::storage(format!("Unsupported dump version: {version}")));
        }

        let mut len_bytes = [0u8; 4];
        if file.read_exact(&mut len_bytes).is_ok() {
            let len = u32::from_le_bytes(len_bytes) as usize;
            if len > 0 && len <= 8192 - 4 {
                let mut json = vec![0u8; len];
                if file.read_exact(&mut json).is_ok() {
                    if let Ok(meta) = serde_json::from_slice::<DumpMetadata>(&json) {
                        if meta.dump_type == DumpType::Full {
                            return Err(Error::storage(
                                "Cannot append incremental dump to an existing full dump file; \
                                 pass a separate incremental output path with --append",
                            ));
                        }
                    }
                }
            }
        }

        // Incremental dumps leave the 8 KB metadata region zeroed and begin with `INCR`.
        // Full dumps (including legacy v1 files) start with `TABL`/`SCHM`/`MANI`/`ENDD`.
        file.seek(SeekFrom::Start(12 + 8192)).map_err(|_| {
            Error::storage(
                "Cannot append incremental dump to an existing full or truncated dump file; \
                 pass a separate incremental output path with --append",
            )
        })?;
        let mut first_marker = [0u8; 4];
        if file.read_exact(&mut first_marker).is_err() || &first_marker != b"INCR" {
            return Err(Error::storage(
                "Cannot append incremental dump to an existing full dump file; \
                 pass a separate incremental output path with --append",
            ));
        }

        Ok(version)
    }

    /// The batch compression the dump file's own header records, or `None` when
    /// the file records nothing.
    ///
    /// Best-effort by design: a v1 file has no such field, and
    /// `create_incremental_dump` never fills its 8 KB placeholder in, so an
    /// unreadable header is normal rather than a restore-stopping error —
    /// `decompress_batch` falls back to frame detection.
    fn read_header_compression(&self, path: &Path) -> Option<CompressionType> {
        let file = File::open(path).ok()?;
        let mut reader = BufReader::new(file);
        // Magic (8) + version (4), then the length-prefixed metadata JSON that
        // `write_metadata_header` stamps over the placeholder.
        reader.seek(SeekFrom::Start(12)).ok()?;
        let mut len_bytes = [0u8; 4];
        reader.read_exact(&mut len_bytes).ok()?;
        let len = u32::from_le_bytes(len_bytes) as usize;
        if len == 0 || len > 8192 {
            return None;
        }
        let mut json = vec![0u8; len];
        reader.read_exact(&mut json).ok()?;
        let metadata: DumpMetadata = serde_json::from_slice(&json).ok()?;
        metadata.compression
    }

    /// Decompress one row batch, using the compression the FILE records rather
    /// than this manager's configured one.
    ///
    /// HDB-003 1b: restore used to call `decompress_data`, i.e. it decoded with
    /// whatever the RESTORING manager was configured with. A dump written by
    /// `dump_full_uncompressed` (compression `None`) therefore could not be
    /// restored by a manager built with the default zstd — the restore failed
    /// immediately after a successful dump.
    ///
    /// `compress_data` emits exactly two encodings — raw bytes for `None`, a
    /// zstd frame for everything else — so the 4-byte zstd frame magic is a
    /// complete discriminator, and it is the ONLY signal a file that records no
    /// compression (v1, or a header-less incremental dump) carries. A raw batch
    /// can never be mistaken for a frame: it is a bincode `Vec<Tuple>` whose
    /// first eight bytes are a little-endian element count of at most
    /// `BATCH_SIZE`, i.e. `xx 00 00 00 …`.
    fn decompress_batch(&self, data: &[u8], recorded: Option<CompressionType>) -> Result<Vec<u8>> {
        const ZSTD_FRAME_MAGIC: [u8; 4] = [0x28, 0xb5, 0x2f, 0xfd];
        if data.get(..4) == Some(ZSTD_FRAME_MAGIC.as_slice()) {
            return zstd::bulk::decompress(data, 100 * 1024 * 1024) // 100MB max
                .map_err(|e| Error::compression(format!("Zstd decompression failed: {}", e)));
        }
        if matches!(recorded, Some(c) if c != CompressionType::None) {
            debug!(
                "Dump records {:?} compression but this batch is not a zstd frame; reading it raw",
                recorded
            );
        }
        Ok(data.to_vec())
    }

    /// Decompress data with THIS manager's configured compression.
    ///
    /// Test-only since HDB-003: the restore path must decode with the
    /// compression the FILE records (`decompress_batch`), never the manager's.
    #[cfg(test)]
    fn decompress_data(&self, data: &[u8]) -> Result<Vec<u8>> {
        match self.compression {
            CompressionType::None => Ok(data.to_vec()),
            CompressionType::Zstd => {
                zstd::bulk::decompress(data, 100 * 1024 * 1024) // 100MB max
                    .map_err(|e| Error::compression(format!("Zstd decompression failed: {}", e)))
            }
            CompressionType::Gzip | CompressionType::Brotli => {
                // For now, use zstd as fallback
                zstd::bulk::decompress(data, 100 * 1024 * 1024)
                    .map_err(|e| Error::compression(format!("Decompression failed: {}", e)))
            }
        }
    }

    /// Calculate CRC32 checksum of file
    fn calculate_checksum(&self, path: &Path) -> Result<String> {
        let file = File::open(path).map_err(|e| Error::storage(format!("Failed to open file for checksum: {}", e)))?;
        let mut reader = BufReader::new(file);
        let mut buffer = vec![0u8; 8192];
        let mut hasher = crc32fast::Hasher::new();

        loop {
            let bytes_read = reader
                .read(&mut buffer)
                .map_err(|e| Error::storage(format!("Failed to read file: {}", e)))?;
            if bytes_read == 0 {
                break;
            }
            if let Some(data) = buffer.get(..bytes_read) {
                hasher.update(data);
            }
        }

        Ok(format!("{:08x}", hasher.finalize()))
    }

    /// Write metadata to file header
    fn write_metadata_header(&self, path: &Path, position: u64, metadata: &DumpMetadata) -> Result<()> {
        let file = OpenOptions::new()
            .write(true)
            .open(path)
            .map_err(|e| Error::storage(format!("Failed to open dump file: {}", e)))?;
        let mut writer = BufWriter::new(file);

        writer
            .seek(SeekFrom::Start(position))
            .map_err(|e| Error::storage(format!("Failed to seek to metadata position: {}", e)))?;

        let metadata_bytes =
            serde_json::to_vec(metadata).map_err(|e| Error::storage(format!("Failed to serialize metadata: {}", e)))?;

        // Write actual metadata length
        writer
            .write_all(&(metadata_bytes.len() as u32).to_le_bytes())
            .map_err(|e| Error::storage(format!("Failed to write metadata length: {}", e)))?;
        writer
            .write_all(&metadata_bytes)
            .map_err(|e| Error::storage(format!("Failed to write metadata: {}", e)))?;

        writer
            .flush()
            .map_err(|e| Error::storage(format!("Failed to flush writer: {}", e)))?;

        Ok(())
    }
}

// Mode and options types for CLI compatibility
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DumpMode {
    Full,
    Incremental,
}

/// Output format for dumps
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DumpOutputFormat {
    /// HeliosDB binary format (compressed)
    Binary,
    /// SQL text format (CREATE TABLE + INSERT)
    Sql,
}

/// v10.13: which SQL a `--format sql` dump is written in.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum SqlDialect {
    /// Today's output, restored with `EmbeddedDatabase::execute_sql_script`.
    #[default]
    Nano,
    /// Loadable by PostgreSQL's `psql -v ON_ERROR_STOP=1`: the pgvector
    /// extension is created when a VECTOR column exists, SERIAL counters are
    /// moved past the loaded keys, and anything with no portable form is
    /// written as a comment and listed in the header — never dropped silently.
    Postgres,
}

/// v10.13: what a SQL dump writes.
#[derive(Debug, Clone, Default)]
pub struct SqlDumpOptions {
    /// Output dialect.
    pub dialect: SqlDialect,
    /// Only these tables (then views and sequences are not written, and a
    /// foreign key to a table outside the set is written as a comment).
    pub tables: Option<Vec<String>>,
    /// DDL only, no rows and no sequence positions.
    pub schema_only: bool,
    /// Rows and sequence positions only, no DDL.
    pub data_only: bool,
}

#[derive(Debug, Clone)]
pub struct DumpOptions {
    pub output_path: PathBuf,
    pub mode: DumpMode,
    pub compression: CompressionType,
    pub append: bool,
    pub tables: Option<Vec<String>>,
    pub verbose: bool,
    pub connection: Option<String>,
    pub format: DumpOutputFormat,
    /// v10.13: dialect and section switches of a `--format sql` dump.
    /// `tables` above is the table filter for both. `schema_only` is honoured
    /// by the binary format too (the tables are written without rows).
    pub sql: SqlDumpOptions,
    /// Tables left out of the dump (`--exclude-table`), both formats. A name
    /// the database does not hold is refused.
    pub exclude_tables: Vec<String>,
}

impl Default for DumpOptions {
    fn default() -> Self {
        Self {
            output_path: PathBuf::from("backup.heliodump"),
            mode: DumpMode::Full,
            compression: CompressionType::Zstd,
            append: false,
            tables: None,
            verbose: false,
            connection: None,
            format: DumpOutputFormat::Binary,
            sql: SqlDumpOptions::default(),
            exclude_tables: Vec::new(),
        }
    }
}

#[derive(Debug, Clone)]
pub struct RestoreOptions {
    pub input_path: PathBuf,
    pub target: Option<PathBuf>,
    pub tables: Option<Vec<String>>,
    pub verify: bool,
    pub verbose: bool,
    pub connection: Option<String>,
    /// Fail the restore when the restored ROWS violate the constraints the
    /// dump carries (default `true`, `heliosdb-nano restore --no-validate`
    /// turns it off).
    ///
    /// A database may legitimately hold rows its own constraints reject: a
    /// `NOT ENFORCED` or `LOCK-FREE` constraint never checked them, and
    /// `SET helios.fk_validation = 'audit'` (docs/guides/fk_validation_modes.md)
    /// accepts orphans and logs them instead. Those modes are session state and
    /// cannot be set before a CLI restore, so without this switch a backup of
    /// such a database would not be restorable at all. With it off, every
    /// violation is reported as a warning (`RestoreReport::validation_warnings`)
    /// and the restore succeeds; the constraints are registered either way, so
    /// the restored database still rejects NEW violations.
    pub validate_constraints: bool,
    /// Tables of the dump that are not restored (`--exclude-table`). A name
    /// the dump does not hold is refused.
    pub exclude_tables: Vec<String>,
    /// Definitions only: tables, constraints, indexes, sequences, views,
    /// comments and policies, no rows (`--schema-only`).
    pub schema_only: bool,
    /// Rows only, into tables that already exist in the target
    /// (`--data-only`); no definition is created.
    pub data_only: bool,
    /// What happens when a table the dump creates already exists in the target.
    pub existing: RestoreExisting,
}

/// What a restore does with a table of the dump that already exists in the
/// target database.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum RestoreExisting {
    /// Refuse the restore before anything is written, naming the tables.
    #[default]
    Refuse,
    /// `--clean`: drop those tables first, then restore them from the dump.
    Clean,
    /// `--if-not-exists`: keep those tables as they are (definition and rows)
    /// and restore the others; each kept table is reported as a warning.
    IfNotExists,
}

/// Which part of a dump one restore covers ([`RestoreOptions`] without the
/// paths and flags that do not change what is written).
#[derive(Debug, Clone, Default)]
pub struct RestoreSelection {
    /// Only these tables (refused when the dump does not hold one).
    pub tables: Option<Vec<String>>,
    /// Not these tables (refused when the dump does not hold one).
    pub exclude_tables: Vec<String>,
    /// No rows.
    pub schema_only: bool,
    /// No definitions; the tables must exist in the target.
    pub data_only: bool,
    /// Tables that already exist in the target.
    pub existing: RestoreExisting,
}

impl RestoreSelection {
    /// The selection a [`RestoreOptions`] asks for.
    pub fn from_options(opts: &RestoreOptions) -> Self {
        Self {
            tables: opts.tables.clone(),
            exclude_tables: opts.exclude_tables.clone(),
            schema_only: opts.schema_only,
            data_only: opts.data_only,
            existing: opts.existing,
        }
    }

    /// True when only part of the dump's tables is restored, so the
    /// database-wide objects (sequences, views) are left out.
    fn narrows_tables(&self) -> bool {
        self.tables.is_some() || !self.exclude_tables.is_empty()
    }
}

impl Default for RestoreOptions {
    fn default() -> Self {
        Self {
            input_path: PathBuf::from("backup.heliodump"),
            target: None,
            tables: None,
            verify: true,
            verbose: false,
            connection: None,
            validate_constraints: true,
            exclude_tables: Vec::new(),
            schema_only: false,
            data_only: false,
            existing: RestoreExisting::Refuse,
        }
    }
}

/// What a restore does with rows that violate the constraints it just
/// registered (phase C).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RestoreValidation {
    /// Default: violations fail the restore, naming every offending table,
    /// constraint and key.
    Strict,
    /// `--no-validate`: violations become `RestoreReport::validation_warnings`
    /// lines and the restore succeeds.
    Lenient,
}

impl RestoreValidation {
    /// `Strict` unless the caller opted out.
    pub fn from_validate_flag(validate: bool) -> Self {
        if validate {
            Self::Strict
        } else {
            Self::Lenient
        }
    }

    /// True when a violation is a warning rather than a failure.
    pub fn is_lenient(self) -> bool {
        matches!(self, Self::Lenient)
    }
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct DumpReport {
    pub dump_id: String,
    pub tables_dumped: usize,
    pub rows_dumped: u64,
    pub bytes_written: u64,
    pub bytes_uncompressed: u64,
    pub duration_ms: u64,
    pub compression_ratio: f64,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RestoreReport {
    pub tables_restored: usize,
    pub rows_restored: u64,
    /// Constraint records (FK + CHECK + UNIQUE/PK) re-registered from the dump.
    /// Always 0 for a format-v1 dump, which carries none.
    pub constraints_restored: u64,
    /// Non-fatal notes from the constraint phases — a dangling FK parent that
    /// is in neither the dump nor the target, a CHECK this build could not
    /// evaluate. Empty when everything validated.
    pub validation_warnings: Vec<String>,
    pub duration_ms: u64,
}

/// What a restore actually did, for the CLI report.
///
/// Internal: `restore_from_dump` keeps its `Result<()>` signature, and
/// `restore_from_dump_stats` fills this in on the way through.
#[derive(Debug, Default)]
struct RestoreStats {
    tables: usize,
    rows: u64,
    constraints: u64,
    warnings: Vec<String>,
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::{Column, DataType, Value};
    use std::collections::HashMap;

    /// Mock database for testing
    struct MockDatabase {
        tables: HashMap<String, (Schema, Vec<Tuple>)>,
        indexes: HashMap<String, Vec<IndexMetadata>>,
    }

    impl MockDatabase {
        fn new() -> Self {
            Self {
                tables: HashMap::new(),
                indexes: HashMap::new(),
            }
        }

        fn add_table(&mut self, name: &str, schema: Schema, rows: Vec<Tuple>) {
            self.tables.insert(name.to_string(), (schema, rows));
        }

        fn add_index(&mut self, table: &str, index: IndexMetadata) {
            self.indexes
                .entry(table.to_string())
                .or_insert_with(Vec::new)
                .push(index);
        }
    }

    impl DatabaseInterface for MockDatabase {
        fn list_tables(&self) -> Result<Vec<String>> {
            Ok(self.tables.keys().cloned().collect())
        }

        fn get_table_schema(&self, table: &str) -> Result<Schema> {
            self.tables
                .get(table)
                .map(|(schema, _)| schema.clone())
                .ok_or_else(|| Error::storage(format!("Table {} not found", table)))
        }

        fn scan_table(&self, table: &str) -> Result<Vec<Tuple>> {
            self.tables
                .get(table)
                .map(|(_, rows)| rows.clone())
                .ok_or_else(|| Error::storage(format!("Table {} not found", table)))
        }

        fn get_table_indexes(&self, table: &str) -> Result<Vec<IndexMetadata>> {
            Ok(self.indexes.get(table).cloned().unwrap_or_default())
        }
    }

    impl DatabaseRestoreInterface for MockDatabase {
        fn create_table(&mut self, name: &str, schema: Schema) -> Result<()> {
            self.tables.insert(name.to_string(), (schema, Vec::new()));
            Ok(())
        }

        fn create_index(&mut self, table: &str, index: &IndexMetadata) -> Result<()> {
            self.add_index(table, index.clone());
            Ok(())
        }

        fn insert_row(&mut self, table: &str, row: Tuple) -> Result<()> {
            if let Some((_, rows)) = self.tables.get_mut(table) {
                rows.push(row);
                Ok(())
            } else {
                Err(Error::storage(format!("Table {} not found", table)))
            }
        }
    }

    #[test]
    fn test_dump_manager_creation() {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::Zstd);
        assert_eq!(manager.list_dumps().len(), 0);
    }

    #[test]
    fn test_full_dump_creation() -> Result<()> {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::Zstd);

        // Create mock database
        let mut db = MockDatabase::new();
        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4),
            Column::new("name", DataType::Text),
        ]);

        let rows = vec![
            Tuple::new(vec![Value::Int4(1), Value::String("Alice".to_string())]),
            Tuple::new(vec![Value::Int4(2), Value::String("Bob".to_string())]),
        ];

        db.add_table("users", schema, rows);

        // Create dump
        let dump_path = temp_dir.path().join("test.dump");
        let metadata = manager.create_full_dump(&dump_path, &db)?;

        assert_eq!(metadata.dump_type, DumpType::Full);
        assert_eq!(metadata.table_count, 1);
        assert_eq!(metadata.total_rows, 2);
        assert!(dump_path.exists());
        assert!(metadata.compressed_size > 0);
        assert!(!metadata.checksum.is_empty());

        Ok(())
    }

    #[test]
    fn test_restore_from_dump() -> Result<()> {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::None);

        // Create and dump mock database
        let mut db = MockDatabase::new();
        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4),
            Column::new("value", DataType::Float8),
        ]);

        let rows = vec![
            Tuple::new(vec![Value::Int4(1), Value::Float8(1.5)]),
            Tuple::new(vec![Value::Int4(2), Value::Float8(2.5)]),
            Tuple::new(vec![Value::Int4(3), Value::Float8(3.5)]),
        ];

        db.add_table("data", schema, rows);

        let dump_path = temp_dir.path().join("test_restore.dump");
        manager.create_full_dump(&dump_path, &db)?;

        // Restore to new database
        let mut db2 = MockDatabase::new();
        manager.restore_from_dump(&dump_path, &mut db2)?;

        // Verify restored data
        let restored_rows = db2.scan_table("data")?;
        assert_eq!(restored_rows.len(), 3);

        Ok(())
    }

    #[test]
    fn test_compression_roundtrip() -> Result<()> {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::Zstd);

        let test_data = b"Hello, World! This is test data for compression.".repeat(100);
        let compressed = manager.compress_data(&test_data)?;
        let decompressed = manager.decompress_data(&compressed)?;

        assert_eq!(test_data.to_vec(), decompressed);
        assert!(compressed.len() < test_data.len());

        Ok(())
    }

    #[test]
    fn test_dirty_tracker() {
        let tracker = DirtyTracker::new();

        assert!(!tracker.is_dirty());

        tracker.mark_table_dirty("users");
        assert!(tracker.is_dirty());

        let dirty_tables = tracker.get_dirty_tables();
        assert_eq!(dirty_tables.len(), 1);
        assert!(dirty_tables.contains(&"users".to_string()));

        tracker.clear_dirty();
        assert!(!tracker.is_dirty());
        assert_eq!(tracker.get_dirty_tables().len(), 0);
    }

    #[test]
    fn test_large_dataset_throughput() -> Result<()> {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::Zstd);

        // Create large dataset
        let mut db = MockDatabase::new();
        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4),
            Column::new("data", DataType::Text),
        ]);

        // Generate 100K rows
        let mut rows = Vec::new();
        for i in 0..100_000 {
            rows.push(Tuple::new(vec![
                Value::Int4(i),
                Value::String(format!("Data row {} with some content", i)),
            ]));
        }

        db.add_table("large_table", schema, rows);

        // Measure dump time
        let start = Instant::now();
        let dump_path = temp_dir.path().join("large.dump");
        let metadata = manager.create_full_dump(&dump_path, &db)?;
        let elapsed = start.elapsed();

        // Calculate throughput
        let throughput_mbps = (metadata.uncompressed_size as f64 / 1_048_576.0) / elapsed.as_secs_f64();

        println!("Dumped {} rows in {:?}", metadata.total_rows, elapsed);
        println!("Throughput: {:.2} MB/s", throughput_mbps);

        // Should achieve >3 MB/s (conservative target for debug builds in VMs/containers)
        // Release builds should achieve >50 MB/s
        assert!(throughput_mbps > 3.0, "Throughput too low: {:.2} MB/s", throughput_mbps);

        Ok(())
    }

    #[test]
    fn test_validate_dump() -> Result<()> {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::None);

        let mut db = MockDatabase::new();
        let schema = Schema::new(vec![Column::new("id", DataType::Int4)]);
        db.add_table("test", schema, vec![]);

        let dump_path = temp_dir.path().join("validate.dump");
        manager.create_full_dump(&dump_path, &db)?;

        // Should validate successfully
        manager.validate_dump(&dump_path)?;

        // Test invalid file
        let invalid_path = temp_dir.path().join("invalid.dump");
        std::fs::write(&invalid_path, b"invalid data")?;

        assert!(manager.validate_dump(&invalid_path).is_err());

        Ok(())
    }

    #[test]
    fn test_incremental_dump() -> Result<()> {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::None);

        // Mark some tables as dirty
        manager.dirty_tracker().mark_table_dirty("users");

        let mut db = MockDatabase::new();
        let schema = Schema::new(vec![Column::new("id", DataType::Int4)]);
        db.add_table("users", schema, vec![Tuple::new(vec![Value::Int4(1)])]);

        let dump_path = temp_dir.path().join("incremental.dump");

        // Create incremental dump
        let metadata = manager.create_incremental_dump(&dump_path, &db, false)?;

        assert_eq!(metadata.dump_type, DumpType::Incremental);
        assert_eq!(metadata.table_count, 1);

        Ok(())
    }

    #[test]
    fn test_dump_with_indexes() -> Result<()> {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::None);

        let mut db = MockDatabase::new();
        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4),
            Column::new("email", DataType::Text),
        ]);

        db.add_table("users", schema, vec![]);
        db.add_index(
            "users",
            IndexMetadata {
                name: "idx_email".to_string(),
                index_type: "btree".to_string(),
                columns: vec!["email".to_string()],
                is_unique: true,
            },
        );

        let dump_path = temp_dir.path().join("with_indexes.dump");
        manager.create_full_dump(&dump_path, &db)?;

        let mut db2 = MockDatabase::new();
        manager.restore_from_dump(&dump_path, &mut db2)?;

        let indexes = db2.get_table_indexes("users")?;
        assert_eq!(indexes.len(), 1);
        assert_eq!(indexes[0].name, "idx_email");

        Ok(())
    }

    #[test]
    fn test_get_next_dump_id() {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::None);

        let id1 = manager.get_next_dump_id();
        let id2 = manager.get_next_dump_id();
        let id3 = manager.get_next_dump_id();

        assert_eq!(id1, 1);
        assert_eq!(id2, 2);
        assert_eq!(id3, 3);
    }

    #[test]
    fn test_delete_old_dumps() -> Result<()> {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::None);

        // Add some mock dumps to history
        for i in 1..=5 {
            let mut metadata = DumpMetadata::new(i, DumpType::Full);
            metadata.created_at = SystemTime::UNIX_EPOCH + std::time::Duration::from_secs(i);
            manager.dump_history.write().push(metadata);
        }

        assert_eq!(manager.list_dumps().len(), 5);

        // Keep only 3 most recent
        manager.delete_old_dumps(3)?;

        assert_eq!(manager.list_dumps().len(), 3);

        Ok(())
    }

    #[test]
    fn test_checksum_calculation() -> Result<()> {
        let temp_dir = tempfile::tempdir().expect("Failed to create temp dir");
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::None);

        let test_file = temp_dir.path().join("test.dat");
        std::fs::write(&test_file, b"test data for checksum")?;

        let checksum1 = manager.calculate_checksum(&test_file)?;
        let checksum2 = manager.calculate_checksum(&test_file)?;

        // Same file should produce same checksum
        assert_eq!(checksum1, checksum2);

        // Different content should produce different checksum
        std::fs::write(&test_file, b"different test data")?;
        let checksum3 = manager.calculate_checksum(&test_file)?;
        assert_ne!(checksum1, checksum3);

        Ok(())
    }

    #[test]
    fn test_incremental_dump_persists_across_fresh_db_and_manager() -> Result<()> {
        let db_dir = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let dump_dir = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let full_path = dump_dir.path().join("full.heliodump");
        let delta_path = dump_dir.path().join("delta.heliodump");

        {
            let db1 = crate::EmbeddedDatabase::new(db_dir.path())?;
            db1.execute("CREATE TABLE t_clean (id INT PRIMARY KEY, v TEXT)")?;
            db1.execute("INSERT INTO t_clean VALUES (1, 'unchanged')")?;
            db1.execute("CREATE TABLE t_dirty (id INT PRIMARY KEY, v TEXT)")?;
            db1.execute("INSERT INTO t_dirty VALUES (1, 'initial')")?;
            db1.execute("CREATE TABLE t_upd (id INT PRIMARY KEY, v INT)")?;
            db1.execute("INSERT INTO t_upd VALUES (1, 10)")?;

            let mgr1 = DumpManager::new(db_dir.path().to_path_buf(), CompressionType::Zstd);
            let full_meta = mgr1.create_full_dump(&full_path, &db1)?;
            assert_eq!(full_meta.table_count, 3);
        }

        // Fresh EmbeddedDatabase modifies t_dirty (INSERT), t_upd (in-place UPDATE), and adds t_new; t_clean stays untouched.
        {
            let db2 = crate::EmbeddedDatabase::new(db_dir.path())?;
            db2.execute("INSERT INTO t_dirty VALUES (2, 'added')")?;
            db2.execute("UPDATE t_upd SET v = 99 WHERE id = 1")?;
            db2.execute("CREATE TABLE t_new (id INT PRIMARY KEY)")?;
            db2.execute("INSERT INTO t_new VALUES (7)")?;
        }

        // Fresh EmbeddedDatabase + fresh DumpManager picks up persisted dirty state.
        let db3 = crate::EmbeddedDatabase::new(db_dir.path())?;
        let mgr2 = DumpManager::new(db_dir.path().to_path_buf(), CompressionType::Zstd);
        let inc_meta = mgr2.create_incremental_dump(&delta_path, &db3, true)?;
        assert_eq!(inc_meta.dump_type, DumpType::Incremental);
        assert_eq!(inc_meta.table_count, 3);

        let mut layout_tables = super::super::verify::verify_dump_file(&delta_path)?.tables;
        layout_tables.sort();
        assert_eq!(layout_tables, vec!["t_dirty", "t_new", "t_upd"]);

        // Dirty state was cleared: immediate second incremental dump must fail cleanly.
        let err_same = mgr2
            .create_incremental_dump(&delta_path, &db3, true)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err_same.contains("No dirty tables to dump"),
            "expected cleared dirty state, got: {err_same}"
        );
        drop(db3);

        // Cleared state persists across another fresh EmbeddedDatabase + DumpManager.
        let db4 = crate::EmbeddedDatabase::new(db_dir.path())?;
        let mgr3 = DumpManager::new(db_dir.path().to_path_buf(), CompressionType::Zstd);
        let err_fresh = mgr3
            .create_incremental_dump(&delta_path, &db4, true)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err_fresh.contains("No dirty tables to dump"),
            "expected persisted cleared state, got: {err_fresh}"
        );

        Ok(())
    }

    #[test]
    fn test_incremental_append_rejects_existing_full_dump_and_preserves_dirty_state() -> Result<()> {
        let db_dir = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let dump_dir = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let full_path = dump_dir.path().join("full.heliodump");
        let inc_path = dump_dir.path().join("inc.heliodump");

        let db = crate::EmbeddedDatabase::new(db_dir.path())?;
        db.execute("CREATE TABLE t2 (id INT PRIMARY KEY, v TEXT)")?;
        db.execute("INSERT INTO t2 VALUES (1, 'v1'), (2, 'v2')")?;

        let mgr = DumpManager::new(db_dir.path().to_path_buf(), CompressionType::Zstd);
        mgr.create_full_dump(&full_path, &db)?;
        let full_bytes_before = std::fs::read(&full_path)?;

        db.execute("INSERT INTO t2 VALUES (3, 'v3')")?;

        let err = mgr
            .create_incremental_dump(&full_path, &db, true)
            .err()
            .map(|e| e.to_string())
            .unwrap_or_default();
        assert!(
            err.contains("existing full dump"),
            "expected full-dump append rejection, got: {err}"
        );
        assert_eq!(
            std::fs::read(&full_path)?,
            full_bytes_before,
            "full dump file must not be modified on rejected --append"
        );

        // Baseline/dirty state must remain intact so a subsequent separate --append succeeds.
        let inc_meta = mgr.create_incremental_dump(&inc_path, &db, true)?;
        assert_eq!(inc_meta.table_count, 1);
        assert_eq!(inc_meta.total_rows, 3);

        let restore_dir = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let mut restored = crate::EmbeddedDatabase::new(restore_dir.path())?;
        mgr.restore_from_dump(&inc_path, &mut restored)?;
        let rows = restored.query("SELECT id, v FROM t2 ORDER BY id", &[])?;
        assert_eq!(rows.len(), 3);

        Ok(())
    }

    #[test]
    fn test_incremental_dump_ignores_dropped_dirty_table() -> Result<()> {
        let temp_dir = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let manager = DumpManager::new(temp_dir.path().to_path_buf(), CompressionType::None);

        manager.dirty_tracker().mark_table_dirty("dropped_tbl");
        manager.dirty_tracker().mark_table_dirty("real_tbl");

        let mut db = MockDatabase::new();
        let schema = Schema::new(vec![Column::new("id", DataType::Int4)]);
        db.add_table("real_tbl", schema, vec![Tuple::new(vec![Value::Int4(1)])]);

        let dump_path = temp_dir.path().join("inc_dropped.dump");
        let meta = manager.create_incremental_dump(&dump_path, &db, false)?;
        assert_eq!(meta.table_count, 1);
        let layout = super::super::verify::verify_dump_file(&dump_path)?;
        assert_eq!(layout.tables, vec!["real_tbl"]);

        Ok(())
    }

    #[test]
    fn test_multi_append_same_table_restore_modes() -> Result<()> {
        let db_dir = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let dump_dir = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let full_path = dump_dir.path().join("full.heliodump");
        let inc_path = dump_dir.path().join("inc.heliodump");

        let db = crate::EmbeddedDatabase::new(db_dir.path())?;
        db.execute("CREATE TABLE m (id INT PRIMARY KEY, v TEXT)")?;
        db.execute("INSERT INTO m VALUES (1, 'a')")?;
        db.execute("CREATE TABLE other (id INT PRIMARY KEY, v TEXT)")?;
        db.execute("INSERT INTO other VALUES (10, 'x')")?;

        let mgr_zstd = DumpManager::new(db_dir.path().to_path_buf(), CompressionType::Zstd);
        mgr_zstd.create_full_dump(&full_path, &db)?;

        // Append 1 (zstd): modify `m`
        db.execute("INSERT INTO m VALUES (2, 'b')")?;
        mgr_zstd.create_incremental_dump(&inc_path, &db, true)?;

        // Append 2 (uncompressed): modify `m` again AND `other`
        db.execute("UPDATE m SET v = 'a2' WHERE id = 1")?;
        db.execute("INSERT INTO m VALUES (3, 'c')")?;
        db.execute("INSERT INTO other VALUES (20, 'y')")?;
        let mgr_none = DumpManager::new(db_dir.path().to_path_buf(), CompressionType::None);
        mgr_none.create_incremental_dump(&inc_path, &db, true)?;

        let verified = mgr_zstd.verify_dump(&inc_path)?;
        assert_eq!(verified, vec!["m".to_string(), "other".to_string()]);

        // 1. Default restore (Refuse) into empty DB
        let r_default = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let mut db_default = crate::EmbeddedDatabase::new(r_default.path())?;
        let stats = mgr_zstd.restore_from_dump_stats(
            &inc_path,
            &mut db_default,
            RestoreValidation::Strict,
            &RestoreSelection::default(),
        )?;
        assert_eq!(stats.tables, 2);
        assert_eq!(stats.rows, 5);
        let rows = db_default.query("SELECT id, v FROM m ORDER BY id", &[])?;
        assert_eq!(rows.len(), 3);
        assert_eq!(
            rows.first().and_then(|r| r.values.get(1)),
            Some(&Value::String("a2".to_string()))
        );
        assert_eq!(
            rows.get(2).and_then(|r| r.values.get(1)),
            Some(&Value::String("c".to_string()))
        );

        // 2. --clean restore over pre-existing stale tables
        let r_clean = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let mut db_clean = crate::EmbeddedDatabase::new(r_clean.path())?;
        db_clean.execute("CREATE TABLE m (id INT PRIMARY KEY, v TEXT)")?;
        db_clean.execute("INSERT INTO m VALUES (99, 'stale')")?;
        let clean_sel = RestoreSelection {
            existing: RestoreExisting::Clean,
            ..RestoreSelection::default()
        };
        let clean_stats =
            mgr_zstd.restore_from_dump_stats(&inc_path, &mut db_clean, RestoreValidation::Strict, &clean_sel)?;
        assert_eq!(clean_stats.tables, 2);
        assert_eq!(clean_stats.rows, 5);
        assert_eq!(db_clean.query("SELECT id, v FROM m ORDER BY id", &[])?.len(), 3);

        // 3. --if-not-exists restore into empty DB (no collision, still must skip superseded `m`)
        let r_ine = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let mut db_ine = crate::EmbeddedDatabase::new(r_ine.path())?;
        let ine_sel = RestoreSelection {
            existing: RestoreExisting::IfNotExists,
            ..RestoreSelection::default()
        };
        let ine_stats =
            mgr_zstd.restore_from_dump_stats(&inc_path, &mut db_ine, RestoreValidation::Strict, &ine_sel)?;
        assert_eq!(ine_stats.tables, 2);
        assert_eq!(ine_stats.rows, 5);

        // 4. --data-only restore into pre-created empty tables (must load only latest snapshot rows)
        let r_data = tempfile::tempdir().map_err(|e| Error::io(e.to_string()))?;
        let mut db_data = crate::EmbeddedDatabase::new(r_data.path())?;
        db_data.execute("CREATE TABLE m (id INT PRIMARY KEY, v TEXT)")?;
        db_data.execute("CREATE TABLE other (id INT PRIMARY KEY, v TEXT)")?;
        let data_sel = RestoreSelection {
            data_only: true,
            ..RestoreSelection::default()
        };
        let data_stats =
            mgr_zstd.restore_from_dump_stats(&inc_path, &mut db_data, RestoreValidation::Strict, &data_sel)?;
        assert_eq!(data_stats.tables, 2);
        assert_eq!(data_stats.rows, 5);
        assert_eq!(db_data.query("SELECT id, v FROM m ORDER BY id", &[])?.len(), 3);

        Ok(())
    }
}
