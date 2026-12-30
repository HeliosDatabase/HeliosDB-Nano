//! Catalog management for table metadata
//!
//! Handles table schemas, row IDs, and metadata storage in RocksDB.

#[path = "catalog_column_options.rs"]
mod column_options;
#[path = "catalog_comments.rs"]
mod comments;
pub use comments::StoredComment;

use super::compression::{CompressionConfig, CompressionStats};
pub use super::internal_relations::{is_internal_relation, InternalKind};
use super::statistics::TableStatistics;
use super::StorageEngine;
use crate::sql::{TriggerDefinition, TriggerPersistence};
use crate::{DataType, Error, Result, Schema, Value};
use serde::{Deserialize, Serialize};

/// Sprinter 6bc4a4040eb7 (B4 fix pass): the last change of main's table that a row
/// version written before it cannot be read under: `meta:table_shape:{t}`, in the
/// DDL's own write. A version is positional and nothing rewrites it, and a rename takes
/// a table's versions away. A branch anchored before the change is refused
/// (`StorageEngine::materialize_branch_anchor`). `ADD COLUMN` writes none: a shorter
/// version reads with the new columns NULL.
///
/// A drop takes it with the table. A rename puts it on BOTH names: on the new one for
/// the rows, and on the old one for whatever table takes that name next, so an anchor
/// from before the rename is refused there too, whatever becomes of the renamed table.
/// A statement of an earlier release left none.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct TableShapeChange {
    /// When. A version older than this was written for another shape.
    pub(crate) changed_at: u64,
    kind: TableShapeChangeKind,
    /// The highest row id the table held when it was last renamed. A row at or under
    /// it has history this name does not hold; one above it was created since.
    pub(crate) renamed_through_row: Option<u64>,
}

/// A stored [`TableShapeChange`] of one of the times `from`, moved to the time `to`.
pub(super) fn restamp_shape_change(value: &[u8], from: &std::collections::HashSet<u64>, to: u64) -> Result<Vec<u8>> {
    let mut change: TableShapeChange =
        bincode::deserialize(value).map_err(|e| Error::storage(format!("a shape record does not decode: {e}")))?;
    if from.contains(&change.changed_at) {
        change.changed_at = to;
    }
    bincode::serialize(&change).map_err(|e| Error::storage(format!("Failed to serialize a shape record: {e}")))
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
enum TableShapeChangeKind {
    Columns,
    Renamed,
    /// A materialized view's rows were replaced: `table` is its data table.
    Refreshed,
}

impl TableShapeChange {
    /// What happened to `table`, for a refusal.
    pub(crate) fn describe(&self, table: &str) -> String {
        match self.kind {
            TableShapeChangeKind::Columns => {
                format!("table \"{table}\" had a column dropped, renamed or moved to other storage")
            }
            TableShapeChangeKind::Renamed => format!("table \"{table}\" was renamed"),
            TableShapeChangeKind::Refreshed => format!(
                "materialized view \"{}\" was refreshed",
                super::internal_relations::materialized_view_of(table).unwrap_or(table)
            ),
        }
    }
}

/// How many keys of a table's version history go in one write.
const VERSION_PURGE_CHUNK_KEYS: usize = 10_000;

/// Never taken: the stripes of `Catalog::history_purge_lock` are never empty.
static HISTORY_PURGE_FALLBACK: parking_lot::Mutex<()> = parking_lot::Mutex::new(());

/// Persisted CREATE INDEX definition.
///
/// The actual ART and non-persistent HNSW structures are rebuilt in memory on
/// open; this record is the version-portable catalog entry that survives a
/// binary swap against the same data directory.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PersistedIndexDefinition {
    pub table_name: String,
    pub column_name: String,
    pub index_type: Option<String>,
    #[serde(default)]
    pub options: Vec<crate::sql::logical_plan::IndexOption>,
}

/// Which physical structure owns an index — the ONE mapping from an index-type
/// tag to the manager that builds, rebuilds and drops it.
///
/// See [`index_family`] for why this exists as a shared classifier rather than
/// as a `matches!` repeated at each site.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum IndexFamily {
    /// `ArtIndexManager` — the in-memory adaptive radix tree behind every
    /// ordinary secondary index (`art`, and the `btree` / `hash` spellings the
    /// planner passes through from `USING`).
    Art,
    /// `VectorIndexManager` — HNSW in every flavour (in-memory, PQ-quantized,
    /// RocksDB-backed persistent).
    Vector,
    /// Accepted for syntax compatibility and DELIBERATELY builds nothing
    /// (`gin` / `gist`: the `@@` operator scans). The catalog record IS the
    /// whole index, so creating and dropping one is a pure catalog operation.
    DdlOnly,
}

/// Classify an index-type tag into the structure that owns it. `None` is the
/// pre-v3.37.2 legacy record shape and means [`IndexFamily::Art`]; an unknown
/// tag returns `None` so the caller can fail by name instead of guessing.
///
/// # Why this is shared
///
/// The mapping had drifted into three independent copies — `handle_create_index`
/// (which branch builds the index), `Catalog::rebuild_vector_indexes` (which
/// records to reopen at open) and `ddl::handle_drop_index` (which manager to
/// call). `CREATE INDEX … USING hnsw … WITH (persistent = true)` persists
/// `persistent_hnsw`, which the create and rebuild copies knew about and the
/// drop copy did not — making such an index permanently UNDROPPABLE with an
/// error that told the user their catalog was corrupt. One classifier means a
/// future index type cannot be added to one site and forgotten at another.
///
/// # The accepted tags
///
/// Every literal here is a tag some caller actually writes. Verified against
/// every `persist_index_definition` call site (`sql/executor/ddl.rs`: `art`,
/// `gin`/`gist`, `hnsw`, `hnsw_pq`, `persistent_hnsw`) plus WAL replay
/// (`WalOperation::CreateIndex`, which round-trips whatever CREATE logged) and
/// the legacy untagged shape. `btree` / `hash` are never PERSISTED (the ART
/// branch normalizes them to `art`) but ARE accepted spellings of `USING`, so
/// they belong here too — this function classifies both the requested spelling
/// and the persisted tag, and the two vocabularies overlap.
///
/// `persistent_pq_hnsw` / `persistent_hnsw_pq` are deliberately absent: they are
/// DISPLAY spellings only (`EmbeddedDatabase::get_vector_store`,
/// `embedded_db_dump`), never written to a `meta:index:` record — a persistent
/// index with PQ enabled is persisted as `persistent_hnsw`. If that ever
/// changes, add them HERE and both sites follow.
pub fn index_family(tag: Option<&str>) -> Option<IndexFamily> {
    match tag {
        None | Some("art") | Some("btree") | Some("hash") => Some(IndexFamily::Art),
        // GH#34: `expression` is the tag of an index over an expression
        // (`IndexOption::Expression`) — recorded, never built.
        Some("gin") | Some("gist") | Some("expression") | Some("bm25") | Some("fulltext") => Some(IndexFamily::DdlOnly),
        Some("hnsw") | Some("hnsw_pq") | Some("persistent_hnsw") => Some(IndexFamily::Vector),
        Some(_) => None,
    }
}

/// Remove the PHYSICAL structures behind ONE index, dispatching on its persisted
/// type through [`index_family`]. Does NOT touch the `meta:index:` definition —
/// deleting that is the caller's job, because the two callers differ on what to
/// do when this fails.
///
/// # Why this is shared
///
/// Two statements have to undo `handle_create_index`: `DROP INDEX` (one index by
/// name) and `DROP TABLE` (every index the table owns). Before this function
/// existed only the first had an implementation, so `DROP TABLE` leaked the
/// whole HNSW graph, its `vecsnap:` blob, its `.hnsw.graph` / `.hnsw.data` dump
/// files and its persistent-HNSW keyspace — and left the `meta:index:` record
/// behind for `rebuild_all_indexes` / `rebuild_vector_indexes` to resurrect at
/// the next open. Writing the second copy at the DROP TABLE site is exactly the
/// drift [`index_family`]'s own doc comment records having already happened once
/// (the `persistent_hnsw` tag known to two of three copies). One body, two
/// callers.
///
/// `recorded_type` is the definition's `index_type` tag; `None` is both "legacy
/// untagged record" and "record present but undecodable", and lands on the ART
/// arm, which is safe — the ART drop is a name lookup that reports
/// `IndexNotFound` rather than guessing.
///
/// Errors: an unclassifiable tag. Nothing else — a definition with no live
/// registration is a REAL state (a manual index that failed to register at open,
/// or a DDL-only `gin`/`gist` that never had a structure), so it warns and
/// reports success. The one thing this must never do is report a teardown that
/// did not happen.
pub(crate) fn teardown_index_structures(
    storage: &StorageEngine,
    index_name: &str,
    recorded_type: Option<&str>,
) -> Result<()> {
    match index_family(recorded_type) {
        Some(IndexFamily::Art) => {
            let art_manager = storage.art_indexes();
            if let Err(e) = art_manager.drop_index(index_name) {
                // A definition with no live registration is a REAL state, not a
                // swallowed error: `rebuild_all_indexes` warns and continues when
                // a manual index fails to register at open, leaving exactly this
                // shape. The user's intent — the index is gone — is still fully
                // achieved by deleting the definition, so the drop proceeds.
                // Every OTHER error propagates.
                if matches!(e, super::art_index::ArtIndexError::IndexNotFound(_)) {
                    tracing::warn!(
                        "dropping index '{}': no live ART registration (the index was not rebuilt at open); \
                         removing the catalog definition anyway",
                        index_name
                    );
                } else {
                    return Err(Error::query_execution(format!(
                        "Failed to drop ART index '{}': {}",
                        index_name, e
                    )));
                }
            }
        }
        Some(IndexFamily::Vector) => {
            let vector_indexes = storage.vector_indexes();
            // Checked rather than string-matched on the error: `index_exists`
            // answers the same question precisely, and the same
            // definition-without-registration state is possible here too.
            //
            // `persistent_hnsw` lands here too (it is `IndexFamily::Vector`):
            // `VectorIndexManager::drop_index` matches on the live `IndexStorage`
            // and calls `drop_storage()` for a persistent index, which deletes
            // only that index's `prefix(index_id)` keyspace.
            if vector_indexes.index_exists(index_name) {
                vector_indexes.drop_index(index_name)?;
            } else {
                tracing::warn!(
                    "dropping index '{}': no live HNSW index registered; removing the catalog definition anyway",
                    index_name
                );
            }
            // The graph dump + sidecar written by the last checkpoint outlive the
            // index otherwise: later checkpoints only write keys for LIVE
            // indexes, so a drop/recreate cycle accumulated dead `vecsnap:` blobs
            // and `.hnsw.graph` / `.hnsw.data` files forever. Best effort and
            // after the drop, never a reason to fail it.
            let snapshot_already_purged = recorded_type == Some("persistent_hnsw")
                && storage
                    .db
                    .get(super::index_snapshot::vec_snapshot_key(index_name))?
                    .is_none()
                && storage
                    .db
                    .get(super::index_snapshot::vec_snapshot_marker_key(index_name))?
                    .is_none();
            if !snapshot_already_purged {
                storage.remove_vector_index_snapshot(index_name);
            }
        }
        Some(IndexFamily::DdlOnly) => {
            // Expression index over a tree method has a tree (`index_form`);
            // GIN indexes have a live JSONB/FTS structure in `gin_indexes`.
            if storage.art_indexes().index_exists(index_name) {
                if let Err(e) = storage.art_indexes().drop_index(index_name) {
                    return Err(Error::query_execution(format!(
                        "Failed to drop index '{}': {}",
                        index_name, e
                    )));
                }
            } else if storage.gin_indexes().index_exists(index_name) {
                storage.gin_indexes().drop_index(index_name);
            } else {
                tracing::info!(
                    "dropping index '{}': no live GIN/GiST structure registered; removing catalog definition",
                    index_name
                );
            }
        }
        None => {
            // `index_family` could not classify the tag. Only
            // `handle_create_index` and the `WalOperation::CreateIndex` replay of
            // what it logged write these records, so an unclassifiable tag means
            // a downgrade (a newer binary wrote an index type this one has never
            // heard of) or a corrupt record — name it, do not guess which
            // structure to remove and do not report a drop that did not happen.
            let other = recorded_type.unwrap_or("<none>");
            return Err(Error::query_execution(format!(
                "Cannot drop index \"{index_name}\": unsupported persisted index type '{other}'. \
                 This build knows art, btree, hash, gin, gist, hnsw, hnsw_pq and persistent_hnsw."
            )));
        }
    }
    Ok(())
}

/// Build and backfill a live JSONB or FTS GIN index (`USING gin`) if the
/// index definition targets a compatible column.
pub fn build_gin_index_for_definition(
    storage: &StorageEngine,
    index_name: &str,
    table_name: &str,
    column_name: &str,
    index_type: Option<&str>,
    options: &[crate::sql::logical_plan::IndexOption],
) -> Result<()> {
    let target_col: Option<String> = match index_type {
        Some("gin") => Some(column_name.to_string()),
        Some("expression") => options.iter().find_map(|opt| match opt {
            crate::sql::logical_plan::IndexOption::Expression { method, columns, .. }
                if method == "gin" && columns.len() == 1 =>
            {
                columns.first().cloned()
            }
            _ => None,
        }),
        _ => None,
    };
    let Some(target_col) = target_col else {
        return Ok(());
    };
    let catalog = Catalog::new(storage);
    let schema = catalog.get_table_schema(table_name)?;
    let Some(col) = schema.get_column(&target_col) else {
        return Ok(());
    };
    let gin_mgr = storage.gin_indexes();
    if super::gin_index::GinIndexManager::is_json_data_type(&col.data_type) {
        gin_mgr.create_jsonb_index(index_name.to_string(), table_name.to_string(), col.name.clone());
    } else if super::gin_index::GinIndexManager::is_fts_data_type(&col.data_type) {
        gin_mgr.create_fts_index(index_name.to_string(), table_name.to_string(), col.name.clone());
    } else {
        return Ok(());
    }
    let tuples = storage.scan_table_with_schema(table_name, &schema)?;
    let rows: Vec<(u64, crate::Tuple)> = tuples
        .into_iter()
        .filter_map(|t| t.row_id.map(|rid| (rid, t)))
        .collect();
    gin_mgr.backfill_index(index_name, &schema, &rows);
    Ok(())
}

/// On-disk format tag for a persisted index definition: a 4-byte magic plus a
/// single version byte, written ahead of the bincode body. The tag lets a
/// future format change be *detected* (and skipped/migrated) rather than
/// silently aborting the whole index rebuild — which is the failure mode behind
/// the upgrade bug where every secondary index vanished. Records written before
/// the tag existed (raw bincode, or the older WAL-replay tuple) are still read
/// via the legacy fallbacks in `decode_persisted_index_definition`.
const INDEX_DEF_MAGIC: &[u8; 4] = b"HIDX";
const INDEX_DEF_FORMAT_VERSION: u8 = 1;

/// Persisted `CREATE SEQUENCE` definition (the immutable-ish config half).
///
/// Split from the high-water counter (`PersistedSeqState`) on purpose, mirroring
/// the engine's own definition-vs-counter split (index definition vs row
/// counter): the definition is written on CREATE/ALTER and rides the normal
/// post-statement durability barrier, while the *state* record is the tiny,
/// hot, explicitly-fsynced record that backs the no-duplicate invariant.
///
/// `name` follows the index/object-name convention (NOT lowercased) so that
/// quoted, case-sensitive sequence names round-trip.
/// Default `CACHE` for a sequence created without an explicit `CACHE` clause
/// (and for auto-vivified sequences). R-D1: each cached block costs exactly one
/// durable high-water fsync, and the no-duplicate-on-crash invariant fsyncs
/// unconditionally (even when `durable_commit=false`), so `CACHE 1` made every
/// `nextval` a serialized fsync — a hard ceiling near one value per
/// fsync-latency (~90/s on a ~11ms-fsync disk) that no group commit could
/// coalesce. Reserving 32 per block cuts that to ~one fsync per 32 values
/// (~32×). This matches PostgreSQL's own durability granularity: PG WAL-logs
/// sequence advances in batches of 32 (`SEQ_LOG_VALS`), so a PG sequence can
/// already gap by up to 32 on a crash regardless of its `CACHE` parameter.
/// Raising the default reservation block to `512` amortizes durable sequence
/// high-water flushes across high-concurrency (`c=32+`) INSERT cohorts while
/// still persisting the reserved ceiling before any value in the block is
/// served. Explicit `CREATE SEQUENCE … CACHE n` / `ALTER SEQUENCE … CACHE n`
/// are unaffected. SERIAL columns do not use this path (they fill from the
/// lock-free row counter).
pub const DEFAULT_SEQUENCE_CACHE: i64 = 512;

#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct PersistedSequence {
    pub name: String,
    /// "smallint" | "integer" | "bigint" (default "bigint").
    pub data_type: String,
    pub start_value: i64,
    /// Non-zero. CREATE coerces 0 -> 1; ALTER rejects 0.
    pub increment_by: i64,
    pub min_value: i64,
    pub max_value: i64,
    /// >= 1. The number of values reserved per durable high-water fsync.
    pub cache: i64,
    pub cycle: bool,
    pub owned_by_table: Option<String>,
    pub owned_by_column: Option<String>,
}

impl PersistedSequence {
    /// Inclusive bigint floor (`i64::MIN + 1`) — avoids the negation-UB hazard
    /// of `-i64::MIN` when a descending sequence mirrors the range.
    pub const BIGINT_MIN: i64 = i64::MIN + 1;
    pub const BIGINT_MAX: i64 = i64::MAX;

    /// Type-driven `[min, max]` bounds for a missing MINVALUE/MAXVALUE.
    pub fn type_bounds(data_type: &str) -> (i64, i64) {
        match data_type {
            "smallint" => (i16::MIN as i64, i16::MAX as i64),
            "integer" => (i32::MIN as i64, i32::MAX as i64),
            _ => (Self::BIGINT_MIN, Self::BIGINT_MAX),
        }
    }

    /// A lenient default sequence (bigint, ascending from 1) used by the
    /// auto-vivify path when `nextval` names an unknown sequence.
    pub fn default_named(name: &str) -> Self {
        let (_tmin, tmax) = Self::type_bounds("bigint");
        Self {
            name: name.to_string(),
            data_type: "bigint".to_string(),
            start_value: 1,
            increment_by: 1,
            min_value: 1,
            max_value: tmax,
            cache: DEFAULT_SEQUENCE_CACHE,
            cycle: false,
            owned_by_table: None,
            owned_by_column: None,
        }
    }
}

/// Durable high-water mark for a sequence.
///
/// `last_reserved` is the highest value any block grant has reserved; on
/// restart the runtime resumes strictly PAST this value, so a value is never
/// served twice across a crash. `is_called=false` (after CREATE / `setval(.,
/// false)`) means the next `nextval` returns the start value itself.
#[derive(Debug, Clone, Copy, Serialize, Deserialize, PartialEq)]
pub struct PersistedSeqState {
    pub last_reserved: i64,
    pub is_called: bool,
}

/// On-disk tags for the two sequence records (frame == index-def: magic +
/// version byte + bincode body), so a future format bump is detectable.
const SEQ_DEF_MAGIC: &[u8; 4] = b"HSEQ";
const SEQ_DEF_FORMAT_VERSION: u8 = 1;
const SEQ_STATE_MAGIC: &[u8; 4] = b"HSQS";
const SEQ_STATE_FORMAT_VERSION: u8 = 1;

/// On-disk tags for the role / ACL catalog records (same frame shape).
const ROLE_MAGIC: &[u8; 4] = b"HROL";
const ROLE_FORMAT_VERSION: u8 = 1;
const ACL_MAGIC: &[u8; 4] = b"HACL";
const ACL_FORMAT_VERSION: u8 = 1;

/// On-disk tag for the BEFORE-row trigger rewrite recipe sidecar
/// (`trigger_rowmut:{table}:{trigger}`). Framed for the same reason as the role
/// and ACL records: `TriggerRowMutation` embeds `Vec<TriggerEvent>` and
/// `Vec<(String, LogicalExpr)>`, both bincode-POSITIONAL, so a mid-enum
/// insertion in `LogicalExpr` would otherwise decode as garbage — or, worse,
/// silently as a different expression — instead of being rejected. The frame
/// turns that into a loud, skippable "not in a recognised format".
const TRIGGER_ROWMUT_MAGIC: &[u8; 4] = b"HTRM";
const TRIGGER_ROWMUT_FORMAT_VERSION: u8 = 1;
/// A trigger's sidecar key (`trigger_rowmut:{table}:{trigger}`) holds ONE of
/// two records, told apart by their magic: the rewrite recipe of a trigger
/// created by an older build (`HTRM`), or what the trigger runs — its
/// function and arguments, or its inline body (`HTRX`). Sharing the key
/// means every place that already carries the sidecar (rename, drop,
/// physical standby, physical snapshot) carries both.
const TRIGGER_EXEC_MAGIC: &[u8; 4] = b"HTRX";
const TRIGGER_EXEC_FORMAT_VERSION: u8 = 1;

/// PostgreSQL's `FirstNormalObjectId`. The first OID handed to a
/// user-created role; everything below it is reserved for built-ins.
///
/// A protocol-convention constant, NOT a tunable: drivers and psql compare
/// role OIDs against PostgreSQL's own reserved range, so changing it would
/// break compatibility rather than tune anything.
pub const FIRST_ROLE_OID: u32 = 16_384;

/// OID of the virtual built-in role `postgres`. Virtual = synthesized by the
/// catalog-view builders, never persisted, not creatable and not droppable.
/// Kept at PostgreSQL's bootstrap-superuser OID so existing introspection
/// (which JOINs `pg_namespace.nspowner` / `pg_class.relowner` = 10) keeps
/// resolving an owner name.
pub const BUILTIN_POSTGRES_ROLE_OID: u32 = 10;

/// OID of the virtual built-in role `helios`. See `BUILTIN_POSTGRES_ROLE_OID`.
pub const BUILTIN_HELIOS_ROLE_OID: u32 = 11;

/// The three role names HeliosDB reserves: the two virtual built-ins plus the
/// SQL-standard `PUBLIC` pseudo-role. None can be created, altered or dropped;
/// `public` IS accepted as a GRANT/REVOKE grantee.
pub const RESERVED_ROLE_NAMES: [&str; 3] = ["postgres", "helios", "public"];

/// True if `name` is one of the reserved role names (case-insensitive —
/// unquoted identifiers are already lowercased by the planner, this also
/// catches a quoted `"Postgres"`).
pub fn is_reserved_role_name(name: &str) -> bool {
    RESERVED_ROLE_NAMES.iter().any(|r| name.eq_ignore_ascii_case(r))
}

/// A persisted SQL role (`CREATE ROLE` / `CREATE USER`).
///
/// The attribute bits are reported by `pg_roles` / `pg_authid` and decide
/// what the role may do (`crate::privileges`): `rolsuper` bypasses every
/// check, `rolcreaterole` / `rolcreatedb` allow role and database DDL,
/// `rolinherit` passes on the privileges of the roles it is a member of.
/// `password` holds a verifier; it is never emitted by any catalog view.
///
/// FIELD DISCIPLINE: this struct is bincode-encoded, which is positional.
/// New fields must be APPENDED at the end (and old records re-read only by a
/// binary that bumps `ROLE_FORMAT_VERSION`), never inserted in the middle.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct RoleRecord {
    /// Stable identity, allocated from `meta:role_oid_next` at `FIRST_ROLE_OID`.
    pub oid: u32,
    /// Role name as normalised by the planner (unquoted names are lowercased).
    pub name: String,
    pub rolsuper: bool,
    pub rolinherit: bool,
    pub rolcreaterole: bool,
    pub rolcreatedb: bool,
    pub rolcanlogin: bool,
    pub rolreplication: bool,
    pub rolbypassrls: bool,
    /// `-1` means unlimited (PostgreSQL convention).
    pub rolconnlimit: i64,
    /// Verbatim `VALID UNTIL` text, or `None`.
    pub rolvaliduntil: Option<String>,
    /// Verbatim password as written. NEVER rendered by a catalog view.
    pub password: Option<String>,
}

impl RoleRecord {
    /// A role with PostgreSQL's `CREATE ROLE` defaults: no attributes except
    /// `INHERIT`, no login, unlimited connections.
    pub fn new_default(oid: u32, name: &str) -> Self {
        Self {
            oid,
            name: name.to_string(),
            rolsuper: false,
            rolinherit: true,
            rolcreaterole: false,
            rolcreatedb: false,
            rolcanlogin: false,
            rolreplication: false,
            rolbypassrls: false,
            rolconnlimit: -1,
            rolvaliduntil: None,
            password: None,
        }
    }
}

/// One grantee's privilege set on one object, as recorded by `GRANT` /
/// `REVOKE`.
///
/// Enforced by `crate::privileges`, which also keeps column grants, owners
/// and role memberships as records of other object types in this namespace
/// (see `crate::privileges::catalog`).
///
/// FIELD DISCIPLINE: bincode-positional, append-only — see `RoleRecord`.
#[derive(Debug, Clone, Serialize, Deserialize, PartialEq)]
pub struct AclRecord {
    /// `"table"` or `"sequence"` (the only object kinds this slice accepts).
    pub object_type: String,
    /// Resolved storage key of the object (`schema.table` when non-`public`).
    pub object_name: String,
    /// Role name, or the literal `public` pseudo-role.
    pub grantee: String,
    /// Who issued the GRANT. Always `helios` until session identity lands —
    /// the authenticated wire username does not reach SQL yet.
    pub grantor: String,
    /// `(privilege, is_grantable)`, sorted by privilege name.
    pub privileges: Vec<(String, bool)>,
}

fn vector_distance_metric(options: &[crate::sql::logical_plan::IndexOption]) -> crate::vector::DistanceMetric {
    use crate::sql::logical_plan::IndexOption;
    use crate::vector::DistanceMetric;

    options
        .iter()
        .find_map(|option| match option {
            IndexOption::DistanceMetric(name) => match name.as_str() {
                "cosine" => Some(DistanceMetric::Cosine),
                "ip" | "inner_product" => Some(DistanceMetric::InnerProduct),
                _ => Some(DistanceMetric::L2),
            },
            _ => None,
        })
        .unwrap_or(DistanceMetric::L2)
}

/// R5.V6: HNSW construction parameters for an index — persisted
/// `WITH (m = .., ef_construction = ..)` options win, the `[vector]`
/// config section supplies the defaults.
///
/// Sprinter 746342a0bfbb: only the open / hydration paths read STORED
/// definitions, and binaries before 4.42 never range-checked `m` or
/// `ef_construction`, so a stored `m = 0`, `1` or `256` (or `ef_construction =
/// 0`) is clamped into what hnsw_rs can build, with a WARN, instead of being
/// refused: refusing would degrade the index on a primary and FAIL a physical
/// standby's strict hydration. New definitions are range-checked by the
/// planner and the `[vector]` section at config load.
fn hnsw_construction_params(
    index_name: &str,
    options: &[crate::sql::logical_plan::IndexOption],
    config: &crate::config::Config,
) -> (usize, usize) {
    use crate::sql::logical_plan::IndexOption;
    use crate::vector::hnsw_index::{MAX_MAX_CONNECTIONS, MIN_MAX_CONNECTIONS};

    let mut m = config.vector.hnsw_m;
    let mut ef_construction = config.vector.hnsw_ef_construction;
    for option in options {
        match option {
            IndexOption::HnswM(n) => m = *n,
            IndexOption::EfConstruction(n) => ef_construction = *n,
            _ => {}
        }
    }
    let clamped_m = m.clamp(MIN_MAX_CONNECTIONS, MAX_MAX_CONNECTIONS);
    let clamped_ef = ef_construction.max(1);
    if (clamped_m, clamped_ef) != (m, ef_construction) {
        tracing::warn!(
            "HNSW index '{}': stored m = {}, ef_construction = {} are outside what the index can be built with; \
             building it with m = {}, ef_construction = {}",
            index_name,
            m,
            ef_construction,
            clamped_m,
            clamped_ef
        );
    }
    (clamped_m, clamped_ef)
}

/// The vector families a PHYSICAL engine builds (spec P1.2): `hnsw` from rows,
/// and `persistent_hnsw` from its replicated keyspace where the persistent
/// index is compiled in. Every other family is refused by name at strict
/// hydration and marked degraded by a standby's vector hook — never
/// downgraded to another structure.
pub fn physical_vector_family(tag: Option<&str>) -> bool {
    match tag {
        Some("hnsw") => true,
        #[cfg(feature = "vector-persist")]
        Some("persistent_hnsw") => true,
        _ => false,
    }
}

/// What [`Catalog::build_physical_vector_index`] built.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum PhysicalVectorBuild {
    /// A standard `hnsw` graph, from the table's rows.
    Rebuilt,
    /// A `persistent_hnsw` index, reopened from its `__vidx:` keyspace.
    #[cfg_attr(not(feature = "vector-persist"), allow(dead_code))]
    Reopened,
}

/// What [`Catalog::backfill_table_indexes`] did to one table.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct TableIndexBackfill {
    /// Rows with a row id that were fed through `on_insert`.
    pub(crate) rows: u64,
    /// Of those, rows refused as a duplicate PRIMARY KEY / UNIQUE value.
    pub(crate) duplicate_rows: u64,
    /// The highest row id scanned, `None` for an empty table.
    pub(crate) max_row_id: Option<u64>,
}

/// Catalog manager for table metadata
pub struct Catalog<'a> {
    storage: &'a StorageEngine,
}

#[cfg(test)]
thread_local! {
    /// How many times this thread's reverse-FK question on a branch was answered
    /// from the cache.
    pub(crate) static BRANCH_FK_CACHE_HITS: std::cell::Cell<u64> = const { std::cell::Cell::new(0) };
}

impl<'a> Catalog<'a> {
    /// Strictly decode every trigger record, preserving key context on failure.
    pub(crate) fn load_all_triggers_strict(&self) -> Result<Vec<crate::sql::TriggerDefinition>> {
        self.storage
            .meta_blobs_with_prefix_strict("trigger:")?
            .into_iter()
            .map(|(suffix, bytes)| {
                let definition: crate::sql::TriggerDefinition = bincode::deserialize(&bytes)
                    .map_err(|e| Error::storage(format!("physical snapshot trigger:{suffix}: {e}")))?;
                if suffix != format!("{}:{}", definition.table_name, definition.name) {
                    return Err(Error::storage(format!(
                        "physical snapshot trigger:{suffix}: key/definition mismatch"
                    )));
                }
                if self.storage.get_cached_schema(&definition.table_name).is_none() {
                    return Err(Error::storage(format!(
                        "physical snapshot trigger:{suffix}: missing owning table"
                    )));
                }
                Ok(definition)
            })
            .collect()
    }

    pub(crate) fn load_all_trigger_row_mutations_strict(
        &self,
    ) -> Result<Vec<(String, String, crate::sql::triggers::TriggerRowMutation)>> {
        let entries = self.storage.meta_blobs_with_prefix_strict("trigger_rowmut:")?;
        let has_rowmut = entries.iter().any(|(_, bytes)| !bytes.starts_with(TRIGGER_EXEC_MAGIC));
        let pair_map = if has_rowmut {
            self.trigger_key_pair_map_strict()?
        } else {
            std::collections::HashMap::new()
        };
        entries
            .into_iter()
            .map(|(suffix, bytes)| {
                if bytes.starts_with(TRIGGER_EXEC_MAGIC) {
                    return Ok(None);
                }
                let (table, name) = pair_map
                    .get(&suffix)
                    .map(|(t, n)| (t.as_str(), n.as_str()))
                    .or_else(|| suffix.rsplit_once(':').filter(|(t, n)| !t.is_empty() && !n.is_empty()))
                    .ok_or_else(|| {
                        Error::storage(format!("physical snapshot trigger_rowmut:{suffix}: malformed key"))
                    })?;
                let mutation = Self::decode_tagged::<crate::sql::triggers::TriggerRowMutation>(
                    TRIGGER_ROWMUT_MAGIC,
                    TRIGGER_ROWMUT_FORMAT_VERSION,
                    &bytes,
                    "trigger row mutation",
                )
                .map_err(|e| Error::storage(format!("physical snapshot trigger_rowmut:{suffix}: {e}")))?;
                Ok(Some((table.to_string(), name.to_string(), mutation)))
            })
            .filter_map(Result::transpose)
            .collect()
    }

    pub(crate) fn index_definitions_strict(&self) -> Result<Vec<(String, PersistedIndexDefinition)>> {
        let mut definitions = Vec::new();
        for (name, bytes) in self.storage.meta_blobs_with_prefix_strict("meta:index:")? {
            let fail = |e: String| Error::storage(format!("physical snapshot index '{name}': {e}"));
            let definition = if bytes.starts_with(INDEX_DEF_MAGIC) {
                let version = bytes
                    .get(INDEX_DEF_MAGIC.len())
                    .copied()
                    .ok_or_else(|| fail("missing format version".into()))?;
                if version != INDEX_DEF_FORMAT_VERSION {
                    return Err(fail(format!("unsupported format version {version}")));
                }
                let body = bytes
                    .get(INDEX_DEF_MAGIC.len() + 1..)
                    .ok_or_else(|| fail("truncated index definition".into()))?;
                bincode::deserialize::<PersistedIndexDefinition>(body).map_err(|e| fail(e.to_string()))?
            } else if let Ok(definition) = bincode::deserialize::<PersistedIndexDefinition>(&bytes) {
                definition
            } else {
                // Preserve the known historical tuple format, but never erase
                // unreadable options by replacing them with the default.
                let (table_name, column_name, index_type, options_bytes): (String, String, Option<String>, Vec<u8>) =
                    bincode::deserialize(&bytes).map_err(|e| fail(e.to_string()))?;
                let options = if options_bytes.is_empty() {
                    Vec::new()
                } else {
                    bincode::deserialize(&options_bytes).map_err(|e| fail(e.to_string()))?
                };
                PersistedIndexDefinition {
                    table_name,
                    column_name,
                    index_type,
                    options,
                }
            };
            definitions.push((name, definition));
        }
        definitions.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(definitions)
    }

    /// Bootstrap a FRESH sealed physical snapshot, never refresh a live engine.
    /// No source ART/HNSW snapshot markers or external sidecars are trusted.
    /// Unsupported physical vector families return an explicit error; they are
    /// never silently downgraded to ordinary HNSW or advertised as hydrated.
    pub(crate) fn rebuild_all_indexes_for_physical_snapshot(&self) -> Result<()> {
        if !self.storage.physical_snapshot_mode() {
            return Err(Error::storage(
                "strict physical index hydration requires physical snapshot open mode",
            ));
        }
        let started = std::time::Instant::now();
        let art = self.storage.art_indexes();
        if !art.list_indexes().is_empty() {
            return Err(Error::storage(
                "strict physical index hydration requires a fresh ART registry",
            ));
        }
        let mut report = super::index_snapshot::IndexOpenReport::default();
        let mut tables = std::collections::BTreeMap::new();
        // Read actual durable schemas, including source temporary/internal
        // relations; neither session visibility nor orphan cleanup may hide a
        // malformed durable record during sealed-image validation.
        for (table, bytes) in self.storage.meta_blobs_with_prefix_strict("meta:table:")? {
            let mut schema: Schema = bincode::deserialize(&bytes)
                .map_err(|e| Error::storage(format!("physical snapshot schema '{table}': {e}")))?;
            if table.is_empty() {
                return Err(Error::storage("physical snapshot has an empty table name"));
            }
            let mut columns = std::collections::HashSet::new();
            for column in &mut schema.columns {
                if !columns.insert(column.name.clone()) {
                    return Err(Error::storage(format!(
                        "physical snapshot table '{table}' has duplicate column '{}'",
                        column.name
                    )));
                }
                if column.source_table_name.is_none() {
                    column.source_table_name = Some(table.clone());
                }
            }
            self.storage.cache_schema(&table, schema.clone());
            tables.insert(table, schema);
        }
        // Validate orphan constraint records too; per-table loading alone would
        // never visit a malformed definition whose table has disappeared.
        for (table, bytes) in self.storage.meta_blobs_with_prefix_strict("table_constraints:")? {
            if !tables.contains_key(&table) {
                return Err(Error::storage(format!(
                    "physical snapshot constraints reference missing table '{table}'"
                )));
            }
            let constraints: crate::sql::TableConstraints = bincode::deserialize(&bytes)
                .map_err(|e| Error::storage(format!("physical snapshot constraints '{table}': {e}")))?;
            self.storage.cache_table_constraints(&table, constraints);
        }
        let definitions = self.index_definitions_strict()?;
        let validate_columns = |table: &str, columns: &[String]| -> Result<()> {
            let schema = tables
                .get(table)
                .ok_or_else(|| Error::storage(format!("physical snapshot index references missing table '{table}'")))?;
            if columns.is_empty() || columns.iter().any(|column| schema.get_column(column).is_none()) {
                return Err(Error::storage(format!(
                    "physical snapshot index has invalid columns on '{table}': {columns:?}"
                )));
            }
            Ok(())
        };
        // Reserve user-visible index names first, matching ordinary bootstrap's
        // deterministic order before generated constraint names are allocated.
        for (name, definition) in &definitions {
            // GH#34: an expression index's `column_name` is its key text; the
            // table columns it reads are in its Expression option.
            let expression_columns = definition.options.iter().find_map(|option| match option {
                crate::sql::logical_plan::IndexOption::Expression { columns, .. } => Some(columns.as_slice()),
                _ => None,
            });
            match expression_columns {
                Some(columns) if !columns.is_empty() => validate_columns(&definition.table_name, columns)?,
                Some(_) => {
                    if !tables.contains_key(&definition.table_name) {
                        return Err(Error::storage(format!(
                            "physical snapshot index references missing table '{}'",
                            definition.table_name
                        )));
                    }
                }
                None => validate_columns(&definition.table_name, std::slice::from_ref(&definition.column_name))?,
            }
            if super::index_form::register_shaped_definition(self, self.storage, name, definition)? {
                continue;
            }
            match index_family(definition.index_type.as_deref()) {
                Some(IndexFamily::Art) => {
                    let columns = crate::sql::executor::ddl::unique_index_columns(&definition.options, &definition.column_name);
                    if let Some(columns) = columns {
                        validate_columns(&definition.table_name, &columns)?;
                        art.create_unique_index(&definition.table_name, &columns, Some(name))
                            .map_err(|e| Error::storage(format!("physical snapshot index '{name}': {e}")))?;
                    } else {
                        art.create_manual_index(name, &definition.table_name, std::slice::from_ref(&definition.column_name))
                            .map_err(|e| Error::storage(format!("physical snapshot index '{name}': {e}")))?;
                    }
                }
                Some(IndexFamily::Vector) if physical_vector_family(definition.index_type.as_deref()) => {}
                Some(IndexFamily::DdlOnly) => {} // Same metadata-only contract as normal serving.
                _ => return Err(Error::storage(format!(
                    "physical snapshot index '{name}' uses unsupported strict-hydration family {:?}; no downgrade is allowed",
                    definition.index_type
                ))),
            }
        }
        for (table, schema) in &tables {
            let pk: Vec<String> = schema
                .columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            if !pk.is_empty() {
                art.create_pk_index(table, &pk)
                    .map_err(|e| Error::storage(format!("physical snapshot PK '{table}': {e}")))?;
            }
            for column in &schema.columns {
                if column.unique && !column.primary_key {
                    let columns = vec![column.name.clone()];
                    if !self.constraint_owned_unique_index_on(table, &columns)? {
                        art.create_constraint_unique_index(table, &columns, None).map_err(|e| {
                            Error::storage(format!("physical snapshot UNIQUE '{table}.{}': {e}", column.name))
                        })?;
                    }
                }
            }
            let constraints = self
                .load_table_constraints(table)
                .map_err(|e| Error::storage(format!("physical snapshot constraints '{table}': {e}")))?;
            for unique in &constraints.unique_constraints {
                validate_columns(table, &unique.columns)?;
            }
            self.register_unique_constraint_indexes(table, &constraints)?;
            for fk in &constraints.foreign_keys {
                if fk.table_name != *table || fk.columns.len() != fk.references_columns.len() {
                    return Err(Error::storage(format!(
                        "physical snapshot FK '{}' has inconsistent owner/arity",
                        fk.name
                    )));
                }
                validate_columns(table, &fk.columns)?;
                validate_columns(&fk.references_table, &fk.references_columns)?;
                art.create_fk_index(
                    table,
                    &fk.columns,
                    &fk.references_table,
                    &fk.references_columns,
                    Some(&fk.name),
                )
                .map_err(|e| Error::storage(format!("physical snapshot FK '{}': {e}", fk.name)))?;
            }
            let rows = self
                .storage
                .scan_table_with_schema(table, schema)
                .map_err(|e| Error::storage(format!("physical snapshot rows '{table}': {e}")))?;
            let mut maximum = None;
            for row in rows {
                let row_id = row.row_id.filter(|id| *id != 0).ok_or_else(|| {
                    Error::storage(format!("physical snapshot table '{table}' contains an invalid row ID"))
                })?;
                if row.values.len() != schema.columns.len()
                    || row
                        .values
                        .iter()
                        .any(|v| matches!(v, Value::DictRef { .. } | Value::CasRef { .. } | Value::ColumnarRef))
                {
                    return Err(Error::storage(format!(
                        "physical snapshot row '{table}:{row_id}' has invalid arity or unresolved storage references"
                    )));
                }
                maximum = Some(maximum.map_or(row_id, |old: u64| old.max(row_id)));
                let values = schema
                    .columns
                    .iter()
                    .zip(&row.values)
                    .map(|(column, value)| (column.name.clone(), value.clone()))
                    .collect();
                art.on_insert_stored(table, row_id, &values)
                    .map_err(|e| Error::storage(format!("physical snapshot index row '{table}:{row_id}': {e}")))?;
                report.rows_scanned += 1;
            }
            if let Some(maximum) = maximum {
                self.storage.reseed_row_counter_for_physical_snapshot(table, maximum)?;
            }
            report.tables_scanned += 1;
            report.tables_total += 1;
        }
        for (name, definition) in &definitions {
            if !physical_vector_family(definition.index_type.as_deref()) {
                continue;
            }
            let schema = tables.get(&definition.table_name).ok_or_else(|| {
                Error::storage(format!(
                    "physical snapshot vector '{name}' refers to missing table '{}'",
                    definition.table_name
                ))
            })?;
            match self.build_physical_vector_index(name, definition, schema)? {
                PhysicalVectorBuild::Rebuilt => report.vector_rebuilt += 1,
                PhysicalVectorBuild::Reopened => report.vector_reopened_persistent += 1,
            }
        }
        report.elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        self.storage.set_last_index_open_report(report);
        Ok(())
    }

    /// Build one vector index of a PHYSICAL engine from its store: strict
    /// hydration's per-index step, shared with a physical standby's vector
    /// hook (spec P1.2) so that an index the primary creates, or one rebuilt
    /// after a fallback, is built exactly as an open builds it.
    ///
    /// * `hnsw` from `schema`'s rows of the table. Never from a `vecsnap:`
    ///   sidecar or an `hnsw_snapshots/` dump: those describe the source's
    ///   graph at its last checkpoint, not these rows (no source snapshot
    ///   marker is trusted here either). A graph that cannot be populated is
    ///   unregistered again, so a failure never leaves an empty index behind.
    /// * `persistent_hnsw` (with `vector-persist`) by reopening its
    ///   `__vidx:` keyspace through `reopen_persistent_index`, with the same
    ///   catalog metadata `rebuild_vector_indexes` gives it on a primary.
    ///   `PersistentVectorIndex::open` reads and writes nothing; on a standby
    ///   the copy then follows the replicated records (`ReplicaMemoryOnly`).
    ///
    /// Any other family is refused by name ([`physical_vector_family`]);
    /// nothing is downgraded.
    pub(crate) fn build_physical_vector_index(
        &self,
        name: &str,
        definition: &PersistedIndexDefinition,
        schema: &Schema,
    ) -> Result<PhysicalVectorBuild> {
        if !self.storage.physical_snapshot_mode() {
            return Err(Error::storage(
                "a physical vector index build requires a physical open mode",
            ));
        }
        let column = schema
            .get_column(&definition.column_name)
            .ok_or_else(|| Error::storage(format!("physical snapshot vector '{name}' has no column")))?;
        let DataType::Vector(dimension) = &column.data_type else {
            return Err(Error::storage(format!(
                "physical snapshot vector '{name}' column is not VECTOR"
            )));
        };
        let metric = vector_distance_metric(&definition.options);
        let manager = self.storage.vector_indexes();
        match definition.index_type.as_deref() {
            Some("hnsw") => {
                let started = std::time::Instant::now();
                let vectors =
                    self.collect_existing_vectors(schema, &definition.table_name, &definition.column_name, *dimension)?;
                let (m, ef) = hnsw_construction_params(name, &definition.options, self.storage.config());
                manager
                    .create_index_with_params(
                        name.to_string(),
                        definition.table_name.clone(),
                        definition.column_name.clone(),
                        *dimension,
                        metric,
                        m,
                        ef,
                    )
                    .map_err(|e| Error::storage(format!("physical snapshot vector '{name}' create: {e}")))?;
                if let Err(e) = manager.insert_vectors_batch(name, &vectors) {
                    let _ = manager.drop_index(name);
                    return Err(Error::storage(format!("physical snapshot vector '{name}' populate: {e}")));
                }
                // Sprinter 66aeb488f312: a standby builds every HNSW graph from
                // rows; what that costs is logged per index.
                tracing::info!(
                    "physical vector index '{}' built from {} rows in {:.1}ms (dim {}, m {}, ef_construction {})",
                    name,
                    vectors.len(),
                    started.elapsed().as_secs_f64() * 1000.0,
                    dimension,
                    m,
                    ef
                );
                Ok(PhysicalVectorBuild::Rebuilt)
            }
            #[cfg(feature = "vector-persist")]
            Some("persistent_hnsw") => {
                let config = super::vector_index::PersistentVectorConfig {
                    dimension: *dimension,
                    distance_metric: metric,
                    pq_enabled: false,
                    rerank_precision: "f32".to_string(),
                };
                manager
                    .reopen_persistent_index(
                        name,
                        &definition.table_name,
                        &definition.column_name,
                        config,
                        std::sync::Arc::clone(&self.storage.db),
                        std::sync::Arc::clone(self.storage.write_gate()),
                    )
                    .map_err(|e| Error::storage(format!("physical snapshot vector '{name}' reopen: {e}")))?;
                Ok(PhysicalVectorBuild::Reopened)
            }
            other => Err(Error::storage(format!(
                "physical snapshot index '{name}' uses unsupported strict-hydration family {other:?}; no downgrade is allowed"
            ))),
        }
    }

    /// Create a new catalog
    pub fn new(storage: &'a StorageEngine) -> Self {
        Self { storage }
    }

    /// Get a reference to the storage engine
    pub fn storage(&self) -> &'a StorageEngine {
        self.storage
    }

    /// Create a table with the given schema
    pub fn create_table(&self, table_name: &str, schema: Schema) -> Result<()> {
        if !self.storage.in_wal_replay() {
            Self::refuse_unstorable_table_name(table_name)?;
        }
        self.create_table_with_incarnation(table_name, schema, super::branch_catalog::fresh_table_incarnation())
    }

    /// Spec R5.3: [`Self::create_table`], staged into the statement's `ddl` batch
    /// (see [`Self::create_table_staged`]) for a statement that writes more with it.
    pub(crate) fn stage_create_table<'d>(
        &self,
        table_name: &str,
        schema: Schema,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        if !self.storage.in_wal_replay() {
            Self::refuse_unstorable_table_name(table_name)?;
        }
        self.create_table_staged(
            table_name,
            schema,
            super::branch_catalog::fresh_table_incarnation(),
            ddl,
        )
    }

    /// Sprinter 6bc4a4040eb7 (B4 fix pass): a row's key is `data:{table}:{row}`, so
    /// the rows of a table named `a:1` are under the prefix of a table named `a` and read
    /// as its rows. Refused 42602 for a new name. A store that already holds one keeps
    /// opening, and keeps that table.
    pub(crate) fn refuse_unstorable_table_name(table_name: &str) -> Result<()> {
        if table_name.contains(':') {
            return Err(Error::table_name_holds_colon(table_name));
        }
        Ok(())
    }

    /// [`Self::create_table`], with the table's incarnation id given — MERGE
    /// BRANCH carries a table a branch created into main under the id its
    /// definition has, which is how a resumed merge recognizes a create it
    /// already ran (sprinter 6bc4a4040eb7, B3 fix pass).
    pub(crate) fn create_table_with_incarnation(
        &self,
        table_name: &str,
        schema: Schema,
        incarnation: u64,
    ) -> Result<()> {
        let mut ddl = super::DdlBatch::new(self.storage);
        self.create_table_staged(table_name, schema, incarnation, &mut ddl)?;
        // Spec R1 §4: the standbys' acknowledgement last, after every in-memory
        // step the batch published.
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Spec R5.3: everything [`Self::create_table`] makes durable, staged into the
    /// statement's `ddl` batch — the schema record, the counter, the table's
    /// incarnation id (sprinter 6bc4a4040eb7), the logical-WAL `CreateTable` entry —
    /// with the in-memory publication (the schema cache, the generation) queued after
    /// its write. The table's PRIMARY KEY and column-flag UNIQUE trees are registered
    /// now, because the statement's own constraint registration asks the registry
    /// what already enforces a column set; nobody else can reach them before the
    /// write, since the table does not exist until then, and a batch that is not
    /// written takes them back out (`DdlBatch::on_abort`).
    pub(crate) fn create_table_staged<'d>(
        &self,
        table_name: &str,
        schema: Schema,
        incarnation: u64,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        // sprinter 6bc4a4040eb7 (phase B3): MAIN's catalog. A branch's CREATE
        // TABLE writes its own catalog overlay (`branch_schema.rs`) and never
        // reaches here; anything else that does on a branch is refused (0A000).
        // B3 second fix pass: and a table an unfinished merge holds is refused
        // (55006), whatever route got here. Held until the batch is written.
        let guard = self.storage.main_catalog_write(&[table_name], "CREATE TABLE")?;
        ddl.hold_until_published(guard);
        // Check if table already exists
        if self.main_table_exists(table_name)? {
            return Err(Error::query_execution(format!("Table '{}' already exists", table_name)));
        }

        // Spec P1.1b: a constraint record for a table that does not exist is a
        // catalog ORPHAN, and the new table must never take it over. Every
        // constraint arm reads `table_constraints:{t}` by name, so a record left
        // by an earlier table of this name was enforced on this one (stale
        // CHECKs and FOREIGN KEYs), and `execute_create_table_plan` merged its
        // UNIQUE / PRIMARY KEY records into the new set. DROP TABLE now deletes
        // the record in its own write group, so a new orphan means a regression
        // there: loud in every debug build (the test suites). A store written by
        // a release before that fix still holds them, so a release build does
        // not refuse the CREATE — the table would then be uncreatable under its
        // name for good — it logs the orphan and discards it in the new table's
        // own write group.
        let constraints_key = Self::table_constraints_key(table_name);
        let orphan = self.storage.get(&constraints_key)?;
        debug_assert!(
            orphan.is_none(),
            "catalog orphan: table_constraints:{table_name} exists while the table does not"
        );
        if orphan.is_some() {
            tracing::error!(
                "CREATE TABLE '{}': discarding the constraint record of an earlier table of this name, which \
                 its DROP TABLE left behind (a catalog orphan); the new table starts with its own constraints only",
                table_name
            );
            ddl.delete(&constraints_key);
            let table = table_name.to_string();
            ddl.on_commit_engine(move |storage| storage.invalidate_table_constraints_cache(&table));
        }

        // PRE-FLIGHT, before anything is staged.
        //
        // The UNIQUE-index loop at the bottom of this method fails CLOSED: a
        // constraint whose index could not be registered is enforced by
        // nothing, so it must not be reported as created. Since spec R5.3 a
        // failure there leaves nothing durable at all (the statement's batch is
        // not written), but the plan — "which UNIQUE columns still need a tree?"
        // — is still drawn up HERE, where it costs nothing but a lookup. There is
        // deliberately NO name question left in it: the loop below registers
        // through `create_constraint_unique_index`, which never fails for a name
        // reason (a taken `{table}_{col}_key` yields the smallest free
        // `{key}_{n}`), so a derived-name clash can no longer reject a CREATE
        // that PostgreSQL accepts. `_` is both the joiner and a legal identifier
        // character, so `acct (role, name)` and `acct_role (name)` derive the SAME
        // `acct_role_name_key` with no user-chosen name involved; the second table
        // simply gets `acct_role_name_key_2` and BOTH enforce.
        // `rebuild_all_indexes` registers the same flag through the same call at
        // reopen, so DDL and reopen agree.
        let prev_masked_hw = super::ddl_journal::current().and_then(|j| j.hidden_row_ceiling(table_name));
        let art_manager = self.storage.art_indexes();
        let mut unique_index_plan: Vec<Vec<String>> = Vec::new();
        for col in schema.columns.iter() {
            if !col.unique || col.primary_key {
                continue;
            }
            let unique_columns = vec![col.name.clone()];
            // Already enforced by a CONSTRAINT-OWNED tree — a re-entrant
            // registration (a WAL-recovered `CreateTable` this process replayed
            // before `rebuild_all_indexes` ran). Benign, and NOT a name
            // conflict. A user `CREATE UNIQUE INDEX` over the same column does
            // not count — see `constraint_owned_unique_index_on`.
            // When `prev_masked_hw.is_some()`, this table will get a fresh
            // private ART namespace below (`table_name` still belongs to the
            // dropped/renamed-away table until COMMIT).
            if prev_masked_hw.is_none() && self.constraint_owned_unique_index_on(table_name, &unique_columns)? {
                continue;
            }
            unique_index_plan.push(unique_columns);
        }

        // sprinter 1703dba8e82d: arm the per-engine temp-table hint BEFORE the
        // first durable write, never after.
        //
        // Order matters and is not arbitrary: the flag is what turns on the
        // visibility filter in `list_tables`. Arming it after the `meta:table:`
        // key landed would leave a window in which a concurrent
        // `information_schema.tables` scan on another connection saw the row
        // with filtering still off — i.e. saw a session-private table as a
        // permanent one. Arming first can only cost an extra probe.
        if crate::sql::temp_tables::is_temp_key(table_name) {
            crate::sql::temp_tables::note_temp_table_created(self.storage);
        }

        // Spec R1 §4 (sprinter e21903322db7), R5.3: the schema record, the counter,
        // the table's incarnation id (sprinter 6bc4a4040eb7) and the logical-WAL
        // `CreateTable` entry go in the statement's ONE write group, with its
        // constraints, identity and partition records. A table never exists
        // without its id. Sealed as every writer of these keys seals them (`put`).
        let initial_counter = prev_masked_hw.unwrap_or(0);
        if initial_counter > 0 {
            self.storage.ensure_row_counter_at_least(table_name, initial_counter);
        }
        let value =
            bincode::serialize(&schema).map_err(|e| Error::storage(format!("Failed to serialize schema: {}", e)))?;
        let counter_value = bincode::serialize(&initial_counter)
            .map_err(|e| Error::storage(format!("Failed to serialize counter: {}", e)))?;
        let incarnation_value = bincode::serialize(&incarnation)
            .map_err(|e| Error::storage(format!("Failed to serialize a table incarnation: {}", e)))?;
        ddl.put(Self::table_metadata_key(table_name), &value)?;
        ddl.watch_catalog_change(
            table_name,
            Self::table_metadata_key(table_name),
            None,
            Some(value.clone()),
        );
        ddl.put(Self::table_counter_key(table_name), &counter_value)?;
        ddl.put(Self::table_incarnation_key(table_name), &incarnation_value)?;
        // 5.0: the creating role owns the table (`rls::store`); no record means
        // the bootstrap superuser.
        if let Some(owner) =
            crate::rls::store::creating_role().filter(|_| !crate::sql::temp_tables::is_temp_key(table_name))
        {
            ddl.put(crate::rls::record::owner_key(incarnation), owner.as_bytes())?;
        }
        if !ddl.is_journalled() {
            let history = Self::history_purge_lock(table_name);
            self.purge_version_history_locked(table_name)?;
            ddl.delete(Self::history_purge_key(table_name));
            ddl.hold_until_written(history);
        } else {
            ddl.delete(Self::history_purge_key(table_name));
        }
        ddl.log(super::WalOperation::CreateTable {
            table: table_name.to_string(),
            schema: value,
        });
        ddl.exit_after_write("create", table_name);

        let art_table_name = match super::ddl_journal::current().filter(|_| prev_masked_hw.is_some()) {
            Some(journal) => journal.register_private_art_table(table_name),
            None => table_name.to_string(),
        };
        ddl.note_table_change(super::table_moves::TableChange::Created {
            table: table_name.to_string(),
            art: art_table_name.clone(),
            fk_uid_start: art_manager.current_fk_uid(),
        });

        {
            let table = table_name.to_string();
            let cached = schema.clone();
            let private_art = (art_table_name != table_name).then(|| art_table_name.clone());
            ddl.on_commit_engine(move |storage| {
                if let Some(priv_tbl) = private_art {
                    let _ = storage.art_indexes().rename_table_indexes(
                        &priv_tbl,
                        &table,
                        &std::collections::HashSet::new(),
                    );
                }
                storage.bump_schema_generation_for_new_table(&table);
                storage.cache_schema(&table, cached);
            });
        }

        // Auto-create ART indexes for PRIMARY KEY and UNIQUE constraints
        // (`art_manager` was resolved by the pre-flight above).
        let pk_columns: Vec<String> = schema
            .columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect();

        {
            let undo_table = art_table_name.clone();
            ddl.on_abort_engine(move |storage| {
                storage.art_indexes().retire_table_indexes_ram_only(&undo_table);
            });
        }

        if !pk_columns.is_empty() {
            if let Err(e) = art_manager.create_pk_index(&art_table_name, &pk_columns) {
                tracing::warn!("Failed to create PK ART index for table '{}': {}", table_name, e);
            } else {
                tracing::debug!(
                    "Created PK ART index for table '{}' on columns {:?}",
                    table_name,
                    pk_columns
                );
            }
        }

        for unique_columns in &unique_index_plan {
            match art_manager.create_constraint_unique_index(&art_table_name, unique_columns, None) {
                Ok(name) => {
                    tracing::debug!(
                        "Created UNIQUE ART index '{}' for table '{}' on columns {:?}",
                        name,
                        table_name,
                        unique_columns
                    );
                }
                // FAIL CLOSED. The index IS the enforcement, so a constraint we
                // could not register is a constraint that does not exist;
                // reporting CREATE TABLE success would hand back a table whose
                // UNIQUE column silently accepts duplicates. A name clash cannot
                // land here any more (the key is minted free under one write
                // lock), so this is a non-name failure. The statement's batch is
                // not written, and its undo takes the trees above back out.
                Err(e) => {
                    if self
                        .constraint_owned_unique_index_on(&art_table_name, unique_columns)
                        .unwrap_or(false)
                    {
                        tracing::debug!(
                            "UNIQUE ART index for {}({}) already registered: {}",
                            table_name,
                            unique_columns.join(", "),
                            e
                        );
                        continue;
                    }
                    return Err(Error::query_execution(format!(
                        "could not create UNIQUE index for {}({}): {} — \
                         the constraint would not be enforced",
                        table_name,
                        unique_columns.join(", "),
                        e
                    )));
                }
            }
        }
        Ok(())
    }

    /// Is `columns` of `table_name` already enforced by a CONSTRAINT-OWNED
    /// tree — a live PK/UNIQUE ART index over exactly this column set that has
    /// NO durable `meta:index:` definition record?
    ///
    /// This is the ONE structural idempotency test every constraint
    /// registration path asks — `create_table`'s column flags,
    /// [`Self::register_unique_constraint_indexes`], `alter_table_add_unique`
    /// (src/lib.rs) and the reopen column-flag pass of
    /// [`Self::rebuild_all_indexes`] — so DDL and reopen skip for the same
    /// reason and build the same registered set. It is the exact dual of the
    /// rule [`Self::drop_unique_constraint_indexes`] retires by (a UNIQUE index
    /// over the column set WITHOUT a definition record).
    ///
    /// Why not [`ArtIndexManager::has_unique_index_on`](super::art_manager::ArtIndexManager::has_unique_index_on): that answers "is this
    /// column set covered by ANY unique index", which a user's
    /// `CREATE UNIQUE INDEX ux ON t (v)` satisfies. A constraint that skipped
    /// its own tree because `ux` covered the column set would be enforced by
    /// `ux` alone — and `DROP INDEX ux`, which `handle_drop_index` allows for a
    /// recorded name, would silently unenforce the constraint. A user index is
    /// therefore NOT a reason to skip; a constraint always owns its tree. The
    /// PK counts (it is constraint-owned and never has a record), so a
    /// `UNIQUE` over the PK column set is still deduplicated as before.
    ///
    /// Exact column-set equality, like `has_unique_index_on`; a read failure on
    /// a definition record propagates so the DDL caller fails closed.
    pub fn constraint_owned_unique_index_on(&self, table_name: &str, columns: &[String]) -> Result<bool> {
        let art_manager = self.storage.art_indexes();
        for (name, index_type, index_columns) in art_manager.list_table_indexes(table_name) {
            if !matches!(
                index_type,
                crate::storage::ArtIndexType::PrimaryKey | crate::storage::ArtIndexType::Unique
            ) {
                continue;
            }
            if index_columns.as_slice() != columns {
                continue;
            }
            if !self.index_definition_exists(&name)? {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// Register the ART unique index behind every table-level UNIQUE constraint
    /// of `table_name` that is not already backed by a constraint-owned one.
    ///
    /// Why this exists: `create_table` above derives unique indexes from
    /// `schema.columns` — i.e. from the COLUMN-level `unique` flag only. A
    /// table-level constraint lives in `TableConstraints`, which `create_table`
    /// never sees, so a composite `UNIQUE (a, b)` had no index. With no index
    /// there was nothing to probe, and the constraint was enforced by NOTHING on
    /// any write path, on either executor family — a silently accepted duplicate.
    ///
    /// Everything below the creation call was already composite-capable and is
    /// unchanged: `insert_row_indexes` resolves `entry.columns` at any arity, and
    /// `check_unique_constraints_tuple` encodes the multi-value key and skips the
    /// constraint when any column is NULL (PostgreSQL semantics). Only the
    /// creation call was missing.
    ///
    /// ARITY-GENERIC, deduped by COLUMN SET (v4.31.0). It used to skip anything
    /// narrower than two columns, on the reasoning that a single-column
    /// table-level `UNIQUE (a)` also sets the column flag `create_table` reads.
    /// That reasoning does not extend to `ALTER TABLE … ADD CONSTRAINT … UNIQUE
    /// (a)`, which writes a constraint record and no column flag — so skipping
    /// by ARITY would have left the altered constraint unenforced after a
    /// restart. Skipping by "is this column set already backed by a live
    /// CONSTRAINT-OWNED PK/UNIQUE index?" keeps exactly one enforcing index per
    /// constraint column set (the
    /// original no-double-registration guarantee, so the error text of the
    /// already-working shapes is unchanged) while covering every arity.
    ///
    /// FAIL CLOSED, and the index key is MINTED — never the user's constraint
    /// name (`create_constraint_unique_index`). It used to pass `uc.name` as
    /// the key of a DATABASE-GLOBAL map and then swallow the collision — the
    /// `IndexAlreadyExists => debug!` and `_ => warn!` arms that made
    /// `CONSTRAINT ux` on a second table, and a second unnamed `UNIQUE (c, d)`
    /// on one table, succeed with the constraint enforced by NOTHING
    /// (tests/gh_issue_24.rs:731 and :776). Both arms are gone: an `Err` is
    /// returned, and a DDL caller must unwind on it.
    ///
    /// # Idempotency is STRUCTURAL, never by error kind
    ///
    /// `rebuild_all_indexes` legitimately re-registers every constraint in a
    /// process that already ran `CREATE TABLE`, so "already registered by this
    /// same rule" (fine, skip) has to be told apart from "collided with a
    /// DIFFERENT rule" (fatal). The question asked is
    /// [`Self::constraint_owned_unique_index_on`] — a question about the COLUMN
    /// SET, put to the live registry, that a user `CREATE UNIQUE INDEX` over the
    /// same set does NOT satisfy — and never `matches!(e, IndexAlreadyExists)`,
    /// which conflated the two. It is asked again after a failure, because a
    /// concurrent DDL may have installed the index in between.
    ///
    /// Returns the keys it minted, so a caller that has to unwind knows exactly
    /// which indexes to take back out.
    pub fn register_unique_constraint_indexes(
        &self,
        table_name: &str,
        constraints: &crate::sql::TableConstraints,
    ) -> Result<Vec<String>> {
        let art_manager = self.storage.art_indexes();
        let mut registered: Vec<String> = Vec::new();
        for uc in &constraints.unique_constraints {
            if uc.is_primary_key || uc.columns.is_empty() {
                continue;
            }
            // Already enforced by the column-flag index `create_table` built (or
            // by the PK index, or by a previous pass) — one rule, one index. A
            // user `CREATE UNIQUE INDEX` over the set does not count.
            // This is the STRUCTURAL idempotency test; see the doc comment.
            if self.constraint_owned_unique_index_on(table_name, &uc.columns)? {
                tracing::debug!(
                    "UNIQUE constraint '{}' on {}({}) is already backed by an index",
                    uc.name,
                    table_name,
                    uc.columns.join(", ")
                );
                continue;
            }
            match art_manager.create_constraint_unique_index(table_name, &uc.columns, Some(&uc.name)) {
                Ok(index_name) => {
                    tracing::debug!(
                        "Registered UNIQUE ART index '{}' enforcing constraint '{}' on {}({})",
                        index_name,
                        uc.name,
                        table_name,
                        uc.columns.join(", ")
                    );
                    registered.push(index_name);
                }
                Err(e) => {
                    // Re-ask the STRUCTURAL question rather than classifying
                    // the error: between the check above and here a concurrent
                    // DDL may have installed an index for this very column set,
                    // which is benign. Anything else is fatal — the index IS
                    // the enforcement.
                    if self.constraint_owned_unique_index_on(table_name, &uc.columns)? {
                        tracing::debug!(
                            "UNIQUE constraint '{}' on {}({}) was backed concurrently: {}",
                            uc.name,
                            table_name,
                            uc.columns.join(", "),
                            e
                        );
                        continue;
                    }
                    return Err(Error::query_execution(format!(
                        "could not create the index enforcing UNIQUE constraint \"{}\" on {}({}): {} — \
                         the constraint would not be enforced",
                        uc.name,
                        table_name,
                        uc.columns.join(", "),
                        e
                    )));
                }
            }
        }
        Ok(registered)
    }

    /// Every column set of `table_name` that a UNIQUE (or PRIMARY KEY)
    /// constraint covers — the set an `ON CONFLICT (…)` target is matched
    /// against.
    ///
    /// Unions the three places a unique rule can be recorded, because no single
    /// one of them sees all five spellings:
    ///   * `schema.columns[i].unique` / `.primary_key` — inline `UNIQUE`, and
    ///     single-column table-level `UNIQUE (a)` (which the planner lowers to
    ///     the column flag);
    ///   * `TableConstraints.unique_constraints` — table-level and
    ///     `ALTER TABLE … ADD CONSTRAINT … UNIQUE`, at any arity;
    ///   * the live ART registry — `CREATE UNIQUE INDEX`, which is an index and
    ///     not a constraint record.
    /// Column names come back exactly as the catalog stores them, so callers
    /// must compare with the same normalisation the planner applies to
    /// identifiers.
    pub fn unique_column_sets(&self, table_name: &str) -> Vec<Vec<String>> {
        let mut sets: Vec<Vec<String>> = Vec::new();
        let mut push = |cols: Vec<String>| {
            if !cols.is_empty() && !sets.contains(&cols) {
                sets.push(cols);
            }
        };

        if let Ok(schema) = self.get_table_schema(table_name) {
            let pk: Vec<String> = schema
                .columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            push(pk);
            for col in &schema.columns {
                if col.unique && !col.primary_key {
                    push(vec![col.name.clone()]);
                }
            }
        }
        if let Ok(constraints) = self.load_table_constraints(table_name) {
            for uc in &constraints.unique_constraints {
                push(uc.columns.clone());
            }
        }
        // sprinter 6bc4a4040eb7 (phase B3): main's ART registry describes
        // MAIN's tables; a table the session's branch defines (or dropped)
        // takes its rules from the branch definition instead.
        match self.branch_unique_rules(table_name) {
            Some(rules) => {
                for rule in rules {
                    push(rule.columns);
                }
            }
            None => {
                for cols in self.storage.art_indexes().unique_column_sets(table_name) {
                    push(cols);
                }
            }
        }
        sets
    }

    /// sprinter 6bc4a4040eb7 (phase B3): the PRIMARY KEY / UNIQUE rules of a
    /// table the running statement's branch defines (empty for one it
    /// dropped); `None` when main's catalog — and so main's ART registry —
    /// decides. A resolution error answers `None` (the callers are unique-set
    /// questions that already fall back on the schema and constraint records).
    fn branch_unique_rules(&self, table_name: &str) -> Option<Vec<super::branch_catalog::BranchUniqueRule>> {
        let resolution = self.storage.session_branch_table(table_name).ok()??;
        match resolution.exists()? {
            true => Some(
                resolution
                    .definition()
                    .map(|definition| definition.unique_rules.clone())
                    .unwrap_or_default(),
            ),
            false => Some(Vec::new()),
        }
    }

    /// Drop the ART unique index backing each of `removed` (unique constraints
    /// that have just been removed from a table's persisted constraint set),
    /// and retire the co-declared column flag with it.
    ///
    /// Leaving either behind is not cosmetic. The INDEX — not the constraint
    /// record — is what the write path probes, so a stale one keeps rejecting
    /// rows for a constraint the user already dropped; and the column
    /// `unique` FLAG is what `Catalog::rebuild_all_indexes` re-derives an index
    /// from at every open, so a stale flag brings the retired rule back after a
    /// restart.
    ///
    /// # Resolution is by COLUMN SET, never by a guessed name
    ///
    /// This used to try four candidate NAMES (`uc.name`, the generated
    /// `{table}_{cols}_key`, the pre-4.31.0 bare column name,
    /// `unique_{table}_{name}`) and stop at the first that resolved. Two live
    /// hazards came out of that: `uc.name` heading the list meant
    /// `DROP CONSTRAINT ux` could drop a user's `CREATE UNIQUE INDEX ux ON
    /// t (w)` on entirely different columns, and no guess matches a minted
    /// `{key}_2` fallback name at all.
    /// [`ArtIndexManager::unique_indexes_on_columns`](super::art_manager::ArtIndexManager::unique_indexes_on_columns) answers the real
    /// question — which live UNIQUE index of THIS table covers THIS column set
    /// — and excludes PRIMARY KEY indexes by kind. Indexes that carry a durable
    /// `meta:index:` definition are then excluded as well: those are user
    /// `CREATE UNIQUE INDEX` objects, which PostgreSQL keeps across a
    /// `DROP CONSTRAINT` and which `DROP INDEX` owns.
    pub fn drop_unique_constraint_indexes(&self, table_name: &str, removed: &[crate::sql::UniqueConstraint]) {
        let art_manager = self.storage.art_indexes();
        for uc in removed {
            // (1) RETIRE THE CO-DECLARED COLUMN FLAG.
            //
            // The planner propagates a single-column table-level `UNIQUE (u)`
            // into `ColumnDef.unique` (src/sql/planner.rs, for MySQL
            // `UNIQUE KEY` / SHOW INDEX parity), and `Catalog::create_table`
            // builds the enforcing index from that FLAG. So one SQL declaration
            // leaves a record AND a flag, and retiring only the record left the
            // flag claiming the column: the index survived, the duplicate stayed
            // rejected, and the reopen rebuild resurrected the rule
            // (Sprinter 3441d3e21453).
            //
            // Cleared only when NO surviving record and no PRIMARY KEY still
            // covers the column — deliberately asking a question the flag
            // itself is not part of, or a genuine inline `UNIQUE` would clear
            // its own flag. Never touches `primary_key`.
            if !uc.is_primary_key
                && uc.columns.len() == 1
                && !self.column_set_claimed_by_record_or_pk(table_name, &uc.columns)
            {
                self.clear_column_unique_flag(table_name, &uc.columns[0]);
            }

            // Is this column set STILL claimed after `removed` was retired?
            //
            // Two rules can share ONE index: `alter_table_add_unique`
            // deliberately registers no second index when the column set is
            // already covered by a constraint-owned one
            // (`constraint_owned_unique_index_on`), and an inline `UNIQUE`
            // writes BOTH a column flag and a constraint record. So dropping
            // the redundant one must not drop the index the survivor is
            // enforced by:
            //   CREATE TABLE t (id INT PRIMARY KEY, v TEXT UNIQUE);   -- t_v_key
            //   ALTER TABLE t ADD CONSTRAINT c UNIQUE (v);            -- no index
            //   ALTER TABLE t DROP CONSTRAINT c;                      -- must keep t_v_key
            // Read AFTER the flag retirement above, so it sees the flag's real
            // post-drop state. The caller persists the surviving constraint set
            // BEFORE calling this, so `removed` is already out of the records.
            let still_claimed = self.column_set_still_claimed(table_name, &uc.columns);

            // (2) RESOLVE THE INDEX BY COLUMN SET.
            let mut candidates = art_manager.unique_indexes_on_columns(table_name, &uc.columns);
            // A durable `meta:index:` definition means a user
            // `CREATE UNIQUE INDEX`; PostgreSQL keeps it. `unwrap_or(true)`
            // excludes on a read failure too — keeping an index we could not
            // classify only over-enforces, while dropping one we should not
            // have silently unenforces a rule the user created.
            candidates.retain(|name| !self.index_definition_exists(name).unwrap_or(true));

            if candidates.is_empty() {
                tracing::debug!(
                    "No constraint-owned UNIQUE ART index to retire for dropped constraint '{}' on '{}'",
                    uc.name,
                    table_name
                );
                continue;
            }
            if still_claimed {
                tracing::debug!(
                    "Keeping UNIQUE ART index(es) {:?} after dropping constraint '{}': \
                     columns ({}) are still claimed by another rule on '{}'",
                    candidates,
                    uc.name,
                    uc.columns.join(", "),
                    table_name
                );
                continue;
            }
            // No rule survives for this column set, so EVERY constraint-owned
            // index over it goes — not just the first. Stopping at one is what
            // leaves a suffixed `{key}_2` fallback behind, still rejecting rows
            // for a constraint that no longer exists.
            for candidate in candidates {
                match art_manager.drop_index(&candidate) {
                    Ok(_) => tracing::debug!(
                        "Dropped UNIQUE ART index '{}' for retired constraint '{}'",
                        candidate,
                        uc.name
                    ),
                    Err(e) => tracing::warn!(
                        "Failed to drop UNIQUE ART index '{}' for retired constraint '{}' on '{}': {} — \
                         the dropped constraint may keep rejecting rows",
                        candidate,
                        uc.name,
                        table_name,
                        e
                    ),
                }
            }
        }
    }

    /// Clear the column-level `unique` flag a retired single-column UNIQUE
    /// constraint co-declared. Never touches `primary_key`.
    ///
    /// Best effort: the constraint record is already gone and the caller cannot
    /// unwind, so a failure here is logged rather than propagated — the residue
    /// is an over-enforcing table, not an unenforced one.
    fn clear_column_unique_flag(&self, table_name: &str, column: &str) {
        let Ok(mut schema) = self.get_table_schema(table_name) else {
            return;
        };
        let mut changed = false;
        for col in schema.columns.iter_mut() {
            if col.unique && !col.primary_key && col.name.eq_ignore_ascii_case(column) {
                col.unique = false;
                changed = true;
            }
        }
        if !changed {
            return;
        }
        if let Err(e) = self.update_table_schema(table_name, &schema) {
            tracing::warn!(
                "DROP CONSTRAINT on '{}': failed to clear the UNIQUE flag of column '{}': {} — \
                 the retired constraint will come back at the next open",
                table_name,
                column,
                e
            );
        }
    }

    /// After a UNIQUE constraint record has been retired, is its column set
    /// still enforced by some OTHER surviving rule on the same table?
    ///
    /// Looks at the two places a rule can be recorded independently of the ART
    /// registry — the column-level `unique` / `primary_key` flags in the schema,
    /// and the remaining `TableConstraints.unique_constraints` records. The ART
    /// registry itself is deliberately NOT consulted: the index whose fate is
    /// being decided is in it, so it would always answer "yes".
    ///
    /// Case-insensitive and order-independent, because a unique constraint is a
    /// SET of columns.
    fn column_set_still_claimed(&self, table_name: &str, columns: &[String]) -> bool {
        if self.column_set_claimed_by_record_or_pk(table_name, columns) {
            return true;
        }
        if columns.len() != 1 {
            return false;
        }
        match self.get_table_schema(table_name) {
            Ok(schema) => schema
                .columns
                .iter()
                .any(|c| c.unique && !c.primary_key && columns.iter().any(|w| c.name.eq_ignore_ascii_case(w))),
            Err(_) => false,
        }
    }

    /// The half of [`Self::column_set_still_claimed`] that does NOT look at the
    /// column-level `unique` flag: the PRIMARY KEY and the surviving
    /// `TableConstraints.unique_constraints` records.
    ///
    /// Separate because the flag's own fate is what
    /// `drop_unique_constraint_indexes` is deciding — asking a predicate that
    /// includes the flag whether the flag should be cleared always answers
    /// "yes, it is claimed", and the retired rule survives forever.
    fn column_set_claimed_by_record_or_pk(&self, table_name: &str, columns: &[String]) -> bool {
        let same_set = |other: &[String]| -> bool {
            other.len() == columns.len() && columns.iter().all(|c| other.iter().any(|o| o.eq_ignore_ascii_case(c)))
        };

        if let Ok(schema) = self.get_table_schema(table_name) {
            let pk: Vec<String> = schema
                .columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            if !pk.is_empty() && same_set(&pk) {
                return true;
            }
        }
        if let Ok(constraints) = self.load_table_constraints(table_name) {
            if constraints.unique_constraints.iter().any(|uc| same_set(&uc.columns)) {
                return true;
            }
        }
        false
    }

    /// Check if a table exists
    ///
    /// sprinter 6bc4a4040eb7 (phase B3): on a branch the branch catalog
    /// decides first (a table the branch created exists, one it dropped does
    /// not); main's catalog answers for every table no level of the chain has
    /// an entry for. On main: one thread-local read, then main's catalog.
    pub fn table_exists(&self, table_name: &str) -> Result<bool> {
        if let Some(resolution) = self.storage.session_branch_table(table_name)? {
            if let Some(exists) = resolution.exists() {
                return Ok(exists);
            }
        }
        self.main_table_exists(table_name)
    }

    /// Does MAIN's catalog hold `table_name` (`meta:table:`)? Whatever branch
    /// the running statement is on — for main's own DDL and for MERGE.
    pub(crate) fn main_table_exists(&self, table_name: &str) -> Result<bool> {
        let key = Self::table_metadata_key(table_name);
        Ok(self.storage.get(&key)?.is_some())
    }

    /// Get table schema
    ///
    /// This method first checks if the table exists as a regular table.
    /// If not found, it checks if it exists as a materialized view and
    /// returns the MV's schema if found.
    ///
    /// sprinter 6bc4a4040eb7 (phase B3): on a branch, the branch catalog
    /// decides first — the NEAREST level of the session's chain with an entry
    /// for the table (`storage::branch_catalog`): its definition, or "does not
    /// exist" for a table that level dropped. A branch definition is never
    /// cached in the name-keyed `schema_cache` (it is not main's); a table no
    /// level has an entry for resolves exactly as on main, caches included.
    pub fn get_table_schema(&self, table_name: &str) -> Result<Schema> {
        self.storage.check_table_available(table_name)?;
        // The temp-table visibility rule applies whatever branch the session
        // is on (and a branch refuses CREATE TEMPORARY TABLE, so no level has
        // an entry for a temp key).
        self.refuse_invisible_temp_table(table_name)?;
        // Sample BEFORE branch resolution, so a concurrent freeze/main change
        // cannot land between an Inherited decision and the main schema load.
        // Record it only if this read actually depends on main: a branch's own
        // or frozen definition remains its fork view while main keeps changing.
        let main_layout = super::layout_epochs::defer_table(self.storage.layout_epochs(), table_name);
        if let Some(resolution) = self.storage.session_branch_table(table_name)? {
            match resolution {
                super::branch_catalog::BranchTableResolution::Inherited => {}
                super::branch_catalog::BranchTableResolution::Dropped { .. } => {
                    return Err(Error::query_execution(format!("Table '{}' does not exist", table_name)));
                }
                super::branch_catalog::BranchTableResolution::Defined { record, .. } => {
                    let mut schema = record
                        .definition()
                        .map(|definition| definition.schema.clone())
                        .ok_or_else(|| Error::internal("a branch table definition without a definition"))?;
                    // B31 stamping, as below.
                    for col in &mut schema.columns {
                        if col.source_table_name.is_none() {
                            col.source_table_name = Some(table_name.to_string());
                        }
                    }
                    crate::serial_columns::number_schema(self.storage, table_name, &mut schema, &|| {
                        self.identity_record(table_name)
                    })?;
                    return Ok(schema);
                }
            }
        }
        main_layout.record();
        self.numbered_main_schema(table_name)
    }

    /// [`Self::main_table_schema`] with what the SERIAL and IDENTITY columns of an
    /// earlier version draw from (`serial_columns::number_schema`): the definition
    /// statements work with. The one that is stored, which branches are compared by, is
    /// [`Self::main_table_schema`].
    pub(crate) fn numbered_main_schema(&self, table_name: &str) -> Result<Schema> {
        let mut schema = self.main_table_schema(table_name)?;
        crate::serial_columns::number_schema(self.storage, table_name, &mut schema, &|| {
            self.main_identity_columns(table_name)
        })?;
        Ok(schema)
    }

    /// sprinter 1703dba8e82d: the temp-table visibility rule of
    /// [`Self::get_table_schema`] (see the comment in
    /// [`Self::main_table_schema`]).
    fn refuse_invisible_temp_table(&self, table_name: &str) -> Result<()> {
        if self.storage.temp_tables_present() && crate::sql::temp_tables::is_temp_key(table_name) {
            let mine = crate::sql::temp_tables::current_temp_namespace();
            if !crate::sql::temp_tables::key_is_visible(table_name, mine.as_deref()) {
                return Err(Error::query_execution(format!("Table '{}' does not exist", table_name)));
            }
        }
        Ok(())
    }

    /// MAIN's schema of `table_name` (a table, else a materialized view),
    /// whatever branch the running statement is on — sprinter 6bc4a4040eb7
    /// (phase B3): what a branch's first `ADD COLUMN` starts from and what
    /// MERGE compares and changes.
    pub(crate) fn main_table_schema(&self, table_name: &str) -> Result<Schema> {
        self.storage.check_table_available(table_name)?;
        // sprinter 1703dba8e82d: a session-private (`pg_temp_*`) relation
        // resolves ONLY for the backend that owns it.
        //
        // `list_tables` hides other sessions' temp tables from every LISTING
        // surface, but a listing is not the only way to name a relation: a
        // client can spell the key out — `SELECT * FROM pg_temp_9.scratch` —
        // and `Planner::resolve_table_ref` passes an explicit qualifier through
        // exactly as written, by design. This is the single resolver every read
        // and every DML target funnels through (`table_factor_to_plan_inner`,
        // the executor's scan and DDL arms, `PRAGMA table_info`, `SHOW COLUMNS`,
        // `DESCRIBE`, every catalog view's column expansion), so refusing here
        // closes the spelled-out path once instead of at each of them.
        //
        // The refusal is the ORDINARY not-found error, deliberately: PostgreSQL
        // answers `42P01 undefined_table` for another backend's temp relation,
        // and an error that distinguished "exists but is not yours" from "does
        // not exist" would confirm the table's existence to the caller it is
        // being hidden from. Fail closed — a caller with no session identity
        // (`None`) is refused too.
        //
        // One relaxed atomic load on every deployment that never creates a temp
        // table, which is the only cost on the default path.
        self.refuse_invisible_temp_table(table_name)?;
        // Spec R5.6 (decision 2(b)): the layout epoch BEFORE the cache lookup.
        // `get_table_schema` recorded it already; a second record of one value is a
        // comparison, and a different value says the layout moved in between.
        super::layout_epochs::note_table(self.storage.layout_epochs(), table_name);
        // Resolve the raw schema (in-memory cache -> on-disk metadata -> materialized view).
        let mut schema = if let Some(schema) = self.storage.get_cached_schema(table_name) {
            schema
        } else {
            // R5 decision 11: the generation BEFORE the durable read. A DDL that moves
            // it after this read refuses the fills below, so what they read cannot
            // outlive that DDL's invalidation.
            let generation = self.storage.schema_generation();
            let key = Self::table_metadata_key(table_name);
            match self.storage.get(&key)? {
                Some(data) => {
                    let schema: Schema = bincode::deserialize(&data)
                        .map_err(|e| Error::storage(format!("Failed to deserialize schema: {}", e)))?;
                    // Cache for future lookups
                    self.storage
                        .cache_schema_if_current(table_name, schema.clone(), generation);
                    schema
                }
                None => {
                    // Table not found, check if it's a materialized view
                    let mv_catalog = self.storage.mv_catalog();
                    if mv_catalog.view_exists(table_name)? {
                        let mv_metadata = mv_catalog.get_view(table_name)?;
                        // The definition describes the SQL result at creation,
                        // but ALTER on its backing table may change how those
                        // values are stored. Resolve that table before decoding
                        // or planning, recording its epoch before its cache.
                        // Never cache an MV alias as an ordinary table: such an
                        // entry loses this backing-table dependency and survives
                        // a storage-mode ALTER of the backing table.
                        let backing = super::MaterializedViewCatalog::mv_data_table_name(table_name);
                        let mut schema = if self.main_table_exists(&backing)? {
                            self.main_table_schema(&backing)?
                        } else {
                            mv_metadata.schema
                        };
                        for column in &mut schema.columns {
                            column.source_table_name = Some(table_name.to_string());
                        }
                        schema
                    } else {
                        return Err(Error::query_execution(format!("Table '{}' does not exist", table_name)));
                    }
                }
            }
        };

        // B31 backward-compat: a column always belongs to its table, but tables
        // created by older binaries persisted columns with `source_table_name = None`.
        // That breaks table-qualified column resolution (e.g. `SELECT t.col`) on the
        // schema-derivation path used to build the extended-query RowDescription
        // (`derive_result_schema` -> `LogicalPlan::schema()`): freshly-created tables
        // resolve, but old ones raise `Column 't.col' not found in schema`. Stamp the
        // canonical table name here so every consumer (Describe, planner, evaluator)
        // resolves `t.col` regardless of the on-disk format.
        for col in &mut schema.columns {
            if col.source_table_name.is_none() {
                col.source_table_name = Some(table_name.to_string());
            }
        }
        Ok(schema)
    }

    /// Resolve `table_name`'s schema as of `as_of_ts` when `snapshot_schema_evolution = "versioned"`
    /// and `as_of_ts >= catalog_history_since`, falling back to [`Self::get_table_schema`] otherwise.
    pub fn table_schema_as_of(&self, table_name: &str, as_of_ts: u64) -> Result<Schema> {
        self.table_schema_then(table_name, as_of_ts)?
            .ok_or_else(|| Error::query_execution(format!("Table '{}' does not exist", table_name)))
    }

    /// [`Self::table_schema_as_of`]; `None` when there was no such table at `as_of_ts`.
    pub(crate) fn table_schema_then(&self, table_name: &str, as_of_ts: u64) -> Result<Option<Schema>> {
        self.storage.check_table_available(table_name)?;
        self.refuse_invisible_temp_table(table_name)?;
        if !self.storage.is_time_travel_enabled() || !self.storage.versioned_snapshot_schema() {
            return self.get_table_schema(table_name).map(Some);
        }
        let Some(since) = super::catalog_history::read_catalog_history_since(self.storage)? else {
            return self.get_table_schema(table_name).map(Some);
        };
        if as_of_ts < since {
            return self.get_table_schema(table_name).map(Some);
        }

        // Branch-aware historical lookup if the session is on a branch that defined/dropped the table.
        if let Some(resolution) = self.storage.session_branch_table(table_name)? {
            match resolution {
                super::branch_catalog::BranchTableResolution::Inherited => {}
                super::branch_catalog::BranchTableResolution::Dropped { .. }
                | super::branch_catalog::BranchTableResolution::Defined { .. } => {
                    return self.get_table_schema(table_name).map(Some);
                }
            }
        }

        // Follow table identity across `ALTER TABLE ... RENAME TO` when `as_of_ts` predates a rename.
        if let Some((_, idx, epochs)) = super::rename_lineage::find_epoch_for_as_of(self.storage, table_name, as_of_ts)?
        {
            if let Some(epoch) = epochs.get(idx) {
                return super::rename_lineage::epoch_schema_as_of(self.storage, table_name, epoch, as_of_ts);
            }
        }

        let key = Self::table_metadata_key(table_name);
        let mut schema = match super::catalog_history::lookup_as_of(self.storage, &key, as_of_ts)? {
            Some(bytes) => bincode::deserialize::<Schema>(&bytes)
                .map_err(|e| Error::storage(format!("Failed to deserialize historical schema: {e}")))?,
            None => {
                let mv_key = format!("meta:mv:{table_name}").into_bytes();
                if let Some(mv_bytes) = super::catalog_history::lookup_as_of(self.storage, &mv_key, as_of_ts)? {
                    let mv_meta: super::materialized_view::MaterializedViewMetadata = bincode::deserialize(&mv_bytes)
                        .map_err(|e| {
                        Error::storage(format!("Failed to deserialize historical MV metadata: {e}"))
                    })?;
                    mv_meta.schema
                } else {
                    return Ok(None);
                }
            }
        };
        for col in &mut schema.columns {
            if col.source_table_name.is_none() {
                col.source_table_name = Some(table_name.to_string());
            }
        }
        Ok(Some(schema))
    }

    /// Resolve `meta:attmissing:{table_name}:*` as of `as_of_ts` aligned to `schema`.
    pub(crate) fn missing_values_as_of(
        &self,
        table_name: &str,
        as_of_ts: u64,
        schema: &Schema,
    ) -> Result<Option<super::row_shape::MissingValues>> {
        let prefix = Self::attmissing_prefix(table_name);
        let entries = super::catalog_history::scan_prefix_as_of(self.storage, &prefix, as_of_ts)?;
        if entries.is_empty() {
            return Ok(None);
        }
        let mut by_name = std::collections::HashMap::with_capacity(entries.len());
        for (col, plain) in entries {
            let val: crate::Value = bincode::deserialize(&plain).map_err(|e| {
                Error::storage(format!(
                    "historical missing value of column '{col}' on '{table_name}' does not decode: {e}"
                ))
            })?;
            by_name.insert(col, val);
        }
        Ok(Some(super::row_shape::MissingValues::from_schema(schema, by_name)))
    }

    /// Update table schema (for ALTER TABLE operations)
    ///
    /// Updates the schema metadata for an existing table.
    /// This is used by ALTER TABLE ALTER COLUMN SET STORAGE to
    /// persist storage mode changes.
    pub fn update_table_schema(&self, table_name: &str, schema: &Schema) -> Result<()> {
        // sprinter 6bc4a4040eb7 (phase B3): MAIN's catalog only (see
        // `create_table`); a branch's ADD COLUMN writes its catalog overlay.
        let _ddl = self.storage.main_catalog_write(&[table_name], "ALTER TABLE")?;
        // Verify table exists
        if !self.main_table_exists(table_name)? {
            return Err(Error::query_execution(format!("Table '{}' does not exist", table_name)));
        }

        // Store updated schema
        let mut stored = schema.clone();
        crate::serial_columns::as_stored(self, table_name, &mut stored)?;
        let schema = &stored;
        let key = Self::table_metadata_key(table_name);
        let value =
            bincode::serialize(schema).map_err(|e| Error::storage(format!("Failed to serialize schema: {}", e)))?;

        // Spec R5.3: the schema record and its logical-WAL `AlterTableSchema` entry
        // (GH#36: the complete new Schema, so replay is idempotent) are ONE write
        // group; the entry used to be an append of its own after the record.
        let strands_versions = Self::schema_change_strands_versions(&self.main_table_schema(table_name)?, schema);
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.put(&key, &value)?;
        // Sprinter 6bc4a4040eb7 (B4 fix pass): every column-shape ALTER funnels through
        // here but RENAME COLUMN (below), replay included.
        if strands_versions {
            self.stage_table_shape_change(table_name, ddl.batch_mut())?;
        }
        ddl.log(super::WalOperation::AlterTableSchema {
            table: table_name.to_string(),
            schema: value,
        });
        let written = ddl
            .commit()
            .map_err(|e| Error::storage(format!("Schema batch write failed: {}", e)))?;
        self.publish_schema_change(table_name, schema);
        written.wait_replicated();
        Ok(())
    }

    /// Can a row version written under `before` not be read under `after`? Reading one
    /// pads the columns it lacks, so only appending columns leaves them readable.
    fn schema_change_strands_versions(before: &Schema, after: &Schema) -> bool {
        before.columns.len() > after.columns.len()
            || before.columns.iter().zip(after.columns.iter()).any(|(old, new)| {
                old.name != new.name || old.data_type != new.data_type || old.storage_mode != new.storage_mode
            })
    }

    /// `meta:table_shape:{t}`: [`TableShapeChange`].
    fn table_shape_key(table_name: &str) -> Vec<u8> {
        format!("meta:table_shape:{}", table_name).into_bytes()
    }

    /// The last change of main's table `table_name` that older row versions cannot be
    /// read under; `None` when none is recorded.
    pub(crate) fn main_table_shape_change(&self, table_name: &str) -> Result<Option<TableShapeChange>> {
        match self.storage.get(&Self::table_shape_key(table_name))? {
            Some(bytes) => bincode::deserialize(&bytes).map(Some).map_err(|e| {
                Error::storage(format!(
                    "the shape record of table '{}' does not decode: {}",
                    table_name, e
                ))
            }),
            None => Ok(None),
        }
    }

    /// A rename's records; see [`TableShapeChange`]. The MV swap's renames replace a
    /// view's rows under its stable name: the view was refreshed, and nothing was renamed,
    /// so no later table takes the old name (the replay of one looks like a rename but for
    /// its names). `changed_at` is the rename's timestamp.
    fn stage_rename_shape_records(
        &self,
        old_name: &str,
        new_name: &str,
        move_side_records: bool,
        highest_row: u64,
        changed_at: u64,
        batch: &mut rocksdb::WriteBatch,
    ) -> Result<()> {
        use super::table_layout::{HistoryCut, TableLayout};
        let is_temp = crate::sql::temp_tables::is_temp_key;
        let swap = !move_side_records || super::internal_relations::materialized_view_of(new_name).is_some();
        // Spec R5.5: the layout records follow the shape records. The old name's
        // history goes with it, so whatever table takes the name next has nothing
        // before the rename to read there (a cut, as a branch anchor is refused); the
        // new name's history starts at the rename, and its rows came without theirs.
        if swap || is_temp(old_name) {
            batch.delete(Self::table_shape_key(old_name));
            batch.delete(TableLayout::key(old_name));
        } else {
            self.stage_table_shape_record(
                old_name,
                &TableShapeChange {
                    changed_at,
                    kind: TableShapeChangeKind::Renamed,
                    renamed_through_row: None,
                },
                batch,
            )?;
            let mut layout = TableLayout::default();
            layout.cut(changed_at, HistoryCut::Renamed, None);
            self.stage_table_layout(old_name, &layout, batch)?;
        }
        if is_temp(new_name) {
            batch.delete(Self::table_shape_key(new_name));
            batch.delete(TableLayout::key(new_name));
            return Ok(());
        }
        let mut layout = TableLayout::default();
        let cause = if swap {
            HistoryCut::Refreshed
        } else {
            HistoryCut::Renamed
        };
        layout.cut(changed_at, cause, Some(highest_row));
        self.stage_table_layout(new_name, &layout, batch)?;
        self.stage_table_shape_record(
            new_name,
            &TableShapeChange {
                changed_at,
                kind: if swap {
                    TableShapeChangeKind::Refreshed
                } else {
                    TableShapeChangeKind::Renamed
                },
                renamed_through_row: Some(highest_row),
            },
            batch,
        )
    }

    /// Spec R5.5: `table_name`'s layout record as main's store holds it (`None` for
    /// none), past the cache.
    pub(crate) fn durable_table_layout(&self, table_name: &str) -> Result<Option<super::table_layout::TableLayout>> {
        match self.storage.get(&super::table_layout::TableLayout::key(table_name))? {
            Some(bytes) => super::table_layout::TableLayout::decode(table_name, &bytes).map(Some),
            None => Ok(None),
        }
    }

    /// Spec R5.5: stage `layout` as `table_name`'s layout record, sealed as every
    /// `meta:` value is. Published by the schema change that rides with it (the
    /// loaded records are forgotten with the missing values).
    pub(crate) fn stage_table_layout(
        &self,
        table_name: &str,
        layout: &super::table_layout::TableLayout,
        batch: &mut rocksdb::WriteBatch,
    ) -> Result<()> {
        let value = layout.encode()?;
        let key_manager = self.storage.key_manager_arc();
        batch.put(
            super::table_layout::TableLayout::key(table_name),
            super::tde::seal(key_manager.as_deref(), &value)?.as_ref(),
        );
        Ok(())
    }

    /// A materialized view's rows were replaced in place: a `REFRESH` that dropped and
    /// recreated its data table `data_table`, which took the last record with it.
    pub(crate) fn record_materialized_view_refresh(&self, data_table: &str) -> Result<()> {
        let mut batch = rocksdb::WriteBatch::default();
        let changed_at = self.storage.next_timestamp();
        self.stage_table_shape_record(
            data_table,
            &TableShapeChange {
                changed_at,
                kind: TableShapeChangeKind::Refreshed,
                renamed_through_row: None,
            },
            &mut batch,
        )?;
        // Spec R5.5: and `AS OF` before it, which would read the new rows' history
        // only (the view empty), is refused.
        let mut layout = super::table_layout::TableLayout::default();
        layout.cut(changed_at, super::table_layout::HistoryCut::Refreshed, None);
        self.stage_table_layout(data_table, &layout, &mut batch)?;
        // With its own `snapshot:` record, as a rename's: a time after a refresh that
        // inserted nothing reads at it, not at a snapshot before it (refused).
        let snapshot = if self.storage.time_travel_enabled() {
            Some(
                self.storage
                    .snapshot_manager()
                    .stage_rewrite_snapshot(&mut batch, changed_at)?,
            )
        } else {
            None
        };
        self.storage
            .write_batch_through_gate(batch)
            .map_err(|e| Error::storage(format!("Shape record write failed: {}", e)))?;
        self.storage.invalidate_missing_values(data_table);
        if let Some(snapshot) = snapshot {
            self.storage
                .snapshot_manager()
                .publish_rewrite_snapshot(data_table, snapshot);
        }
        Ok(())
    }

    /// Into the batch that changes `table_name`'s columns: the record of that. What
    /// the last rename said stays true.
    fn stage_table_shape_change(&self, table_name: &str, batch: &mut rocksdb::WriteBatch) -> Result<()> {
        self.stage_table_shape_change_at(table_name, self.storage.next_timestamp(), batch)
    }

    /// [`Self::stage_table_shape_change`] at `changed_at`. Spec R5.5: a statement that
    /// writes every row's new image with a version at one timestamp records the change
    /// at that timestamp, so its own versions are not older than the change it made.
    fn stage_table_shape_change_at(
        &self,
        table_name: &str,
        changed_at: u64,
        batch: &mut rocksdb::WriteBatch,
    ) -> Result<()> {
        if crate::sql::temp_tables::is_temp_key(table_name) {
            return Ok(());
        }
        let renamed_through_row = self
            .main_table_shape_change(table_name)?
            .and_then(|change| change.renamed_through_row);
        self.stage_table_shape_record(
            table_name,
            &TableShapeChange {
                changed_at,
                kind: TableShapeChangeKind::Columns,
                renamed_through_row,
            },
            batch,
        )
    }

    fn stage_table_shape_record(
        &self,
        table_name: &str,
        change: &TableShapeChange,
        batch: &mut rocksdb::WriteBatch,
    ) -> Result<()> {
        let value = bincode::serialize(change)
            .map_err(|e| Error::storage(format!("Failed to serialize a shape record: {}", e)))?;
        let key_manager = self.storage.key_manager_arc();
        batch.put(
            Self::table_shape_key(table_name),
            super::tde::seal(key_manager.as_deref(), &value)?.as_ref(),
        );
        Ok(())
    }

    /// `ALTER TABLE … RENAME COLUMN`'s catalog change as ONE write group (spec
    /// P1.1b): the table's renamed `schema` and every `meta:index:` definition
    /// of `table_name` that names column `old` — its `column_name` or a
    /// `UniqueColumns` entry — rewritten to `new`. Returns the rewritten index
    /// names. The live ART entries are repointed separately
    /// (`ArtIndexManager::rename_column_in_indexes`), as are the constraint
    /// records (`Self::rename_column_in_constraints`).
    ///
    /// The definitions used to keep the old name: `rebuild_all_indexes`
    /// re-registered the index over a column the schema no longer had (empty,
    /// so lookups on the renamed column full-scanned after every restart), and
    /// strict physical-image hydration refused the store outright ("index has
    /// invalid columns"), so no standby could be built from a primary that had
    /// renamed an indexed column. In one batch with the schema, a standby that
    /// applies the group — and any checkpoint cut around it — sees a catalog
    /// whose definitions name the columns its schema has.
    ///
    /// The definitions are read as DROP TABLE reads them
    /// ([`Self::table_index_definitions`]: decrypting, `table_name` matched with
    /// `==`); column names are matched case-insensitively, as the constraint
    /// and live-index renames match them. A definition that does not decode is
    /// left alone: nothing in it can be matched. The values are sealed with the
    /// one rule every writer of these keys uses (`tde::seal`, as
    /// `rename_table_inner` seals its batch). The column's missing value (spec
    /// R5.2) moves in the same group: it belongs to the column, whatever its name.
    pub fn rename_column_in_schema_and_index_definitions(
        &self,
        table_name: &str,
        schema: &Schema,
        old: &str,
        new: &str,
    ) -> Result<Vec<String>> {
        let mut ddl = super::DdlBatch::new(self.storage);
        let rewritten = self.stage_column_rename_in_schema(table_name, schema, old, new, &mut ddl)?;
        ddl.commit()
            .map_err(|e| Error::storage(format!("Rename column batch write failed: {}", e)))?
            .wait_replicated();
        Ok(rewritten)
    }

    /// Spec R5.3: [`Self::rename_column_in_schema_and_index_definitions`], staged
    /// into the statement's `ddl` batch, with the schema's publication queued after
    /// its write.
    pub(crate) fn stage_column_rename_in_schema<'d>(
        &self,
        table_name: &str,
        schema: &Schema,
        old: &str,
        new: &str,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<Vec<String>>
    where
        'a: 'd,
    {
        // sprinter 6bc4a4040eb7 (phase B3): MAIN's catalog only. Held until the write.
        let guard = self
            .storage
            .main_catalog_write(&[table_name], "ALTER TABLE … RENAME COLUMN")?;
        ddl.hold_until_published(guard);
        if !self.main_table_exists(table_name)? {
            return Err(Error::query_execution(format!("Table '{}' does not exist", table_name)));
        }
        let value =
            bincode::serialize(schema).map_err(|e| Error::storage(format!("Failed to serialize schema: {}", e)))?;
        ddl.put(Self::table_metadata_key(table_name), &value)?;
        let mut rewritten = Vec::new();
        for (index_name, mut definition) in self.table_index_definitions(table_name)? {
            if !Self::rename_index_definition_column(&mut definition, old, new) {
                continue;
            }
            let encoded = Self::encode_index_definition(&definition)?;
            ddl.put(Self::index_metadata_key(&index_name), &encoded)?;
            rewritten.push(index_name);
        }
        ddl.log(super::WalOperation::AlterTableSchema {
            table: table_name.to_string(),
            schema: value,
        });
        let old_missing_key = Self::attmissing_key(table_name, old);
        let old_missing = self
            .storage
            .db
            .get(&old_missing_key)
            .map_err(|e| Error::storage(format!("Failed to read a column's missing value: {}", e)))?;
        if let Some(raw) = old_missing {
            // Verbatim: the stored form of a value is a property of its key's
            // family, as the row moves of RENAME TABLE rely on.
            ddl.put_stored(Self::attmissing_key(table_name, new), &raw);
            ddl.delete(&old_missing_key);
            let plain = self.storage.decode_stored_ref(&old_missing_key, &raw)?.into_owned();
            ddl.log(super::WalOperation::SetColumnMissing {
                table: table_name.to_string(),
                column: new.to_string(),
                value: Some(plain),
            });
            ddl.log(super::WalOperation::SetColumnMissing {
                table: table_name.to_string(),
                column: old.to_string(),
                value: None,
            });
        }
        // Sprinter 6bc4a4040eb7 (B4): the table's shape changes, in the same group.
        self.stage_table_shape_change(table_name, ddl.batch_mut())?;
        // Spec R5.3 (review F8): the column's dictionary, columnar side data and
        // `meta:col_storage:` record, keyed by its name, in the same group; their
        // caches follow before the schema is published. This takes the zone-stats
        // lock until the write, so it is the last thing this function stages (the
        // statement's constraint records, read and staged after it, take no lock).
        self.stage_column_side_storage_move(table_name, table_name, Some((old, new)), ddl)?;
        let table = table_name.to_string();
        let published = schema.clone();
        ddl.on_commit_engine(move |storage| Catalog::new(storage).publish_schema_change(&table, &published));
        Ok(rewritten)
    }

    /// `meta:attmissing:{table}:{column}` (spec R5.2): what a row older than the
    /// column reads for it. See `storage::row_shape`.
    pub(crate) fn attmissing_key(table_name: &str, column: &str) -> Vec<u8> {
        format!("meta:attmissing:{}:{}", table_name, column).into_bytes()
    }

    /// The prefix of every missing value of `table_name`.
    pub(crate) fn attmissing_prefix(table_name: &str) -> String {
        format!("meta:attmissing:{}:", table_name)
    }

    /// `table_name`'s schema as main's store holds it, past every cache.
    pub(crate) fn durable_main_schema(&self, table_name: &str) -> Result<Option<Schema>> {
        match self.storage.get(&Self::table_metadata_key(table_name))? {
            Some(data) => bincode::deserialize(&data)
                .map(Some)
                .map_err(|e| Error::storage(format!("Failed to deserialize schema: {}", e))),
            None => Ok(None),
        }
    }

    /// `ALTER TABLE … ADD COLUMN`'s change on MAIN, and MERGE BRANCH's when it
    /// carries one, as ONE write group (spec R5.2): `schema` (the old columns,
    /// `old_width` of them, then `columns`), each column's missing value and, for
    /// a volatile default, every row rewritten — through `write_ddl_batch`, with
    /// its logical-WAL entries in the group. A stable default rewrites no row, at
    /// any table size; a reader sees the statement before or after, and a crash
    /// leaves one or the other. Returns the rows rewritten.
    ///
    /// Everything that can refuse does so before anything is written: a NOT NULL
    /// column with no value on a table with rows (23502, unless
    /// `refuse_not_null_over_rows` is false: a merge has judged that against what
    /// main will hold, and the rows that would have refused it are on their way
    /// out), a volatile rewrite above `[storage] max_atomic_rewrite_bytes` (54000),
    /// a default that does not evaluate. A column whose fill is NULL has no key:
    /// NULL is what a row older than a column with no key reads.
    pub(crate) fn add_columns(
        &self,
        table_name: &str,
        schema: &Schema,
        old_width: usize,
        columns: &[(&str, &crate::DataType, bool, &super::row_shape::ColumnFill)],
        refuse_not_null_over_rows: bool,
    ) -> Result<u64> {
        use super::row_shape::ColumnFill;
        let _ddl = self.storage.main_catalog_write(&[table_name], "ALTER TABLE")?;
        if !self.main_table_exists(table_name)? {
            return Err(Error::query_execution(format!("Table '{}' does not exist", table_name)));
        }
        if refuse_not_null_over_rows {
            for (column, _, not_null, fill) in columns {
                if *not_null
                    && matches!(fill, ColumnFill::Constant(crate::Value::Null))
                    && self.storage.table_has_rows(table_name)?
                {
                    return Err(Error::add_column_null_on_existing_rows(table_name, column));
                }
            }
        }

        let mut batch = rocksdb::WriteBatch::default();
        let rewrites = columns
            .iter()
            .any(|(_, _, _, fill)| matches!(fill, ColumnFill::PerRow(_)));
        let (rewritten, rewrite_snapshot, frozen_copy_bytes) = if rewrites {
            let staged = self.storage.stage_added_column_rows(
                table_name,
                old_width,
                columns,
                self.storage.config().storage.max_atomic_rewrite_bytes,
                &mut batch,
            )?;
            (staged.rows, staged.snapshot, staged.frozen_copy_bytes)
        } else {
            (0, None, 0)
        };

        let value =
            bincode::serialize(schema).map_err(|e| Error::storage(format!("Failed to serialize schema: {}", e)))?;
        let key_manager = self.storage.key_manager_arc();
        batch.put(
            Self::table_metadata_key(table_name),
            super::tde::seal(key_manager.as_deref(), &value)?.as_ref(),
        );
        let mut operations = vec![super::WalOperation::AlterTableSchema {
            table: table_name.to_string(),
            schema: value,
        }];
        for (column, _, _, fill) in columns {
            let ColumnFill::Constant(missing) = fill else {
                continue;
            };
            if matches!(missing, crate::Value::Null) {
                continue;
            }
            let bytes = bincode::serialize(missing)
                .map_err(|e| Error::storage(format!("Failed to serialize a missing value: {}", e)))?;
            batch.put(
                Self::attmissing_key(table_name, column),
                super::tde::seal(key_manager.as_deref(), &bytes)?.as_ref(),
            );
            operations.push(super::WalOperation::SetColumnMissing {
                table: table_name.to_string(),
                column: (*column).to_string(),
                value: Some(bytes),
            });
        }
        let measured = (batch.size_in_bytes() as u64).saturating_add(frozen_copy_bytes);
        let max_bytes = self.storage.config().storage.max_atomic_rewrite_bytes;
        if rewrites && measured > max_bytes {
            return Err(Error::atomic_rewrite_too_large(table_name, measured, max_bytes));
        }
        // Spec R5.6: the table's layout change ends after the publication below.
        let publication = super::layout_epochs::PublicationScope::enter();
        let written = self
            .storage
            .write_ddl_batch_ops(operations, batch)
            .map_err(|e| Error::storage(format!("ADD COLUMN batch write failed: {}", e)))?;
        if let Some(snapshot) = rewrite_snapshot {
            self.storage
                .snapshot_manager()
                .publish_rewrite_snapshot(table_name, snapshot);
        }
        super::engine::exit_after_ddl_write("add_column", table_name);
        self.publish_schema_change(table_name, schema);
        // After the bump: a fill that read the old bytes was stamped with the old
        // generation and is refused, so this sweep cannot be undone.
        self.storage.row_cache().invalidate_table(table_name);
        drop(publication);
        written.wait_replicated();
        Ok(rewritten)
    }

    /// Spec R5.5: an `ALTER TABLE` statement's change of main's table catalog, staged
    /// into its one `ddl` batch: the schema it leaves, the missing values it changed
    /// (a dropped column's goes, a renamed column's moves, an added column's stable
    /// default is written), every `meta:index:` definition its renames name (applied
    /// in order), the table's shape record (`TableShapeChange`) when a clause dropped
    /// or renamed a column, and its layout record (`storage::table_layout`) with one
    /// step per `DROP COLUMN` at the statement's timestamp; each with its logical-WAL
    /// entry. The schema's publication is queued after the write (callers queue
    /// what reads the new schema after this). The constraint, identity and columnar
    /// records are the caller's to stage (`stage_table_constraints`,
    /// `stage_identity_columns`).
    pub(crate) fn stage_altered_table<'d>(
        &self,
        change: &super::alter_batch::AlteredTable,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        let table = change.table.as_str();
        if !self.main_table_exists(table)? {
            return Err(Error::query_execution(format!("Table '{}' does not exist", table)));
        }
        if !ddl.is_journalled() && change.at > 0 {
            ddl.set_commit_timestamp(change.at);
        }
        // A statement of constraint clauses alone leaves the schema as it was: no
        // record, no entry, nothing for a standby to re-derive.
        let schema_changed = change.schema != change.base;
        if schema_changed {
            let value = bincode::serialize(&change.schema)
                .map_err(|e| Error::storage(format!("Failed to serialize schema: {}", e)))?;
            ddl.put(Self::table_metadata_key(table), &value)?;
            ddl.log(super::WalOperation::AlterTableSchema {
                table: table.to_string(),
                schema: value,
            });
        }

        // The missing values, in name order so the log is the same every time.
        let mut gone: Vec<&String> = change
            .base_missing
            .keys()
            .filter(|column| !change.missing.contains_key(*column))
            .collect();
        gone.sort();
        for column in gone {
            ddl.delete(Self::attmissing_key(table, column));
            ddl.log(super::WalOperation::SetColumnMissing {
                table: table.to_string(),
                column: column.clone(),
                value: None,
            });
        }
        let mut written: Vec<(&String, &crate::Value)> = change
            .missing
            .iter()
            .filter(|(column, value)| change.base_missing.get(*column) != Some(*value))
            .collect();
        written.sort_by(|a, b| a.0.cmp(b.0));
        for (column, missing) in written {
            let bytes = bincode::serialize(missing)
                .map_err(|e| Error::storage(format!("Failed to serialize a missing value: {}", e)))?;
            ddl.put(Self::attmissing_key(table, column), &bytes)?;
            ddl.log(super::WalOperation::SetColumnMissing {
                table: table.to_string(),
                column: column.clone(),
                value: Some(bytes),
            });
        }

        // The index definitions that name a renamed column (spec P1.1b: a definition
        // left on the old name registered its index over a column that no longer
        // exists at the next open).
        if !change.column_renames.is_empty() {
            for (index_name, mut definition) in self.table_index_definitions(table)? {
                let mut renamed = false;
                for (old, new) in &change.column_renames {
                    renamed |= Self::rename_index_definition_column(&mut definition, old, new);
                }
                if renamed {
                    let encoded = Self::encode_index_definition(&definition)?;
                    ddl.put(Self::index_metadata_key(&index_name), &encoded)?;
                }
            }
        }

        // Sprinter 6bc4a4040eb7 (B4): a version written before this is read by position
        // under another definition: what a branch anchored before it is refused for.
        if change.shape_changed {
            let t_shape = table.to_string();
            ddl.at_commit(move |engine, ts, batch| {
                Catalog::new(engine).stage_table_shape_change_at(&t_shape, ts, batch)
            })?;
        }
        // And what main's own reads of such a version take it through, or are refused
        // at. Written for every change of the shape, a rename of a column too (no step:
        // positions stay): a table that has one is read by it, by `AS OF` and by a
        // branch's anchor alike, and one with only a shape record (an earlier build's)
        // by the shape record's rule.
        if change.shape_changed || !change.drops.is_empty() || change.cut.is_some() {
            let t_layout = table.to_string();
            let drops = change.drops.clone();
            let cut = change.cut;
            ddl.at_commit(move |engine, ts, batch| {
                let cat = Catalog::new(engine);
                let mut layout = cat.durable_table_layout(&t_layout)?.unwrap_or_default();
                for (width, position) in &drops {
                    layout.dropped_column(ts, *width, *position)?;
                }
                if let Some(cause) = cut {
                    layout.cut(ts, cause, None);
                }
                cat.stage_table_layout(&t_layout, &layout, batch)
            })?;
        }

        if schema_changed || change.missing != change.base_missing || !change.drops.is_empty() || change.cut.is_some() {
            let name = table.to_string();
            let published = change.schema.clone();
            ddl.on_commit_engine(move |storage| Catalog::new(storage).publish_schema_change(&name, &published));
        }
        Ok(())
    }

    /// Identify this group's application from a unique shape stamp or a changed
    /// dependent metadata record. Reading an unchanged final schema is NOT proof.
    /// The caller holds all affected catalog locks through this reconciliation.
    pub(crate) fn stage_alter_application_witness<'d>(
        &self,
        change: &super::alter_batch::AlteredTable,
        constraints: Option<&crate::sql::TableConstraints>,
        identity: Option<&Vec<String>>,
        rewritten_row: Option<(Vec<u8>, Vec<u8>)>,
        other_tables: Vec<String>,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        let mut candidates = Vec::new();
        if change.shape_changed && !crate::sql::temp_tables::is_temp_key(&change.table) {
            let before = self.main_table_shape_change(&change.table)?;
            let after = TableShapeChange {
                changed_at: change.at,
                kind: TableShapeChangeKind::Columns,
                renamed_through_row: before.and_then(|shape| shape.renamed_through_row),
            };
            candidates.push((
                Self::table_shape_key(&change.table),
                bincode::serialize(&after).map(Some),
            ));
        }
        candidates.push((
            Self::table_metadata_key(&change.table),
            bincode::serialize(&change.schema).map(Some),
        ));
        if let Some(constraints) = constraints {
            candidates.push((
                Self::table_constraints_key(&change.table),
                bincode::serialize(constraints).map(Some),
            ));
        }
        if let Some(identity) = identity {
            candidates.push((
                Self::identity_key(&change.table),
                if identity.is_empty() {
                    Ok(None)
                } else {
                    bincode::serialize(identity).map(Some)
                },
            ));
        }
        if let Some((key, after)) = rewritten_row {
            candidates.push((key, Ok(Some(after))));
        }
        for (key, after) in candidates {
            let after = after.map_err(|error| Error::storage(format!("Cannot encode ALTER witness: {error}")))?;
            let before = self.storage.get(&key)?;
            if before == after {
                continue;
            }
            let storage: &'a StorageEngine = self.storage;
            let table = change.table.clone();
            ddl.on_write_error(move || {
                let observed = storage.get(&key);
                match observed {
                    Ok(value) if value == after => Ok(true),
                    Ok(value) if value == before => Ok(false),
                    outcome => {
                        let reason = match outcome {
                            Ok(_) => "ALTER witness is neither its BEFORE nor AFTER value".to_string(),
                            Err(error) => format!("Cannot read ALTER witness: {error}"),
                        };
                        // Never publish an authoritative partial tree or allow a
                        // duplicate-accepting write after unreadable metadata.
                        for target in std::iter::once(&table).chain(other_tables.iter()) {
                            storage.layout_epochs().quarantine(target);
                            storage.write_gate().quarantine_table(target, &reason);
                            if let Err(error) = storage.art_indexes().drop_table_indexes(target) {
                                tracing::error!("Cannot retire unresolved ALTER indexes of {target}: {error}");
                            }
                            storage.vector_indexes().retire_table_indexes(target, &reason);
                            storage.invalidate_schema_cache(target);
                            storage.invalidate_missing_values(target);
                            storage.invalidate_table_constraints_cache(target);
                            storage.forget_table_dictionaries(target);
                            storage.row_cache().invalidate_table(target);
                        }
                        Err(Error::storage(reason))
                    }
                }
            });
            return Ok(());
        }
        // All dependent records are identical to BEFORE: a net no-op has no
        // changed durable state whose derived publication needs retaining.
        Ok(())
    }

    /// WAL replay: `meta:attmissing:{table}:{column}` as the logged group left it.
    /// A table the log has already dropped again gets no orphan.
    pub(crate) fn replay_column_missing(&self, table_name: &str, column: &str, value: Option<&[u8]>) -> Result<()> {
        if !self.main_table_exists(table_name)? {
            return Ok(());
        }
        let key = Self::attmissing_key(table_name, column);
        match value {
            Some(value) => self.storage.put(&key, value)?,
            None => self.storage.delete(&key)?,
        }
        self.storage.bump_schema_generation();
        self.storage.invalidate_missing_values(table_name);
        Ok(())
    }

    /// Point every column reference of one index definition — the indexed
    /// `column_name` and the full key of a multi-column `CREATE UNIQUE INDEX`
    /// (`IndexOption::UniqueColumns`) — from `old` to `new`. `true` when one
    /// changed.
    fn rename_index_definition_column(definition: &mut PersistedIndexDefinition, old: &str, new: &str) -> bool {
        let mut changed = definition.column_name.eq_ignore_ascii_case(old);
        if changed {
            definition.column_name = new.to_string();
        }
        for option in &mut definition.options {
            if let crate::sql::logical_plan::IndexOption::UniqueColumns(columns) = option {
                for column in columns.iter_mut() {
                    if column.eq_ignore_ascii_case(old) {
                        *column = new.to_string();
                        changed = true;
                    }
                }
            }
        }
        changed
    }

    /// Legacy standalone schema-history publisher, with no current internal
    /// caller. Normal schema replacements stage their operation and catalog
    /// writes in DdlBatch, then call publish_schema_change after commit.
    fn publish_table_schema(&self, table_name: &str, schema: &Schema, value: &[u8]) {
        // This legacy helper emits explicit history only. It must not be
        // reintroduced as a detached append around an internal catalog write.
        if let Err(e) = self.storage.log_alter_table_schema(table_name, value) {
            tracing::warn!("Failed to log schema change for '{}' to WAL: {}", table_name, e);
        }
        self.publish_schema_change(table_name, schema);
    }

    /// What every schema replacement does once its record is durable: the schema
    /// generation, (spec R5.2) the table's loaded missing values, whose positions
    /// follow the schema, and the schema cache.
    fn publish_schema_change(&self, table_name: &str, schema: &Schema) {
        // Spec R5.2: before the bump and again after it, so a load that read the
        // old values and got its answer in before the bump is removed too
        // (`storage::row_shape`), and before the new schema is in reach.
        self.storage.invalidate_missing_values(table_name);
        // W2.5 (via the W1.3 primitive): every ALTER variant funnels through
        // here, and a schema-shape change makes the per-table committed-write
        // watermarks untrustworthy — an open-snapshot reader taking the
        // watermark fast path would project the NEW catalog over OLD-shape
        // tuples ("Column index N out of bounds"). bump_schema_generation
        // clears the watermarks (and the existence cache, harmlessly — the
        // name's kind is unchanged), forcing default-closed snapshot reads
        // until the next tracked commit. Caught by
        // w2_5_watermark_read_tests::alter_add_column_reads_the_missing_value_on_an_open_snapshot.
        self.storage.bump_schema_generation();
        self.storage.invalidate_missing_values(table_name);

        // Update in-memory schema cache, after the bump (R5 decision 11): a reader's
        // fill from the old record either ran before this and is replaced, or finds
        // the generation moved and is refused.
        self.storage.cache_schema(table_name, schema.clone());
    }

    /// Drop a table
    pub fn drop_table(&self, table_name: &str) -> Result<()> {
        self.drop_table_taking_partition_children(table_name).map(drop)
    }

    /// [`Self::drop_table`], handing back the Stage-0 `PARTITION OF` children
    /// that were registered under `table_name`. The drop deletes that registry
    /// record, so the caller's cascade (`ddl::drop_table_and_partition_children`)
    /// has nowhere else to find them.
    ///
    /// # One write group (spec P1.1b)
    ///
    /// Every durable key the table owns goes in ONE `WriteBatch`: the schema,
    /// the rows, the columnar sidecars and every per-table catalog record
    /// ([`Self::stage_table_records_drop`] lists them, with the writer each
    /// undoes). They used to take five writes or more, and some were never
    /// deleted at all: `table_constraints:{t}`, `statistics:table:{t}`, the
    /// dictionaries, `meta:col_storage:` and the table's grants outlived every
    /// DROP, and `meta:identity:` and the partition registry were cleaned by
    /// the SQL arm alone, not by WAL replay or the MV and temp-table drops that
    /// reach this funnel directly. An orphan is not just a leak. Strict
    /// physical-image hydration refuses a constraint record whose table is
    /// gone, so no standby could be built from a primary that had ever dropped
    /// a table with a PRIMARY KEY; and a later table of the same name inherited
    /// it (`execute_create_table_plan` merged the dead constraint set into the
    /// new one — see the orphan check in [`Self::create_table`]). One group is
    /// also exactly what a physical standby applies: at no batch boundary does
    /// it, or a checkpoint cut there, hold a catalog naming a dropped table.
    ///
    /// Order: everything is READ first (index definitions, trigger and
    /// partition records, the row keys), so a failed read refuses the drop
    /// before anything changed; then the logical-WAL `DropTable`, the
    /// in-memory teardown and the one write; then the caches.
    pub fn drop_table_taking_partition_children(&self, table_name: &str) -> Result<Vec<String>> {
        let mut ddl = super::DdlBatch::new(self.storage);
        let children = self.stage_drop_table(table_name, &[], &mut ddl)?;
        self.stage_dropped_tables_sidecar_purge(&[table_name.to_string()], &mut ddl);
        // Spec R1 §4: the standbys' acknowledgement last, after every in-memory
        // step the batch published.
        ddl.commit()
            .map_err(|e| Error::storage(format!("DROP TABLE '{}': batch delete failed: {}", table_name, e)))?
            .wait_replicated();
        // Sprinter 6bc4a4040eb7 (B4 fix pass): the history, after every other step of
        // the drop (its side records went in its own batch), so a crash in it stops
        // nothing else.
        self.finish_history_purge(table_name);
        Ok(children)
    }

    /// Spec R5.3: everything [`Self::drop_table_taking_partition_children`] makes
    /// durable for `table_name`, staged into the statement's `ddl` batch, so a
    /// `DROP TABLE` and the partition children it cascades to are ONE write group
    /// (`ddl::drop_table_and_partition_children`), with the in-memory teardown
    /// queued after the write. `dropping` names the tables already staged for the
    /// drop in this batch: a child whose parent is one of them does not rewrite the
    /// parent's child list, which the parent's drop deletes. The caller stages the
    /// columnar sidecars of every dropped table last
    /// ([`Self::stage_dropped_tables_sidecar_purge`]) and finishes each table's
    /// history purge after the write ([`Self::finish_dropped_table_history`]).
    pub(crate) fn stage_drop_table<'d>(
        &self,
        table_name: &str,
        dropping: &[String],
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<Vec<String>>
    where
        'a: 'd,
    {
        let mut targets: Vec<(String, bool)> = dropping.iter().map(|name| (name.clone(), false)).collect();
        if !targets.iter().any(|(name, _)| name == table_name) {
            targets.push((table_name.to_string(), false));
        }
        self.stage_drop_table_dependencies(&targets, ddl)?;
        self.stage_drop_table_after_dependencies(table_name, dropping, ddl)
    }

    /// Resolve all requested and partition targets before the statement takes
    /// its first owner. Both the SQL guard and the native batch use this set.
    pub(crate) fn collect_main_drop_targets(&self, requested: &[(&str, bool, bool)]) -> Result<Vec<(String, bool)>> {
        let mut targets = Vec::new();
        for (name, if_exists, cascade) in requested {
            if !self.main_table_exists(name)? {
                if *if_exists {
                    continue;
                }
                return Err(Error::query_execution(format!("Table '{}' does not exist", name)));
            }
            if !targets.iter().any(|(seen, _): &(String, bool)| seen.as_str() == *name) {
                targets.push(((*name).to_string(), *cascade));
            }
        }
        let mut next = 0;
        while let Some((name, cascade)) = targets.get(next).cloned() {
            next += 1;
            for child in self.partition_children(&name)? {
                if self.main_table_exists(&child)? && !targets.iter().any(|(seen, _)| seen == &child) {
                    targets.push((child, cascade));
                }
            }
            // The partitions that mirror one go with it, in the same `DdlBatch`.
            for mirror in super::partition_catalog::mirrors_of(self.storage, &name)? {
                if self.main_table_exists(&mirror)? && !targets.iter().any(|(seen, _)| *seen == mirror) {
                    targets.push((mirror, cascade));
                }
            }
        }
        // A table goes before the one it is partitioned by reference to or referenced
        // as a COMMUNITY edge table, or with it: not even CASCADE leaves it behind.
        for (name, _) in &targets {
            if let Some(parent) = super::partition_catalog::parent_of(self.storage, name)? {
                if !targets.iter().any(|(seen, _)| *seen == parent)
                    && !crate::partition_exec::InternalPartition::is_active()
                {
                    if let Some(pt) = super::partition_catalog::partitioned_table(self.storage, &parent)? {
                        if pt.key.strategy == crate::sql::partition::PartitionStrategy::Community {
                            return Err(crate::sql::partition::unsupported(format!(
                                "dropping community partition \"{name}\" directly \
                                 (drop \"{parent}\" or shrink via REBALANCE PARTITIONS)"
                            )));
                        }
                        if pt.moves_rows_itself()
                            && pt
                                .partitions
                                .iter()
                                .all(|p| targets.iter().any(|(seen, _)| *seen == p.name))
                        {
                            return Err(crate::sql::partition::wrong_object(format!(
                                "cannot drop the last partition of \"{}\"",
                                crate::partition_exec::display_name(&parent)
                            )));
                        }
                    }
                }
            }
            for child in super::partition_catalog::reference_children(self.storage, name)? {
                if !targets.iter().any(|(seen, _)| *seen == child) && self.main_table_exists(&child)? {
                    return Err(Error::query_execution(format!(
                        "table \"{name}\" cannot be dropped because some objects depend on it: table \"{child}\" is \
                         partitioned by reference to it; drop that table first"
                    )));
                }
            }
            for user in super::partition_catalog::community_edge_users(self.storage, name)? {
                if !targets.iter().any(|(seen, _)| *seen == user) && self.main_table_exists(&user)? {
                    return Err(Error::query_execution(format!(
                        "table \"{name}\" cannot be dropped because some objects depend on it: table \"{user}\" uses \
                         it for PARTITION BY COMMUNITY; drop that table first"
                    )));
                }
            }
        }
        Ok(targets)
    }

    pub(crate) fn main_drop_table_owners(&self, targets: &[(String, bool)]) -> Result<Vec<String>> {
        self.drop_table_dependency_locks(targets).map(|(tables, _)| tables)
    }

    /// A constraint-changing statement retains existing FK parents as well
    /// as any new parent named by its plan. Resolve these before its first
    /// exclusive guard; a late expansion is refused by the staging funnel.
    pub(crate) fn main_constraint_result_owners(&self, tables: Vec<String>) -> Result<Vec<String>> {
        let mut owners = tables.clone();
        for table in tables {
            if let Some(bytes) = self.storage.get(&Self::table_constraints_key(&table))? {
                let constraints: crate::sql::TableConstraints = bincode::deserialize(&bytes)
                    .map_err(|error| Error::storage(format!("Constraint owners of '{}': {}", table, error)))?;
                owners.extend(constraints.foreign_keys.into_iter().map(|fk| fk.references_table));
            }
        }
        owners.sort_unstable();
        owners.dedup();
        Ok(owners)
    }

    /// The guard precedes its statement scope in the returned tuple, so
    /// ownership is released before that scope restores TLS or waits for ACKs.
    fn main_constraint_owner_guard(
        &self,
        mut owners: Vec<String>,
    ) -> Result<(
        super::branch_catalog::MainDdlGuard,
        super::table_locks::StatementLockScope<'a>,
    )> {
        owners.sort_unstable();
        owners.dedup();
        let locks: &'a super::table_locks::TableLocks = self.storage.table_locks().as_ref();
        let scope = locks.statement_scope();
        for table in &owners {
            self.storage.check_table_available(table)?;
        }
        if locks.current_statement_holds_any()
            && owners
                .iter()
                .any(|table| !locks.current_statement_holds_exclusively(super::table_locks::MAIN_LEVEL, table))
        {
            return Err(super::layout_epochs::layout_changed(
                owners.first().map_or("constraints", String::as_str),
            ));
        }
        let names: Vec<&str> = owners.iter().map(String::as_str).collect();
        let guard = self.storage.main_catalog_write(&names, "ALTER TABLE constraints")?;
        Ok((guard, scope))
    }

    /// All known owners a table drop can change, including the surviving
    /// child's other FK parents required by the common metadata writer.
    fn drop_table_dependency_locks(
        &self,
        targets: &[(String, bool)],
    ) -> Result<(Vec<String>, Vec<(String, crate::sql::TableConstraints)>)> {
        // Outcome-unknown metadata may be durable while its caches still hold
        // BEFORE. Dependency discovery must prove the actual stored graph.
        let mut records = Vec::new();
        let mut tables: Vec<String> = targets.iter().map(|(name, _)| name.clone()).collect();
        for (owner, constraints) in self.drop_dependency_records(targets)? {
            if constraints.foreign_keys.iter().any(|fk| fk.table_name != owner) {
                return Err(Error::storage(format!(
                    "DROP TABLE constraint graph '{}' has a different FK owner",
                    owner
                )));
            }
            if targets.iter().any(|(name, _)| name == &owner)
                || constraints
                    .foreign_keys
                    .iter()
                    .any(|fk| targets.iter().any(|(name, _)| name == &fk.references_table))
            {
                tables.push(owner.clone());
                tables.extend(constraints.foreign_keys.iter().map(|fk| fk.references_table.clone()));
            }
            records.push((owner, constraints));
        }
        // A partition's drop writes its parent's list of partitions back: the
        // parent is locked too, as a statement that adds a partition locks it.
        for (name, _) in targets {
            if let Some(bytes) = self.storage.get(&Self::partition_parent_key(name))? {
                if let Ok(parent) = bincode::deserialize::<String>(&bytes) {
                    tables.push(parent);
                }
            }
        }
        tables.sort_unstable();
        tables.dedup();
        for table in &tables {
            self.storage.check_table_available(table)?;
        }
        Ok((tables, records))
    }

    /// The stored constraint records a DROP of `targets` depends on: every record
    /// that names a foreign key (a child of a target, or a target's own edges to
    /// its parents) and the targets' own. Read from the store, never from a cache
    /// of records. Which tables name a foreign key is known without a walk once a
    /// walk has listed them and while the write gate could follow every write of
    /// a constraint record since (`StorageEngine::foreign_key_owners`): those
    /// records, and the targets', are then read by name. Otherwise every record
    /// is walked, and the list kept for the next statement. The walk steps over
    /// the deleted keys of every table dropped since the store last compacted,
    /// and its cost grows with the number of tables that have a key.
    fn drop_dependency_records(
        &self,
        targets: &[(String, bool)],
    ) -> Result<Vec<(String, crate::sql::TableConstraints)>> {
        let decode = |owner: &str, bytes: &[u8]| -> Result<crate::sql::TableConstraints> {
            bincode::deserialize(bytes)
                .map_err(|error| Error::storage(format!("DROP TABLE constraint graph '{}': {}", owner, error)))
        };
        if let Some(owners) = self.storage.foreign_key_owners() {
            let mut names: Vec<&str> = owners
                .iter()
                .map(String::as_str)
                .chain(targets.iter().map(|(name, _)| name.as_str()))
                .collect();
            names.sort_unstable();
            names.dedup();
            let mut records = Vec::new();
            for name in names {
                if let Some(bytes) = self.storage.get(&Self::table_constraints_key(name))? {
                    records.push((name.to_string(), decode(name, &bytes)?));
                }
            }
            return Ok(records);
        }
        let stamp = self.storage.write_gate().constraint_write_stamp();
        let mut records = Vec::new();
        for (owner, bytes) in self.storage.meta_blobs_with_prefix("table_constraints:")? {
            let constraints = decode(&owner, &bytes)?;
            records.push((owner, constraints));
        }
        if let Some(stamp) = stamp {
            let owners = records
                .iter()
                .filter(|(_, constraints)| !constraints.foreign_keys.is_empty())
                .map(|(owner, _)| owner.clone())
                .collect();
            self.storage.remember_foreign_key_owners(stamp, owners);
        }
        Ok(records)
    }

    /// RESTRICT checks and CASCADE's surviving-child FK removals belong to
    /// the same native group as every target. Discover, lock in sorted order,
    /// then re-read under ownership before replacing any child definition.
    pub(crate) fn stage_drop_table_dependencies<'d>(
        &self,
        targets: &[(String, bool)],
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        self.storage.refuse_main_catalog_write_on_branch("DROP TABLE")?;
        let (locked, discovered) = self.drop_table_dependency_locks(targets)?;
        let scope = self.storage.table_locks().statement_scope();
        // Embedded SQL acquired this full set at its first guard. If discovery
        // expanded meanwhile, do not add a smaller owner behind that subset.
        // Direct catalog callers with no held owner acquire the full set once.
        let locks = self.storage.table_locks();
        let held = locks.current_statement_holds_any();
        if held
            && locked
                .iter()
                .any(|name| !locks.current_statement_holds_exclusively(super::table_locks::MAIN_LEVEL, name))
        {
            let table = targets.first().map_or("DROP TABLE", |(name, _)| name.as_str());
            return Err(super::layout_epochs::layout_changed(table));
        }
        ddl.hold_until_published(scope);
        let names: Vec<&str> = locked.iter().map(String::as_str).collect();
        let guard = self.storage.main_catalog_write(&names, "DROP TABLE")?;
        ddl.hold_until_published(guard);
        // Under ownership. When the statement already held every table the
        // discovery above named, that discovery was made under ownership: no
        // foreign key to or from those tables can change while they are held (a
        // constraint change locks its table and every parent it names), so it
        // is the re-read. A caller that held nothing re-reads now that it does.
        let records = if held {
            discovered
        } else {
            let (current, records) = self.drop_table_dependency_locks(targets)?;
            if current.iter().any(|name| locked.binary_search(name).is_err()) {
                let table = targets.first().map_or("DROP TABLE", |(name, _)| name.as_str());
                return Err(super::layout_epochs::layout_changed(table));
            }
            records
        };
        let mut updates = Vec::new();
        for (child, mut constraints) in records {
            if targets.iter().any(|(name, _)| name == &child) {
                continue;
            }
            let mut removed = false;
            for fk in &constraints.foreign_keys {
                if let Some((table, cascade)) = targets.iter().find(|(name, _)| name == &fk.references_table) {
                    if !cascade {
                        return Err(Error::table_drop_has_dependents(table, &fk.name, &child));
                    }
                    removed = true;
                }
            }
            if removed {
                let retired: Vec<_> = constraints
                    .foreign_keys
                    .iter()
                    .filter(|fk| targets.iter().any(|(name, _)| name == &fk.references_table))
                    .cloned()
                    .collect();
                constraints
                    .foreign_keys
                    .retain(|fk| !targets.iter().any(|(name, _)| name == &fk.references_table));
                updates.push((child, constraints, retired));
            }
        }
        // All dependency refusals precede even buffered mutation. AddConstraint
        // precedes DropTable in the logical stream too; physical publication
        // sees the complete constraint set and drop in this one native group.
        for (child, constraints, retired) in updates {
            self.stage_table_constraints(&child, &constraints, ddl)?;
            ddl.delete(super::index_snapshot::art_snapshot_marker_key(&child));
            let retired_uids: Vec<(crate::sql::ForeignKeyConstraint, Vec<u64>)> = retired
                .into_iter()
                .map(|fk| {
                    let uids = self
                        .storage
                        .art_indexes()
                        .fk_index_uids_for_constraint(&fk.table_name, &fk);
                    (fk, uids)
                })
                .collect();
            ddl.on_commit_engine(move |storage| {
                for (fk, uids) in retired_uids {
                    if uids.is_empty() {
                        storage.art_indexes().retire_fk_index_ram_only(&fk);
                    } else {
                        for uid in uids {
                            storage.art_indexes().retire_fk_index_by_uid(uid);
                        }
                    }
                }
            });
        }
        Ok(())
    }

    /// The common dependency preflight already owns and validated the whole
    /// drop set. Keep the existing table-record/derived-state settlement here.
    pub(crate) fn stage_drop_table_after_dependencies<'d>(
        &self,
        table_name: &str,
        dropping: &[String],
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<Vec<String>>
    where
        'a: 'd,
    {
        // sprinter 6bc4a4040eb7 (phase B3): MAIN's catalog only. `DROP TABLE`
        // on a branch writes a tombstone in the branch's catalog overlay
        // (`branch_schema.rs`) and never reaches here; this used to drop MAIN's
        // table and purge main's rows from a branch session (item 1). Held until
        // the batch is written.
        let guard = self.storage.main_catalog_write(&[table_name], "DROP TABLE")?;
        ddl.hold_until_published(guard);
        if !self.main_table_exists(table_name)? {
            return Err(Error::query_execution(format!("Table '{}' does not exist", table_name)));
        }
        if !crate::sql::temp_tables::is_temp_key(table_name) {
            self.storage
                .materialize_mvcc_branches_up_to(u64::MAX, Some(table_name))?;
        }

        // #90: a dropped table's user-created INDEXES die with it — the live ART
        // or HNSW structure, the durable vector artefacts (`vecsnap:` blob,
        // `vecsnapv:` marker, `hnsw_snapshots/*.hnsw.graph|.data`, persistent-HNSW
        // keyspace) AND the `meta:index:<name>` definition.
        //
        // Without the definition delete this is not merely a leak. The record is
        // what `rebuild_all_indexes` / `rebuild_vector_indexes` replay at every
        // open, so an orphan RESURRECTS: re-create a table under the dropped
        // name and the old index comes back attached to it — and, because the
        // batch deletes `counter:{table}`, the new table's row ids restart at 1
        // and COLLIDE with the dead graph's entries. The name also stays squatted.
        //
        // Best effort with a named warn!, identical posture and for the identical
        // reason as the ART teardown and the trigger teardown in
        // `stage_table_records_drop`: the table is going away, and turning a
        // successful DROP TABLE into an error because a cleanup scan failed is
        // worse than the leak.
        let definitions = match self.table_index_definitions(table_name) {
            Ok(definitions) => definitions,
            Err(e) => {
                tracing::warn!("DROP TABLE '{}': failed to scan index definitions: {}", table_name, e);
                Vec::new()
            }
        };
        for (index_name, definition) in &definitions {
            ddl.retire_index(index_name);
            Self::stage_persistent_index_retirement(index_name, definition, ddl)?;
            ddl.delete(Self::index_metadata_key(index_name));
        }
        if ddl.is_journalled() {
            let art_table = super::ddl_journal::registered_art_table(table_name);
            for (idx_name, _, _) in self.storage.art_indexes().list_registered_table_indexes(&art_table) {
                ddl.retire_index(&idx_name);
            }
        }
        // The sequences its columns own go with it.
        if let Ok(schema) = self.numbered_main_schema(table_name) {
            for sequence in crate::serial_columns::sequences_dropped_with(self, table_name, &schema, dropping)? {
                Self::stage_column_sequence_drop(&sequence, ddl);
            }
        }
        let children = self.stage_table_records_drop(table_name, dropping, ddl.batch_mut())?;

        // Delete all data rows: a seek to the table's key range, O(rows in the
        // table), every key into the same batch.
        //
        // An implementation that deleted rows one at a time via
        // `self.storage.delete()` appended a WAL `Delete` entry per row — and
        // the WAL append issues a synchronous `fdatasync`. So DROP TABLE cost
        // one fsync PER ROW. The drop is WAL-logged as a single DDL op (replayed
        // on recovery), so per-row WAL entries are redundant; one batched write
        // is O(1) fsyncs. A failed scan refuses the drop here, before anything
        // has changed.
        if ddl.is_journalled() {
            let high_water = self.storage.current_row_counter_high_water(table_name);
            ddl.set_row_mask(table_name, high_water);
            ddl.note_table_change(super::table_moves::TableChange::Dropped {
                table: table_name.to_string(),
            });
            let table_for_gen = table_name.to_string();
            ddl.at_commit(move |engine, _commit_ts, batch| {
                let cat = engine.catalog();
                cat.stage_prefix_delete_up_to_row(&table_for_gen, high_water, batch)?;
                cat.stage_history_purge_intent(&table_for_gen, batch)
            })?;
        } else {
            self.stage_prefix_delete(&format!("data:{}:", table_name), ddl.batch_mut())?;
            if !self.storage.in_wal_replay() {
                let _history = Self::history_purge_lock(table_name);
                if self.has_table_version_history(table_name)? {
                    self.stage_history_purge_intent(table_name, ddl.batch_mut())?;
                }
            }
        }

        ddl.log(super::WalOperation::DropTable {
            table: table_name.to_string(),
        });
        ddl.exit_after_write("drop", table_name);

        if !ddl.is_journalled() {
            self.storage.invalidate_schema_cache(table_name);
        }

        let is_journalled = ddl.is_journalled();
        let table = table_name.to_string();
        ddl.on_commit_engine(move |storage| {
            for (index_name, definition) in &definitions {
                if matches!(index_family(definition.index_type.as_deref()), Some(IndexFamily::Art)) {
                    continue;
                }
                if let Err(e) = teardown_index_structures(storage, index_name, definition.index_type.as_deref()) {
                    tracing::warn!(
                        "DROP TABLE '{}': index '{}' could not be torn down ({}); its catalog definition is \
                         removed",
                        table,
                        index_name,
                        e
                    );
                }
            }
            storage.art_indexes().retire_table_indexes_ram_only(&table);
            if !is_journalled {
                storage.deregister_dropped_table_triggers(&table);
            }
            if let Err(e) = storage.statistics_cache().invalidate(&table) {
                tracing::warn!("DROP TABLE '{}': failed to invalidate its statistics: {}", table, e);
            }
            storage.bump_schema_generation();
            storage.invalidate_missing_values(&table);
            storage.invalidate_schema_cache(&table);
            storage.invalidate_table_constraints_cache(&table);
            storage.forget_table_dictionaries(&table);
            storage.row_cache().invalidate_table(&table);
            storage.row_locks().invalidate_table(&table);
            storage.refresh_inherits_and_rules_flags();
            if storage.has_partitions() {
                storage.refresh_has_partitions();
            }
            if let Err(e) = super::partition_community::community_drop_orphans(storage) {
                tracing::warn!("DROP TABLE '{}': failed to drop orphan community maps: {}", table, e);
            }
        });
        Ok(children)
    }

    /// Spec R5.3: R3.3's purge of the columnar sidecars (col:/colz:/colzm:/colp:/
    /// colpm:) of every table a `DROP TABLE` statement drops, so a re-created table
    /// with the same name never reads stale batches, zone stats or live-row
    /// presence. Staged under the zone-stats write lock, which is held until the
    /// batch is written, as `ColumnarStore::purge_table_sidecars` does, so no
    /// columnar writer's read-modify-write interleaves with the scan. Taken once
    /// per statement, here, last before the commit (decision 9: the lock is
    /// process-global and is never held across the statement). Best effort, like
    /// the other sidecar scans: the rows and the catalog still go.
    pub(crate) fn stage_dropped_tables_sidecar_purge(&self, tables: &[String], ddl: &mut super::DdlBatch<'_>) {
        let stats = super::columnar::stats_write_lock();
        for table_name in tables {
            let staged = super::ColumnarStore::stage_table_sidecar_purge(&self.storage.db, table_name, ddl.batch_mut());
            if let Err(e) = staged {
                tracing::warn!(
                    "DROP TABLE '{}': failed to scan the columnar sidecars: {}",
                    table_name,
                    e
                );
            }
        }
        ddl.hold_until_written(stats);
    }

    /// Spec R5.3: after a `DROP TABLE` statement's batch is written, the version
    /// history of each table it dropped (see [`Self::finish_history_purge`]).
    pub(crate) fn finish_dropped_table_history(&self, tables: &[String]) {
        for table_name in tables {
            self.finish_history_purge(table_name);
        }
    }

    /// Stage into `batch` the delete of every per-table record and sidecar of
    /// `table_name` other than its rows and its `meta:index:` definitions —
    /// the families [`Self::drop_table_taking_partition_children`] used to
    /// leave behind or delete in writes of their own — and return the
    /// partition children the registry named (spec P1.1b). Each, with what
    /// writes it:
    ///
    /// * `meta:table:{t}` — the schema (`create_table`, `update_table_schema`);
    /// * `counter:{t}` — the row-id counter (`create_table`, `flush_row_counter`);
    /// * `compression:config:{t}`, `compression:stats:{t}` —
    ///   `set_compression_config` / `set_compression_stats`;
    /// * `table_constraints:{t}` — `save_table_constraints` (every CHECK,
    ///   FOREIGN KEY, UNIQUE and PRIMARY KEY record); never deleted before;
    /// * `statistics:table:{t}` — `set_table_statistics` (`ANALYZE`); never
    ///   deleted before;
    /// * `meta:identity:{t}` — `register_identity_columns`; was deleted only by
    ///   the SQL DROP arm (`ddl::drop_table_and_partition_children`);
    /// * `idxsnap:{t}`, `idxsnapv:{t}` — the R4.2 ART snapshot and its marker
    ///   (`index_snapshot::art_snapshot_key` / `art_snapshot_marker_key`);
    /// * `trigger:{t}:*`, `trigger_rowmut:{t}:*` — `save_trigger` /
    ///   `save_trigger_row_mutation` (was `delete_table_triggers`, its own writes);
    /// * `dict:{t}:*` — `DictionaryManager::save_dict`; never deleted before;
    /// * `meta:col_storage:{t}:*` — the `AlterColumnStorage` replay arm of
    ///   `StorageEngine::apply_wal_operation`; never deleted before;
    /// * `meta:attmissing:{t}:*` — [`Self::add_columns`] (spec R5.2);
    /// * `meta:acl:table:{t}:*` — `grant_privileges` (PostgreSQL drops a
    ///   relation's privileges with it); never deleted before;
    /// * `meta:partparent:{t}`, `meta:partchild:{t}`, and the parent's
    ///   `meta:partchild:` list rewritten without `t` —
    ///   `register_partition_child` (was `take_partition_children_on_drop`,
    ///   called by the SQL DROP arm alone).
    ///
    /// The prefix scans are best effort with a named warning, the posture the
    /// trigger cleanup always had: a failed cleanup scan must not turn a DROP
    /// into an error. A read of the partition registry that fails refuses the
    /// drop (nothing has changed yet); a record that does not decode is
    /// warned about, its own key still deleted, and nothing cascaded from it.
    fn stage_table_records_drop(
        &self,
        table_name: &str,
        dropping: &[String],
        batch: &mut rocksdb::WriteBatch,
    ) -> Result<Vec<String>> {
        batch.delete(Self::table_metadata_key(table_name));
        // 5.0: the table's owner, row-security switches and policies go with
        // it (read before its id is deleted just below).
        crate::rls::store::stage_table_drop(self.storage, table_name, batch);
        // sprinter 6bc4a4040eb7 (B3 fix pass): a later CREATE of the name is
        // another table, with another id.
        if let Ok(Some(inc_id)) = self.main_table_incarnation(table_name) {
            if let Ok(epochs) = super::rename_lineage::load_lineage(self.storage, inc_id) {
                for ep in epochs {
                    batch.delete(super::table_layout::TableLayout::key(&ep.archive_table));
                    let _ = self.stage_history_purge_intent(&ep.archive_table, batch);
                }
            }
            batch.delete(super::rename_lineage::lineage_key(inc_id));
        }
        // An archive a rename in this transaction would have filled at the commit.
        if let Some(journal) = super::ddl_journal::current_non_empty() {
            if let Some(archive) = journal.table_moves().archive(table_name) {
                batch.delete(super::table_layout::TableLayout::key(archive));
            }
        }
        batch.delete(Self::table_incarnation_key(table_name));
        batch.delete(Self::table_shape_key(table_name));
        // Spec R5.5: a later CREATE of the name starts a history of its own.
        batch.delete(super::table_layout::TableLayout::key(table_name));
        batch.delete(Self::table_counter_key(table_name));
        self.storage.stage_identity_restart_drop(table_name, batch);
        batch.delete(Self::compression_config_key(table_name));
        batch.delete(Self::compression_stats_key(table_name));
        batch.delete(Self::table_constraints_key(table_name));
        batch.delete(Self::table_statistics_key(table_name));
        batch.delete(Self::identity_key(table_name));
        batch.delete(Self::column_options_key(table_name));
        batch.delete(Self::table_options_key(table_name));
        batch.delete(format!("meta:history_retention:{table_name}").into_bytes());
        self.stage_table_comments_drop(table_name, batch);
        batch.delete(super::index_snapshot::art_snapshot_key(table_name));
        batch.delete(super::index_snapshot::art_snapshot_marker_key(table_name));

        // A dropped table's TRIGGER records die with it — both the
        // `trigger:{table}:*` definitions and the `trigger_rowmut:{table}:*`
        // rewrite recipes.
        //
        // This belongs HERE, in the one funnel every table removal goes
        // through, and not only one layer up in
        // `EmbeddedDatabase::on_table_dropped` (which the two executor
        // families' catch-alls call). Two paths reach a table drop WITHOUT
        // passing through that layer:
        //   * WAL REPLAY (`StorageEngine::apply_wal_operation`'s
        //     `WalOperation::DropTable` arm) calls this directly. The replayed
        //     `WalOperation::CreateTrigger` earlier in the same log RE-WRITES
        //     the `trigger:{table}:` record, so a table dropped after its
        //     trigger was created came back at the next open with the trigger
        //     attached — and then applied that trigger to a NEW table created
        //     under the same name. That is a data-correctness bug, not a leak.
        //   * The Stage-0 partition cascade (`drop_table_and_partition_children`)
        //     recurses through this funnel for CHILD tables, whose names never
        //     appear in the drop plan the upper layer inspects.
        //
        // The same holds for every other family below. `trigger:` and
        // `trigger_rowmut:` do not collide: they diverge at byte 7.
        {
            let mut trig_iter = self
                .storage
                .db
                .raw_iterator_opt(Self::bounded_upper_read_options(b"trigger~"));
            let active_journal = super::ddl_journal::current_non_empty();
            for prefix in [
                format!("trigger:{}:", table_name),
                format!("trigger_rowmut:{}:", table_name),
            ] {
                let pbytes = prefix.as_bytes();
                trig_iter.seek(pbytes);
                while trig_iter.valid() {
                    let Some(key) = trig_iter.key() else {
                        break;
                    };
                    if !key.starts_with(pbytes) {
                        break;
                    }
                    batch.delete(key);
                    trig_iter.next();
                }
                if let Err(e) = trig_iter.status() {
                    tracing::warn!(
                        "DROP TABLE '{}': failed to scan the '{}' records: {}",
                        table_name,
                        prefix,
                        e
                    );
                }
                if let Some(journal) = &active_journal {
                    for (k, op) in journal.scan_overlay_prefix(pbytes) {
                        if matches!(op, super::ddl_journal::StagedCatalogOp::Put(_)) {
                            batch.delete(&k);
                        }
                    }
                }
            }
        }
        for prefix in [
            format!("dict:{}:", table_name),
            format!("meta:col_storage:{}:", table_name),
            Self::attmissing_prefix(table_name),
            format!("meta:acl:table:{}:", table_name),
            format!("meta:rule:{}:", super::pg_objects::normalize_pg_object_name(table_name)),
        ] {
            if let Err(e) = self.stage_prefix_delete(&prefix, batch) {
                tracing::warn!(
                    "DROP TABLE '{}': failed to scan the '{}' records: {}",
                    table_name,
                    prefix,
                    e
                );
            }
        }
        batch.delete(Self::inherits_key(table_name));

        // Partition registry. (1) `table_name` is itself a child: detach it
        // from its parent's list, so a later DROP of the parent never touches
        // a re-created name. (2) It is a parent: its list goes, and the
        // children are returned for the cascade.
        if let Some(bytes) = self.storage.get(&Self::partition_parent_key(table_name))? {
            match bincode::deserialize::<String>(&bytes) {
                // Spec R5.3: the parent goes in this same batch, and its drop deletes
                // its child list: rewriting it here would bring it back.
                Ok(parent) if dropping.contains(&parent) => {}
                Ok(parent) => {
                    let siblings = match self.storage.get(&Self::partition_children_key(&parent))? {
                        Some(list) => bincode::deserialize::<Vec<String>>(&list).map_err(|e| e.to_string()),
                        None => Ok(Vec::new()),
                    };
                    match siblings {
                        Ok(mut siblings) => {
                            siblings.retain(|c| c != table_name);
                            if siblings.is_empty() {
                                batch.delete(Self::partition_children_key(&parent));
                            } else {
                                let value = bincode::serialize(&siblings)
                                    .map_err(|e| Error::query_execution(format!("partition-child serialize: {e}")))?;
                                // `storage.put`'s seal, as `register_partition_child` stored it.
                                let key_manager = self.storage.key_manager_arc();
                                batch.put(
                                    Self::partition_children_key(&parent),
                                    super::tde::seal(key_manager.as_deref(), &value)?.as_ref(),
                                );
                            }
                        }
                        Err(e) => tracing::warn!(
                            "DROP TABLE '{}': the child list of its partition parent '{}' does not decode ({}); \
                             it is left as it is",
                            table_name,
                            parent,
                            e
                        ),
                    }
                }
                Err(e) => tracing::warn!(
                    "DROP TABLE '{}': its partition-parent record does not decode ({}); the parent's child \
                     list is left as it is",
                    table_name,
                    e
                ),
            }
            batch.delete(Self::partition_parent_key(table_name));
        }
        // The partition key and bound records go with the table, and its name from the
        // table it is partitioned by reference to.
        if let Some((parent, key, children)) =
            super::partition_catalog::reference_children_without(self.storage, table_name, dropping)?
        {
            if !dropping.contains(&parent) {
                let key_manager = self.storage.key_manager_arc();
                batch.put(key, super::tde::seal(key_manager.as_deref(), &children)?.as_ref());
            }
        }
        if let Some((edges, key, users, delete)) =
            super::partition_catalog::community_edges_without(self.storage, table_name, dropping)?
        {
            if !dropping.contains(&edges) {
                if delete {
                    batch.delete(key);
                } else {
                    let key_manager = self.storage.key_manager_arc();
                    batch.put(key, super::tde::seal(key_manager.as_deref(), &users)?.as_ref());
                }
            }
        }
        for key in super::partition_catalog::record_keys_of(table_name) {
            batch.delete(key);
        }
        super::partition_catalog::forget(self.storage);
        for key in super::shard_catalog::record_keys_of(table_name) {
            batch.delete(key);
        }
        super::shard_catalog::forget(self.storage);
        let children = match self.storage.get(&Self::partition_children_key(table_name))? {
            Some(bytes) => {
                batch.delete(Self::partition_children_key(table_name));
                match bincode::deserialize::<Vec<String>>(&bytes) {
                    Ok(children) => children,
                    Err(e) => {
                        tracing::warn!(
                            "DROP TABLE '{}': its partition-child list does not decode ({}); no child is \
                             cascade-dropped",
                            table_name,
                            e
                        );
                        Vec::new()
                    }
                }
            }
            None => Vec::new(),
        };
        Ok(children)
    }

    /// Sprinter 6bc4a4040eb7 (B4 fix pass): a table's version history leaves with its
    /// name, on a drop and on a rename. It is keyed by name and row id, and a later table
    /// of the name reuses the row ids, so an `AS OF` or a branch anchored in the past would
    /// read the old table's rows as the new one's, and a merge could put one on main.
    ///
    /// A history is never partly gone under a name that is a table, so `AS OF` and an
    /// anchored branch never read part of one (a chunk can end inside a row's events and
    /// make an older version its newest):
    ///
    /// * `DROP` and `RENAME` (for the old name) write `meta:history_purge:{t}` in the
    ///   DDL's own batch, which takes the table off the name; then the history goes in
    ///   writes of at most [`VERSION_PURGE_CHUNK_KEYS`] keys, and the last deletes the
    ///   record ([`Self::finish_history_purge`]). A crash or an error on the way leaves
    ///   the record, and no table of the name.
    /// * `CREATE` and `RENAME` (for the new name) first delete what is left under the
    ///   name, while it is no table, and their batch deletes the record.
    /// * A writable open finishes every record left ([`Self::finish_pending_history_purges`]).
    ///
    /// One lock per name (striped) is held by a purge and by a `CREATE` or `RENAME` onto
    /// the name until its batch is written, so a purge never reaches a later table's
    /// history. A purge takes nothing else, and writes no row keys.
    fn history_purge_lock(table_name: &str) -> parking_lot::MutexGuard<'static, ()> {
        use std::hash::{Hash, Hasher};
        static STRIPES: std::sync::LazyLock<Vec<parking_lot::Mutex<()>>> =
            std::sync::LazyLock::new(|| (0..64).map(|_| parking_lot::Mutex::new(())).collect());
        let mut hasher = std::collections::hash_map::DefaultHasher::new();
        table_name.hash(&mut hasher);
        let index = (hasher.finish() % 64) as usize;
        // The index is reduced by the length just above, and the list is never empty.
        STRIPES
            .get(index)
            .or_else(|| STRIPES.first())
            .map_or_else(|| HISTORY_PURGE_FALLBACK.lock(), |stripe| stripe.lock())
    }

    /// `meta:history_purge:{t}`: the history under name `t` is to go, and no table has
    /// the name. See [`Self::history_purge_lock`].
    pub(super) fn history_purge_key(table_name: &str) -> Vec<u8> {
        format!("meta:history_purge:{}", table_name).into_bytes()
    }

    pub(super) fn stage_history_purge_intent(&self, table_name: &str, batch: &mut rocksdb::WriteBatch) -> Result<()> {
        // The original's own write holds it; during the replay the name may be a later
        // table's by now.
        if self.storage.in_wal_replay() {
            return Ok(());
        }
        let key_manager = self.storage.key_manager_arc();
        batch.put(
            Self::history_purge_key(table_name),
            super::tde::seal(key_manager.as_deref(), &[])?.as_ref(),
        );
        Ok(())
    }

    /// Before a commit copies history to `archive` ([`super::table_moves`]): the copies go
    /// again, unless the commit's own write deletes the record.
    pub(super) fn begin_history_archive(&self, archive: &str) -> Result<()> {
        let mut batch = rocksdb::WriteBatch::default();
        self.stage_history_purge_intent(archive, &mut batch)?;
        self.storage.write_batch_through_gate(batch)
    }

    /// After a `DROP` or `RENAME` took the table off `table_name`: its history goes, and
    /// the record with it. Never fails the statement, which is done: what is left is
    /// finished by the next `CREATE` or `RENAME` onto the name, or the next open.
    pub(super) fn finish_history_purge(&self, table_name: &str) {
        if self.storage.in_wal_replay() {
            return;
        }
        let _history = Self::history_purge_lock(table_name);
        if let Err(e) = self.finish_history_purge_locked(table_name) {
            tracing::warn!(
                "The version history of '{}' is not all deleted yet; the next open, or the next CREATE or \
                 RENAME of the name, finishes it: {}",
                table_name,
                e
            );
        }
    }

    fn finish_history_purge_locked(&self, table_name: &str) -> Result<()> {
        if super::table_moves::is_archive_in_use(table_name) {
            return Ok(());
        }
        // A `CREATE` or `RENAME` onto the name finished it already, and its table's
        // history is not this.
        let pending = self
            .storage
            .db
            .get_pinned(Self::history_purge_key(table_name))
            .map_err(|e| Error::storage(format!("Get failed: {}", e)))?
            .is_some();
        if !pending {
            return Ok(());
        }
        if self.main_table_exists(table_name)? {
            let mut batch = rocksdb::WriteBatch::default();
            batch.delete(Self::history_purge_key(table_name));
            return self.storage.write_batch_through_gate(batch);
        }
        self.purge_version_history_locked(table_name)?;
        let mut batch = rocksdb::WriteBatch::default();
        batch.delete(Self::history_purge_key(table_name));
        self.storage.write_batch_through_gate(batch)
    }

    /// At a writable open: finish every history purge a crash or an error stopped.
    /// Never fails the open. Returns how many it finished.
    pub(crate) fn finish_pending_history_purges(&self) -> usize {
        if !self.storage.engine_may_write() || !self.storage.write_gate().is_open() {
            return 0;
        }
        let prefix: &[u8] = b"meta:history_purge:";
        let mut names = Vec::new();
        let iter = self.storage.db.iterator_opt(
            rocksdb::IteratorMode::From(prefix, rocksdb::Direction::Forward),
            super::time_travel::bounded_read_options(prefix),
        );
        for item in iter {
            let Ok((key, _)) = item else {
                break;
            };
            let Some(name) = key.strip_prefix(prefix) else {
                break;
            };
            names.push(String::from_utf8_lossy(name).into_owned());
        }
        let mut finished = 0;
        for name in names {
            let _history = Self::history_purge_lock(&name);
            match self.finish_history_purge_locked(&name) {
                Ok(()) => finished += 1,
                Err(e) => tracing::warn!("The version history of '{}' is not all deleted yet: {}", name, e),
            }
        }
        finished
    }

    /// Delete `v_idx:`, `vmeta:` and `v:` of `table_name`, in writes of at most
    /// [`VERSION_PURGE_CHUNK_KEYS`] keys, and what the store's readers keep of them.
    /// Holding [`Self::history_purge_lock`], while the name is no table.
    ///
    /// A key whose rest is not `{row}:{number}` is another table's: an older store may
    /// hold a table whose name extends this one past a `:`. Nothing during the log's
    /// replay: what is under the name by now may be a later table's.
    fn purge_version_history_locked(&self, table_name: &str) -> Result<()> {
        if self.storage.in_wal_replay() {
            return Ok(());
        }
        // Spec R5.1: rows of a name that is no table, under the purge's lock, which a
        // `CREATE` or `RENAME` onto the name takes too: no writer of them can exist.
        let _unlocked = super::table_locks::allow_unlocked_row_writes("the version history purge of a dropped name");
        // Spec R5.3: in bounded chunks of its own, under a name that is no table (the
        // statement's batch records the purge, `meta:history_purge:`), so no reader can
        // reach what a chunk removes.
        let _side = super::ddl_batch::allow_side_write("the version history purge of a name that is no table");
        let snapshots = self.storage.snapshot_manager();
        let mut chunk = rocksdb::WriteBatch::default();
        let mut keys = 0usize;
        let mut markers: Vec<Vec<u8>> = Vec::new();
        let write_chunk = |chunk: rocksdb::WriteBatch, markers: &mut Vec<Vec<u8>>| -> Result<()> {
            self.storage
                .write_batch_through_gate(chunk)
                .map_err(|e| Error::storage(format!("Version history purge failed: {}", e)))?;
            for key in markers.drain(..) {
                snapshots.forget_copy_marker(&key);
            }
            snapshots.invalidate_cached_versions(table_name);
            Ok(())
        };
        for prefix in [
            format!("v_idx:{}:", table_name),
            format!("vmeta:{}:", table_name),
            format!("v:{}:", table_name),
        ] {
            let is_markers = prefix.starts_with("vmeta");
            let iter = self.storage.db.iterator_opt(
                rocksdb::IteratorMode::From(prefix.as_bytes(), rocksdb::Direction::Forward),
                super::time_travel::bounded_read_options(prefix.as_bytes()),
            );
            for item in iter {
                let (key, _) = item.map_err(|e| Error::storage(format!("Iterator error: {}", e)))?;
                let Some(rest) = key.strip_prefix(prefix.as_bytes()) else {
                    break;
                };
                let mut parts = rest.split(|byte| *byte == b':');
                let shaped = parts.next().is_some_and(|part| part.iter().all(u8::is_ascii_digit))
                    && parts.next().is_some_and(|part| part.iter().all(u8::is_ascii_digit))
                    && parts.next().is_none();
                if !shaped {
                    continue;
                }
                if is_markers {
                    markers.push(key.to_vec());
                }
                chunk.delete(&key);
                keys += 1;
                if keys >= VERSION_PURGE_CHUNK_KEYS {
                    write_chunk(std::mem::take(&mut chunk), &mut markers)?;
                    keys = 0;
                    self.storage
                        .merge_failpoint_tick(super::branch_catalog::MergeFailSite::HistoryPurge)?;
                }
            }
        }
        if keys > 0 {
            write_chunk(chunk, &mut markers)?;
        }
        Ok(())
    }

    /// Replace an MV backing table whose logical result shape changed, in its
    /// population's existing group. Unlike `stage_create_table`, this deliberately
    /// replaces a still-present name; it must not purge history or register new
    /// indexes before the write. Its caller validates the new schema-owned keys
    /// and publishes them after the old table's queued teardown.
    ///
    /// Integration dependency: R5.5's `table_layout` module and
    /// `stage_table_layout` accompany this helper in the combined candidate.
    pub(crate) fn stage_materialized_view_replacement<'d>(
        &self,
        table_name: &str,
        schema: &Schema,
        changed_at: u64,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        self.stage_drop_table(table_name, &[], ddl)?;
        // This name remains a table in the same group. A deferred purge under
        // its name would remove the replacement rows' newly staged history.
        ddl.delete(Self::history_purge_key(table_name));
        let definition =
            bincode::serialize(schema).map_err(|e| Error::storage(format!("MV replacement schema: {e}")))?;
        ddl.put(Self::table_metadata_key(table_name), &definition)?;
        ddl.put(
            Self::table_counter_key(table_name),
            &bincode::serialize(&0u64).map_err(|e| Error::storage(format!("MV replacement counter: {e}")))?,
        )?;
        ddl.put(
            Self::table_incarnation_key(table_name),
            &bincode::serialize(&super::branch_catalog::fresh_table_incarnation())
                .map_err(|e| Error::storage(format!("MV replacement incarnation: {e}")))?,
        )?;
        self.stage_table_shape_record(
            table_name,
            &TableShapeChange {
                changed_at,
                kind: TableShapeChangeKind::Refreshed,
                renamed_through_row: None,
            },
            ddl.batch_mut(),
        )?;
        let mut layout = super::table_layout::TableLayout::default();
        layout.cut(changed_at, super::table_layout::HistoryCut::Refreshed, None);
        self.stage_table_layout(table_name, &layout, ddl.batch_mut())?;
        ddl.log(super::WalOperation::CreateTable {
            table: table_name.to_string(),
            schema: definition,
        });
        // The population stages the group's one snapshot at changed_at, even
        // for an empty result. Publish this schema after the old drop hooks.
        let table = table_name.to_string();
        let schema = schema.clone();
        ddl.on_commit_engine(move |storage| {
            storage.bump_schema_generation();
            storage.invalidate_missing_values(&table);
            storage.cache_schema(&table, schema);
        });
        Ok(())
    }

    fn stage_prefix_delete_up_to_row(
        &self,
        table_name: &str,
        max_row_id: u64,
        batch: &mut rocksdb::WriteBatch,
    ) -> Result<usize> {
        let prefix = format!("data:{table_name}:");
        let prefix_bytes = prefix.as_bytes();
        let iter = self.storage.db.iterator_opt(
            rocksdb::IteratorMode::From(prefix_bytes, rocksdb::Direction::Forward),
            super::time_travel::bounded_read_options(prefix_bytes),
        );
        let mut count = 0usize;
        for item in iter {
            let (key, _) = item.map_err(|e| Error::storage(format!("Iterator error: {}", e)))?;
            let Some(rest) = key.strip_prefix(prefix_bytes) else {
                break;
            };
            if let Ok(rid_str) = std::str::from_utf8(rest) {
                if let Ok(rid) = rid_str.parse::<u64>() {
                    if rid <= max_row_id {
                        batch.delete(key);
                        count += 1;
                    }
                }
            }
        }
        Ok(count)
    }

    /// Stage into `batch` a delete of every key under `prefix`; returns how
    /// many. A total-order iterator seeked to the prefix (the scan
    /// [`Self::delete_keys_with_prefix`] uses), so the walk is exact whatever
    /// the prefix's length and whatever range tombstones lie on the way, and
    /// bounded at the prefix's end: a table usually has no key under most of
    /// the families a DROP clears, and an unbounded walk then stepped over the
    /// deleted keys of every table dropped before it (pg35 `DROP TABLE`: 6x).
    /// Total-order `ReadOptions` bounded at `upper_bound` so related prefix families
    /// without intervening tombstones can share a single `DBRawIterator`.
    pub(super) fn bounded_upper_read_options(upper_bound: &[u8]) -> rocksdb::ReadOptions {
        let mut opts = rocksdb::ReadOptions::default();
        opts.set_total_order_seek(true);
        opts.set_iterate_upper_bound(upper_bound.to_vec());
        opts
    }

    pub(super) fn has_table_version_history(&self, table_name: &str) -> Result<bool> {
        if self
            .storage
            .db
            .get_pinned(Self::history_purge_key(table_name))
            .map_err(|e| Error::storage(format!("Get failed: {}", e)))?
            .is_some()
        {
            return Ok(true);
        }
        let mut iter = self
            .storage
            .db
            .raw_iterator_opt(Self::bounded_upper_read_options(b"vn"));
        for prefix in [
            format!("v:{}:", table_name),
            format!("v_idx:{}:", table_name),
            format!("vmeta:{}:", table_name),
        ] {
            let prefix_bytes = prefix.as_bytes();
            iter.seek(prefix_bytes);
            while iter.valid() {
                let Some(key) = iter.key() else {
                    break;
                };
                let Some(rest) = key.strip_prefix(prefix_bytes) else {
                    break;
                };
                let mut parts = rest.split(|byte| *byte == b':');
                let shaped = parts.next().is_some_and(|part| part.iter().all(u8::is_ascii_digit))
                    && parts.next().is_some_and(|part| part.iter().all(u8::is_ascii_digit))
                    && parts.next().is_none();
                if shaped {
                    return Ok(true);
                }
                iter.next();
            }
            iter.status()
                .map_err(|e| Error::storage(format!("Iterator error: {}", e)))?;
        }
        Ok(false)
    }

    fn stage_prefix_delete(&self, prefix: &str, batch: &mut rocksdb::WriteBatch) -> Result<usize> {
        let prefix_bytes = prefix.as_bytes();
        let mut iter = self
            .storage
            .db
            .raw_iterator_opt(super::time_travel::bounded_read_options(prefix_bytes));
        iter.seek(prefix_bytes);
        let mut count = 0usize;
        while iter.valid() {
            let Some(key) = iter.key() else {
                break;
            };
            if !key.starts_with(prefix_bytes) {
                break;
            }
            batch.delete(key);
            count += 1;
            iter.next();
        }
        iter.status()
            .map_err(|e| Error::storage(format!("Iterator error: {}", e)))?;
        if let Some(journal) = super::ddl_journal::current_non_empty() {
            for (k, op) in journal.scan_overlay_prefix(prefix_bytes) {
                if matches!(op, super::ddl_journal::StagedCatalogOp::Put(_)) {
                    batch.delete(&k);
                    count += 1;
                }
            }
        }
        Ok(count)
    }

    /// Get next row ID for a table
    pub fn next_row_id(&self, table_name: &str) -> Result<u64> {
        self.storage.next_row_id(table_name)
    }

    /// List every catalogued table as `(schema, name)`.
    /// Default schema is `"public"`; `_hdb_code_*` and `_hdb_graph_*`
    /// flat-prefix tables are reported under their dotted-form
    /// schemas (`_hdb_code` / `_hdb_graph`).  Stable order, sorted
    /// lexicographically.
    pub fn list_tables_qualified(&self) -> Result<Vec<(String, String)>> {
        let names = self.list_tables()?;
        let mut out: Vec<(String, String)> = names
            .into_iter()
            .map(|n| {
                if let Some((schema, rest)) = super::internal_relations::engine_schema_and_name(&n) {
                    (schema.to_string(), rest.to_string())
                } else if let Some(idx) = n.find('.') {
                    let (s, t) = n.split_at(idx);
                    (s.to_string(), t[1..].to_string())
                } else {
                    ("public".to_string(), n)
                }
            })
            .collect();
        out.sort();
        Ok(out)
    }

    /// List the distinct schemas seen across every catalogued
    /// table.  Useful for `pg_namespace` materialisation.
    pub fn list_schemas(&self) -> Result<Vec<String>> {
        use std::collections::BTreeSet;
        let mut s: BTreeSet<String> = BTreeSet::new();
        for (sch, _) in self.list_tables_qualified()? {
            s.insert(sch);
        }
        // A schema DECLARED with `CREATE SCHEMA` but not yet populated exists
        // only as a `meta:schema:` marker (no member-table key to derive it
        // from). Fold those in so an empty schema still materialises a
        // `pg_namespace` row.
        for name in self.list_registered_schemas()? {
            s.insert(name);
        }
        Ok(s.into_iter().collect())
    }

    /// Names of all schemas DECLARED via `CREATE SCHEMA` — the `meta:schema:`
    /// markers — including schemas that have no member tables yet. Does NOT
    /// include schemas implied only by a `schema.table` storage key; callers
    /// wanting the full set use [`Self::list_schemas`], which unions both.
    pub fn list_registered_schemas(&self) -> Result<Vec<String>> {
        let prefix = b"meta:schema:";
        let mut out = Vec::new();
        let iter = self.storage.db.iterator_opt(
            rocksdb::IteratorMode::From(prefix, rocksdb::Direction::Forward),
            super::time_travel::bounded_read_options(prefix),
        );
        for item in iter {
            let (key, _) = item.map_err(|e| Error::storage(format!("Iterator error: {}", e)))?;
            if !key.starts_with(prefix) {
                break; // Past the `meta:schema:` range.
            }
            let name = String::from_utf8_lossy(key.get(prefix.len()..).unwrap_or_default()).to_string();
            if !name.is_empty() {
                out.push(name);
            }
        }
        Ok(out)
    }

    /// List all tables in the database
    /// List every catalogued table VISIBLE to the caller.
    ///
    /// sprinter 1703dba8e82d: this is the ONE primitive every table-listing
    /// surface in the tree bottoms out on — `information_schema.tables`,
    /// `pg_class`, `pg_tables`, `pg_namespace`, `sqlite_master`, `SHOW TABLES`,
    /// `\dt` (wire interceptor AND REPL), the REST `GET /:branch/tables`, the
    /// MCP `heliosdb_list_tables` tool, the SQL and binary dump writers and the
    /// git schema-diff — forty-odd call sites. Filtering HERE is what makes all
    /// of them agree about session-private tables; filtering at any one of them
    /// would have left the other thirty-nine leaking, which is the recurring
    /// defect in this codebase (one catalog surface, two implementations).
    ///
    /// The rule is [`crate::sql::temp_tables::key_is_visible`]: a permanent
    /// table is visible to everyone, a `pg_temp_<pid>.t` table only to the
    /// backend that owns the namespace — and a caller with NO namespace (a
    /// dump, a checkpoint, a background sweep, a REST request) sees no temp
    /// tables at all rather than everyone's.
    ///
    /// Callers that must genuinely see every row — the two reclaim paths —
    /// use [`Self::list_tables_including_temp`].
    ///
    /// # Ordering
    ///
    /// Permanent tables keep their exact previous lexicographic order and temp
    /// tables are appended AFTER them, so a session holding a temp table sees
    /// the permanent ones at the same indices every other session does. That is
    /// load-bearing rather than cosmetic: `phase3::system_views::pg_table_oid`
    /// derives a relation's `pg_class.oid` from its POSITION in this list, and
    /// interleaving a session-private table would have renumbered every later
    /// table's OID for that one session — a moving OID under any ORM that
    /// caches them.
    ///
    /// # On a branch
    ///
    /// sprinter 6bc4a4040eb7 (phase B3): main's tables minus the ones the
    /// session's branch chain dropped, then the tables the chain defines that
    /// main does not have, in name order, AFTER them — for the OID reason
    /// above: a branch's own table never renumbers main's. (A table the
    /// branch dropped does shift the later positions on that branch.)
    pub fn list_tables(&self) -> Result<Vec<String>> {
        let tables = self.list_main_tables()?;
        let Some(chain) = self.storage.session_branch_chain() else {
            return Ok(tables);
        };
        let entries = self.storage.branch_tables_in_chain(&chain)?;
        if entries.is_empty() {
            return Ok(tables);
        }
        let mut out: Vec<String> = tables
            .into_iter()
            .filter(|table| entries.get(table).and_then(|entry| entry.exists()) != Some(false))
            .collect();
        let present: std::collections::HashSet<String> = out.iter().cloned().collect();
        for (table, entry) in &entries {
            if entry.exists() == Some(true) && !present.contains(table) {
                out.push(table.clone());
            }
        }
        Ok(out)
    }

    /// sprinter 6bc4a4040eb7 (B3 fix pass): does the running statement's branch
    /// hold its own entry for `table` (a definition, or a drop)? Then main's
    /// manual and vector indexes of the name, which serve main's rows, are not
    /// the table's on this branch. `false` on main (one thread-local read).
    pub(crate) fn branch_overrides(&self, table: &str) -> bool {
        self.storage
            .session_branch_table(table)
            .ok()
            .flatten()
            .is_some_and(|resolution| resolution.exists().is_some())
    }

    /// sprinter 6bc4a4040eb7 (B3 third fix pass): `tables` and every partition
    /// child below them, transitively: what dropping them takes with it. The
    /// registry is main's. Unreadable registry records are left to the drop.
    pub(crate) fn with_partition_descendants(&self, tables: Vec<String>) -> Vec<String> {
        let mut all = tables;
        let mut next = 0;
        while let Some(table) = all.get(next).cloned() {
            next += 1;
            for child in self.partition_children(&table).unwrap_or_default() {
                if !all.contains(&child) {
                    all.push(child);
                }
            }
        }
        all
    }

    /// MAIN's tables visible to the caller — [`Self::list_tables`] without the
    /// branch overlay: what main's own maintenance and MERGE enumerate.
    pub(crate) fn list_main_tables(&self) -> Result<Vec<String>> {
        let tables = self.list_tables_including_temp()?;
        // Hot path: no temp table has ever existed in this database, so there
        // is nothing to filter and nothing to reorder. One relaxed load.
        if !self.storage.temp_tables_present() {
            return Ok(tables);
        }
        let mine = crate::sql::temp_tables::current_temp_namespace();
        let (permanent, temp): (Vec<String>, Vec<String>) = tables
            .into_iter()
            .partition(|k| !crate::sql::temp_tables::is_temp_key(k));
        let mut out = permanent;
        out.extend(
            temp.into_iter()
                .filter(|k| crate::sql::temp_tables::key_is_visible(k, mine.as_deref())),
        );
        Ok(out)
    }

    /// Every catalogued table, session-private ones included.
    ///
    /// The raw `meta:table:` scan [`Self::list_tables`] used to be. Only the
    /// temp-table reclaim paths (`sql::temp_tables`) may use it: they run with
    /// no session identity and would otherwise be filtered away from the very
    /// rows they exist to delete.
    pub fn list_tables_including_temp(&self) -> Result<Vec<String>> {
        Ok(self.storage.keys_with_prefix_suffixes("meta:table:"))
    }

    /// Persist a user-created index definition in the catalog.
    pub fn save_index_definition(&self, index_name: &str, definition: &PersistedIndexDefinition) -> Result<()> {
        // sprinter 6bc4a4040eb7 (B3 second fix pass): see `save_table_constraints`.
        let _ddl = self.storage.enter_main_ddl(&[definition.table_name.as_str()])?;
        let key = Self::index_metadata_key(index_name);
        let value = Self::encode_index_definition(definition)?;
        self.storage.put(&key, &value)
    }

    /// Spec R5.3: [`Self::save_index_definition`], staged into the statement's `ddl`
    /// batch (its logical-WAL entry is the caller's: `CreateIndex` carries what the
    /// statement typed).
    pub(crate) fn stage_index_definition(
        &self,
        index_name: &str,
        definition: &PersistedIndexDefinition,
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<()> {
        // sprinter 6bc4a4040eb7 (B3 second fix pass): see `save_table_constraints`.
        let guard = self.storage.enter_main_ddl(&[definition.table_name.as_str()])?;
        ddl.hold_until_published(guard);
        let value = Self::encode_index_definition(definition)?;
        let key = Self::index_metadata_key(index_name);
        let before = self.storage.get(&key)?;
        ddl.put(&key, &value)?;
        ddl.watch_catalog_change(&definition.table_name, key, before, Some(value));
        Ok(())
    }

    /// An actual retirement, never a rename/redefinition: the persistent
    /// graph leaves in the same group as its definition. All purge leases are
    /// settled before DdlBatch enters ordinary registry callbacks.
    pub(crate) fn stage_persistent_index_retirement(
        index: &str,
        definition: &PersistedIndexDefinition,
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<()> {
        if definition.index_type.as_deref() == Some("persistent_hnsw") {
            ddl.delete(super::index_snapshot::vec_snapshot_key(index));
            ddl.delete(super::index_snapshot::vec_snapshot_marker_key(index));
            let storage = ddl.engine();
            storage
                .vector_indexes()
                .stage_persistent_index_purge(index, storage.db(), ddl)?;
        }
        Ok(())
    }

    /// Spec R5.3: [`Self::drop_index_definition`], staged into the statement's batch.
    pub(crate) fn stage_index_definition_drop(index_name: &str, ddl: &mut super::DdlBatch<'_>) {
        ddl.delete(Self::index_metadata_key(index_name));
        Self::stage_object_comment_drop("index", index_name, ddl);
    }

    /// The current tagged on-disk form of an index definition (magic, version
    /// byte, bincode body), factored out of [`Self::save_index_definition`] for
    /// the batch writers that must store the identical bytes
    /// ([`Self::rename_column_in_schema_and_index_definitions`]).
    fn encode_index_definition(definition: &PersistedIndexDefinition) -> Result<Vec<u8>> {
        let body = bincode::serialize(definition)
            .map_err(|e| Error::storage(format!("Failed to serialize index definition: {}", e)))?;
        let mut value = Vec::with_capacity(INDEX_DEF_MAGIC.len() + 1 + body.len());
        value.extend_from_slice(INDEX_DEF_MAGIC);
        value.push(INDEX_DEF_FORMAT_VERSION);
        value.extend_from_slice(&body);
        Ok(value)
    }

    /// Decode one persisted index record, tolerating every on-disk format we
    /// have ever written. Returns `None` (after a `warn!`) for an undecodable
    /// or unknown-version record instead of erroring, so a single bad record
    /// degrades to a scan for *that* index rather than aborting the rebuild of
    /// every other index in the database.
    pub fn decode_persisted_index_definition(index_name: &str, value: &[u8]) -> Option<PersistedIndexDefinition> {
        // Current tagged format: magic + version byte + bincode(definition).
        if value.len() > INDEX_DEF_MAGIC.len() && value.starts_with(INDEX_DEF_MAGIC) {
            let version = value[INDEX_DEF_MAGIC.len()];
            let body = &value[INDEX_DEF_MAGIC.len() + 1..];
            if version == INDEX_DEF_FORMAT_VERSION {
                match bincode::deserialize::<PersistedIndexDefinition>(body) {
                    Ok(definition) => return Some(definition),
                    Err(e) => {
                        tracing::warn!(
                            "Index rebuild: skipping index '{}' — v{} record failed to decode \
                             ({}); it will fall back to a scan until rebuilt with CREATE INDEX",
                            index_name,
                            version,
                            e
                        );
                        return None;
                    }
                }
            }
            tracing::warn!(
                "Index rebuild: skipping index '{}' — on-disk format version {} is newer than \
                 this binary supports (v{}); REINDEX after upgrading",
                index_name,
                version,
                INDEX_DEF_FORMAT_VERSION
            );
            return None;
        }

        // Legacy untagged format A: raw bincode(PersistedIndexDefinition),
        // written by v3.37.2 .. the introduction of the tag.
        if let Ok(definition) = bincode::deserialize::<PersistedIndexDefinition>(value) {
            return Some(definition);
        }

        // Legacy untagged format B: the old WAL-replay tuple
        // (table, column, index_type, options_bytes).
        if let Ok((table_name, column_name, index_type, options_bytes)) =
            bincode::deserialize::<(String, String, Option<String>, Vec<u8>)>(value)
        {
            let options = if options_bytes.is_empty() {
                Vec::new()
            } else {
                bincode::deserialize(&options_bytes).unwrap_or_default()
            };
            return Some(PersistedIndexDefinition {
                table_name,
                column_name,
                index_type,
                options,
            });
        }

        tracing::warn!(
            "Index rebuild: skipping index '{}' — record ({} bytes) is not decodable in any known \
             format; it will fall back to a scan until rebuilt with CREATE INDEX",
            index_name,
            value.len()
        );
        None
    }

    /// Drop a persisted user-created index definition.
    pub fn drop_index_definition(&self, index_name: &str) -> Result<()> {
        let key = Self::index_metadata_key(index_name);
        self.storage.delete(&key)
    }

    /// Fetch ONE persisted `CREATE INDEX` definition by name.
    ///
    /// `Ok(None)` means "no such user-created index" — which is exactly the
    /// question `DROP INDEX` has to answer, and the reason this is a point `get`
    /// rather than a filter over [`Catalog::list_index_definitions`]: the drop
    /// must not become O(number of indexes), and it must not depend on the sort
    /// the list performs.
    ///
    /// Decoding uses the same [`Catalog::decode_persisted_index_definition`]
    /// every other reader uses, so all on-disk formats are understood
    /// identically — one rule, one implementation. Reads through
    /// [`StorageEngine::get`], so it is correct on an encrypted data directory.
    ///
    /// A record that EXISTS but cannot be decoded returns `Ok(None)`, matching
    /// the rebuild path's per-record resilience. `drop_index_definition` deletes
    /// by key regardless of decodability, so such a record is still removable.
    pub fn get_index_definition(&self, index_name: &str) -> Result<Option<PersistedIndexDefinition>> {
        let key = Self::index_metadata_key(index_name);
        match self.storage.get(&key)? {
            Some(bytes) => Ok(Self::decode_persisted_index_definition(index_name, &bytes)),
            None => Ok(None),
        }
    }

    /// True when a `meta:index:<name>` record exists, whether or not its body
    /// decodes. Distinguishes "no such index" from "unreadable index record",
    /// which `get_index_definition` deliberately collapses.
    pub fn index_definition_exists(&self, index_name: &str) -> Result<bool> {
        let key = Self::index_metadata_key(index_name);
        Ok(self.storage.get(&key)?.is_some())
    }

    /// List persisted CREATE INDEX definitions.
    ///
    /// TDE CORRECTNESS (v4.21.0). This used to read record VALUES straight off
    /// `self.storage.db.iterator_opt`. `save_index_definition` writes through
    /// [`StorageEngine::put`], which ENCRYPTS when a key manager is configured —
    /// so on an encrypted data directory the raw iterator handed back
    /// CIPHERTEXT. Combined with the per-record resilience below (an undecodable
    /// record is warned and SKIPPED, never surfaced as an error), the effect was
    /// silent and total: `rebuild_all_indexes` is the only thing that
    /// re-registers user secondary indexes at open, so on a TDE database EVERY
    /// `CREATE INDEX` index disappeared at EVERY restart. Queries stayed
    /// correct — they just full-scanned forever, with nothing above `warn!` to
    /// say so.
    ///
    /// The fix is the same one applied to `list_roles` / `list_acls`: read
    /// through [`StorageEngine::meta_blobs_with_prefix`], which fetches values
    /// via `get` — the one place decryption happens. Do not "optimize" this back
    /// into a raw iterator.
    pub fn list_index_definitions(&self) -> Result<Vec<(String, PersistedIndexDefinition)>> {
        let mut indexes = Vec::new();

        for (index_name, value) in self.storage.meta_blobs_with_prefix("meta:index:")? {
            // Per-record resilience: a single undecodable record must NOT abort
            // the whole rebuild (that would silently un-index every *other*
            // index on the database — the failure mode behind the upgrade bug).
            if let Some(definition) = Self::decode_persisted_index_definition(&index_name, &value) {
                indexes.push((index_name, definition));
            }
        }

        indexes.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(indexes)
    }

    /// Re-register and re-populate every ART index from on-disk state.
    ///
    /// Called once at engine startup so that a fresh process attaching to an
    /// existing data directory has the same in-memory ART state any process
    /// that created the rows would have. Without this, PK / UNIQUE constraint
    /// checks fall back to scans, and INSERT … ON CONFLICT can't find rows
    /// committed by a previous process.
    ///
    /// Behaviour:
    /// - Tables are visited in NAME order (`list_tables` sorts), so the
    ///   constraint keys minted below are reproducible across restarts.
    /// - User `CREATE [UNIQUE] INDEX` definitions (`meta:index:`) are
    ///   registered FIRST, for every table, before any constraint-derived key
    ///   is minted — a durable name is honoured, a derived name yields.
    /// - PK and UNIQUE indexes are registered from the persisted schema.
    /// - FK indexes are registered from the persisted `table_constraints`.
    /// - Every row in every user table is replayed through `on_insert` to
    ///   populate the indexes.
    /// - Errors are logged but do not abort startup; a missing or corrupt
    ///   index will fall back to a scan path at query time.
    ///
    /// Cost is `O(rows + indexes)` at startup with no extra cost on the OLTP
    /// hot path. This is the v3.21 interim; persistent index pages backed by
    /// a RocksDB column family are tracked separately for v3.22+.
    pub fn rebuild_all_indexes(&self) -> Result<()> {
        let started = std::time::Instant::now();
        let art_manager = self.storage.art_indexes();
        let mut total_rows: u64 = 0;
        let mut total_tables: u64 = 0;
        let mut report = super::index_snapshot::IndexOpenReport::default();
        let persisted_indexes = self.list_index_definitions()?;

        // R4.2 + N-L02: read every valid v2 snapshot & WAL-tail plan BEFORE
        // registering any index.
        let art_snapshots = super::index_wal_replay::load_art_snapshots_with_markers(self.storage);
        let vector_sidecars = super::index_wal_replay::load_vector_sidecars_with_markers(self.storage);
        let tail_plan = super::index_wal_replay::build_wal_tail_plan(self.storage, &art_snapshots, &vector_sidecars);
        let sidecar_map: std::collections::HashMap<String, super::index_snapshot::VectorGraphSidecar> =
            vector_sidecars
                .iter()
                .map(|(name, (sidecar, _))| (name.clone(), sidecar.clone()))
                .collect();
        // Sprinter 746342a0bfbb: dump files no valid sidecar references (an
        // orphan, a crashed dump's staging directory, a previous dump a crash
        // kept, any dump on an encrypted store) are deleted before the indexes
        // are built.
        report.vector_dump_files_swept = self.storage.sweep_hnsw_snapshot_dir(&sidecar_map);

        // Pass 0 — the tables to rebuild, with their schemas, in NAME order.
        //
        // THE ORDER IS LOAD-BEARING and must be DETERMINISTIC across restarts.
        // The constraint keys minted in pass 2 (`{table}_{cols}_key`, else the
        // smallest free `{key}_{n}`) depend on which registration reached a
        // contended name first, and `load_table_from_snapshot` accepts a
        // checkpointed snapshot only when the registered `(name, type, columns)`
        // set matches it EXACTLY — a key that came back under a different
        // suffix would silently turn every open into a full scan rebuild.
        // `list_tables` walks the `meta:table:` keyspace and then `sort()`s the
        // names, so this iterates by table name, not by RocksDB key or hash
        // order; do not swap in an unsorted source. Within a table the sources
        // are ordered too: `schema.columns` is positional, `TableConstraints`
        // is a `Vec` in declaration order, and `list_index_definitions` sorts
        // by index name.
        let mut tables: Vec<(String, Schema)> = Vec::new();
        for table_name in self.list_tables()? {
            // Skip system / internal bookkeeping tables — they have no
            // user-facing constraint indexes and rebuilding them just
            // wastes time at startup.
            if is_internal_relation(&table_name) == Some(InternalKind::LegacyBookkeeping) {
                continue;
            }

            match self.get_table_schema(&table_name) {
                Ok(schema) => tables.push((table_name, schema)),
                Err(e) => {
                    tracing::warn!(
                        "Index rebuild: skipping table {} — schema load failed: {}",
                        table_name,
                        e
                    );
                }
            }
        }

        // Pass 1 — DURABLE names first: every `meta:index:` definition, of
        // every table, BEFORE any constraint-derived key is minted.
        //
        // There are two namespaces (see `create_constraint_unique_index`). A
        // `CREATE [UNIQUE] INDEX` name is the user's, backed by a durable
        // record, and must come back under exactly that name or `DROP INDEX`
        // can never find it. A constraint key is DERIVED and MINTABLE: it
        // yields to a taken name by taking `{key}_{n}` instead. So durable
        // names are registered first and mintable names after — for ALL tables
        // at once rather than per table, because `CREATE UNIQUE INDEX
        // acct_role_name_key ON z (x)` must keep its name against the flag of
        // `acct_role (name)` whichever way the two tables sort.
        //
        // This is the same outcome the DDL path produces:
        // `create_art_secondary_index` (src/sql/executor/ddl.rs) refuses a name
        // that is already registered, and every constraint path only ever
        // mints a FREE key, so at DDL time a recorded name is never a
        // constraint-owned tree either. Registering the constraint records
        // FIRST — as this method did until v4.31.2 — inverted that at reopen:
        // the constraint claimed `sq_v_key` for `(v)`, the user's
        // `CREATE UNIQUE INDEX sq_v_key ON sq (w)` then failed with
        // `IndexAlreadyExists` and only warned, so a store that was correct
        // when written came back with a declared UNIQUE enforced by NOTHING —
        // and `DROP INDEX sq_v_key`, which `handle_drop_index` allows because
        // the name has a definition record, would have removed the
        // CONSTRAINT's enforcement.
        //
        // DROP INDEX INVARIANT (`handle_drop_index`, src/sql/executor/ddl.rs,
        // `user_created_unique`): a name with a `meta:index:` definition is
        // never ALSO a constraint-owned tree. It is guaranteed HERE at reopen
        // (the recorded name is registered before any mint could take it) and
        // at DDL time by the two facts in the previous paragraph. The residue
        // is a definition record whose index did NOT register (undecodable
        // record, skipped by `list_index_definitions`): its name is then free
        // for a mint, and `DROP INDEX` of that name would drop the mint.
        //
        // CRASH-RECOVERY LEG. "Before any mint" is only true of the mints THIS
        // method makes. `StorageEngine::open` runs `recover_wal_at_open`
        // first, and a post-checkpoint `CreateTable` entry whose
        // `meta:table:` record never landed (a store written before spec R1
        // §4, whose `log_create_table` appended the entry separately from the
        // schema put, can hold exactly that; since R1 the entry is in the
        // schema's own write group) is replayed through `Catalog::create_table` —
        // which mints its column-flag keys into the still-EMPTY registry,
        // ahead of this pass. So a durable name can already be held when
        // pass 1 reaches it, by a tree that has no record of its own.
        // `register_persisted_art_index` classifies that holder and EVICTS a
        // constraint mint (the durable definition wins, the mint is re-minted
        // onto a free `{key}_{n}` by pass 2 below and backfilled by the row
        // replay), so the invariant holds on the crash-recovery open as well
        // as on the clean one. A PK tree is never evicted.
        //
        // Still ahead of every table's snapshot load / row replay (both run per
        // table in pass 2), so backfill semantics are unchanged: an index
        // registered after the replay would be empty and accept duplicates of
        // pre-restart rows.
        for (index_name, definition) in &persisted_indexes {
            if !tables.iter().any(|(name, _)| name == &definition.table_name) {
                // A definition for a table that no longer exists (or whose
                // schema did not load): skipped, exactly as the per-table
                // filter used to skip it.
                continue;
            }
            self.register_persisted_art_index(index_name, definition);
            if matches!(definition.index_type.as_deref(), Some("gin") | Some("expression")) {
                if let Err(e) = build_gin_index_for_definition(
                    self.storage,
                    index_name,
                    &definition.table_name,
                    &definition.column_name,
                    definition.index_type.as_deref(),
                    &definition.options,
                ) {
                    tracing::warn!("GIN index rebuild for '{}' failed: {}", index_name, e);
                }
            }
        }

        // Pass 2 — per table: PK, column-flag UNIQUEs, constraint records (all
        // constraint-owned, all minted onto a FREE key), FK, then the snapshot
        // load or the row replay.
        for (table_name, schema) in tables {
            self.register_table_indexes(&table_name, &schema);

            // User `CREATE [UNIQUE] INDEX` definitions were registered for this
            // table in pass 1, ahead of every mint above.

            // R4.2 fast path: a valid snapshot whose index set matches the
            // registrations above is bulk-loaded directly into the trees —
            // no row scan, no tuple deserialization.
            // Some indexes are rebuilt from the rows (`IndexForm::needs_rows`).
            let from_rows = art_manager
                .table_index_shapes(&table_name)
                .iter()
                .any(|shape| shape.form.as_ref().is_some_and(|form| form.needs_rows()));
            if let Some((snapshot, marker)) = art_snapshots.get(&table_name).filter(|_| !from_rows) {
                if tail_plan.table_requires_full_scan(&table_name, marker) {
                    if tail_plan.wal_gap {
                        report.wal_gap_fallbacks += 1;
                    }
                    tracing::warn!(
                        "Index rebuild: WAL tail unavailable or DDL-touched for '{}' — falling back to scan",
                        table_name
                    );
                } else {
                    let (touched_rows, tail_max_row_id) = tail_plan.touched_rows_for(&table_name, marker);
                    match self.load_table_from_snapshot_excluding(&table_name, &schema, snapshot, &touched_rows) {
                        Ok((entries, snap_max_row_id)) => {
                            let mut replayed_rows = 0u64;
                            let mut replay_err: Option<Error> = None;
                            for &row_id in &touched_rows {
                                match self.storage.get_row_by_id(&table_name, row_id, &schema) {
                                    Ok(Some(tuple)) => {
                                        if let Err(e) = art_manager.on_insert_tuple(&table_name, row_id, &schema, &tuple)
                                        {
                                            replay_err = Some(Error::storage(format!(
                                                "ART WAL-tail replay failed for '{}' row {}: {}",
                                                table_name, row_id, e
                                            )));
                                            break;
                                        }
                                        replayed_rows += 1;
                                    }
                                    Ok(None) => {}
                                    Err(e) => {
                                        replay_err = Some(e);
                                        break;
                                    }
                                }
                            }
                            if let Some(e) = replay_err {
                                tracing::warn!(
                                    "Index rebuild: WAL-tail replay for '{}' failed ({}) — falling back to scan",
                                    table_name,
                                    e
                                );
                                art_manager.clear_table_indexes(&table_name);
                            } else {
                                let max_id = match (snap_max_row_id, tail_max_row_id) {
                                    (Some(a), Some(b)) => Some(a.max(b)),
                                    (a, b) => a.or(b),
                                };
                                if let Some(max_id) = max_id {
                                    if let Err(e) = self.storage.reseed_row_counter_from_max_row_id(&table_name, max_id) {
                                        tracing::warn!(
                                            "Index rebuild: row-counter reseed for '{}' failed ({})",
                                            table_name,
                                            e
                                        );
                                    }
                                }
                                report.entries_loaded += entries;
                                report.tables_from_snapshot += 1;
                                report.wal_tail_rows_replayed += replayed_rows;
                                total_tables += 1;
                                continue;
                            }
                        }
                        Err(e) => {
                            tracing::warn!(
                                "Index rebuild: snapshot load for '{}' failed ({}) — falling back to scan",
                                table_name,
                                e
                            );
                            // Drop any partially loaded entries; registrations stay.
                            art_manager.clear_table_indexes(&table_name);
                        }
                    }
                }
            }

            // Replay every existing row through on_insert so the indexes
            // know about pre-existing data.
            let backfill = match self.backfill_table_indexes(&table_name, &schema) {
                Ok(backfill) => backfill,
                Err(e) => {
                    tracing::warn!("Index rebuild: scan failed for table {}: {}", table_name, e);
                    continue;
                }
            };
            total_rows += backfill.rows;

            // Reconcile the row-id counter against the highest row id actually
            // scanned. This scan-fallback branch only runs when no valid R4.2
            // index snapshot exists — which is exactly the crash-reopen case
            // where `load_counters` may have seeded `row_counters` from a stale
            // durable `counter:{table}` value (the fast INSERT path only
            // re-persists it every 64 rows, and the unconditional
            // `flush_all_row_counters` runs only on a CLEAN shutdown). Without
            // this, the next INSERT could hand back an already-used row id and
            // silently overwrite an existing `data:` row. An empty table leaves
            // `max_row_id` as None and is correctly a no-op (its durable counter,
            // seeded at 0 by CREATE TABLE, is already correct).
            if let Some(max_id) = backfill.max_row_id {
                if let Err(e) = self.storage.reseed_row_counter_from_max_row_id(&table_name, max_id) {
                    tracing::warn!(
                        "Index rebuild: row-counter reseed for '{}' failed ({}) — a crash \
                         before the next 64-row flush boundary could still reuse a row id",
                        table_name,
                        e
                    );
                }
            }

            report.tables_scanned += 1;
            total_tables += 1;
        }

        self.rebuild_vector_indexes(&persisted_indexes, &vector_sidecars, &tail_plan, &mut report)?;

        report.tables_total = total_tables;
        report.rows_scanned = total_rows;
        report.elapsed_ms = started.elapsed().as_secs_f64() * 1000.0;
        tracing::info!(
            "Index rebuild complete: {} tables ({} from snapshot, {} scanned, {} rows), \
             vector: {} reloaded / {} rebuilt / {} reopened / {} degraded, {:.1}ms",
            report.tables_total,
            report.tables_from_snapshot,
            report.tables_scanned,
            report.rows_scanned,
            report.vector_reloaded,
            report.vector_rebuilt,
            report.vector_reopened_persistent,
            report.vector_degraded,
            report.elapsed_ms,
        );
        self.storage.set_last_index_open_report(report);
        Ok(())
    }

    /// The per-table registration half of pass 2 of [`Self::rebuild_all_indexes`]:
    /// the PK, the column-flag UNIQUEs, the constraint records' UNIQUE indexes
    /// (all constraint-owned, all minted onto a FREE key) and the FKs of
    /// `table_name`, registered EMPTY. The caller fills them
    /// ([`Self::backfill_table_indexes`] or a snapshot load).
    ///
    /// Factored out of `rebuild_all_indexes` (its loop body, verbatim) so a
    /// physical standby's applier registers one table's indexes exactly as an
    /// open would: a table that appears or is re-derived on a standby must end
    /// up with the same registered set a reopen of the same bytes builds. It
    /// keeps the open path's posture — log and continue — because a standby,
    /// like an open, has no statement to return an error to. Durable
    /// `meta:index:` definitions are NOT registered here: that is pass 1
    /// ([`Self::register_index_definition`]), which must run first.
    pub(crate) fn register_table_indexes(&self, table_name: &str, schema: &Schema) {
        let art_manager = self.storage.art_indexes();
        // (Re)register the PK index structure if the table has one.
        let pk_columns: Vec<String> = schema
            .columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect();
        if !pk_columns.is_empty() {
            if let Err(e) = art_manager.create_pk_index(&table_name, &pk_columns) {
                // IndexAlreadyExists is expected if create_table ran in
                // the same process; log at debug, continue.
                tracing::debug!("Index rebuild: PK index for {} already registered: {}", table_name, e);
            }
        }

        // (Re)register UNIQUE indexes (one per UNIQUE non-PK column),
        // through the SAME call `create_table` uses, so the key comes back
        // as the same `{table}_{col}_key` — or, when that name is taken by
        // a durable index registered in pass 1 (or by another table's
        // identically-derived flag), as the same free `{key}_{n}` the DDL
        // minted. Passing the bare column name here once put every
        // table's `email` index under one global key and lost all but the
        // first (see `create_table`); failing on a taken name, as
        // `create_unique_index` does, lost the flag instead.
        for col in &schema.columns {
            if col.unique && !col.primary_key {
                let cols = vec![col.name.clone()];
                // Structural idempotency, the same test as `create_table`:
                // a WAL-recovered `CreateTable` this process replayed
                // before the rebuild already installed this flag's tree,
                // and minting again would add a duplicate `{key}_2`. A user
                // index over the column does NOT satisfy it (the flag would
                // ride on a droppable index, and the registered set would
                // differ from the one `create_table` produced). A read
                // failure registers rather than skips — a second tree only
                // over-enforces.
                if self
                    .constraint_owned_unique_index_on(&table_name, &cols)
                    .unwrap_or(false)
                {
                    tracing::debug!(
                        "Index rebuild: UNIQUE index for {}.{} already registered",
                        table_name,
                        col.name
                    );
                    continue;
                }
                if let Err(e) = art_manager.create_constraint_unique_index(&table_name, &cols, None) {
                    // Not a name clash (those are absorbed by the mint):
                    // this column's UNIQUE constraint is now enforced by
                    // nothing. Loud, because every INSERT will silently
                    // accept duplicates until it is fixed.
                    tracing::warn!(
                        "Index rebuild: UNIQUE index for {}.{} FAILED to register ({}); \
                         the constraint is NOT enforced in this process",
                        table_name,
                        col.name,
                        e
                    );
                }
            }
        }

        // (Re)register FK indexes from persisted constraints — and, from the
        // same load, the table-level UNIQUE indexes. Both are constraint-derived
        // rather than schema-derived, so neither is covered by the
        // `schema.columns` loops above. Registering here (before the snapshot
        // load / row replay below) is what makes a table-level UNIQUE survive a
        // restart AND get backfilled with the table's existing rows; register
        // it after the replay and the tree would be empty, so duplicates
        // against pre-restart rows would be accepted.
        if let Ok(constraints) = self.load_table_constraints(&table_name) {
            // OPEN, not DDL — deliberately log-and-continue, which is
            // TODAY's behaviour and must stay that way. Fail closed on the
            // DDL path only: there is no statement to return an error to
            // here, and a constraint can legitimately be unregisterable on
            // an existing store (RENAME COLUMN / DROP COLUMN never update
            // `TableConstraints`, so a renamed column already leaves a
            // record naming a column that no longer exists — src/lib.rs
            // `AlterTableRenameColumn` / `AlterTableDropColumn` mutate only
            // `schema.columns[i].name`). Turning that into a refusal to
            // open, or into a write block, would permanently brick such a
            // table on restart. Recording it and refusing writes is
            // separately tracked; do NOT "fix" this into a hard failure.
            if let Err(e) = self.register_unique_constraint_indexes(&table_name, &constraints) {
                tracing::error!(
                    "Index rebuild: a UNIQUE constraint of '{}' could NOT be backed by an index ({}); \
                     it is not enforced in this process",
                    table_name,
                    e
                );
            }
            for fk in &constraints.foreign_keys {
                if art_manager.has_fk_index(
                    &fk.table_name,
                    &fk.name,
                    &fk.columns,
                    &fk.references_table,
                    &fk.references_columns,
                ) {
                    continue;
                }
                if let Err(e) = art_manager.create_fk_index(
                    &fk.table_name,
                    &fk.columns,
                    &fk.references_table,
                    &fk.references_columns,
                    Some(&fk.name),
                ) {
                    tracing::debug!("Index rebuild: FK index {} already registered: {}", fk.name, e);
                }
            }
        }
    }

    /// The row-replay half of pass 2 of [`Self::rebuild_all_indexes`]: scan
    /// `table_name` and feed every row through `on_insert`, so the indexes
    /// [`Self::register_table_indexes`] registered hold every stored row. A
    /// stored duplicate of a PRIMARY KEY / UNIQUE value is counted and warned
    /// about, not fatal (only the first such row is indexed). The row counter
    /// is left to the caller: an ordinary open reseeds it durably, a physical
    /// standby in memory only.
    ///
    /// `Err` only when the scan itself fails, before any row was indexed.
    pub(crate) fn backfill_table_indexes(&self, table_name: &str, schema: &Schema) -> Result<TableIndexBackfill> {
        let tuples = self.storage.scan_table_with_schema(table_name, schema)?;
        Ok(self.index_table_rows(table_name, schema, &tuples))
    }

    /// The feed half of [`Self::backfill_table_indexes`].
    pub(crate) fn index_table_rows(
        &self,
        table_name: &str,
        schema: &Schema,
        tuples: &[crate::Tuple],
    ) -> TableIndexBackfill {
        let art_manager = self.storage.art_indexes();
        let mut backfill = TableIndexBackfill::default();
        for tuple in tuples {
            let row_id = match tuple.row_id {
                Some(id) => id,
                None => continue,
            };
            backfill.max_row_id = Some(backfill.max_row_id.map_or(row_id, |m| m.max(row_id)));
            let mut col_values = std::collections::HashMap::with_capacity(schema.columns.len());
            for (idx, col) in schema.columns.iter().enumerate() {
                if let Some(v) = tuple.values.get(idx) {
                    col_values.insert(col.name.clone(), v.clone());
                }
            }
            if let Err(e) = art_manager.on_insert_stored(table_name, row_id, &col_values) {
                if matches!(e, super::art_index::ArtIndexError::DuplicateKey(_)) {
                    backfill.duplicate_rows += 1;
                }
                tracing::debug!(
                    "Index rebuild: on_insert skipped for {} row {}: {}",
                    table_name,
                    row_id,
                    e
                );
            }
            backfill.rows += 1;
        }
        // Stored rows that repeat a PRIMARY KEY / UNIQUE value. Constraint
        // checks keep these out today, but releases before 4.41.1 could
        // admit them for TEXT keys that are a prefix of other keys. The
        // rows stay readable through scans; only the first is indexed.
        if backfill.duplicate_rows > 0 {
            tracing::warn!(
                "Index rebuild: {} row(s) of '{}' repeat a PRIMARY KEY or UNIQUE value of an earlier row and \
                 are not indexed. Earlier releases could accept such duplicates (see CHANGELOG 4.41.1); list \
                 them with SELECT <key>, count(*) FROM {} GROUP BY <key> HAVING count(*) > 1",
                backfill.duplicate_rows,
                table_name,
                table_name
            );
        }
        backfill
    }

    /// Register ONE durable `meta:index:` definition as pass 1 of
    /// [`Self::rebuild_all_indexes`] does (`register_persisted_art_index`): under
    /// its recorded name, evicting a constraint mint that squats it. The tree
    /// is registered empty; the caller backfills it. Vector and DDL-only
    /// families are not ART indexes and are left alone.
    ///
    /// For a physical standby's applier, which registers a replicated
    /// `CREATE INDEX` without a reopen.
    #[cfg_attr(not(feature = "ha-tier1"), allow(dead_code))]
    pub(crate) fn register_index_definition(&self, index_name: &str, definition: &PersistedIndexDefinition) {
        self.register_persisted_art_index(index_name, definition);
    }

    /// (Re)register one user-created scalar secondary index from its durable
    /// `meta:index:` definition — pass 1 of [`Self::rebuild_all_indexes`].
    ///
    /// Registered under the RECORDED name, in the relation namespace
    /// (`create_unique_index` / `create_manual_index` with an explicit name):
    /// a user index that came back under any other name could never be found
    /// by `DROP INDEX`. Runs before any constraint key is minted BY THE
    /// REBUILD, so the name can already be taken in two ways only, which
    /// [`Self::evict_mint_squatting_persisted_name`] tells apart before the
    /// registration is attempted: a re-registration of this same definition in
    /// this same process (benign — the `IndexAlreadyExists` arms below classify
    /// it), or a constraint key minted by a WAL-replayed `CreateTable` BEFORE
    /// the rebuild ran (the crash-recovery leg of the pass-1 invariant in
    /// [`Self::rebuild_all_indexes`] — evicted, so the durable name wins).
    ///
    /// Log-and-continue, like the rest of the open path: there is no statement
    /// to return an error to.
    fn register_persisted_art_index(&self, index_name: &str, definition: &PersistedIndexDefinition) {
        let art_manager = self.storage.art_indexes();
        let table_name = definition.table_name.as_str();
        // Multi-column, partial and expression indexes (`index_form`).
        match super::index_form::register_shaped_definition(self, self.storage, index_name, definition) {
            Ok(true) => return,
            Ok(false) => {}
            Err(e) => {
                tracing::warn!(
                    "Index rebuild: index '{}' on '{}' FAILED to register ({}); it stays recorded, no query \
                     reads through it and it enforces nothing until it is dropped and created again",
                    index_name,
                    table_name,
                    e
                );
                return;
            }
        }
        if !matches!(definition.index_type.as_deref(), None | Some("art" | "btree" | "hash")) {
            // Vector families are reopened by `rebuild_vector_indexes`;
            // DDL-only families (gin / gist) never had a backing index.
            return;
        }
        let columns = vec![definition.column_name.clone()];
        // `CREATE UNIQUE INDEX` persists `IndexOption::Unique(true)` in the
        // definition; it must come back as a UNIQUE index, not a plain
        // secondary one, or the constraint the user created would be enforced
        // only until the first restart. Registered ahead of the snapshot load /
        // row replay for the same reason the constraint indexes are: an index
        // registered afterwards is empty, so duplicates of pre-restart rows
        // would be accepted.
        if let Some(unique_columns) =
            crate::sql::executor::ddl::unique_index_columns(&definition.options, &definition.column_name)
        {
            self.evict_mint_squatting_persisted_name(index_name, definition, &unique_columns, true);
            if let Err(e) = art_manager.create_unique_index(table_name, &unique_columns, Some(index_name)) {
                if art_manager.has_unique_index_on(table_name, &unique_columns) {
                    tracing::debug!("Index rebuild: unique index {} already registered", index_name);
                } else {
                    tracing::warn!(
                        "Index rebuild: UNIQUE index '{}' on {}.{} FAILED to register ({}); \
                         the constraint is NOT enforced in this process",
                        index_name,
                        table_name,
                        definition.column_name,
                        e
                    );
                }
            }
            return;
        }
        self.evict_mint_squatting_persisted_name(index_name, definition, &columns, false);
        if let Err(e) = art_manager.create_manual_index(index_name, table_name, &columns) {
            // IndexAlreadyExists is expected when CREATE INDEX ran earlier in
            // this same process. Anything else is a real degradation — the
            // index stays unregistered and queries silently full-scan — so it
            // must be surfaced, not swallowed at debug level.
            if matches!(e, super::art_index::ArtIndexError::IndexAlreadyExists(_)) {
                tracing::debug!("Index rebuild: manual index {} already registered", index_name);
            } else {
                tracing::warn!(
                    "Index rebuild: manual index '{}' on {}.{} FAILED to register ({}); \
                     queries will full-scan until it is rebuilt with CREATE INDEX",
                    index_name,
                    table_name,
                    definition.column_name,
                    e
                );
            }
        }
    }

    /// DURABLE WINS — the crash-recovery leg of the pass-1 invariant of
    /// [`Self::rebuild_all_indexes`] (see "DROP INDEX INVARIANT" there).
    ///
    /// Pass 1 registers every `meta:index:` definition under its recorded
    /// name before the rebuild mints any constraint key. That ordering is only
    /// as good as what ran BEFORE the rebuild: `recover_wal_at_open` replays a
    /// post-checkpoint `CreateTable` whose `meta:table:` record never landed
    /// through `Catalog::create_table`, which mints the table's column-flag
    /// keys into the fresh registry first. `CREATE UNIQUE INDEX
    /// acct_role_name_key ON z (x)` (durable, checkpointed) then finds its own
    /// name held by the replayed `acct_role (name UNIQUE)` flag, and with no
    /// eviction the user's index is registered by NOTHING — `z.x` accepts
    /// duplicates for the life of the process while `DROP INDEX
    /// acct_role_name_key` would drop the CONSTRAINT's tree.
    ///
    /// The holder is classified STRUCTURALLY, never by error kind:
    ///
    /// * No holder — nothing to do.
    /// * The holder IS this definition (same table, same column set, the kind
    ///   this definition registers as): a re-registration in this same
    ///   process. Left alone; the caller's `IndexAlreadyExists` arm logs it at
    ///   debug, exactly as before. "Has a `meta:index:` record" collapses to
    ///   this test: the record is keyed by NAME and there is exactly one per
    ///   name — the one being registered — so a holder that does not match it
    ///   was not registered from a record, i.e. it is a mint.
    /// * A PRIMARY KEY holder is NEVER evicted (a table without its PK tree is
    ///   worse than a user index without a tree); logged at warn, and the
    ///   caller's warn arm then reports the user index as unregistered.
    /// * A UNIQUE holder is a constraint-owned mint: `drop_index` it, then the
    ///   caller registers the durable definition under its own name. The mint
    ///   is EMPTY at this point (the WAL replay writes rows to RocksDB only;
    ///   nothing has been fed through `on_insert` before the rebuild), so
    ///   nothing is lost by dropping rather than renaming — there is no
    ///   single-index rename primitive on the manager and one is not worth
    ///   adding for a tree with no entries. Pass 2 of the rebuild then asks
    ///   [`Self::constraint_owned_unique_index_on`] for the replayed table's
    ///   flag, finds the column set no longer constraint-owned (the durable
    ///   holder has a record, so it does not count), re-mints onto the
    ///   smallest free `{key}_{n}` — the durable name is taken now — and the
    ///   table's row replay backfills it. The constraint ends up enforced by
    ///   exactly one tree, the user index by exactly one tree, and `DROP
    ///   INDEX` of the recorded name touches only the user's.
    /// * A FOREIGN KEY or MANUAL holder is not re-mintable by pass 2
    ///   (`create_fk_index` refuses a taken name; nothing re-registers a
    ///   manual tree), so evicting it would trade one missing index for
    ///   another. Left alone at warn — today's behaviour.
    pub(super) fn evict_mint_squatting_persisted_name(
        &self,
        index_name: &str,
        definition: &PersistedIndexDefinition,
        definition_columns: &[String],
        definition_is_unique: bool,
    ) {
        use crate::storage::ArtIndexType;

        let art_manager = self.storage.art_indexes();
        let Some((holder_kind, holder_table)) = art_manager.index_kind_and_table(index_name) else {
            return;
        };
        let holder_columns: Vec<String> = art_manager
            .list_table_indexes(&holder_table)
            .into_iter()
            .find(|(name, _, _)| name == index_name)
            .map(|(_, _, cols)| cols)
            .unwrap_or_default();

        let expected_kind = if definition_is_unique {
            ArtIndexType::Unique
        } else {
            ArtIndexType::Manual
        };
        let same_columns = holder_columns.len() == definition_columns.len()
            && holder_columns
                .iter()
                .zip(definition_columns)
                .all(|(a, b)| a.eq_ignore_ascii_case(b));
        if holder_table == definition.table_name && holder_kind == expected_kind && same_columns {
            // This definition, already registered in this process.
            return;
        }

        match holder_kind {
            ArtIndexType::PrimaryKey => {
                tracing::warn!(
                    "Index rebuild: the recorded index name '{}' ({}.{}) is held by the PRIMARY KEY \
                     index of '{}'; a PK tree is never evicted, so the user index will not register",
                    index_name,
                    definition.table_name,
                    definition_columns.join(", "),
                    holder_table
                );
            }
            ArtIndexType::Unique => match art_manager.drop_index(index_name) {
                Ok(()) => {
                    tracing::warn!(
                        "Index rebuild: the recorded index name '{}' ({}.{}) was held by a constraint \
                         index minted for {}({}) before the rebuild ran (WAL-replayed CreateTable); \
                         the mint is evicted so the durable definition keeps its name, and the \
                         constraint is re-minted onto a free key",
                        index_name,
                        definition.table_name,
                        definition_columns.join(", "),
                        holder_table,
                        holder_columns.join(", ")
                    );
                }
                Err(e) => {
                    tracing::warn!(
                        "Index rebuild: could not evict the constraint index squatting the recorded \
                         name '{}' ({}.{}): {}",
                        index_name,
                        definition.table_name,
                        definition_columns.join(", "),
                        e
                    );
                }
            },
            ArtIndexType::ForeignKey | ArtIndexType::Manual => {
                tracing::warn!(
                    "Index rebuild: the recorded index name '{}' ({}.{}) is held by a {} index of \
                     '{}' that pass 2 cannot re-mint; left in place, so the user index will not register",
                    index_name,
                    definition.table_name,
                    definition_columns.join(", "),
                    holder_kind,
                    holder_table
                );
            }
        }
    }

    /// R4.2: load one table's ART indexes from a snapshot. Fails (and the
    /// caller falls back to the scan rebuild) when the snapshot's index set
    /// does not exactly match the registered set — e.g. an index was created
    /// or dropped between the checkpoint and a crash.
    #[allow(dead_code)]
    fn load_table_from_snapshot(
        &self,
        table_name: &str,
        schema: &Schema,
        snapshot: &super::index_snapshot::ArtTableSnapshot,
    ) -> Result<u64> {
        let empty = std::collections::HashSet::new();
        let (loaded, _) = self.load_table_from_snapshot_excluding(table_name, schema, snapshot, &empty)?;
        Ok(loaded)
    }

    fn load_table_from_snapshot_excluding(
        &self,
        table_name: &str,
        schema: &Schema,
        snapshot: &super::index_snapshot::ArtTableSnapshot,
        excluded_row_ids: &std::collections::HashSet<u64>,
    ) -> Result<(u64, Option<u64>)> {
        use super::art_manager::index_type_tag;

        let art_manager = self.storage.art_indexes();
        let mut registered: Vec<(String, u8, Vec<String>)> = art_manager
            .list_table_indexes(table_name)
            .into_iter()
            .map(|(name, index_type, columns)| (name, index_type_tag(index_type), columns))
            .collect();
        registered.sort_by(|a, b| a.0.cmp(&b.0));
        let snapshotted: Vec<(String, u8, Vec<String>)> = snapshot
            .indexes
            .iter()
            .map(|s| (s.name.clone(), s.index_type, s.columns.clone()))
            .collect();
        if registered != snapshotted {
            return Err(Error::storage(format!(
                "snapshot index set mismatch (registered {:?} vs snapshot {:?})",
                registered.iter().map(|(n, _, _)| n).collect::<Vec<_>>(),
                snapshotted.iter().map(|(n, _, _)| n).collect::<Vec<_>>(),
            )));
        }

        // Byte width for dense-int PK stats (single-column integer PKs only).
        let pk_int_width = {
            let pk_cols: Vec<&crate::Column> = schema.columns.iter().filter(|c| c.primary_key).collect();
            match pk_cols.as_slice() {
                [col] => match col.data_type {
                    DataType::Int2 => Some(2),
                    DataType::Int4 => Some(4),
                    DataType::Int8 => Some(8),
                    _ => None,
                },
                _ => None,
            }
        };

        let mut loaded: u64 = 0;
        let mut max_row_id: Option<u64> = None;
        for index_snapshot in &snapshot.indexes {
            let width = if index_snapshot.index_type == index_type_tag(crate::storage::ArtIndexType::PrimaryKey) {
                pk_int_width
            } else {
                None
            };
            let (count, idx_max) = art_manager
                .load_index_entries_excluding(&index_snapshot.name, &index_snapshot.entries, width, excluded_row_ids)
                .map_err(|e| Error::storage(format!("loading '{}': {}", index_snapshot.name, e)))?;
            loaded += count as u64;
            if let Some(m) = idx_max {
                max_row_id = Some(max_row_id.map_or(m, |cur| cur.max(m)));
            }
        }
        Ok((loaded, max_row_id))
    }

    fn rebuild_vector_indexes(
        &self,
        indexes: &[(String, PersistedIndexDefinition)],
        sidecars: &std::collections::HashMap<
            String,
            (
                super::index_snapshot::VectorGraphSidecar,
                super::index_snapshot::SnapshotMarkerV2,
            ),
        >,
        tail_plan: &super::index_wal_replay::WalTailPlan,
        report: &mut super::index_snapshot::IndexOpenReport,
    ) -> Result<()> {
        let dump_dir = self.storage.hnsw_snapshot_dir();
        for (index_name, definition) in indexes {
            // Shared classifier, not a local tag list: this used to be a
            // `matches!` copy of the same mapping `handle_create_index` and
            // `handle_drop_index` each kept privately, and they drifted.
            if index_family(definition.index_type.as_deref()) != Some(IndexFamily::Vector) {
                continue;
            }
            if self.storage.has_partitions()
                && super::partition_catalog::partition_tier(self.storage, &definition.table_name)?
                    .is_some_and(|st| st.tier == crate::sql::partition::PartitionTier::Cold)
            {
                // Cold (SMFI_ONLY) partitions keep their rows and index definition,
                // skipping HNSW reload until promoted back to HOT or WARM.
                continue;
            }

            // A previous failed persistent reopen can fence this table. Never
            // register another usable graph over the same unavailable rows.
            if let Err(error) = self.storage.check_table_available(&definition.table_name) {
                self.storage
                    .vector_indexes()
                    .mark_degraded(index_name, error.to_string());
                report.vector_degraded += 1;
                continue;
            }
            let schema = match self.get_table_schema(&definition.table_name) {
                Ok(schema) => schema,
                Err(e) => {
                    tracing::warn!(
                        "Vector index rebuild: skipping {} — schema load failed: {}",
                        index_name,
                        e
                    );
                    self.storage
                        .vector_indexes()
                        .mark_degraded(index_name, format!("schema load failed at open: {e}"));
                    report.vector_degraded += 1;
                    continue;
                }
            };
            let Some(column) = schema.get_column(&definition.column_name) else {
                tracing::warn!(
                    "Vector index rebuild: skipping {} — column {}.{} not found",
                    index_name,
                    definition.table_name,
                    definition.column_name
                );
                continue;
            };
            let DataType::Vector(dimension) = &column.data_type else {
                tracing::warn!(
                    "Vector index rebuild: skipping {} — {}.{} is not VECTOR",
                    index_name,
                    definition.table_name,
                    definition.column_name
                );
                continue;
            };

            let vector_indexes = self.storage.vector_indexes();
            if vector_indexes.index_exists(index_name) {
                continue;
            }

            // R4.2 / R5.V2: reopen RocksDB-backed persistent indexes in place
            // instead of downgrading them to a rebuilt in-memory Standard
            // index (the catalog downgrade flagged by the fastest-HTAP audit).
            if matches!(definition.index_type.as_deref(), Some("persistent_hnsw")) {
                #[cfg(feature = "vector-persist")]
                let reopened = {
                    let metric = vector_distance_metric(&definition.options);
                    let config = super::vector_index::PersistentVectorConfig {
                        dimension: *dimension,
                        distance_metric: metric,
                        pq_enabled: false,
                        rerank_precision: "f32".to_string(),
                    };
                    vector_indexes.reopen_persistent_index(
                        index_name,
                        &definition.table_name,
                        &definition.column_name,
                        config,
                        std::sync::Arc::clone(&self.storage.db),
                        std::sync::Arc::clone(self.storage.write_gate()),
                    )
                };
                #[cfg(not(feature = "vector-persist"))]
                let reopened: Result<()> = Err(Error::storage(
                    "persistent vector reopen requires the vector-persist feature",
                ));
                match reopened {
                    Ok(()) => {
                        report.vector_reopened_persistent += 1;
                        continue;
                    }
                    Err(e) => {
                        let reason = format!("persistent index '{index_name}' reopen failed: {e}");
                        tracing::warn!("{reason}; fencing its table instead of changing the backend");
                        // No graph mutation/repair writes on this failure path.
                        // Missing registration would otherwise let later writes
                        // omit this persistent index's authoritative row images.
                        let _ = self.storage.quarantine_generic_indexes(&definition.table_name, &reason);
                        vector_indexes.mark_degraded(index_name, reason);
                        report.vector_degraded += 1;
                        continue;
                    }
                }
            }

            // R4.2 + N-L02 fast path: reload a dumped HNSW graph and replay any
            // WAL-tail row mutations instead of rebuilding from a full scan.
            if matches!(definition.index_type.as_deref(), Some("hnsw")) {
                // A dump of another table is not this index: it was taken before a rename,
                // or under a release that left the index with the old name's table, whose
                // rows it then has and misses. The definition is right in both cases.
                let sidecar = sidecars.get(index_name).filter(|(sidecar, _)| {
                    let same = sidecar.table_name == definition.table_name
                        && sidecar.column_name.eq_ignore_ascii_case(&definition.column_name);
                    if !same {
                        tracing::info!(
                            "vector index '{}' on '{}.{}': its graph dump is of '{}.{}'; rebuilding from rows",
                            index_name,
                            definition.table_name,
                            definition.column_name,
                            sidecar.table_name,
                            sidecar.column_name
                        );
                    }
                    same
                });
                if let (Some((sidecar, marker)), Some(dir)) = (sidecar, dump_dir.as_ref()) {
                    if tail_plan.table_requires_full_scan(&definition.table_name, marker) {
                        tracing::warn!(
                            "Vector index rebuild: WAL tail unavailable or DDL-touched for '{}' — rebuilding from rows",
                            index_name
                        );
                    } else {
                        let reload_started = std::time::Instant::now();
                        match vector_indexes.reload_standard_index(sidecar, dir) {
                            Ok(()) => {
                                let (touched_rows, _) = tail_plan.touched_rows_for(&definition.table_name, marker);
                                let col_idx = schema.get_column_index(&definition.column_name);
                                let mut tail_err: Option<Error> = None;
                                for &row_id in &touched_rows {
                                    if let Err(e) = vector_indexes.delete_vector_if_present(index_name, row_id) {
                                        tail_err = Some(e);
                                        break;
                                    }
                                    match self.storage.get_row_by_id(&definition.table_name, row_id, &schema) {
                                        Ok(Some(tuple)) => {
                                            if let Some(idx) = col_idx {
                                                if let Some(crate::Value::Vector(vec_val)) = tuple.values.get(idx) {
                                                    if let Err(e) =
                                                        vector_indexes.insert_vector(index_name, row_id, vec_val)
                                                    {
                                                        tail_err = Some(e);
                                                        break;
                                                    }
                                                }
                                            }
                                        }
                                        Ok(None) => {}
                                        Err(e) => {
                                            tail_err = Some(e);
                                            break;
                                        }
                                    }
                                }
                                if let Some(e) = tail_err {
                                    let _ = vector_indexes.drop_index(index_name);
                                    tracing::warn!(
                                        "Vector index rebuild: WAL-tail replay for '{}' failed: {} — rebuilding from rows",
                                        index_name,
                                        e
                                    );
                                } else {
                                    report.vector_reloaded += 1;
                                    tracing::info!(
                                        "vector index '{}' reloaded from its graph dump ({} points, {} WAL-tail rows) in {:.1}ms",
                                        index_name,
                                        sidecar.id_mapping.len(),
                                        touched_rows.len(),
                                        reload_started.elapsed().as_secs_f64() * 1000.0
                                    );
                                    continue;
                                }
                            }
                            Err(e) => {
                                // Surface loudly and fall back to the full rebuild —
                                // never leave a silently empty index behind.
                                tracing::warn!(
                                    "Vector index rebuild: graph reload of '{}' failed: {} — rebuilding from rows",
                                    index_name,
                                    e
                                );
                            }
                        }
                    }
                }
            }

            let metric = vector_distance_metric(&definition.options);
            // R5.V6: rebuild with the same construction parameters the index
            // was created with — persisted `WITH (m = .., ef_construction = ..)`
            // options first, the `[vector]` config section as the default.
            let rebuild_started = std::time::Instant::now();
            let (m, ef_construction) = hnsw_construction_params(index_name, &definition.options, self.storage.config());
            if let Err(e) = vector_indexes.create_index_with_params(
                index_name.clone(),
                definition.table_name.clone(),
                definition.column_name.clone(),
                *dimension,
                metric,
                m,
                ef_construction,
            ) {
                tracing::warn!("Vector index rebuild: create {} failed: {}", index_name, e);
                vector_indexes.mark_degraded(index_name, format!("create failed at open: {e}"));
                report.vector_degraded += 1;
                continue;
            }

            let vectors = match self.collect_existing_vectors(
                &schema,
                &definition.table_name,
                &definition.column_name,
                *dimension,
            ) {
                Ok(vectors) => vectors,
                Err(e) => {
                    let _ = vector_indexes.drop_index(index_name);
                    tracing::warn!("Vector index rebuild: scan {} failed: {}", index_name, e);
                    vector_indexes.mark_degraded(index_name, format!("backfill scan failed at open: {e}"));
                    report.vector_degraded += 1;
                    continue;
                }
            };
            if let Err(e) = vector_indexes.insert_vectors_batch(index_name, &vectors) {
                let _ = vector_indexes.drop_index(index_name);
                tracing::warn!("Vector index rebuild: backfill {} failed: {}", index_name, e);
                vector_indexes.mark_degraded(index_name, format!("backfill failed at open: {e}"));
                report.vector_degraded += 1;
                continue;
            }
            vector_indexes.clear_degraded(index_name);
            report.vector_rebuilt += 1;
            // Sprinter 66aeb488f312: a rebuild costs open time in proportion to
            // the index (always, on an encrypted store, which writes no graph
            // dump); say how much, per index.
            tracing::info!(
                "vector index '{}' rebuilt from {} rows in {:.1}ms (dim {}, m {}, ef_construction {}){}",
                index_name,
                vectors.len(),
                rebuild_started.elapsed().as_secs_f64() * 1000.0,
                dimension,
                m,
                ef_construction,
                if self.storage.is_encrypted() {
                    "; at-rest encryption writes no HNSW graph dump, so this index is rebuilt at every open"
                } else {
                    ""
                }
            );
        }
        Ok(())
    }

    fn collect_existing_vectors(
        &self,
        schema: &Schema,
        table_name: &str,
        column_name: &str,
        dimension: usize,
    ) -> Result<Vec<(u64, crate::vector::Vector)>> {
        let col_idx = schema
            .get_column_index(column_name)
            .ok_or_else(|| Error::query_execution(format!("Column '{}' not found in schema", column_name)))?;
        let tuples = self
            .storage
            .scan_table_with_schema_columns(table_name, schema, &[col_idx])?;
        let mut vectors = Vec::with_capacity(tuples.len());

        for tuple in tuples {
            match tuple.values.get(col_idx) {
                Some(Value::Vector(vec)) => {
                    if vec.len() != dimension {
                        return Err(Error::query_execution(format!(
                            "Vector dimension mismatch while rebuilding '{}.{}': expected {}, got {}",
                            table_name,
                            column_name,
                            dimension,
                            vec.len()
                        )));
                    }
                    let row_id = tuple.row_id.ok_or_else(|| {
                        Error::query_execution(format!(
                            "Cannot rebuild vector index on '{}.{}' from tuple without row_id",
                            table_name, column_name
                        ))
                    })?;
                    vectors.push((row_id, vec.clone()));
                }
                Some(Value::Null) | None => {}
                Some(other) => {
                    return Err(Error::query_execution(format!(
                        "Cannot rebuild vector index on '{}.{}' from non-vector value {:?}",
                        table_name, column_name, other
                    )))
                }
            }
        }

        Ok(vectors)
    }

    /// Rename a table atomically
    ///
    /// This operation renames a table by updating its metadata and moving all data rows
    /// to use the new table name.
    ///
    /// Everything keyed by the table NAME moves with it: the schema record, the
    /// row counter, the data rows, the compression config/stats, the ART index
    /// entries and their `meta:index:` definitions, the trigger records, and —
    /// via [`Self::move_table_side_records`] — the CONSTRAINT record
    /// (`table_constraints:{t}`: CHECK, FOREIGN KEY, table-level UNIQUE), the
    /// IDENTITY record and the partition registry links. A record left behind is
    /// a rule that silently stops being enforced under the new name, so this is
    /// the single place every rename caller gets them from.
    ///
    /// This is the USER-VISIBLE rename (`ALTER TABLE … RENAME TO`, `SET SCHEMA`):
    /// the relation keeps its identity and everything that describes it follows.
    /// The internal three-step swap of a CONCURRENT materialized-view refresh is
    /// a different operation and uses [`Self::rename_table_data_swap`].
    pub fn rename_table(&self, old_name: &str, new_name: &str) -> Result<()> {
        if super::internal_relations::is_hidden_storage_table(old_name)
            || super::internal_relations::is_hidden_storage_table(new_name)
        {
            return Err(Error::query_execution(format!(
                "Cannot rename internal storage table '{}'",
                if super::internal_relations::is_hidden_storage_table(old_name) {
                    old_name
                } else {
                    new_name
                }
            )));
        }
        Self::refuse_unstorable_table_name(new_name)?;
        // Check that new table name is not already in use (MAIN's catalog —
        // `rename_table_inner` refuses a branch session).
        if self.main_table_exists(new_name)? {
            return Err(Error::query_execution(format!("Table '{}' already exists", new_name)));
        }
        self.rename_table_inner(old_name, new_name, true)
    }

    /// Physical relocation of a table's STORAGE under a new key, WITHOUT
    /// carrying the per-table side records (`table_constraints:{t}`, the
    /// IDENTITY record, the partition registry links).
    ///
    /// This exists for exactly one caller: the three-step swap of a CONCURRENT
    /// `REFRESH MATERIALIZED VIEW` (`__mv_v` → `__mv_v__old_<ts>` → dropped,
    /// `__mv_v__temp_<ts>` → `__mv_v`). There the two renames are not a relation
    /// changing its name — they are the view's DATA being replaced under a
    /// stable name — so a side record belongs to the NAME `__mv_v`, not to the
    /// row set moving through it. Carrying them would walk the MV's records onto
    /// the backup table and drop them with it, silently, once per refresh.
    ///
    /// Verified when this split was made: an MV data table cannot own such a
    /// record today. It is created by [`Self::create_table`], which writes only
    /// the schema, the counter and the PK/UNIQUE ART indexes; every writer of a
    /// side record (`save_table_constraints`, `register_identity_columns`,
    /// `register_partition_child`) is a CREATE/ALTER TABLE arm in `lib.rs` keyed
    /// by a user table name. So today this is a no-op difference — and the point
    /// of the split is that it STAYS one if that ever changes.
    ///
    /// Everything else the rename carries (schema record, counter, data rows,
    /// compression config/stats, ART entries + `meta:index:` definitions,
    /// triggers, the schema caches) still moves: those describe the row set.
    pub(crate) fn rename_table_data_swap(&self, old_name: &str, new_name: &str) -> Result<()> {
        if self.main_table_exists(new_name)? {
            return Err(Error::query_execution(format!("Table '{}' already exists", new_name)));
        }
        self.rename_table_inner(old_name, new_name, false)
    }

    /// Replay-path rename: WAL replay re-applies operations onto a state
    /// where earlier entries have already resurrected the old name AND the
    /// checkpointed data already contains the new name — so the
    /// target-must-not-exist validation must not apply (the re-moved keys are
    /// byte-identical). Runtime callers go through `rename_table`.
    ///
    /// Moves the side records, like the user-visible rename it replays. The MV
    /// swap logs renames too, but its tables own no side records (see
    /// `rename_table_data_swap`), so replaying one moves nothing either way.
    pub(crate) fn rename_table_replay(&self, old_name: &str, new_name: &str) -> Result<()> {
        self.rename_table_inner(old_name, new_name, true)
    }

    fn rename_table_inner(&self, old_name: &str, new_name: &str, move_side_records: bool) -> Result<()> {
        // sprinter 6bc4a4040eb7 (phase B3): MAIN's catalog only — a rename on
        // a branch is refused by the branch DDL layer; this is the backstop.
        let _ddl = self
            .storage
            .main_catalog_write(&[old_name, new_name], "ALTER TABLE … RENAME TO")?;
        // Check that old table exists
        if !self.main_table_exists(old_name)? {
            return Err(Error::query_execution(format!("Table '{}' does not exist", old_name)));
        }
        if !crate::sql::temp_tables::is_temp_key(old_name) {
            self.storage.materialize_mvcc_branches_up_to(u64::MAX, Some(old_name))?;
        }

        // In a transaction the rows and what else is read from the store by name stay where
        // they are until the commit, and so does everything in memory.
        let in_transaction = match super::ddl_journal::current() {
            Some(journal) => Some(super::table_moves::StagedRename::prepare(
                self.storage,
                &journal,
                old_name,
                new_name,
            )?),
            None => None,
        };

        // Get the schema from old table
        let schema = self.main_table_schema(old_name)?;

        // Get current row counter
        let old_counter_key = Self::table_counter_key(old_name);
        let counter_value = match (&in_transaction, self.storage.get(&old_counter_key)?) {
            (Some(rename), _) => bincode::serialize(&rename.counter)
                .map_err(|e| Error::storage(format!("Failed to serialize counter: {}", e)))?,
            (None, Some(data)) => data,
            (None, None) => {
                // Default to 0 if counter doesn't exist
                bincode::serialize(&0u64).map_err(|e| Error::storage(format!("Failed to serialize counter: {}", e)))?
            }
        };

        // Get compression config if it exists
        let compression_config = self.get_compression_config(old_name)?;

        // Get compression stats if they exist
        let compression_stats = self.get_compression_stats(old_name)?;

        // The entire rename — new metadata + counter, every data row moved,
        // all old keys removed, and (spec R5.3) the compression records, the
        // index-definition rewrites and the trigger records — lands in ONE atomic
        // RocksDB write. The last three used to be writes of their own after it: a
        // kill 14-30 ms in left the renamed table without its secondary indexes
        // and its triggers.
        //
        // The previous implementation moved rows via per-row
        // `storage.put()` + `storage.delete()`, which had two bugs (the same
        // family as the c478286 DROP-TABLE stall):
        //   1. every `delete()` appends a logical-WAL entry with a synchronous
        //      fdatasync — a 50k-row RENAME was ~50k fsyncs: 15+ minutes,
        //      non-cancellable (the statement runs on after client disconnect),
        //      and it monopolized the WAL writer ("server wedged").
        //   2. `put()` re-encrypts the value bytes, but the iterator yields the
        //      *stored* (already-encrypted) form — with encryption enabled every
        //      moved row was double-encrypted and unreadable after the rename.
        // Raw batched writes fix both, and make a crash mid-rename atomic
        // instead of leaving two half-tables.
        //
        // NOTE: rename is not logged to the logical WAL as a DDL op (no
        // WalOperation::RenameTable exists) — true before this change too; the
        // per-row Delete entries a standby used to receive only deleted the old
        // rows there without creating the new ones. Proper rename DDL logging
        // is tracked in docs/plans/PERF_STABILITY_2026_07 (C-II).
        let new_metadata_key = Self::table_metadata_key(new_name);
        let schema_bytes =
            bincode::serialize(&schema).map_err(|e| Error::storage(format!("Failed to serialize schema: {}", e)))?;
        let new_counter_key = Self::table_counter_key(new_name);
        // sprinter 6bc4a4040eb7 (B3 fix pass): a renamed table is the same
        // table — its incarnation id moves with it, in the batch that moves its
        // schema, whichever rename this is (the MV swap and WAL replay too).
        let mut incarnation = self.storage.get(&Self::table_incarnation_key(old_name))?;
        let keeps_history = in_transaction.as_ref().is_none_or(|rename| rename.leaves_store_name);
        let lineage_incarnation: Option<u64> =
            if move_side_records && keeps_history && self.storage.time_travel_enabled() {
                let decoded = incarnation
                    .as_deref()
                    .and_then(|b| bincode::deserialize::<u64>(b).ok())
                    .unwrap_or_else(super::branch_catalog::fresh_table_incarnation);
                if incarnation.is_none() {
                    incarnation = bincode::serialize(&decoded).ok();
                }
                Some(decoded)
            } else {
                None
            };

        // The two values this batch SYNTHESIZES — the schema blob and the row
        // counter — are in-memory plaintext (`schema_bytes` was just serialized
        // above; `counter_value` came back from `storage.get`, which DECODES).
        // Every other writer of `meta:table:{t}` and `counter:{t}` stores them
        // sealed: `create_table` / `update_table_schema` write the schema through
        // `StorageEngine::put`, and the counter goes through `put_internal`
        // (`flush_row_counter`), the transaction commit batch and the fast batch.
        // This batch must agree with them, because the stored form of a value is
        // a property of the KEY it lands under, not of which function wrote it.
        //
        // Sealing here — rather than copying the old keys' stored bytes across,
        // the way the per-row loop below correctly does — is what makes both keys
        // come out in the canonical form whichever form the source had, and it is
        // the only option for the counter's `None` arm above, which synthesizes a
        // fresh `0u64` with no old key to copy from.
        //
        // `tde::seal` is the same one rule every other writer uses, and it is
        // `Cow::Borrowed` — no allocation, no copy — when encryption is off.
        let key_manager = self.storage.key_manager_arc();
        let stored_schema = super::tde::seal(key_manager.as_deref(), &schema_bytes)?;
        let stored_counter = super::tde::seal(key_manager.as_deref(), &counter_value)?;

        let mut ddl = super::DdlBatch::new(self.storage);
        // Copy the compression records to the new name (the old ones are deleted below).
        if let Some(config) = &compression_config {
            let value = bincode::serialize(config)
                .map_err(|e| Error::storage(format!("Failed to serialize compression config: {}", e)))?;
            ddl.put(Self::compression_config_key(new_name), &value)?;
        }
        if let Some(stats) = &compression_stats {
            let value = bincode::serialize(stats)
                .map_err(|e| Error::storage(format!("Failed to serialize compression stats: {}", e)))?;
            ddl.put(Self::compression_stats_key(new_name), &value)?;
        }
        let batch = ddl.batch_mut();
        batch.put(&new_metadata_key, stored_schema.as_ref());
        batch.put(&new_counter_key, stored_counter.as_ref());
        match &incarnation {
            Some(value) => batch.put(
                Self::table_incarnation_key(new_name),
                super::tde::seal(key_manager.as_deref(), value)?.as_ref(),
            ),
            None => batch.delete(Self::table_incarnation_key(new_name)),
        }
        batch.delete(Self::table_incarnation_key(old_name));
        // Spec R5.2: the table's missing values move with its rows, or a row older
        // than a column would read NULL under the new name.
        self.stage_missing_values_move(old_name, new_name, &mut ddl)?;
        self.stage_table_statistics_move(old_name, new_name, &mut ddl)?;
        let batch = ddl.batch_mut();

        let old_data_prefix = format!("data:{}:", old_name);
        let old_prefix_bytes = old_data_prefix.as_bytes();
        let new_data_prefix = format!("data:{}:", new_name);
        let mut highest_row = in_transaction.as_ref().map_or_else(
            || self.storage.current_row_counter_high_water(old_name),
            |rename| rename.counter,
        );

        // Seek to the table's data prefix instead of scanning from the start
        // of the keyspace; stage each move (raw bytes, verbatim) in the batch.
        let iter = self.storage.db.iterator_opt(
            rocksdb::IteratorMode::From(old_prefix_bytes, rocksdb::Direction::Forward),
            super::time_travel::bounded_read_options(old_prefix_bytes),
        );
        for item in iter.take_while(|_| in_transaction.is_none()) {
            let (key, value) = item.map_err(|e| Error::storage(format!("Iterator error: {}", e)))?;

            if !key.starts_with(old_prefix_bytes) {
                break;
            }
            // Extract row_id from old key: data:{old_name}:{row_id}
            let key_str = String::from_utf8_lossy(&key);
            if let Some(row_id_str) = key_str.strip_prefix(&old_data_prefix) {
                let new_key = format!("{}{}", new_data_prefix, row_id_str).into_bytes();
                batch.put(&new_key, &value);
                batch.delete(&key);
                highest_row = highest_row.max(row_id_str.parse().unwrap_or(0));
            }
        }

        // Old-name cleanup rides the same atomic batch (these keys are not
        // `meta:`-exempt in storage.delete(), so they each cost a WAL fsync
        // on the old path).
        batch.delete(Self::table_metadata_key(old_name));
        batch.delete(&old_counter_key);
        self.storage.stage_identity_restart_move(old_name, new_name, batch)?;
        batch.delete(Self::compression_config_key(old_name));
        batch.delete(Self::compression_stats_key(old_name));
        // Sprinter 6bc4a4040eb7 (B4 fix pass): the old name's history goes after this
        // batch, as a drop's does, and what is left under the new one before it: the name
        // is no table until the batch, and the lock is held until it is written.
        let new_history = in_transaction.is_none().then(|| Self::history_purge_lock(new_name));
        if new_history.is_some() {
            self.purge_version_history_locked(new_name)?;
        }
        batch.delete(Self::history_purge_key(new_name));
        if in_transaction.is_none() {
            self.stage_history_purge_intent(old_name, batch)?;
        }
        let changed_at = self.storage.next_timestamp();
        let rename_archive_table = if let Some(inc_id) = lineage_incarnation {
            let archive_tbl = super::rename_lineage::archive_table_name(inc_id, changed_at);
            super::rename_lineage::stage_catalog_and_layout_archive(
                self.storage,
                old_name,
                &archive_tbl,
                changed_at,
                batch,
            )?;
            super::rename_lineage::stage_append_lineage(
                self.storage,
                inc_id,
                super::rename_lineage::RenameLineageEpoch {
                    from_name: old_name.to_string(),
                    archive_table: archive_tbl.clone(),
                    renamed_at: changed_at,
                    highest_row,
                    schema_at_rename: schema.clone(),
                },
                batch,
            )?;
            Some(archive_tbl)
        } else {
            None
        };
        self.stage_rename_shape_records(old_name, new_name, move_side_records, highest_row, changed_at, batch)?;
        // Spec R5.5: the rename's own `snapshot:` record, in its batch. `AS OF TIMESTAMP`
        // reads at the newest snapshot at or before the time, and a rename wrote none: a
        // time after it, with nothing committed since, read at a snapshot before it and
        // was refused as a read from before the rename.
        // In a transaction it is the commit's.
        let rename_snapshot = if self.storage.time_travel_enabled() && in_transaction.is_none() {
            Some(
                self.storage
                    .snapshot_manager()
                    .stage_rewrite_snapshot(batch, changed_at)?,
            )
        } else {
            None
        };
        // B4 fix pass (R1): the side records in this same batch, so no crash leaves the
        // table renamed without its CHECK constraints (the purge after it widened what
        // was a separate write's window to the whole purge). Read now, staged here.
        let moved_constraints = if move_side_records {
            self.stage_table_side_records_move(old_name, new_name, batch)?
        } else {
            Vec::new()
        };

        // Every index that has a durable `meta:index:<name>` definition record
        // (i.e. every `CREATE INDEX` / `CREATE UNIQUE INDEX`) KEEPS ITS NAME —
        // PostgreSQL does not rename indexes on `ALTER TABLE … RENAME TO` either —
        // and its record is rewritten to point at the new table, in this batch
        // (spec R5.3). A record left pointing at the OLD table name is an index that
        // silently fails to come back at the next open (`rebuild_all_indexes` cannot
        // find its table), so the rewrite is what makes a renamed table's user
        // indexes durable at all. The live entries follow after the write.
        let preserved_index_names = self.stage_index_definitions_move(old_name, new_name, &mut ddl)?;

        // #85: carry the table's TRIGGER records to the new name, in this batch
        // (spec R5.3). Both the `trigger:{table}:*` definitions and the
        // `trigger_rowmut:{table}:*` recipes are keyed by table name, so leaving
        // them behind strands them under a name that no longer exists AND lets a
        // later `CREATE TABLE <old_name>` inherit them at the next open.
        if let Err(e) = self.stage_table_triggers_move(old_name, new_name, &mut ddl) {
            tracing::warn!(
                "RENAME TABLE '{}' -> '{}': failed to read the trigger records to move: {}",
                old_name,
                new_name,
                e
            );
        }

        // Spec R5.3 (review F8): the dictionaries, the columnar side data and the
        // `meta:col_storage:` records, keyed by the table's name, in this batch too.
        // Last before the write: it takes the zone-stats lock and holds it until then.
        if in_transaction.is_none() {
            self.stage_column_side_storage_move(old_name, new_name, None, &mut ddl)?;
        } else {
            self.stage_column_storage_records_move(old_name, new_name, None, &mut ddl)?;
        }

        // Spec R1 §4 (sprinter e21903322db7): the rename and its logical-WAL
        // `RenameTable` entry are ONE write group (as `drop_table`'s) — no
        // entry during replay. A crash between a separate entry and the rename
        // left either an entry for a rename that never happened or a rename
        // whose source's CREATE and inserts were replayed (both names).
        ddl.log(super::WalOperation::RenameTable {
            old_table: old_name.to_string(),
            new_table: new_name.to_string(),
        });
        ddl.exit_after_write("rename", old_name);

        // What the engine keeps by table name in memory follows in the statement's
        // publication, so that no reader finds the new name with the old table's rows or
        // indexes (`layout_epochs`): after the write, or at the transaction's commit.
        let moves_counter = in_transaction.is_none();
        let mut indexed_as = old_name.to_string();
        if let Some(mut rename) = in_transaction {
            rename.at = changed_at;
            rename.archive.clone_from(&rename_archive_table);
            rename.move_created_indexes(&preserved_index_names, &mut ddl)?;
            indexed_as = rename.published_art().to_string();
            ddl.note_table_change(super::table_moves::TableChange::Renamed(rename));
        }
        let fk_ref_cutoff = move_side_records.then(|| self.storage.art_indexes().current_fk_uid());
        {
            let (old_name, new_name) = (old_name.to_string(), new_name.to_string());
            ddl.on_commit_engine(move |storage| {
                Catalog::new(storage).publish_rename(
                    &old_name,
                    &new_name,
                    &indexed_as,
                    moves_counter,
                    schema,
                    &preserved_index_names,
                    &moved_constraints,
                    rename_snapshot,
                    fk_ref_cutoff,
                );
            });
        }
        let written = ddl
            .commit()
            .map_err(|e| Error::storage(format!("Rename batch write failed: {}", e)))?;
        drop(new_history);

        // Spec R1 §4: the standbys' acknowledgement last, after the row
        // counter, the ART and index-definition moves and the caches.
        written.wait_replicated();
        if !moves_counter {
            return Ok(());
        }
        if let Some(archive_tbl) = &rename_archive_table {
            let _ = super::rename_lineage::archive_pre_rename_row_history(self.storage, old_name, archive_tbl);
        }
        // Sprinter 6bc4a4040eb7 (B4 fix pass): the old name's history, after every
        // other step of the rename, so a crash in it stops nothing else.
        self.finish_history_purge(old_name);
        Ok(())
    }

    /// Everything the engine keeps in memory under a table's name, after the rename's
    /// durable write. `indexed_as` is the name its ART indexes are registered under. A
    /// transaction's row counters move at its commit, all at once
    /// ([`super::table_moves::publish`]).
    #[allow(clippy::too_many_arguments)]
    fn publish_rename(
        &self,
        old_name: &str,
        new_name: &str,
        indexed_as: &str,
        moves_counter: bool,
        schema: Schema,
        preserved_index_names: &std::collections::HashSet<String>,
        moved_constraints: &[String],
        snapshot: Option<super::time_travel::SnapshotMetadata>,
        fk_ref_cutoff: Option<u64>,
    ) {
        let storage = self.storage;
        // Carry the VOLATILE in-memory row-id counter to the new name. The batch
        // above moved the durable `counter:{table}` key, but `next_row_id_volatile`
        // seeds a missing in-memory entry at 0 (not from the durable key), so the
        // first insert into the renamed table would otherwise reuse a row id and
        // overwrite a pre-existing row (and strand its PK-index key, inflating the
        // COUNT(*) fast path).
        if moves_counter {
            storage.rename_row_counter(old_name, new_name);
            // Spec R5.3 (review F8): the live trigger registry follows the records the
            // batch moved (for autocommit/WAL replay; journalled txns apply `TriggerOverlay`
            // in `DdlJournal::settle_commit`).
            storage.rename_live_table_triggers(old_name, new_name);
        }

        // Rename ART indexes. Renaming the live entry of a recorded index away from
        // its record (rewritten above, in the batch) would desync the two: `DROP
        // INDEX "Account_email_key"` would then find no live index, delete the
        // record, and leave the renamed entry enforcing forever — an index the user
        // can neither name nor drop, still rejecting rows.
        if let Err(e) = storage
            .art_indexes()
            .rename_table_indexes(indexed_as, new_name, preserved_index_names)
        {
            tracing::warn!(
                "Failed to rename ART indexes from '{}' to '{}': {}",
                old_name,
                new_name,
                e
            );
        }
        if let Some(max_uid) = fk_ref_cutoff {
            storage
                .art_indexes()
                .rename_fk_ref_table_up_to(old_name, new_name, max_uid);
        }
        super::partition_catalog::forget(storage);
        storage
            .vector_indexes()
            .move_to_table(preserved_index_names, old_name, new_name);

        // W1.3: rename changes existence for BOTH names (old → Missing,
        // new → Table); bump so the existence cache recomputes both. Before the cache
        // moves (R5 decision 11): a reader's fill of the old name's record either ran
        // already and is removed here, or finds the generation moved and is refused.
        storage.bump_schema_generation();
        // Spec R5.2: both names' loaded missing values, before the new name's
        // schema is in reach (the keys moved in the durable batch above).
        storage.invalidate_missing_values(old_name);
        storage.invalidate_missing_values(new_name);
        storage.invalidate_schema_cache(old_name);
        storage.cache_schema(new_name, schema);
        // `AS OF` resolves to the rename once the names answer as it left them.
        if let Some(snapshot) = snapshot {
            storage.snapshot_manager().publish_rewrite_snapshot(new_name, snapshot);
        }
        self.forget_moved_constraints(moved_constraints);
        super::partition_catalog::forget(storage);
        super::shard_catalog::forget(storage);

        // GH#56: cached rows are keyed by table NAME. Rows cached under the old
        // name belong to a relation that no longer has it, and rows cached under
        // the new name belong to a table that was dropped to make room for it.
        for name in [old_name, new_name] {
            storage.row_cache().invalidate_table(name);
            storage.row_locks().invalidate_table(name);
            storage.predicate_pushdown().remove_table(name);
            if let Err(e) = storage.statistics_cache().invalidate(name) {
                tracing::warn!("RENAME TABLE: failed to forget the statistics of '{}': {}", name, e);
            }
        }
    }

    /// Spec R5.3: a rename's rewrite of every `meta:index:` record of `old_name` to
    /// name `new_name`, into the rename's own batch. Returns the names of the indexes
    /// that keep their name (the recorded ones), for the live registries. A record that
    /// cannot be read or written refuses the rename: an index left with the old name is
    /// the index of whatever table takes that name next.
    fn stage_index_definitions_move(
        &self,
        old_name: &str,
        new_name: &str,
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<std::collections::HashSet<String>> {
        let mut preserved = std::collections::HashSet::new();
        for (index_name, mut definition) in self.list_index_definitions()? {
            if definition.table_name != old_name {
                continue;
            }
            definition.table_name = new_name.to_string();
            let value = Self::encode_index_definition(&definition)?;
            ddl.put(Self::index_metadata_key(&index_name), &value)?;
            preserved.insert(index_name);
        }
        Ok(preserved)
    }

    /// Spec R5.3: [`Self::move_table_triggers`], staged into the rename's batch.
    /// Returns how many trigger definitions move. An unreadable definition is left
    /// under the old name, with a warning, as before.
    fn stage_table_triggers_move(
        &self,
        old_name: &str,
        new_name: &str,
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<usize> {
        let mut moved = 0usize;
        let mut moved_triggers = std::collections::HashSet::new();
        let definition_prefix = format!("trigger:{}:", old_name);
        for (trigger_name, value) in self.storage.meta_blobs_with_prefix(&definition_prefix)? {
            let mut definition: crate::sql::TriggerDefinition = match bincode::deserialize(&value) {
                Ok(definition) => definition,
                Err(e) => {
                    tracing::warn!(
                        "RENAME TABLE '{}' -> '{}': trigger record '{}{}' is unreadable ({}); \
                         left under the old name",
                        old_name,
                        new_name,
                        definition_prefix,
                        trigger_name,
                        e
                    );
                    continue;
                }
            };
            if definition.table_name != old_name {
                continue;
            }
            definition.table_name = new_name.to_string();
            let encoded = bincode::serialize(&definition)
                .map_err(|e| Error::storage(format!("Failed to serialize trigger definition: {}", e)))?;
            ddl.put(Self::trigger_metadata_key(new_name, &definition.name), &encoded)?;
            // Delete by the SCANNED key suffix, not by `definition.name`: if the two
            // ever disagreed, deleting by the field would leave the old key behind —
            // the exact orphan this exists to remove.
            ddl.delete(Self::trigger_metadata_key(old_name, &trigger_name));
            moved_triggers.insert(trigger_name);
            moved += 1;
        }
        // `trigger_rowmut:` does NOT collide with the `trigger:` scan above — the two
        // prefixes diverge at byte 7 (`_` 0x5F vs `:` 0x3A). The value carries no
        // table name, so it moves verbatim; it came back from `get` (decrypted) and is
        // sealed again for its new key.
        let recipe_prefix = format!("trigger_rowmut:{}:", old_name);
        for (trigger_name, value) in self.storage.meta_blobs_with_prefix(&recipe_prefix)? {
            if !moved_triggers.contains(&trigger_name) {
                continue;
            }
            ddl.put(Self::trigger_row_mutation_key(new_name, &trigger_name), &value)?;
            ddl.delete(Self::trigger_row_mutation_key(old_name, &trigger_name));
        }
        Ok(moved)
    }

    /// Spec R5.3 (review F8): stage into `ddl` the move of the side storage a rename
    /// carries that is keyed by table and column NAME — every column's of `table` to
    /// `new_table` for `RENAME TO` (`renamed` is `None`), column `old`'s to `new` for
    /// `RENAME COLUMN` (`Some((old, new))`): its dictionary (`dict:`), its columnar
    /// batches and zone stats (`col:`, `colz:`, `colzm:`), the table's live-row
    /// presence (`colp:`, `colpm:`, `RENAME TO` only) and its `meta:col_storage:`
    /// record. None of it moved before: a renamed table's DICTIONARY column failed
    /// every read and `TRUNCATE` (`Invalid dict_id 0`), a renamed COLUMNAR column read
    /// as empty (`WHERE v < 50` gave 0 rows), and a value inserted between a
    /// `RENAME COLUMN` and its reverse was encoded in a second dictionary, so a row
    /// read another row's value afterwards.
    ///
    /// The dictionary cache lets go of both sides after the write (the next use loads
    /// the moved dictionary; an unwritten batch re-marks what it had marked written),
    /// and the table's bloom filters and zone maps, keyed by its name, are dropped
    /// then (they are rebuilt; absent, they prune nothing). Takes the zone-stats write
    /// lock after the dictionaries and holds it until the batch is written, as a
    /// DROP's sidecar purge does (decision 9): call it last, or nearly, before the
    /// commit. Nothing for an identical name.
    pub(crate) fn stage_column_side_storage_move<'d>(
        &self,
        table: &str,
        new_table: &str,
        renamed: Option<(&str, &str)>,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        let identical = match renamed {
            None => table == new_table,
            Some((old, new)) => table == new_table && old == new,
        };
        if identical {
            return Ok(());
        }
        let storage: &'a StorageEngine = self.storage;
        let dictionaries = std::sync::Arc::clone(storage.dictionary_manager());
        let were_dirty = dictionaries.stage_move(&storage.db, table, new_table, renamed, ddl.batch_mut())?;
        if !were_dirty.is_empty() {
            let table = table.to_string();
            let dicts = std::sync::Arc::clone(&dictionaries);
            ddl.on_abort_engine(move |_| dicts.mark_dirty(&table, &were_dirty));
        }

        let stats = super::columnar::stats_write_lock();
        super::ColumnarStore::stage_sidecar_move(&storage.db, table, new_table, renamed, ddl.batch_mut())?;
        ddl.hold_until_written(stats);
        self.stage_column_storage_records_move(table, new_table, renamed, ddl)?;

        let table = table.to_string();
        let new_table = new_table.to_string();
        let renamed = renamed.map(|(old, new)| (old.to_string(), new.to_string()));
        ddl.on_commit_engine(move |s| {
            let renamed = renamed.as_ref().map(|(old, new)| (old.as_str(), new.as_str()));
            dictionaries.forget_moved(&table, &new_table, renamed);
            s.predicate_pushdown().remove_table(&table);
            s.predicate_pushdown().remove_table(&new_table);
        });
        Ok(())
    }

    /// `meta:col_storage:{table}:{column}`, decoded by the scan and sealed again
    /// for its new key.
    fn stage_column_storage_records_move(
        &self,
        table: &str,
        new_table: &str,
        renamed: Option<(&str, &str)>,
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<()> {
        let prefix = format!("meta:col_storage:{}:", table);
        let records = self.storage.meta_blobs_with_prefix(&prefix)?;
        if let Some((_, new)) = renamed {
            ddl.delete(format!("meta:col_storage:{}:{}", new_table, new));
        }
        for (column, value) in records {
            let new_column = match renamed {
                None => column.clone(),
                Some((old, new)) if column == old => new.to_string(),
                Some(_) => continue,
            };
            ddl.put(format!("meta:col_storage:{}:{}", new_table, new_column), &value)?;
            ddl.delete(format!("{}{}", prefix, column));
        }
        Ok(())
    }

    /// The `ANALYZE` statistics of a renamed table, whose record names it.
    fn stage_table_statistics_move(&self, old_name: &str, new_name: &str, ddl: &mut super::DdlBatch<'_>) -> Result<()> {
        let stored = self.storage.get(&Self::table_statistics_key(old_name))?;
        ddl.delete(Self::table_statistics_key(old_name));
        // Statistics that do not decode are none: ANALYZE writes them again.
        match stored.and_then(|bytes| bincode::deserialize::<TableStatistics>(&bytes).ok()) {
            Some(mut statistics) => {
                statistics.table_name = new_name.to_string();
                let value = bincode::serialize(&statistics)
                    .map_err(|e| Error::storage(format!("Failed to serialize table statistics: {}", e)))?;
                ddl.put(Self::table_statistics_key(new_name), &value)?;
            }
            None => ddl.delete(Self::table_statistics_key(new_name)),
        }
        Ok(())
    }

    /// Stage the move of `old_name`'s `meta:attmissing:` keys to `new_name`.
    fn stage_missing_values_move(&self, old_name: &str, new_name: &str, ddl: &mut super::DdlBatch<'_>) -> Result<()> {
        let prefix = Self::attmissing_prefix(old_name);
        for (column, value) in self.storage.meta_blobs_with_prefix(&prefix)? {
            ddl.put(Self::attmissing_key(new_name, &column), &value)?;
            ddl.delete(Self::attmissing_key(old_name, &column));
        }
        Ok(())
    }

    /// Stage a statement's net column permutation and columnar removals together.
    /// Sources are read before any destination is overwritten; one stats guard
    /// covers every move/purge. Dictionary writers stay serialized through durable
    /// application; the table owner protects cache settlement before publication.
    pub(crate) fn stage_altered_column_side_storage<'d>(
        &self,
        table: &str,
        renames: &[(String, String)],
        columnar_dropped: &[String],
        has_columnar: bool,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        if renames.is_empty() && columnar_dropped.is_empty() {
            return Ok(());
        }
        let storage: &'a StorageEngine = self.storage;
        if !renames.is_empty() {
            let dictionaries = std::sync::Arc::clone(storage.dictionary_manager());
            let writer = storage.dictionary_manager().writer_lock();
            let dirty = dictionaries.stage_column_renames(&storage.db, table, renames, ddl.batch_mut())?;
            // The retained table owner protects these endpoints after releasing
            // global writer serialization. Settle the cache from the batch's
            // strict application proof, before the schema/index callbacks.
            ddl.after_write_before_publication(move |_| drop(writer));
            let unwritten = table.to_string();
            let dicts_abort = std::sync::Arc::clone(&dictionaries);
            ddl.on_abort_engine(move |_| dicts_abort.mark_dirty(&unwritten, &dirty));
            let published = table.to_string();
            let renamed = renames.to_vec();
            ddl.on_commit_engine(move |s| {
                dictionaries.forget_column_renames(&published, &renamed);
                s.predicate_pushdown().remove_table(&published);
            });
        }

        let stats = super::columnar::stats_write_lock();
        // A dropped destination must be purged before another column takes its
        // name. The bulk mover reads the original database, not pending deletes.
        for column in columnar_dropped {
            super::ColumnarStore::stage_column_purge(&storage.db, table, column, ddl.batch_mut())?;
        }
        if !columnar_dropped.is_empty() && !has_columnar {
            super::ColumnarStore::stage_presence_purge(&storage.db, table, ddl.batch_mut())?;
        }
        super::ColumnarStore::stage_sidecar_renames(&storage.db, table, renames, ddl.batch_mut())?;
        ddl.hold_until_written(stats);

        let records: std::collections::HashMap<_, _> = storage
            .meta_blobs_with_prefix(&format!("meta:col_storage:{table}:"))?
            .into_iter()
            .collect();
        for (old, new) in renames {
            ddl.delete(format!("meta:col_storage:{table}:{old}"));
            ddl.delete(format!("meta:col_storage:{table}:{new}"));
        }
        for (old, new) in renames {
            if let Some(value) = records.get(old) {
                ddl.put(format!("meta:col_storage:{table}:{new}"), value)?;
            }
        }
        Ok(())
    }

    /// Migrate the per-table SIDE records of a renamed table — the constraint
    /// metadata (CHECK / FOREIGN KEY / table-level UNIQUE, its own and other tables'
    /// foreign keys that name it), the IDENTITY-column record and the Stage-0
    /// partition registry — in one write of their own.
    ///
    /// A relation rename does not call this: it stages the same records into its own
    /// batch ([`Self::stage_table_side_records_move`], sprinter 6bc4a4040eb7 B4 fix
    /// pass), so the rename is one atomic write and no crash leaves a renamed table
    /// without its CHECK constraints. Leaving them behind makes the moved table lose
    /// its FK/CHECK enforcement and its partition-cascade links — silently, since an
    /// absent constraint record reads as "no constraints".
    ///
    /// A missing record is a no-op, and every step is idempotent, so calling it
    /// twice (or after a rename that already moved them) is harmless.
    pub fn move_table_side_records(&self, old: &str, new: &str) -> Result<()> {
        let mut batch = rocksdb::WriteBatch::default();
        let constraint_tables = self.stage_table_side_records_move(old, new, &mut batch)?;
        self.storage
            .write_batch_through_gate(batch)
            .map_err(|e| Error::storage(format!("Side record move failed: {}", e)))?;
        self.forget_moved_constraints(&constraint_tables);
        Ok(())
    }

    /// Into `batch`: the moves [`Self::move_table_side_records`] makes, read now. Returns
    /// the tables whose constraint record the batch rewrites, for
    /// [`Self::forget_moved_constraints`] once it is written. Every value is sealed as
    /// `StorageEngine::put` seals it.
    fn stage_table_side_records_move(
        &self,
        old: &str,
        new: &str,
        batch: &mut rocksdb::WriteBatch,
    ) -> Result<Vec<String>> {
        let key_manager = self.storage.key_manager_arc();
        let put = |batch: &mut rocksdb::WriteBatch, key: Vec<u8>, value: Vec<u8>| -> Result<()> {
            batch.put(key, super::tde::seal(key_manager.as_deref(), &value)?.as_ref());
            Ok(())
        };
        let mut constraint_tables = vec![old.to_string(), new.to_string()];

        // Constraint metadata (FK / UNIQUE / CHECK). Rewrite each constraint's
        // owning-table field to the new key, and any SELF-referential FK's
        // `references_table` too (a table that references itself moves both
        // ends), so the moved table's constraints stay self-consistent.
        let mut constraints = self.load_table_constraints(old)?;
        for fk in constraints.foreign_keys.iter_mut() {
            if fk.references_table == old {
                fk.references_table = new.to_string();
            }
            fk.table_name = new.to_string();
        }
        for uc in constraints.unique_constraints.iter_mut() {
            uc.table_name = new.to_string();
        }
        for cc in constraints.check_constraints.iter_mut() {
            cc.table_name = new.to_string();
            // A partition's bound constraint names the partition.
            if cc.name == crate::sql::partition::BOUND_CONSTRAINT_NAME {
                if let Some(renamed) = crate::sql::partition::rename_in_bound_check(&cc.expression, new) {
                    cc.expression = renamed;
                }
            }
        }
        if !constraints.foreign_keys.is_empty()
            || !constraints.unique_constraints.is_empty()
            || !constraints.check_constraints.is_empty()
        {
            let value = bincode::serialize(&constraints)
                .map_err(|e| Error::storage(format!("Failed to serialize table constraints: {}", e)))?;
            put(batch, Self::table_constraints_key(new), value)?;
        }
        batch.delete(Self::table_constraints_key(old));

        // The INBOUND half: every OTHER table's foreign keys that name `old`.
        self.stage_inbound_foreign_keys_move(old, new, batch, &mut constraint_tables)?;

        // IDENTITY-column side record.
        let identity = self.identity_record(old)?;
        if !identity.is_empty() {
            let value = bincode::serialize(&identity)
                .map_err(|e| Error::query_execution(format!("identity serialize: {e}")))?;
            put(batch, Self::identity_key(new), value)?;
            batch.delete(Self::identity_key(old));
        }
        // The sequences its columns own: the same ones, of a table with another name.
        if let Ok(schema) = self.numbered_main_schema(old) {
            for mut sequence in crate::serial_columns::own_sequences(self, old, &schema)? {
                sequence.owned_by_table = Some(new.to_string());
                let value = Self::encode_sequence_def(&sequence)?;
                put(batch, Self::sequence_def_key(&sequence.name), value)?;
            }
        }
        // The columns' options (`SET STATISTICS`).
        if let Some(options) = self.storage.get(&Self::column_options_key(old))? {
            put(batch, Self::column_options_key(new), options)?;
            batch.delete(Self::column_options_key(old));
        }
        // Table/column PG catalog options (`CLUSTER ON`, `REPLICA IDENTITY`, reloptions, etc.).
        let old_opt_key = Self::table_options_key(old);
        let new_opt_key = Self::table_options_key(new);
        if old_opt_key != new_opt_key {
            match self.storage.get(&old_opt_key)? {
                Some(options) => {
                    put(batch, new_opt_key, options)?;
                    batch.delete(old_opt_key);
                }
                None => batch.delete(new_opt_key),
            }
        }
        // Table inheritance parents (`INHERITS`).
        let old_inh_key = Self::inherits_key(old);
        let new_inh_key = Self::inherits_key(new);
        if old_inh_key != new_inh_key {
            match self.storage.get(&old_inh_key)? {
                Some(parents) => {
                    put(batch, new_inh_key, parents)?;
                    batch.delete(old_inh_key);
                }
                None => batch.delete(new_inh_key),
            }
        }
        // Rewrite rules (`CREATE RULE`), whose `RuleDef::table_name` also names the table.
        let old_rule_norm = super::pg_objects::normalize_pg_object_name(old);
        let new_rule_norm = super::pg_objects::normalize_pg_object_name(new);
        if old_rule_norm != new_rule_norm {
            let old_prefix = format!("meta:rule:{old_rule_norm}:");
            for (rule_suffix, bytes) in self.storage.meta_blobs_with_prefix(&old_prefix)? {
                if let Ok(mut rule) = bincode::deserialize::<super::pg_objects::RuleDef>(&bytes) {
                    rule.table_name.clone_from(&new_rule_norm);
                    let encoded = bincode::serialize(&rule)
                        .map_err(|e| Error::storage(format!("Failed to serialize rule: {e}")))?;
                    put(batch, Self::rule_key(&new_rule_norm, &rule.name), encoded)?;
                } else {
                    put(
                        batch,
                        format!("meta:rule:{new_rule_norm}:{rule_suffix}").into_bytes(),
                        bytes,
                    )?;
                }
                batch.delete(format!("{old_prefix}{rule_suffix}").into_bytes());
            }
        }
        // Table-level ACL grants (`meta:acl:table:{table}:{grantee}`).
        if old != new {
            let old_acl_prefix = format!("meta:acl:table:{old}:");
            for (grantee, bytes) in self.storage.meta_blobs_with_prefix(&old_acl_prefix)? {
                let mut record: AclRecord = Self::decode_tagged(ACL_MAGIC, ACL_FORMAT_VERSION, &bytes, "ACL")?;
                record.object_name = new.to_string();
                let encoded = Self::encode_tagged(ACL_MAGIC, ACL_FORMAT_VERSION, &record, "ACL")?;
                put(batch, Self::acl_key("table", new, &grantee), encoded)?;
                batch.delete(Self::acl_key("table", old, &grantee));
            }
        }
        // Per-table version-GC history retention override (`u64` BE bytes, TDE-sealed on encrypted stores).
        let old_ret_key = format!("meta:history_retention:{old}").into_bytes();
        let new_ret_key = format!("meta:history_retention:{new}").into_bytes();
        if old_ret_key != new_ret_key {
            match self.storage.get(&old_ret_key)? {
                Some(val) => {
                    put(batch, new_ret_key, val)?;
                    batch.delete(old_ret_key);
                }
                None => batch.delete(new_ret_key),
            }
        }
        // The comments on the table, its columns and its constraints.
        for (from, to, value) in self.table_comment_moves(old, new) {
            batch.delete(from);
            put(batch, to, value)?;
        }

        // Partition registry — reverse link: `old` is itself a child of `parent`.
        // Rewrite `parent`'s child-list entry old→new and move the reverse link,
        // so a later `DROP TABLE parent` cascades to the moved child.
        if let Some(bytes) = self.storage.get(&Self::partition_parent_key(old))? {
            let parent: String = bincode::deserialize(&bytes)
                .map_err(|e| Error::query_execution(format!("partition-parent deserialize: {e}")))?;
            let mut siblings = self.partition_children(&parent)?;
            for c in siblings.iter_mut() {
                if c == old {
                    *c = new.to_string();
                }
            }
            let value = bincode::serialize(&siblings)
                .map_err(|e| Error::query_execution(format!("partition-child serialize: {e}")))?;
            put(batch, Self::partition_children_key(&parent), value)?;
            batch.delete(Self::partition_parent_key(old));
            // The moved child's link still names its parent.
            let pv = bincode::serialize(&parent)
                .map_err(|e| Error::query_execution(format!("partition-parent serialize: {e}")))?;
            put(batch, Self::partition_parent_key(new), pv)?;
        }

        // Partition registry — forward list: `old` is a parent with children.
        // Repoint each child's reverse link at the new parent key and move the
        // child list, so the moved parent still cascade-drops its children.
        let children = self.partition_children(old)?;
        if !children.is_empty() {
            for child in &children {
                let pv = bincode::serialize(new)
                    .map_err(|e| Error::query_execution(format!("partition-parent serialize: {e}")))?;
                put(batch, Self::partition_parent_key(child), pv)?;
            }
            let value = bincode::serialize(&children)
                .map_err(|e| Error::query_execution(format!("partition-child serialize: {e}")))?;
            put(batch, Self::partition_children_key(new), value)?;
            batch.delete(Self::partition_children_key(old));
        }
        // The partition key and bound records move with the name.
        for (from, to) in super::partition_catalog::record_keys_of(old)
            .into_iter()
            .zip(super::partition_catalog::record_keys_of(new))
        {
            if let Some(bytes) = self.storage.get(&from)? {
                put(batch, to, bytes)?;
                batch.delete(from);
            }
        }
        // The records of other tables that name it: `PARTITION BY REFERENCE`.
        for (key, value) in super::partition_catalog::records_naming(self.storage, old, new)? {
            put(batch, key, value)?;
        }
        super::partition_catalog::forget(self.storage);
        for (from, to) in super::shard_catalog::record_keys_of(old)
            .into_iter()
            .zip(super::shard_catalog::record_keys_of(new))
        {
            if let Some(bytes) = self.storage.get(&from)? {
                put(batch, to, bytes)?;
                batch.delete(from);
            }
        }
        super::shard_catalog::forget(self.storage);
        Ok(constraint_tables)
    }

    /// What `load_table_constraints` memoises of the tables a side-record move
    /// rewrote, once it is written: per table NAME, so leaving `old` cached would hand
    /// the constraint set of a table that no longer exists to the next `CREATE TABLE
    /// <old>`.
    fn forget_moved_constraints(&self, tables: &[String]) {
        for table in tables {
            self.storage.invalidate_table_constraints_cache(table);
        }
        self.storage.clear_referencing_fk_cache();
    }

    /// Repoint every OTHER table's INBOUND foreign keys from `old` to `new`.
    ///
    /// # sprinter 6d501be6013f
    ///
    /// [`Self::move_table_side_records`] above rewrites the `references_table`
    /// of the MOVED table's own constraint record — the SELF-reference case,
    /// and only that one, because it loads exactly one record:
    /// `load_table_constraints(old)`. A foreign key lives on the CHILD, in
    /// `table_constraints:{child}`, so `ALTER TABLE parent RENAME TO parent2`
    /// left every child of `parent` naming a relation that no longer exists.
    ///
    /// That is not a dormant inconsistency, it BREAKS THE CHILD: the write-path
    /// probe `check_referencing_rows_exist(&fk.references_table, …)` finds no
    /// ART index under the old name (the rename moved those with the table),
    /// falls through to its slow path, and fails on
    /// `catalog.get_table_schema(old)`. Every INSERT into the child — valid
    /// parent or not — then errors with a missing-table diagnostic, and the
    /// cascade direction is blind the same way: nothing lists the child as
    /// referencing `parent2`, so `DROP`/`DELETE` on the parent stops cascading.
    /// PostgreSQL has nothing to rewrite here — `pg_constraint.confrelid` is an
    /// OID and a rename does not change it.
    ///
    /// DURABLE and cache-correct: `save_table_constraints` writes the record,
    /// logs it to the logical WAL, refreshes that table's constraint cache and
    /// clears the reverse-FK cache, so the fix survives a reopen and is visible
    /// to the very next statement. Only records that actually change are
    /// rewritten, so a rename in a database with many tables costs reads.
    ///
    /// Reached from `move_table_side_records`, which is exactly the right call
    /// set: plain `ALTER TABLE … RENAME TO`, `ALTER TABLE … SET SCHEMA` (a
    /// rename onto a new storage key) and WAL replay all go through it, while
    /// the CONCURRENT MV-refresh swap (`rename_table_data_swap`) deliberately
    /// does not — there the row set moves under a STABLE name, so an inbound
    /// foreign key must keep naming that name.
    ///
    /// Staged into the rename's batch (sprinter 6bc4a4040eb7, B4 fix pass); each table
    /// it rewrites is added to `tables`.
    fn stage_inbound_foreign_keys_move(
        &self,
        old: &str,
        new: &str,
        batch: &mut rocksdb::WriteBatch,
        tables: &mut Vec<String>,
    ) -> Result<()> {
        let key_manager = self.storage.key_manager_arc();
        for table in self.list_tables()? {
            // The moved table's own record is the caller's.
            if table == old || table == new {
                continue;
            }
            let mut constraints = self.load_table_constraints(&table)?;
            let mut changed = false;
            for fk in constraints.foreign_keys.iter_mut() {
                if fk.references_table == old {
                    fk.references_table = new.to_string();
                    changed = true;
                }
            }
            if changed {
                let value = bincode::serialize(&constraints)
                    .map_err(|e| Error::storage(format!("Failed to serialize table constraints: {}", e)))?;
                batch.put(
                    Self::table_constraints_key(&table),
                    super::tde::seal(key_manager.as_deref(), &value)?.as_ref(),
                );
                tables.push(table);
            }
        }
        Ok(())
    }

    // =====================================================================
    // COLUMN-level DDL vs. the persisted constraint records
    // (sprinter 0f258ed23d13)
    //
    // `stage_inbound_foreign_keys_move` above is the TABLE-level sibling of this
    // block (sprinter 6d501be6013f): a `RENAME TO` used to leave other
    // tables' foreign keys naming a relation that no longer existed. A
    // `RENAME COLUMN` / `DROP COLUMN` leaves the same wreckage one level
    // down — `meta:constraints:{table}` keeps the OLD column name — and the
    // consequence is worse, because it is SILENT: at the next open
    // `register_unique_constraint_indexes` builds a tree over a column the
    // schema no longer has, every probe resolves that name to `None`
    // (`index_value_refs_from_tuple`), and `check_unique_constraints_tuple`
    // SKIPS the index. A declared UNIQUE then accepts duplicates forever,
    // with `\d` still showing the constraint.
    //
    // Everything here runs in two phases on purpose — a `validate_*` that
    // touches nothing, and an `apply_*` that only rewrites records that
    // actually change. The executor calls the validator BEFORE it mutates
    // `schema.columns`, so a refusal cannot leave a half-applied ALTER
    // behind (the same rule GH#27 established in
    // `execute_alter_table_multi`).
    //
    // WHAT THIS DELIBERATELY DOES NOT DO: it never turns an ALREADY-orphaned
    // record — one written by a pre-fix binary — into a failure to open or a
    // write block. A GH#21 candidate patch was rejected for exactly that: it
    // would have bricked writes to every table whose column had ever been
    // renamed. The reopen path in `rebuild_all_indexes` keeps its
    // log-and-continue posture unchanged.
    // =====================================================================

    /// True when a persisted CHECK body is a serialized `LogicalExpr` (the
    /// shape `CREATE TABLE` writes) rather than raw SQL text (the legacy /
    /// dump-restore shape). Only the former can be rewritten structurally.
    fn check_body_is_serialized(expression: &str) -> bool {
        let trimmed = expression.trim_start();
        trimmed.starts_with('{') || trimmed.starts_with('[')
    }

    /// Does raw CHECK *text* plausibly name `column`? Word-boundary match on
    /// ASCII identifier characters, deliberately over-eager: a hit inside a
    /// string literal costs a recoverable refusal, a miss costs a silently
    /// unenforced constraint.
    fn check_text_mentions_column(expression: &str, column: &str) -> bool {
        let hay = expression.to_ascii_lowercase();
        let needle = column.to_ascii_lowercase();
        if needle.is_empty() {
            return false;
        }
        let is_ident = |c: char| c.is_ascii_alphanumeric() || c == '_' || c == '$';
        let bytes: Vec<char> = hay.chars().collect();
        let pat: Vec<char> = needle.chars().collect();
        if pat.len() > bytes.len() {
            return false;
        }
        for start in 0..=(bytes.len() - pat.len()) {
            if bytes.get(start..start + pat.len()) != Some(pat.as_slice()) {
                continue;
            }
            let before_ok = start == 0 || !bytes.get(start - 1).copied().is_some_and(is_ident);
            let after = bytes.get(start + pat.len()).copied();
            let after_ok = !after.is_some_and(is_ident);
            if before_ok && after_ok {
                return true;
            }
        }
        false
    }

    /// Walk a serialized `LogicalExpr` looking for (a) a `Column` /
    /// `BoundColumn` node naming `column` and (b) any node this rewriter
    /// refuses to touch.
    ///
    /// The walk is over raw JSON rather than over the `LogicalExpr` variants
    /// because `serde` tags the enum externally (`{"Column":{…}}`), so ONE
    /// generic descent finds every column reference at every nesting depth —
    /// including the variants a hand-written matcher would forget. The
    /// alternative, `sql::evaluator::map_column_refs`, deliberately does not
    /// descend into sub-plans, and "silently did not rewrite" is the failure
    /// mode this whole item exists to remove.
    ///
    /// `opaque` is set for a sub-PLAN node: a `Column` inside a subquery
    /// resolves against a DIFFERENT relation, so renaming it would be wrong.
    /// PostgreSQL forbids subqueries in CHECK, so this is a refusal for a
    /// shape that should not exist rather than a real limitation.
    fn scan_check_json(value: &serde_json::Value, column: &str, found: &mut bool, opaque: &mut bool) {
        match value {
            serde_json::Value::Object(map) => {
                for (key, child) in map {
                    if matches!(key.as_str(), "ScalarSubquery" | "InSubquery" | "Exists") {
                        *opaque = true;
                    }
                    if matches!(key.as_str(), "Column" | "BoundColumn") {
                        if let Some(name) = child.get("name").and_then(|n| n.as_str()) {
                            if name.eq_ignore_ascii_case(column) {
                                *found = true;
                            }
                        }
                    }
                    Self::scan_check_json(child, column, found, opaque);
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    Self::scan_check_json(item, column, found, opaque);
                }
            }
            _ => {}
        }
    }

    /// The rewriting half of [`Self::scan_check_json`]: rename every
    /// `Column` / `BoundColumn` node that names `old`. Returns `true` when
    /// anything changed.
    fn rename_check_json(value: &mut serde_json::Value, old: &str, new: &str) -> bool {
        let mut changed = false;
        match value {
            serde_json::Value::Object(map) => {
                for (key, child) in map.iter_mut() {
                    // The immutable probe is finished (and its borrow of
                    // `child` released) before `get_mut` is taken.
                    let hit = matches!(key.as_str(), "Column" | "BoundColumn")
                        && child
                            .get("name")
                            .and_then(|n| n.as_str())
                            .is_some_and(|name| name.eq_ignore_ascii_case(old));
                    if hit {
                        if let Some(slot) = child.get_mut("name") {
                            *slot = serde_json::Value::String(new.to_string());
                            changed = true;
                        }
                    }
                    if Self::rename_check_json(child, old, new) {
                        changed = true;
                    }
                }
            }
            serde_json::Value::Array(items) => {
                for item in items {
                    if Self::rename_check_json(item, old, new) {
                        changed = true;
                    }
                }
            }
            _ => {}
        }
        changed
    }

    /// REFUSE-or-proceed check for `ALTER TABLE <table> RENAME COLUMN <old>
    /// TO <new>`, run BEFORE the schema is touched.
    ///
    /// Only CHECK bodies can be un-rewritable; UNIQUE / PRIMARY KEY / FOREIGN
    /// KEY records carry plain column lists that always rewrite. Refusing a
    /// rename is recoverable (drop the constraint, rename, re-add it); a
    /// constraint that quietly stops being enforced is not.
    pub fn validate_rename_column_constraints(&self, table: &str, old: &str) -> Result<()> {
        let constraints = self.load_table_constraints(table)?;
        Self::validate_rename_column_in(table, old, &constraints)
    }

    /// Spec R5.5: [`Self::validate_rename_column_constraints`] against `constraints`,
    /// the record as the statement has it so far (an `ALTER TABLE` of several clauses
    /// writes it once, at its end).
    pub(crate) fn validate_rename_column_in(
        table: &str,
        old: &str,
        constraints: &crate::sql::TableConstraints,
    ) -> Result<()> {
        for cc in &constraints.check_constraints {
            if Self::check_body_is_serialized(&cc.expression) {
                let parsed: serde_json::Value = match serde_json::from_str(&cc.expression) {
                    Ok(v) => v,
                    Err(e) => {
                        return Err(Error::query_execution(format!(
                            "cannot rename column \"{}\" of relation \"{}\": CHECK constraint \"{}\" has an \
                             unreadable stored expression ({}). Drop the constraint, rename the column, then \
                             re-create it.",
                            old, table, cc.name, e
                        )))
                    }
                };
                let (mut found, mut opaque) = (false, false);
                Self::scan_check_json(&parsed, old, &mut found, &mut opaque);
                if found && opaque {
                    return Err(Error::query_execution(format!(
                        "cannot rename column \"{}\" of relation \"{}\": CHECK constraint \"{}\" contains a \
                         subquery, whose column references cannot be rewritten safely. Drop the constraint, \
                         rename the column, then re-create it.",
                        old, table, cc.name
                    )));
                }
            } else if Self::check_text_mentions_column(&cc.expression, old) {
                return Err(Error::query_execution(format!(
                    "cannot rename column \"{}\" of relation \"{}\": CHECK constraint \"{}\" is stored as SQL \
                     text that names the column and cannot be rewritten safely. Drop the constraint, rename \
                     the column, then re-create it.",
                    old, table, cc.name
                )));
            }
        }
        Ok(())
    }

    /// Rewrite EVERY persisted record in the database that names
    /// `table`.`old` so it names `table`.`new`.
    ///
    /// Three places name a column, and all three are covered:
    ///   * this table's own UNIQUE / PRIMARY KEY column lists, its outgoing
    ///     foreign keys' referencing lists, a SELF-referential foreign key's
    ///     `references_columns`, and its CHECK bodies;
    ///   * every OTHER table's foreign keys whose `references_table` is this
    ///     one — the PARENT side, which lives in the CHILD's record and which
    ///     `stage_inbound_foreign_keys_move` is the table-level analogue of;
    ///   * the IDENTITY side record (`is_identity_column` is a name lookup, so
    ///     a stale entry silently turns a GENERATED … AS IDENTITY column back
    ///     into an ordinary one).
    ///
    /// Durable and cache-correct through `save_table_constraints` (record +
    /// logical WAL + per-table constraint cache + reverse-FK cache), and only
    /// records that actually CHANGE are written.
    ///
    /// Call [`Self::validate_rename_column_constraints`] first: this function
    /// assumes every CHECK body is rewritable and would otherwise leave one
    /// behind.
    pub fn rename_column_in_constraints(&self, table: &str, old: &str, new: &str) -> Result<()> {
        let mut ddl = super::DdlBatch::new(self.storage);
        self.stage_column_rename_in_constraints(table, old, new, &mut ddl)?;
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Spec R5.3: [`Self::rename_column_in_constraints`], staged into the
    /// statement's `ddl` batch (one record per table it changes, each with its
    /// logical-WAL entry; the caches after the write).
    pub(crate) fn stage_column_rename_in_constraints<'d>(
        &self,
        table: &str,
        old: &str,
        new: &str,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        if old.eq_ignore_ascii_case(new) {
            return Ok(());
        }
        let targets = [(table.to_string(), false)];
        let owners = self.main_drop_table_owners(&targets)?;
        ddl.hold_until_published(self.main_constraint_owner_guard(owners)?);
        let current = self.main_drop_table_owners(&targets)?;
        if current.iter().any(|name| {
            !self
                .storage
                .table_locks()
                .current_statement_holds_exclusively(super::table_locks::MAIN_LEVEL, name)
        }) {
            return Err(super::layout_epochs::layout_changed(table));
        }

        // --- this table's own record -------------------------------------
        let mut constraints = self.load_table_constraints(table)?;
        if Self::rename_column_in_constraint_set(table, old, new, &mut constraints)? {
            self.stage_table_constraints(table, &constraints, ddl)?;
        }

        // --- every other table's PARENT-side reference -------------------
        for other in self.list_tables()? {
            if other == table {
                continue;
            }
            let mut other_constraints = self.load_table_constraints(&other)?;
            if Self::rename_referenced_column(table, old, new, &mut other_constraints) {
                // The reference names the column as this rename leaves it, whether or
                // not the caller has published the renamed schema yet.
                let mut renamed = self.main_table_schema(table)?;
                for column in &mut renamed.columns {
                    if column.name.eq_ignore_ascii_case(old) {
                        column.name = new.to_string();
                    }
                }
                self.stage_table_constraints_beside(&other, &other_constraints, Some((table, &renamed)), ddl)?;
            }
        }

        // --- IDENTITY side record ----------------------------------------
        let mut identity = self.identity_record(table)?;
        if crate::serial_columns::rename_entries(&mut identity, old, new) {
            self.stage_identity_columns(table, &identity, ddl)?;
        }

        Ok(())
    }

    /// Spec R5.5: the rename of column `old` of `table` to `new` in `constraints`,
    /// `table`'s own record: its UNIQUE / PRIMARY KEY column lists, its foreign keys'
    /// referencing lists (and a self-reference's referenced list), its CHECK bodies.
    /// `true` when anything changed. Validate first
    /// ([`Self::validate_rename_column_in`]).
    pub(crate) fn rename_column_in_constraint_set(
        table: &str,
        old: &str,
        new: &str,
        constraints: &mut crate::sql::TableConstraints,
    ) -> Result<bool> {
        let mut changed = false;
        for uc in constraints.unique_constraints.iter_mut() {
            Self::rename_in_column_list(&mut uc.columns, old, new, &mut changed);
        }
        for fk in constraints.foreign_keys.iter_mut() {
            Self::rename_in_column_list(&mut fk.columns, old, new, &mut changed);
            // A self-referencing FK has BOTH ends on this table.
            if fk.references_table == table {
                Self::rename_in_column_list(&mut fk.references_columns, old, new, &mut changed);
            }
        }
        for cc in constraints.check_constraints.iter_mut() {
            if !Self::check_body_is_serialized(&cc.expression) {
                // The validator refuses these when they name the column, so
                // reaching here means the body cannot be affected.
                continue;
            }
            let Ok(mut parsed) = serde_json::from_str::<serde_json::Value>(&cc.expression) else {
                continue;
            };
            if Self::rename_check_json(&mut parsed, old, new) {
                match serde_json::to_string(&parsed) {
                    Ok(rewritten) => {
                        cc.expression = rewritten;
                        // The parsed cache is `#[serde(skip)]` and always
                        // `None` on a loaded record, but clear it explicitly
                        // rather than rely on that.
                        cc.parsed_expression = None;
                        changed = true;
                    }
                    Err(e) => {
                        return Err(Error::query_execution(format!(
                            "cannot rename column \"{}\" of relation \"{}\": CHECK constraint \"{}\" could not \
                             be re-serialized ({})",
                            old, table, cc.name, e
                        )))
                    }
                }
            }
        }
        Ok(changed)
    }

    /// Spec R5.5: in `other`, another table's record, the foreign keys that reference
    /// `table`.`old` reference `table`.`new`. `true` when one did.
    pub(crate) fn rename_referenced_column(
        table: &str,
        old: &str,
        new: &str,
        other: &mut crate::sql::TableConstraints,
    ) -> bool {
        let mut changed = false;
        for fk in other.foreign_keys.iter_mut() {
            if fk.references_table == table {
                Self::rename_in_column_list(&mut fk.references_columns, old, new, &mut changed);
            }
        }
        changed
    }

    fn rename_in_column_list(columns: &mut [String], old: &str, new: &str, changed: &mut bool) {
        for column in columns.iter_mut() {
            if column.eq_ignore_ascii_case(old) {
                *column = new.to_string();
                *changed = true;
            }
        }
    }

    /// Spec R5.5: `ALTER TABLE … DROP COLUMN`'s change of `table`'s own constraint
    /// record: every UNIQUE / PRIMARY KEY, FOREIGN KEY and CHECK naming `column`
    /// retired from `constraints`. PostgreSQL semantics: "indexes and table
    /// constraints involving the column will be automatically dropped". A COMPOSITE
    /// constraint goes in full — `UNIQUE (a, b)` with `b` dropped is not `UNIQUE
    /// (a)`, and narrowing it would INVENT a rule the user never declared — and each
    /// removal is logged at INFO so an operator can see what the DDL took with it.
    /// Returns whether anything changed and the retired UNIQUE / PRIMARY KEY
    /// constraints, whose indexes go after the write.
    pub(crate) fn retire_column_constraints(
        table: &str,
        column: &str,
        constraints: &mut crate::sql::TableConstraints,
    ) -> Result<(bool, Vec<crate::sql::UniqueConstraint>)> {
        let names_column = |cols: &[String]| cols.iter().any(|c| c.eq_ignore_ascii_case(column));
        let mut changed = false;
        let mut removed_uniques: Vec<crate::sql::UniqueConstraint> = Vec::new();

        constraints.unique_constraints.retain(|uc| {
            if names_column(&uc.columns) {
                tracing::info!(
                    "DROP COLUMN {}.{}: retiring {} constraint '{}' on ({})",
                    table,
                    column,
                    if uc.is_primary_key { "PRIMARY KEY" } else { "UNIQUE" },
                    uc.name,
                    uc.columns.join(", ")
                );
                removed_uniques.push(uc.clone());
                changed = true;
                return false;
            }
            true
        });
        constraints.foreign_keys.retain(|fk| {
            // Both ends: the referencing list, and a SELF-referential FK's
            // parent-side list.
            let self_ref = fk.references_table == table && names_column(&fk.references_columns);
            let hits = names_column(&fk.columns) || self_ref;
            if hits {
                tracing::info!(
                    "DROP COLUMN {}.{}: retiring FOREIGN KEY constraint '{}'",
                    table,
                    column,
                    fk.name
                );
                changed = true;
            }
            !hits
        });
        let mut check_err: Option<Error> = None;
        constraints.check_constraints.retain(|cc| {
            let hits = if Self::check_body_is_serialized(&cc.expression) {
                match serde_json::from_str::<serde_json::Value>(&cc.expression) {
                    Ok(parsed) => {
                        let (mut found, mut opaque) = (false, false);
                        Self::scan_check_json(&parsed, column, &mut found, &mut opaque);
                        found
                    }
                    Err(e) => {
                        // Unreadable body: it may or may not name the column,
                        // and guessing either way is a silent answer. Fail the
                        // statement instead.
                        check_err.get_or_insert_with(|| {
                            Error::query_execution(format!(
                                "cannot drop column \"{}\" of relation \"{}\": CHECK constraint \"{}\" has an \
                                 unreadable stored expression ({}). Drop the constraint first.",
                                column, table, cc.name, e
                            ))
                        });
                        false
                    }
                }
            } else {
                Self::check_text_mentions_column(&cc.expression, column)
            };
            if hits {
                tracing::info!(
                    "DROP COLUMN {}.{}: retiring CHECK constraint '{}'",
                    table,
                    column,
                    cc.name
                );
                changed = true;
            }
            !hits
        });
        if let Some(e) = check_err {
            return Err(e);
        }
        Ok((changed, removed_uniques))
    }

    /// Spec R5.5: in `other`, another table's record, the foreign keys that reference
    /// `table`.`column` retired (`DROP COLUMN … CASCADE`). How many went.
    pub(crate) fn retire_inbound_references(
        table: &str,
        column: &str,
        other: &mut crate::sql::TableConstraints,
    ) -> usize {
        let before = other.foreign_keys.len();
        other.foreign_keys.retain(|fk| {
            !(fk.references_table == table && fk.references_columns.iter().any(|c| c.eq_ignore_ascii_case(column)))
        });
        before - other.foreign_keys.len()
    }

    /// REFUSE-or-proceed check for `ALTER TABLE <table> DROP COLUMN
    /// <column>`, run BEFORE the schema is touched.
    ///
    /// PostgreSQL drops a column's OWN table constraints automatically and
    /// refuses only when another object depends on the column. The one such
    /// dependency Nano records is another table's FOREIGN KEY pointing at
    /// this column, and dropping the column silently would leave that child's
    /// FK naming a parent column that no longer exists — enforced by nothing,
    /// exactly the failure this item is about. Refused without `CASCADE`,
    /// which is both PostgreSQL's rule and the fail-closed one.
    pub fn validate_drop_column_constraints(&self, table: &str, column: &str, cascade: bool) -> Result<()> {
        if cascade {
            return Ok(());
        }
        let mut dependents: Vec<String> = Vec::new();
        for other in self.list_tables()? {
            if other == table {
                continue;
            }
            let constraints = self.load_table_constraints(&other)?;
            for fk in &constraints.foreign_keys {
                if fk.references_table == table && fk.references_columns.iter().any(|c| c.eq_ignore_ascii_case(column))
                {
                    dependents.push(format!("constraint {} on table {}", fk.name, other));
                }
            }
        }
        if dependents.is_empty() {
            return Ok(());
        }
        Err(Error::query_execution(format!(
            "cannot drop column \"{}\" of relation \"{}\" because other objects depend on it: {}. \
             Use DROP COLUMN … CASCADE, or drop those constraints first.",
            column,
            table,
            dependents.join(", ")
        )))
    }

    /// Build metadata key for table schema
    /// `meta:table_incarnation:{t}`: the incarnation id of main's table `t`
    /// (`storage::branch_catalog`, sprinter 6bc4a4040eb7, B3 fix pass).
    pub(super) fn table_incarnation_key(table_name: &str) -> Vec<u8> {
        format!("meta:table_incarnation:{}", table_name).into_bytes()
    }

    /// The incarnation id of main's table `table_name`; `None` when it has none
    /// (no such table, or one no writable open has backfilled yet).
    pub(crate) fn main_table_incarnation(&self, table_name: &str) -> Result<Option<u64>> {
        match self.storage.get(&Self::table_incarnation_key(table_name))? {
            Some(bytes) => bincode::deserialize(&bytes).map(Some).map_err(|e| {
                Error::storage(format!(
                    "the incarnation of table '{}' does not decode: {}",
                    table_name, e
                ))
            }),
            None => Ok(None),
        }
    }

    /// Give main's table `table_name` the incarnation id `incarnation`.
    pub(crate) fn set_table_incarnation(&self, table_name: &str, incarnation: u64) -> Result<()> {
        let value = bincode::serialize(&incarnation)
            .map_err(|e| Error::storage(format!("Failed to serialize a table incarnation: {}", e)))?;
        self.storage.put(&Self::table_incarnation_key(table_name), &value)
    }

    /// sprinter 6bc4a4040eb7 (B3 fix pass): give every table of main created
    /// before incarnation ids existed one, in one batch. Run by a writable open
    /// (`StorageEngine::open`'s tail), never on a standby: a standby's bytes
    /// come from its primary. Returns how many tables had none.
    pub(crate) fn backfill_table_incarnations(&self) -> Result<usize> {
        let key_manager = self.storage.key_manager_arc();
        let mut batch = rocksdb::WriteBatch::default();
        let mut missing = 0usize;
        for table in self.list_tables_including_temp()? {
            if self.storage.get(&Self::table_incarnation_key(&table))?.is_some() {
                continue;
            }
            let value = bincode::serialize(&super::branch_catalog::fresh_table_incarnation())
                .map_err(|e| Error::storage(format!("Failed to serialize a table incarnation: {}", e)))?;
            batch.put(
                Self::table_incarnation_key(&table),
                super::tde::seal(key_manager.as_deref(), &value)?.as_ref(),
            );
            missing += 1;
        }
        if missing > 0 {
            self.storage.write_batch_through_gate(batch)?;
        }
        Ok(missing)
    }

    pub(super) fn table_metadata_key(table_name: &str) -> Vec<u8> {
        format!("meta:table:{}", table_name).into_bytes()
    }

    fn index_metadata_key(index_name: &str) -> Vec<u8> {
        format!("meta:index:{}", index_name).into_bytes()
    }

    // -------------------------------------------------------------------
    // Schema namespacing — CREATE SCHEMA / DROP SCHEMA.
    //
    // A declared schema is recorded at `meta:schema:<name>` (empty value).
    // Member tables need NO separate record: a table in schema `s` is keyed
    // `s.<table>` (see planner `normalize_object_name`), so membership is a
    // catalog prefix scan (`schema_members`). The marker exists so an empty
    // schema still reports as present (CREATE SCHEMA duplicate error / DROP
    // SCHEMA existence) even before any table is created in it.
    // -------------------------------------------------------------------

    fn schema_metadata_key(name: &str) -> Vec<u8> {
        format!("meta:schema:{}", name).into_bytes()
    }

    /// Record a declared schema. Returns `false` if it was already present
    /// (so callers can honor CREATE SCHEMA duplicate semantics).
    pub fn register_schema(&self, name: &str) -> Result<bool> {
        if self.schema_exists(name)? {
            return Ok(false);
        }
        // Sprinter 6bc4a4040eb7 (B4 fix pass): no table could be created in it, its name
        // being part of theirs (`Self::refuse_unstorable_table_name`).
        if name.contains(':') && !self.storage.in_wal_replay() {
            return Err(Error::schema_name_holds_colon(name));
        }
        let key = Self::schema_metadata_key(name);
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.put(key, &[])?;
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(true)
    }

    /// True if the schema is declared (`meta:schema:` marker) OR still has at
    /// least one member table (a `schema.` key). Either makes DROP SCHEMA see
    /// it as existing.
    pub fn schema_exists(&self, name: &str) -> Result<bool> {
        let key = Self::schema_metadata_key(name);
        if self.storage.get(&key)?.is_some() {
            return Ok(true);
        }
        Ok(!self.schema_members(name)?.is_empty())
    }

    /// Remove the schema marker. Member tables must be dropped separately
    /// (CASCADE) — this only clears the declaration.
    pub fn drop_schema_marker(&self, name: &str) -> Result<()> {
        let key = Self::schema_metadata_key(name);
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.delete(key);
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// `meta:database:{name, lower case}` — a database made with
    /// `CREATE DATABASE` (GitHub #48). The value is the name as it was written.
    ///
    /// A database is a name to connect by, with its own connection and rate
    /// limits; it does not separate tables. The name used to live in memory
    /// only, so a restart forgot it and an application configured with it
    /// could no longer connect.
    fn database_key(name: &str) -> Vec<u8> {
        format!("meta:database:{}", name.to_lowercase()).into_bytes()
    }

    /// Record a database. `false` when one of that name (in any case) is
    /// already recorded.
    pub fn register_database(&self, name: &str) -> Result<bool> {
        if self.database_exists(name)? {
            return Ok(false);
        }
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.put(Self::database_key(name), name.as_bytes())?;
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(true)
    }

    /// Whether a database of that name (in any case) is recorded.
    pub fn database_exists(&self, name: &str) -> Result<bool> {
        Ok(self.storage.get(&Self::database_key(name))?.is_some())
    }

    /// Remove a database's record. `false` when there was none.
    pub fn drop_database_record(&self, name: &str) -> Result<bool> {
        if !self.database_exists(name)? {
            return Ok(false);
        }
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.delete(Self::database_key(name));
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(true)
    }

    /// Every recorded database, by name as written, in key order.
    pub fn list_databases(&self) -> Result<Vec<String>> {
        Ok(self
            .storage
            .meta_blobs_with_prefix("meta:database:")?
            .into_iter()
            .map(|(key, written)| String::from_utf8(written).unwrap_or(key))
            .collect())
    }

    /// The PRIMARY KEY columns of `table` **in the order the key was DECLARED**,
    /// or an empty Vec if it has none. `table` must be a resolved storage key
    /// (schema-qualified when non-`public`). Used to default a foreign key's
    /// referenced-column list when the `REFERENCES parent` clause omits it —
    /// PostgreSQL parity: `REFERENCES parent` binds to `parent`'s primary key.
    ///
    /// # sprinter b9aa53f0e6ca — declared order, not schema order
    ///
    /// This used to read the per-column `primary_key` FLAG off the schema, which
    /// only records WHICH columns are in the key, never their POSITION in it. A
    /// `CREATE TABLE t (a INT, b INT, PRIMARY KEY (b, a))` therefore defaulted a
    /// list-less `FOREIGN KEY (x, y) REFERENCES t` to `(a, b)` — SCHEMA order —
    /// where PostgreSQL binds `(b, a)`, the CONSTRAINT's order. The referenced
    /// list is positional everywhere downstream (`check_referencing_rows_exist`
    /// zips `references_columns` against the child's probe values), so the
    /// transposed default silently bound `x→a, y→b`: a composite key checked
    /// against the wrong columns, with no error on either side.
    ///
    /// No new persistence was needed. The declared order is ALREADY durable: a
    /// table-level `PRIMARY KEY (…)` is persisted as a `UniqueConstraint` with
    /// `is_primary_key = true` in `table_constraints:{t}` (src/lib.rs, the
    /// `TableConstraint::PrimaryKey` arm of `execute_create_table_plan`), whose
    /// `columns` are the declared list verbatim. This reads that record and
    /// falls back to the schema-flag scan for the spellings that do not write
    /// one — an INLINE `id INT PRIMARY KEY` (single column, so order is not a
    /// question) and any table whose record predates or lacks the constraint.
    ///
    /// The declared names are mapped back onto the SCHEMA's spelling of each
    /// column: the record stores the identifiers as the user typed them, while
    /// every consumer of this list compares column names with `==` against
    /// `Schema::columns`. A declared name that resolves to no column, or a
    /// record whose column SET differs from the schema's PK flags, is treated as
    /// untrustworthy and the schema-order scan wins — fail-safe, never a
    /// partially-resolved key.
    pub fn primary_key_columns(&self, table: &str) -> Result<Vec<String>> {
        let schema = self.get_table_schema(table)?;
        let flagged: Vec<String> = schema
            .columns
            .iter()
            .filter(|c| c.primary_key)
            .map(|c| c.name.clone())
            .collect();
        if flagged.len() < 2 {
            // Nothing to reorder: no key, or a single-column key.
            return Ok(flagged);
        }
        let Ok(constraints) = self.load_table_constraints(table) else {
            return Ok(flagged);
        };
        // `is_primary_key` is NOT unique in this record. A table-level
        // `PRIMARY KEY (b, a)` also sets each column's `primary_key` flag, and
        // `execute_create_table_plan` then mints a SINGLE-column
        // `{table}_{col}_pkey` record per flagged column alongside the composite
        // declaration — so the first `is_primary_key` match is usually one of
        // those one-column records, whose order says nothing. Take the record
        // whose arity matches the flagged key: that is the composite
        // declaration, and it is the only one that carries a column ORDER.
        let Some(pk) = constraints
            .unique_constraints
            .iter()
            .find(|u| u.is_primary_key && u.columns.len() == flagged.len())
        else {
            return Ok(flagged);
        };
        let mut declared: Vec<String> = Vec::with_capacity(pk.columns.len());
        let mut is_permutation = true;
        for name in &pk.columns {
            // Canonicalize to the schema's spelling, and accept only a name that
            // is part of the flagged key and not already taken — anything else
            // is not a key order we can trust.
            match flagged.iter().find(|c| c.eq_ignore_ascii_case(name)) {
                Some(col) if !declared.iter().any(|d| d == col) => declared.push(col.clone()),
                _ => {
                    is_permutation = false;
                    break;
                }
            }
        }
        if is_permutation {
            Ok(declared)
        } else {
            Ok(flagged)
        }
    }

    /// Is `columns` — compared as a case-insensitive SET — the PRIMARY KEY of
    /// `table`, or covered by a UNIQUE constraint or UNIQUE index on it?
    ///
    /// sprinter fb9aec923da8. A foreign key may only reference a column set
    /// that is itself a key: with a non-unique target a child row can match
    /// several parent rows, so "does the parent exist" has no single answer and
    /// `ON DELETE CASCADE` / `SET NULL` have no defined victim. PostgreSQL
    /// refuses the declaration at DDL time with 42830 invalid_foreign_key
    /// (`tablecmds.c`, `transformFkeyCheckAttrs`); this is the question it asks.
    ///
    /// # SET, not sequence
    ///
    /// PostgreSQL matches the referenced list against the constraint's column
    /// SET, so a `UNIQUE (a, b)` satisfies a reference to `(b, a)` as well as to
    /// `(a, b)`. The key really is unique under either permutation, and the
    /// PERMUTATION still matters downstream — it is what the referenced list
    /// binds positionally — so this answers only "is it a key", never "in what
    /// order". Every source below is therefore compared lowercased and sorted.
    ///
    /// # Four sources, because there are four spellings
    ///
    /// The PK (whose columns carry no constraint record when declared inline),
    /// a column-level `UNIQUE` flag, the `TableConstraints` record (table-level
    /// and `ALTER TABLE … ADD CONSTRAINT … UNIQUE`, including composites), and
    /// the live PK/UNIQUE ART indexes (which is what `CREATE UNIQUE INDEX`
    /// leaves behind). Any one of them makes the set a key; asking only the
    /// index registry would miss a constraint whose index failed to register,
    /// and asking only the records would miss a user's unique index.
    pub fn unique_key_covers(&self, table: &str, columns: &[String]) -> Result<bool> {
        if columns.is_empty() {
            return Ok(false);
        }
        let normalize = |cols: &[String]| -> Vec<String> {
            let mut v: Vec<String> = cols.iter().map(|c| c.to_ascii_lowercase()).collect();
            v.sort_unstable();
            v.dedup();
            v
        };
        let wanted = normalize(columns);
        if wanted.len() != columns.len() {
            // A repeated column cannot name a key.
            return Ok(false);
        }
        let same = |set: &[String]| -> bool { set.len() == wanted.len() && normalize(set) == wanted };

        // 1. The declared PRIMARY KEY.
        if same(&self.primary_key_columns(table)?) {
            return Ok(true);
        }
        // 2. A column-level `UNIQUE` flag (single-column keys only).
        if wanted.len() == 1 {
            let schema = self.get_table_schema(table)?;
            if schema
                .columns
                .iter()
                .any(|c| c.unique && same(std::slice::from_ref(&c.name)))
            {
                return Ok(true);
            }
        }
        // 3. Table-level / ALTER-added UNIQUE constraint records.
        if let Ok(constraints) = self.load_table_constraints(table) {
            if constraints.unique_constraints.iter().any(|u| same(&u.columns)) {
                return Ok(true);
            }
        }
        // 4. Any live PK/UNIQUE ART index — what `CREATE UNIQUE INDEX` leaves.
        // sprinter 6bc4a4040eb7 (phase B3): for a table the session's branch
        // defines, the branch definition's rules instead (main's ART describes
        // main's tables).
        if let Some(rules) = self.branch_unique_rules(table) {
            return Ok(rules.iter().any(|rule| same(&rule.columns)));
        }
        let art_manager = self.storage.art_indexes();
        Ok(art_manager.unique_column_sets(table).iter().any(|set| same(set)))
    }

    /// True when `columns` is a non-empty subset of any PK or UNIQUE key on `table`
    /// (used exclusively for `PARTITION BY REFERENCE` FK validation against partitioned parents).
    pub fn unique_key_contains_subset(&self, table: &str, columns: &[String]) -> Result<bool> {
        if columns.is_empty() {
            return Ok(false);
        }
        let wanted: Vec<String> = columns.iter().map(|c| c.to_ascii_lowercase()).collect();
        let is_subset =
            |set: &[String]| -> bool { wanted.iter().all(|w| set.iter().any(|k| k.eq_ignore_ascii_case(w))) };
        if is_subset(&self.primary_key_columns(table)?) {
            return Ok(true);
        }
        if let Ok(constraints) = self.load_table_constraints(table) {
            if constraints.unique_constraints.iter().any(|u| is_subset(&u.columns)) {
                return Ok(true);
            }
        }
        Ok(false)
    }

    /// The member tables of a schema: every catalogued table whose key is
    /// `<schema>.<table>`. Returns the FULL qualified keys (drop-ready).
    pub fn schema_members(&self, schema: &str) -> Result<Vec<String>> {
        let prefix = format!("{schema}.");
        Ok(self
            .list_tables()?
            .into_iter()
            .filter(|t| t.starts_with(prefix.as_str()))
            .collect())
    }

    // -------------------------------------------------------------------
    // KanttBan #20 (v3.31.0) — CREATE TYPE … AS ENUM
    //
    // Storage: each registered enum type lives at
    // `meta:enum_type:<name>` → bincode-encoded `Vec<String>` of labels.
    // Persistence + lookup happens here at the catalog layer so that
    // plan-time `CREATE TABLE foo (col my_enum)` can resolve labels
    // and synthesize an implicit CHECK (col IN (labels…)) constraint.
    // The column itself is stored as TEXT.
    // -------------------------------------------------------------------

    fn enum_type_key(name: &str) -> Vec<u8> {
        format!("meta:enum_type:{}", name.to_lowercase()).into_bytes()
    }

    /// Register an enum type with its labels. Overwrites any existing
    /// entry — callers that need IF NOT EXISTS semantics should check
    /// `enum_type_exists` first.
    pub fn register_enum_type(&self, name: &str, labels: &[String]) -> Result<()> {
        let key = Self::enum_type_key(name);
        let value = bincode::serialize(labels).map_err(|e| Error::query_execution(format!("enum serialize: {e}")))?;
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.put(key, &value)?;
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Look up the labels for a registered enum type. Returns None if
    /// the name isn't registered.
    pub fn get_enum_labels(&self, name: &str) -> Result<Option<Vec<String>>> {
        let key = Self::enum_type_key(name);
        match self.storage.get(&key)? {
            Some(bytes) => {
                let labels: Vec<String> = bincode::deserialize(&bytes)
                    .map_err(|e| Error::query_execution(format!("enum deserialize: {e}")))?;
                Ok(Some(labels))
            }
            None => Ok(None),
        }
    }

    /// True if an enum with this name exists.
    pub fn enum_type_exists(&self, name: &str) -> Result<bool> {
        Ok(self.get_enum_labels(name)?.is_some())
    }

    /// Drop a registered enum type. No-op if it doesn't exist
    /// (callers wanting strict semantics should pre-check).
    pub fn drop_enum_type(&self, name: &str) -> Result<()> {
        let key = Self::enum_type_key(name);
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.delete(key);
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// List all registered `(name, labels)` enum types sorted by name.
    pub fn list_enum_types(&self) -> Result<Vec<(String, Vec<String>)>> {
        let mut out = Vec::new();
        for (name, value) in self.storage.meta_blobs_with_prefix("meta:enum_type:")? {
            let labels: Vec<String> =
                bincode::deserialize(&value).map_err(|e| Error::query_execution(format!("enum deserialize: {e}")))?;
            out.push((name, labels));
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    /// Compute transitive descendant table names for a parent table (`INHERITS`).
    /// Cycle-safe BFS over `list_all_inherits()`; returns an empty `Vec` immediately
    /// when `has_any_inherits` is false or no table inherits from `parent`.
    pub fn get_inherits_descendants(&self, parent: &str) -> Result<Vec<String>> {
        let links = self.list_all_inherits()?;
        if links.is_empty() {
            return Ok(Vec::new());
        }
        let target = parent.to_ascii_lowercase();
        let mut visited: std::collections::HashSet<String> = std::collections::HashSet::new();
        visited.insert(target.clone());
        let mut queue: std::collections::VecDeque<String> = std::collections::VecDeque::new();
        queue.push_back(target);
        let mut descendants = Vec::new();
        while let Some(cur) = queue.pop_front() {
            for (child, parents) in &links {
                if parents.iter().any(|p| p.eq_ignore_ascii_case(&cur)) {
                    let child_lower = child.to_ascii_lowercase();
                    if visited.insert(child_lower) {
                        descendants.push(child.clone());
                        queue.push_back(child.to_ascii_lowercase());
                    }
                }
            }
        }
        descendants.sort();
        Ok(descendants)
    }

    /// Installed virtual extension record (`meta:ext:<name>`).
    fn extension_key(name: &str) -> Vec<u8> {
        format!("meta:ext:{}", name.to_ascii_lowercase()).into_bytes()
    }

    /// Register or update an installed virtual extension (`name`, `version`, `schema`).
    pub fn register_extension(&self, name: &str, version: &str, schema: &str) -> Result<()> {
        let key = Self::extension_key(name);
        let payload = (name.to_ascii_lowercase(), version.to_string(), schema.to_string());
        let bytes =
            bincode::serialize(&payload).map_err(|e| Error::query_execution(format!("extension serialize: {e}")))?;
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.put(key, &bytes)?;
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Look up an installed extension `(name, version, schema)`.
    pub fn get_extension(&self, name: &str) -> Result<Option<(String, String, String)>> {
        let key = Self::extension_key(name);
        match self.storage.get(&key)? {
            Some(bytes) => {
                let decoded: (String, String, String) = bincode::deserialize(&bytes)
                    .map_err(|e| Error::query_execution(format!("extension deserialize: {e}")))?;
                Ok(Some(decoded))
            }
            None => Ok(None),
        }
    }

    /// Drop an installed extension record. Returns `true` if one existed.
    pub fn drop_extension(&self, name: &str) -> Result<bool> {
        let existed = self.get_extension(name)?.is_some();
        if existed {
            let key = Self::extension_key(name);
            let mut ddl = super::DdlBatch::new(self.storage);
            ddl.delete(key);
            ddl.on_commit_engine(|s| s.bump_schema_generation());
            ddl.commit()?.wait_replicated();
        }
        Ok(existed)
    }

    /// List all installed extensions `(name, version, schema)` sorted by name.
    pub fn list_extensions(&self) -> Result<Vec<(String, String, String)>> {
        let mut out = Vec::new();
        for (_, value) in self.storage.meta_blobs_with_prefix("meta:ext:")? {
            let decoded: (String, String, String) = bincode::deserialize(&value)
                .map_err(|e| Error::query_execution(format!("extension deserialize: {e}")))?;
            out.push(decoded);
        }
        out.sort_by(|a, b| a.0.cmp(&b.0));
        Ok(out)
    }

    // -------------------------------------------------------------------
    // KanttBan #23 (v3.31.1 phase 2) — IDENTITY column tracking.
    //
    // Stored as `meta:identity:<table>` → bincode `Vec<String>` of
    // column names. Could've added the bool to the Column struct
    // itself, but that propagates through 200+ struct literals
    // across the codebase. A side table keeps the change additive.
    // Callers: pg_sequences / pg_attrdef / information_schema.columns
    // executors enumerate identity columns to populate their rows.
    // -------------------------------------------------------------------

    fn identity_key(table_name: &str) -> Vec<u8> {
        format!("meta:identity:{}", table_name.to_lowercase()).into_bytes()
    }

    /// Record that the given column on the given table was declared
    /// with `GENERATED [ALWAYS | BY DEFAULT] AS IDENTITY`. Overwrites
    /// any previous list for that table — callers passing the full
    /// post-CREATE-TABLE column set is the expected shape. The entries are
    /// those of [`Self::identity_record`].
    pub fn register_identity_columns(&self, table_name: &str, columns: &[String]) -> Result<()> {
        let key = Self::identity_key(table_name);
        if columns.is_empty() {
            // Avoid storing empty entries — keeps the prefix scan
            // narrow when many tables have no identity columns.
            self.storage.delete(&key)?;
            return Ok(());
        }
        let value =
            bincode::serialize(columns).map_err(|e| Error::query_execution(format!("identity serialize: {e}")))?;
        self.storage.put(&key, &value)
    }

    /// Spec R5.3: [`Self::register_identity_columns`], staged into the statement's
    /// `ddl` batch.
    pub(crate) fn stage_identity_columns(
        &self,
        table_name: &str,
        columns: &[String],
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<()> {
        let key = Self::identity_key(table_name);
        if columns.is_empty() {
            ddl.delete(&key);
            return Ok(());
        }
        let value =
            bincode::serialize(columns).map_err(|e| Error::query_execution(format!("identity serialize: {e}")))?;
        ddl.put(&key, &value)
    }

    /// List the identity columns recorded for a table. Returns an
    /// empty Vec when the table has none (or when no record exists).
    pub fn list_identity_columns(&self, table_name: &str) -> Result<Vec<String>> {
        Ok(crate::serial_columns::column_names(self.identity_record(table_name)?))
    }

    /// The identity record of a table with every entry it holds: the columns' names
    /// and how they were declared (`serial_columns`).
    ///
    /// sprinter 6bc4a4040eb7 (phase B3): on a branch, a table a level of the
    /// chain defines (or dropped) answers from that level's record.
    pub(crate) fn identity_record(&self, table_name: &str) -> Result<Vec<String>> {
        if let Some(resolution) = self.storage.session_branch_table(table_name)? {
            match resolution.exists() {
                Some(true) => {
                    return Ok(resolution
                        .definition()
                        .map(|definition| definition.identity_columns.clone())
                        .unwrap_or_default())
                }
                Some(false) => return Ok(Vec::new()),
                None => {}
            }
        }
        self.main_identity_columns(table_name)
    }

    /// MAIN's identity record of `table_name`, whatever branch the running
    /// statement is on.
    pub(crate) fn main_identity_columns(&self, table_name: &str) -> Result<Vec<String>> {
        let key = Self::identity_key(table_name);
        match self.storage.get(&key)? {
            Some(bytes) => {
                bincode::deserialize(&bytes).map_err(|e| Error::query_execution(format!("identity deserialize: {e}")))
            }
            None => Ok(Vec::new()),
        }
    }

    /// True if the given (table, column) pair was marked IDENTITY.
    pub fn is_identity_column(&self, table_name: &str, column_name: &str) -> Result<bool> {
        let cols = self.list_identity_columns(table_name)?;
        Ok(cols.iter().any(|c| c.eq_ignore_ascii_case(column_name)))
    }

    /// Drop the identity record for a table. DROP TABLE deletes the same key
    /// inside its own write group (`stage_table_records_drop`).
    pub fn drop_identity_columns(&self, table_name: &str) -> Result<()> {
        let key = Self::identity_key(table_name);
        self.storage.delete(&key)
    }

    // -------------------------------------------------------------------
    // Round-3 PARTITION BY Stage-0 — parent→child dependency registry.
    //
    // Stage-0 flattens `CREATE TABLE child PARTITION OF parent …` into an
    // independent standalone `child` table, but PostgreSQL makes a partition a
    // *dependent* of its parent: `DROP TABLE parent` drops every partition. To
    // honor that under the flatten, we record the (parent → child) link here so
    // the executor's DROP path can cascade. Two disjoint key families, mirroring
    // the IDENTITY side-record above (durable catalog KV, so the registry
    // survives a process restart on the same data dir — the same guarantee the
    // schema/identity/enum side-records give; it is NOT separately WAL-shipped
    // to standbys, which is Stage-1's durable-partition-catalog scope):
    //   meta:partchild:<parent>  -> bincode Vec<String> (the parent's children)
    //   meta:partparent:<child>  -> bincode String      (that child's parent)
    // The forward record answers "does this table have children?" in one point
    // get, so an ordinary DROP of a non-partition table stays O(1) and cheap.
    // The reverse record lets a *direct* child DROP detach itself from its
    // parent's list (PG parity: dropping a partition directly is allowed and
    // unregisters it, so a later parent DROP never touches a re-created name).
    //
    // Names are keyed EXACTLY as they arrive — already resolved to the catalog
    // storage key by the planner's `resolve_partition_name` (session
    // `search_path` applied: `s.parent` under a non-public schema, bare under
    // public), the same key `table_metadata_key` relies on — so registration
    // and the DROP-cascade lookup resolve a `PARTITION OF` parent to the
    // identical registry key. No extra lowercasing here (unlike `identity_key`)
    // precisely so the key derived from a name matches that name's `meta:table:`
    // key byte-for-byte.
    // -------------------------------------------------------------------

    fn partition_children_key(parent: &str) -> Vec<u8> {
        format!("meta:partchild:{}", parent).into_bytes()
    }

    fn partition_parent_key(child: &str) -> Vec<u8> {
        format!("meta:partparent:{}", child).into_bytes()
    }

    /// Record a Stage-0 `PARTITION OF` dependency: `child` is a partition of
    /// `parent`. Appends `child` (deduplicated) to the parent's child list and
    /// stores the reverse `child → parent` link. Both names must already be
    /// normalized (bare catalog keys). Idempotent for a repeated (parent, child).
    pub fn register_partition_child(&self, parent: &str, child: &str) -> Result<()> {
        let mut children = self.partition_children(parent)?;
        if !children.iter().any(|c| c == child) {
            children.push(child.to_string());
            let value = bincode::serialize(&children)
                .map_err(|e| Error::query_execution(format!("partition-child serialize: {e}")))?;
            self.storage.put(&Self::partition_children_key(parent), &value)?;
        }
        let pv = bincode::serialize(parent)
            .map_err(|e| Error::query_execution(format!("partition-parent serialize: {e}")))?;
        self.storage.put(&Self::partition_parent_key(child), &pv)?;
        Ok(())
    }

    /// Spec R5.3: [`Self::register_partition_child`], staged into the statement's
    /// `ddl` batch. The parent's list is read now: one child per statement.
    pub(crate) fn stage_partition_child(&self, parent: &str, child: &str, ddl: &mut super::DdlBatch<'_>) -> Result<()> {
        let mut children = self.partition_children(parent)?;
        if !children.iter().any(|c| c == child) {
            children.push(child.to_string());
            let value = bincode::serialize(&children)
                .map_err(|e| Error::query_execution(format!("partition-child serialize: {e}")))?;
            ddl.put(Self::partition_children_key(parent), &value)?;
        }
        let pv = bincode::serialize(parent)
            .map_err(|e| Error::query_execution(format!("partition-parent serialize: {e}")))?;
        ddl.put(Self::partition_parent_key(child), &pv)
    }

    /// v07.3: `ALTER TABLE parent DETACH PARTITION child` — unlink `child` from
    /// `parent`'s list and delete its reverse link, staged into `ddl`, so a
    /// later `DROP TABLE parent` no longer cascades to the detached table (it
    /// used to: DETACH was a no-op and the dropped parent took the child and its
    /// rows with it). `Ok(false)` when `child` is not registered under `parent`.
    pub(crate) fn stage_partition_detach(
        &self,
        parent: &str,
        child: &str,
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<bool> {
        let mut children = self.partition_children(parent)?;
        let before = children.len();
        children.retain(|c| c != child);
        if children.len() == before {
            return Ok(false);
        }
        if children.is_empty() {
            ddl.delete(Self::partition_children_key(parent));
        } else {
            let value = bincode::serialize(&children)
                .map_err(|e| Error::query_execution(format!("partition-child serialize: {e}")))?;
            ddl.put(Self::partition_children_key(parent), &value)?;
        }
        ddl.delete(Self::partition_parent_key(child));
        Ok(true)
    }

    /// The partition children registered under `parent`. Empty when the table
    /// has no registered partitions (the common, zero-cost case).
    pub fn partition_children(&self, parent: &str) -> Result<Vec<String>> {
        if self.storage.is_branch_active() {
            return super::partition_catalog::child_list_active(self.storage, parent);
        }
        match self.storage.get(&Self::partition_children_key(parent))? {
            Some(bytes) => bincode::deserialize(&bytes)
                .map_err(|e| Error::query_execution(format!("partition-child deserialize: {e}"))),
            None => Ok(Vec::new()),
        }
    }

    // DROP TABLE's half of the registry bookkeeping — detach a dropped child
    // from its parent's list, take a dropped parent's list for the cascade —
    // is staged into the drop's one write group by `stage_table_records_drop`
    // (spec P1.1b; it was `take_partition_children_on_drop`, separate writes
    // made by the SQL DROP arm alone).

    // -------------------------------------------------------------------
    // v3.60.0 — durable + scalable SEQUENCES.
    //
    // Two records per sequence so the hot, explicitly-fsynced record stays
    // tiny (mirroring the engine's definition-vs-counter split):
    //   meta:sequence:<name>  -> PersistedSequence  (config; rides the
    //                            normal post-statement barrier)
    //   meta:seqstate:<name>  -> PersistedSeqState  (high-water; fsynced
    //                            explicitly by flush_sequence_state before
    //                            any value in a block is served)
    // The two prefixes are disjoint (they diverge at byte 7, 'u' vs 't'),
    // and the list scan breaks on the first key outside its exact prefix,
    // so `meta:seqstate:` never bleeds into the `meta:sequence:` scan.
    // -------------------------------------------------------------------

    fn decode_physical_sequence_frame<T: serde::de::DeserializeOwned>(
        name: &str,
        bytes: &[u8],
        magic: &[u8],
        version: u8,
    ) -> Result<T> {
        use bincode::Options as _;
        let body = if bytes.starts_with(magic) {
            if bytes.get(magic.len()) != Some(&version) {
                return Err(Error::storage(format!(
                    "physical snapshot sequence '{name}' has unsupported/truncated version"
                )));
            }
            bytes.get(magic.len() + 1..).ok_or_else(|| {
                Error::storage(format!(
                    "physical snapshot sequence '{name}' is truncated after its version"
                ))
            })?
        } else {
            bytes
        };
        bincode::DefaultOptions::new()
            .with_fixint_encoding()
            .reject_trailing_bytes()
            .deserialize(body)
            .map_err(|e| Error::storage(format!("physical snapshot sequence '{name}' cannot be decoded: {e}")))
    }
    /// Decode durable objects whose ordinary loaders are lazy or tolerant.
    /// Called only on a sealed, unpublished physical snapshot. Validation does
    /// not execute view queries, refresh materialized rows or reserve sequences.
    pub(crate) fn validate_lazy_physical_catalog(&self) -> Result<()> {
        use bincode::Options as _;
        let views = super::view_catalog::ViewCatalog::new(self.storage);
        for (name, _) in self.storage.meta_blobs_with_prefix_strict("__view_metadata__")? {
            let view = views
                .get_view_for_physical_snapshot(&name)
                .map_err(|e| Error::storage(format!("physical snapshot view '{name}': {e}")))?;
            if name.is_empty() || view.view_name != name {
                return Err(Error::storage(format!(
                    "physical snapshot view '{name}' identity mismatch"
                )));
            }
        }
        for (name, bytes) in self.storage.meta_blobs_with_prefix_strict("meta:mv:")? {
            let view: super::materialized_view::MaterializedViewMetadata = bincode::DefaultOptions::new()
                .with_fixint_encoding()
                .reject_trailing_bytes()
                .deserialize(&bytes)
                .map_err(|e| Error::storage(format!("physical snapshot materialized view '{name}': {e}")))?;
            if name.is_empty() || view.view_name != name {
                return Err(Error::storage(format!(
                    "physical snapshot materialized view '{name}' identity mismatch"
                )));
            }
            let _: crate::sql::LogicalPlan = bincode::DefaultOptions::new()
                .with_fixint_encoding()
                .reject_trailing_bytes()
                .deserialize(&view.query_plan_bytes)
                .map_err(|e| Error::storage(format!("physical snapshot materialized view '{name}' plan: {e}")))?;
        }
        let mut definitions = std::collections::HashSet::new();
        for (name, bytes) in self.storage.meta_blobs_with_prefix_strict("meta:sequence:")? {
            let definition: PersistedSequence =
                Self::decode_physical_sequence_frame(&name, &bytes, SEQ_DEF_MAGIC, SEQ_DEF_FORMAT_VERSION)?;
            if name.is_empty()
                || definition.name != name
                || definition.increment_by == 0
                || definition.cache < 1
                || definition.min_value > definition.max_value
                || !(definition.min_value..=definition.max_value).contains(&definition.start_value)
            {
                return Err(Error::storage(format!(
                    "physical snapshot sequence '{name}' has invalid identity or definition"
                )));
            }
            definitions.insert(name);
        }
        for (name, bytes) in self.storage.meta_blobs_with_prefix_strict("meta:seqstate:")? {
            if !definitions.contains(&name) {
                return Err(Error::storage(format!(
                    "physical snapshot sequence state '{name}' has no definition"
                )));
            }
            // Missing state for a NEW definition is valid. A PRESENT malformed
            // state must never silently become a fresh default reservation.
            let _: PersistedSeqState =
                Self::decode_physical_sequence_frame(&name, &bytes, SEQ_STATE_MAGIC, SEQ_STATE_FORMAT_VERSION)?;
        }
        Ok(())
    }

    fn sequence_def_key(name: &str) -> Vec<u8> {
        format!("meta:sequence:{}", name).into_bytes()
    }

    fn sequence_state_key(name: &str) -> Vec<u8> {
        format!("meta:seqstate:{}", name).into_bytes()
    }

    /// Persist a `CREATE SEQUENCE` definition. Overwrites any existing entry —
    /// callers wanting IF NOT EXISTS semantics must check `sequence_exists`
    /// first. Definition durability rides the normal post-statement barrier
    /// (like enum/identity); a lost CREATE means the sequence is *absent* on
    /// restart, never a duplicate value.
    /// GH#36: the exact tagged frame `save_sequence` persists, factored out so
    /// the logical-WAL emitter writes the identical bytes a replica restores.
    fn encode_sequence_def(def: &PersistedSequence) -> Result<Vec<u8>> {
        let body = bincode::serialize(def)
            .map_err(|e| Error::storage(format!("Failed to serialize sequence definition: {}", e)))?;
        let mut value = Vec::with_capacity(SEQ_DEF_MAGIC.len() + 1 + body.len());
        value.extend_from_slice(SEQ_DEF_MAGIC);
        value.push(SEQ_DEF_FORMAT_VERSION);
        value.extend_from_slice(&body);
        Ok(value)
    }

    /// Emit explicit sequence-definition history without writing its catalog
    /// record. No current internal caller uses this standalone helper; normal
    /// CREATE/ALTER uses stage_sequence in the owning DdlBatch. Explicit replay
    /// is separate from startup, which never redoes this history.
    pub fn log_sequence_definition(&self, def: &PersistedSequence, alter: bool) -> Result<()> {
        let frame = Self::encode_sequence_def(def)?;
        if alter {
            self.storage.log_alter_sequence(&def.name, &frame)
        } else {
            self.storage.log_create_sequence(&def.name, &frame)
        }
    }

    /// GH#36: restore a sequence definition from a replicated WAL entry.
    pub fn restore_sequence_from_wal(&self, name: &str, definition: &[u8]) -> Result<()> {
        self.storage.put(&Self::sequence_def_key(name), definition)
    }

    pub fn save_sequence(&self, def: &PersistedSequence) -> Result<()> {
        let key = Self::sequence_def_key(&def.name);
        let value = Self::encode_sequence_def(def)?;
        self.storage.put(&key, &value)
    }

    /// Decode one persisted sequence-definition record, tolerating a future
    /// format bump or a raw (untagged) bincode body. Returns `None` (after a
    /// `warn!`) for an undecodable / unknown-version record instead of
    /// erroring, so one bad record degrades to "that sequence is missing"
    /// rather than aborting the load of every other sequence — the same
    /// per-record resilience the index rebuild relies on.
    fn decode_persisted_sequence(name: &str, value: &[u8]) -> Option<PersistedSequence> {
        if value.len() > SEQ_DEF_MAGIC.len() && value.starts_with(SEQ_DEF_MAGIC) {
            let version = value[SEQ_DEF_MAGIC.len()];
            let body = &value[SEQ_DEF_MAGIC.len() + 1..];
            if version == SEQ_DEF_FORMAT_VERSION {
                match bincode::deserialize::<PersistedSequence>(body) {
                    Ok(def) => return Some(def),
                    Err(e) => {
                        tracing::warn!(
                            "Sequence load: skipping sequence '{}' — v{} record failed to decode ({})",
                            name,
                            version,
                            e
                        );
                        return None;
                    }
                }
            }
            tracing::warn!(
                "Sequence load: skipping sequence '{}' — on-disk format version {} is newer than \
                 this binary supports (v{})",
                name,
                version,
                SEQ_DEF_FORMAT_VERSION
            );
            return None;
        }

        // Legacy untagged fallback: raw bincode(PersistedSequence).
        if let Ok(def) = bincode::deserialize::<PersistedSequence>(value) {
            return Some(def);
        }

        tracing::warn!(
            "Sequence load: skipping sequence '{}' — record ({} bytes) is not decodable in any known format",
            name,
            value.len()
        );
        None
    }

    /// Look up a single persisted sequence definition by name.
    pub fn get_sequence(&self, name: &str) -> Result<Option<PersistedSequence>> {
        let key = Self::sequence_def_key(name);
        match self.storage.get(&key)? {
            Some(bytes) => Ok(Self::decode_persisted_sequence(name, &bytes)),
            None => Ok(None),
        }
    }

    /// True if a sequence definition with this name exists.
    pub fn sequence_exists(&self, name: &str) -> Result<bool> {
        let key = Self::sequence_def_key(name);
        Ok(self.storage.get(&key)?.is_some())
    }

    /// List every persisted sequence definition. Per-record resilient: a
    /// single undecodable record is skipped (with a `warn!`), never aborting
    /// the whole load. Used by startup warm-load and by the pg_sequences /
    /// information_schema.sequences / pg_class introspection views.
    ///
    /// TDE CORRECTNESS (v4.21.0): reads through
    /// [`StorageEngine::meta_blobs_with_prefix`] for exactly the reason
    /// [`Catalog::list_index_definitions`] does. `save_sequence` writes through
    /// the encrypting `put`, and this reader is per-record resilient, so the
    /// raw-iterator version made every sequence definition silently VANISH on
    /// an encrypted data directory — taking `nextval`, `SERIAL` defaults and the
    /// `pg_sequences` / `information_schema.sequences` views with it. Same
    /// defect class, same fix. `meta:seqstate:` is not a prefix of
    /// `meta:sequence:` (they diverge at byte 7), so the state records stay out
    /// of this scan.
    pub fn list_sequences(&self) -> Result<Vec<PersistedSequence>> {
        let mut sequences = Vec::new();

        for (name, value) in self.storage.meta_blobs_with_prefix("meta:sequence:")? {
            if let Some(def) = Self::decode_persisted_sequence(&name, &value) {
                sequences.push(def);
            }
        }

        sequences.sort_by(|a, b| a.name.cmp(&b.name));
        Ok(sequences)
    }

    /// Drop a sequence: deletes BOTH the definition and the high-water state
    /// records. No-op for whichever key is already absent.
    pub fn drop_sequence(&self, name: &str) -> Result<()> {
        self.storage.delete(&Self::sequence_def_key(name))?;
        self.storage.delete(&Self::sequence_state_key(name))?;
        Ok(())
    }

    /// Read the durable high-water state for a sequence (the resume point).
    pub fn get_sequence_state(&self, name: &str) -> Result<Option<PersistedSeqState>> {
        let key = Self::sequence_state_key(name);
        Ok(self
            .storage
            .get(&key)?
            .and_then(|bytes| Self::decode_sequence_state(name, &bytes)))
    }

    /// A state record as [`Self::save_sequence_state`] writes it.
    fn decode_sequence_state(name: &str, bytes: &[u8]) -> Option<PersistedSeqState> {
        // Tagged frame: magic + version + bincode.
        if bytes.len() > SEQ_STATE_MAGIC.len() && bytes.starts_with(SEQ_STATE_MAGIC) {
            let version = bytes[SEQ_STATE_MAGIC.len()];
            let body = &bytes[SEQ_STATE_MAGIC.len() + 1..];
            if version == SEQ_STATE_FORMAT_VERSION {
                return bincode::deserialize::<PersistedSeqState>(body).ok();
            }
            tracing::warn!(
                "Sequence load: state for '{}' has unsupported version {} (this binary v{})",
                name,
                version,
                SEQ_STATE_FORMAT_VERSION
            );
            return None;
        }
        // Legacy untagged fallback.
        bincode::deserialize::<PersistedSeqState>(bytes).ok()
    }

    /// The state of a sequence the running transaction created or restarted, moved by
    /// `change`. The state is staged with that statement, so the transaction moves it
    /// there: written to the store it would meet the transaction's own commit, which
    /// refuses a record that changed meanwhile. `None`: the transaction staged no state
    /// of the sequence.
    pub(crate) fn change_staged_sequence_state(
        name: &str,
        change: impl FnOnce(PersistedSeqState) -> Result<PersistedSeqState>,
    ) -> Result<Option<PersistedSeqState>> {
        let Some(journal) = super::ddl_journal::current_non_empty() else {
            return Ok(None);
        };
        journal.change_staged(&Self::sequence_state_key(name), |staged| {
            let state = Self::decode_sequence_state(name, staged)
                .ok_or_else(|| Error::storage(format!("the staged state of sequence '{name}' does not decode")))?;
            let changed = change(state)?;
            Ok((Self::encode_sequence_state(&changed)?, changed))
        })
    }

    /// Persist the high-water state record. This performs the `put` only — it
    /// does NOT fsync. The no-duplicate invariant's fsync is forced by
    /// `StorageEngine::flush_sequence_state`, which wraps this call.
    pub fn save_sequence_state(&self, name: &str, st: &PersistedSeqState) -> Result<()> {
        let key = Self::sequence_state_key(name);
        let value = Self::encode_sequence_state(st)?;
        self.storage.put(&key, &value)
    }

    /// The tagged frame [`Self::save_sequence_state`] persists.
    /// Same state metadata put/sealing/options as the public raw setter, with
    /// a borrowed observer for setval's owning native group only.
    pub(crate) fn save_sequence_state_observed(
        &self,
        name: &str,
        st: &PersistedSeqState,
        attempt: &super::write_outcome::WriteAttempt,
    ) -> Result<()> {
        let key = Self::sequence_state_key(name);
        let value = Self::encode_sequence_state(st)?;
        self.storage.put_observed(&key, &value, attempt)
    }

    pub(crate) fn encode_sequence_state(st: &PersistedSeqState) -> Result<Vec<u8>> {
        let body =
            bincode::serialize(st).map_err(|e| Error::storage(format!("Failed to serialize sequence state: {}", e)))?;
        let mut value = Vec::with_capacity(SEQ_STATE_MAGIC.len() + 1 + body.len());
        value.extend_from_slice(SEQ_STATE_MAGIC);
        value.push(SEQ_STATE_FORMAT_VERSION);
        value.extend_from_slice(&body);
        Ok(value)
    }

    /// Spec R5.3: a `CREATE` / `ALTER SEQUENCE`'s durable change — the definition,
    /// the high-water `state` when the statement sets one (a new sequence's seed,
    /// a `RESTART`), and the logical-WAL entry (GH#36: the identical tagged frame a
    /// replica restores) — staged into the statement's batch: ONE write group.
    pub(crate) fn stage_sequence(
        &self,
        def: &PersistedSequence,
        alter: bool,
        state: Option<&PersistedSeqState>,
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<()> {
        let before = Self::sequence_ddl_image(self.storage, &def.name)?;
        let frame = Self::encode_sequence_def(def)?;
        let mut after = before.clone();
        after[0] = Some(frame.clone());
        ddl.put(Self::sequence_def_key(&def.name), &frame)?;
        if let Some(state) = state {
            let frame = Self::encode_sequence_state(state)?;
            ddl.put(Self::sequence_state_key(&def.name), &frame)?;
            after[1] = Some(frame);
        }
        Self::stage_sequence_cache_outcome(&def.name, before, after, ddl);
        ddl.log(if alter {
            super::WalOperation::AlterSequence {
                name: def.name.clone(),
                definition: frame,
            }
        } else {
            super::WalOperation::CreateSequence {
                name: def.name.clone(),
                definition: frame,
            }
        });
        Ok(())
    }

    /// The sequence of a table's column, staged with the statement that creates or
    /// changes the column. As [`Self::stage_sequence`], without a write witness of its
    /// own: the statement's group has one already, for the table.
    pub(crate) fn stage_column_sequence(
        &self,
        def: &PersistedSequence,
        state: Option<&PersistedSeqState>,
        alter: bool,
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<()> {
        let definition = Self::encode_sequence_def(def)?;
        ddl.put(Self::sequence_def_key(&def.name), &definition)?;
        if let Some(state) = state {
            ddl.put(
                Self::sequence_state_key(&def.name),
                &Self::encode_sequence_state(state)?,
            )?;
        }
        let name = def.name.clone();
        ddl.on_commit_engine(move |storage| crate::sql::sequences::invalidate_cache_on(storage, &name));
        let name = def.name.clone();
        ddl.log(if alter {
            super::WalOperation::AlterSequence { name, definition }
        } else {
            super::WalOperation::CreateSequence { name, definition }
        });
        Ok(())
    }

    /// The sequence of a table's column goes with the statement that drops the column
    /// or the table.
    pub(crate) fn stage_column_sequence_drop(name: &str, ddl: &mut super::DdlBatch<'_>) {
        ddl.delete(Self::sequence_def_key(name));
        ddl.delete(Self::sequence_state_key(name));
        let dropped = name.to_string();
        ddl.on_commit_engine(move |storage| crate::sql::sequences::invalidate_cache_on(storage, &dropped));
        ddl.log(super::WalOperation::DropSequence { name: name.to_string() });
    }

    /// Spec R5.3: a `DROP SEQUENCE`'s two deletes and its logical-WAL entry, staged
    /// into the statement's batch.
    pub(crate) fn stage_sequence_drop(name: &str, ddl: &mut super::DdlBatch<'_>) -> Result<()> {
        let before = Self::sequence_ddl_image(ddl.engine(), name)?;
        ddl.delete(Self::sequence_def_key(name));
        ddl.delete(Self::sequence_state_key(name));
        Self::stage_sequence_cache_outcome(name, before, [None, None], ddl);
        ddl.log(super::WalOperation::DropSequence { name: name.to_string() });
        Ok(())
    }

    /// One atomic read cut of the authoritative definition and reservation,
    /// unsealed exactly as StorageEngine::get unseals each catalog value.
    fn sequence_ddl_image(storage: &StorageEngine, name: &str) -> Result<[Option<Vec<u8>>; 2]> {
        let db = storage.db();
        let snapshot = db.snapshot();
        let mut image = [None, None];
        for (slot, key) in image
            .iter_mut()
            .zip([Self::sequence_def_key(name), Self::sequence_state_key(name)])
        {
            *slot = snapshot
                .get(&key)
                .map_err(|error| Error::storage(format!("Cannot read sequence DDL witness: {error}")))?
                .map(|raw| super::tde::open_ref(storage.key_manager_ref(), &key, &raw).map(|plain| plain.into_owned()))
                .transpose()?;
        }
        Ok(image)
    }

    /// Cached windows are published with their owning DDL outcome. A native
    /// error alone never discards a proven old window or retains a stale new one.
    fn stage_sequence_cache_outcome(
        name: &str,
        before: [Option<Vec<u8>>; 2],
        after: [Option<Vec<u8>>; 2],
        ddl: &mut super::DdlBatch<'_>,
    ) {
        let storage = ddl.engine();
        let published = name.to_string();
        ddl.on_commit_engine(move |s| crate::sql::sequences::invalidate_cache_on(s, &published));
        let name = name.to_string();
        ddl.on_write_error(move || match Self::sequence_ddl_image(storage, &name) {
            Ok(actual) if before == after && actual == after => {
                // An exact metadata no-op cannot witness group application.
                // Eviction is safe for either outcome and prevents a runtime
                // published by an intervening ALTER from surviving this write.
                // Do not report a false BEFORE/AFTER application proof.
                crate::sql::sequences::invalidate_cache_on(storage, &name);
                Err(Error::storage(
                    "sequence DDL application is indistinguishable; its cached window was invalidated",
                ))
            }
            Ok(actual) if actual == after => Ok(true),
            Ok(actual) if actual == before => Ok(false),
            actual => {
                let reason = match actual {
                    Ok(_) => "sequence witness is neither its BEFORE nor AFTER definition/state".to_string(),
                    Err(error) => format!("Cannot read sequence witness: {error}"),
                };
                Err(crate::sql::sequences::quarantine_cache_on(storage, &name, &reason))
            }
        });
    }

    // -------------------------------------------------------------------
    // SQL ROLES + ACL RECORDS (HC4 storage slice).
    //
    // These records are what `CREATE/ALTER/DROP ROLE` and `GRANT`/`REVOKE`
    // write, what the catalog views (`pg_roles` / `pg_user` / `pg_authid` /
    // `information_schema.table_privileges` / `role_table_grants`) report,
    // and what `crate::privileges` reads to decide whether a statement is
    // allowed.
    //
    // Storage follows the existing `meta:`-prefix pattern exactly
    // (`register_schema`, `save_sequence`, `register_enum_type`,
    // `save_trigger`):
    //   meta:role:<name>                        -> RoleRecord
    //   meta:acl:<objtype>:<objname>:<grantee>   -> AclRecord
    //   meta:role_oid_next                       -> u32 LE, next free OID
    //
    // Prefix-scan safety: `meta:role_oid_next` is NOT inside the
    // `meta:role:` scan — the two diverge at byte 10 (':' 0x3A vs '_' 0x5F)
    // and ':' sorts first, so the forward scan hits every `meta:role:` key
    // before the counter and breaks on it. Same reasoning the
    // `meta:sequence:` / `meta:seqstate:` split relies on.
    // -------------------------------------------------------------------

    fn role_key(name: &str) -> Vec<u8> {
        format!("meta:role:{}", name).into_bytes()
    }

    fn role_oid_counter_key() -> Vec<u8> {
        b"meta:role_oid_next".to_vec()
    }

    fn acl_key(object_type: &str, object_name: &str, grantee: &str) -> Vec<u8> {
        format!("meta:acl:{}:{}:{}", object_type, object_name, grantee).into_bytes()
    }

    /// Frame a record: magic + version byte + bincode body, so a future
    /// format bump is *detectable* rather than silently misread.
    fn encode_tagged<T: Serialize>(magic: &[u8; 4], version: u8, value: &T, what: &str) -> Result<Vec<u8>> {
        let body = bincode::serialize(value)
            .map_err(|e| Error::storage(format!("Failed to serialize {what} catalog record: {e}")))?;
        let mut out = Vec::with_capacity(magic.len() + 1 + body.len());
        out.extend_from_slice(magic);
        out.push(version);
        out.extend_from_slice(&body);
        Ok(out)
    }

    /// Decode a framed record. Deliberately LOUD: an undecodable or
    /// future-version role/ACL record is an error, not a skipped row.
    /// Silently dropping it would under-report the catalog — exactly the
    /// "views lie about privileges" failure this slice exists to remove.
    fn decode_tagged<T: for<'de> Deserialize<'de>>(
        magic: &[u8; 4],
        version: u8,
        bytes: &[u8],
        what: &str,
    ) -> Result<T> {
        if bytes.len() <= magic.len() || !bytes.starts_with(magic) {
            return Err(Error::storage(format!(
                "{what} catalog record is not in a recognised format ({} bytes)",
                bytes.len()
            )));
        }
        let found = bytes[magic.len()];
        if found != version {
            return Err(Error::storage(format!(
                "{what} catalog record has on-disk format version {found}, this binary supports v{version}"
            )));
        }
        // In-bounds by the length check above (`bytes.len() > magic.len()`).
        let body = &bytes[magic.len() + 1..];
        bincode::deserialize(body).map_err(|e| Error::storage(format!("Failed to decode {what} catalog record: {e}")))
    }

    /// Allocate the next role OID and persist the bumped counter. OIDs are
    /// never reused (a dropped role's OID stays retired), so a role keeps a
    /// stable identity for the lifetime of the data directory.
    pub fn allocate_role_oid(&self) -> Result<u32> {
        let key = Self::role_oid_counter_key();
        let next = match self.storage.get(&key)? {
            Some(bytes) => {
                let arr: [u8; 4] = bytes.as_slice().try_into().map_err(|_| {
                    Error::storage(format!(
                        "role OID counter (meta:role_oid_next) is corrupt: {} bytes, expected 4",
                        bytes.len()
                    ))
                })?;
                u32::from_le_bytes(arr)
            }
            None => FIRST_ROLE_OID,
        };
        let after = next
            .checked_add(1)
            .ok_or_else(|| Error::storage("role OID space exhausted (u32 overflow)"))?;
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.put(key, &after.to_le_bytes())?;
        ddl.commit()?.wait_replicated();
        Ok(next)
    }

    /// Allocate a fresh role OID and persist the constructed [`RoleRecord`] in a single
    /// atomic [`super::DdlBatch`] write group (or stage both into the active [`super::ddl_journal::DdlJournal`]).
    pub fn create_role_atomic(&self, build: impl FnOnce(u32) -> RoleRecord) -> Result<RoleRecord> {
        let oid_key = Self::role_oid_counter_key();
        let next = match self.storage.get(&oid_key)? {
            Some(bytes) => {
                let arr: [u8; 4] = bytes.as_slice().try_into().map_err(|_| {
                    Error::storage(format!(
                        "role OID counter (meta:role_oid_next) is corrupt: {} bytes, expected 4",
                        bytes.len()
                    ))
                })?;
                u32::from_le_bytes(arr)
            }
            None => FIRST_ROLE_OID,
        };
        let after = next
            .checked_add(1)
            .ok_or_else(|| Error::storage("role OID space exhausted (u32 overflow)"))?;
        let role = build(next);
        let role_key = Self::role_key(&role.name);
        let role_val = Self::encode_tagged(ROLE_MAGIC, ROLE_FORMAT_VERSION, &role, "role")?;
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.put(oid_key, &after.to_le_bytes())?;
        ddl.put(role_key, &role_val)?;
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(role)
    }

    fn encode_role_with_limits(role: &RoleRecord, limits: &crate::session::RoleLimits) -> Result<Vec<u8>> {
        if limits.is_default() {
            Self::encode_tagged(ROLE_MAGIC, ROLE_FORMAT_VERSION, role, "role")
        } else {
            Self::encode_tagged(ROLE_MAGIC, 2, &(role, limits), "role")
        }
    }

    fn decode_role_with_limits(bytes: &[u8]) -> Result<(RoleRecord, crate::session::RoleLimits)> {
        let Some(after_magic) = bytes.strip_prefix(ROLE_MAGIC) else {
            return Err(Error::storage(format!(
                "role catalog record is not in a recognised format ({} bytes)",
                bytes.len()
            )));
        };
        let Some((&found, body)) = after_magic.split_first() else {
            return Err(Error::storage(format!(
                "role catalog record is not in a recognised format ({} bytes)",
                bytes.len()
            )));
        };
        match found {
            ROLE_FORMAT_VERSION => {
                let role: RoleRecord = bincode::deserialize(body)
                    .map_err(|e| Error::storage(format!("Failed to decode role catalog record: {e}")))?;
                Ok((role, crate::session::RoleLimits::default()))
            }
            2 => bincode::deserialize(body)
                .map_err(|e| Error::storage(format!("Failed to decode role catalog record: {e}"))),
            other => Err(Error::storage(format!(
                "role catalog record has on-disk format version {other}, this binary supports v1..=v2"
            ))),
        }
    }

    /// Persist a role record, overwriting any existing entry with the same
    /// name while preserving any extended [`crate::session::RoleLimits`].
    pub fn save_role(&self, role: &RoleRecord) -> Result<()> {
        let mut limits = self
            .get_role_with_limits(&role.name)?
            .map(|(_, lim)| lim)
            .unwrap_or_default();
        if limits.max_connections.is_some() {
            limits.max_connections = (role.rolconnlimit >= 0).then_some(role.rolconnlimit);
        }
        self.save_role_with_limits(role, &limits)
    }

    /// Persist a role record together with its [`crate::session::RoleLimits`].
    pub fn save_role_with_limits(&self, role: &RoleRecord, limits: &crate::session::RoleLimits) -> Result<()> {
        let mut synced = role.clone();
        if let Some(max_conns) = limits.max_connections {
            synced.rolconnlimit = max_conns;
        }
        let key = Self::role_key(&synced.name);
        let value = Self::encode_role_with_limits(&synced, limits)?;
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.put(key, &value)?;
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Look up one persisted role by name.
    pub fn get_role(&self, name: &str) -> Result<Option<RoleRecord>> {
        Ok(self.get_role_with_limits(name)?.map(|(role, _)| role))
    }

    /// Look up one persisted role together with its [`crate::session::RoleLimits`].
    pub fn get_role_with_limits(&self, name: &str) -> Result<Option<(RoleRecord, crate::session::RoleLimits)>> {
        match self.storage.get(&Self::role_key(name))? {
            Some(bytes) => Ok(Some(Self::decode_role_with_limits(&bytes)?)),
            None => Ok(None),
        }
    }

    /// True if a role with this name is persisted. Built-in virtual roles
    /// (`postgres`, `helios`, `public`) are NOT persisted and report false
    /// here — see `is_reserved_role_name`.
    pub fn role_exists(&self, name: &str) -> Result<bool> {
        Ok(self.storage.get(&Self::role_key(name))?.is_some())
    }

    /// Remove a role record. No-op when absent (the executor pre-checks so it
    /// can honour `IF EXISTS` and emit the PostgreSQL error text otherwise).
    pub fn delete_role(&self, name: &str) -> Result<()> {
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.delete(Self::role_key(name));
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Every persisted role, sorted by name.
    pub fn list_roles(&self) -> Result<Vec<RoleRecord>> {
        Ok(self
            .list_roles_with_limits()?
            .into_iter()
            .map(|(role, _)| role)
            .collect())
    }

    /// Every persisted role with its [`crate::session::RoleLimits`], sorted by name.
    pub fn list_roles_with_limits(&self) -> Result<Vec<(RoleRecord, crate::session::RoleLimits)>> {
        let mut roles = Vec::new();
        for (_suffix, value) in self.storage.meta_blobs_with_prefix("meta:role:")? {
            roles.push(Self::decode_role_with_limits(&value)?);
        }
        roles.sort_by(|a, b| a.0.name.cmp(&b.0.name));
        Ok(roles)
    }

    /// Read one ACL record (the full privilege set held by `grantee` on one
    /// object).
    pub fn get_acl(&self, object_type: &str, object_name: &str, grantee: &str) -> Result<Option<AclRecord>> {
        match self.storage.get(&Self::acl_key(object_type, object_name, grantee))? {
            Some(bytes) => Ok(Some(Self::decode_tagged(ACL_MAGIC, ACL_FORMAT_VERSION, &bytes, "ACL")?)),
            None => Ok(None),
        }
    }

    /// Every persisted ACL record, sorted by (object_type, object_name,
    /// grantee) — the order the privilege views render in.
    ///
    /// Reads through [`StorageEngine::meta_blobs_with_prefix`] for the same
    /// reason as [`Catalog::list_roles`]: `grant_privileges` writes through
    /// `StorageEngine::put`, which encrypts on a TDE data dir, and `get_acl`
    /// already reads through `get`. Two readers of one key namespace must not
    /// disagree about the on-disk format.
    pub fn list_acls(&self) -> Result<Vec<AclRecord>> {
        let mut acls = Vec::new();
        for (_suffix, value) in self.storage.meta_blobs_with_prefix("meta:acl:")? {
            acls.push(Self::decode_tagged(ACL_MAGIC, ACL_FORMAT_VERSION, &value, "ACL")?);
        }
        acls.sort_by(|a: &AclRecord, b: &AclRecord| {
            (&a.object_type, &a.object_name, &a.grantee).cmp(&(&b.object_type, &b.object_name, &b.grantee))
        });
        Ok(acls)
    }

    /// Every ACL record naming `grantee`. Used by DROP ROLE's dependency
    /// check and by MySQL `SHOW GRANTS`.
    pub fn list_acls_for_grantee(&self, grantee: &str) -> Result<Vec<AclRecord>> {
        Ok(self
            .list_acls()?
            .into_iter()
            .filter(|acl| acl.grantee == grantee)
            .collect())
    }

    /// GRANT: merge `privileges` into the record for
    /// (object_type, object_name, grantee), creating it when absent. An
    /// already-held privilege has its grantable flag OR-ed with `grantable`
    /// (PostgreSQL: re-granting WITH GRANT OPTION upgrades, never downgrades).
    ///
    /// Stores only: who may issue the grant is decided by the caller
    /// (`crate::privileges::statement`).
    pub fn grant_privileges(
        &self,
        object_type: &str,
        object_name: &str,
        grantee: &str,
        grantor: &str,
        privileges: &[String],
        grantable: bool,
    ) -> Result<()> {
        let mut record = self
            .get_acl(object_type, object_name, grantee)?
            .unwrap_or_else(|| AclRecord {
                object_type: object_type.to_string(),
                object_name: object_name.to_string(),
                grantee: grantee.to_string(),
                grantor: grantor.to_string(),
                privileges: Vec::new(),
            });
        for privilege in privileges {
            match record.privileges.iter_mut().find(|(p, _)| p == privilege) {
                Some(existing) => existing.1 = existing.1 || grantable,
                None => record.privileges.push((privilege.clone(), grantable)),
            }
        }
        record.privileges.sort_by(|a, b| a.0.cmp(&b.0));
        let key = Self::acl_key(object_type, object_name, grantee);
        let value = Self::encode_tagged(ACL_MAGIC, ACL_FORMAT_VERSION, &record, "ACL")?;
        let mut ddl = super::DdlBatch::new(self.storage);
        ddl.put(key, &value)?;
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// REVOKE: remove `privileges` from the record, deleting the record once
    /// it holds nothing. Revoking something that was never granted succeeds
    /// silently — PostgreSQL emits a warning and succeeds too.
    ///
    /// `REVOKE GRANT OPTION FOR …` is deliberately not modelled: sqlparser
    /// 0.53 cannot parse that spelling at all, so it fails LOUD at the parse
    /// stage rather than being half-implemented here.
    pub fn revoke_privileges(
        &self,
        object_type: &str,
        object_name: &str,
        grantee: &str,
        privileges: &[String],
    ) -> Result<()> {
        let mut record = match self.get_acl(object_type, object_name, grantee)? {
            Some(record) => record,
            None => return Ok(()),
        };
        record.privileges.retain(|(p, _)| !privileges.iter().any(|r| r == p));
        let key = Self::acl_key(object_type, object_name, grantee);
        let mut ddl = super::DdlBatch::new(self.storage);
        if record.privileges.is_empty() {
            ddl.delete(key);
        } else {
            let value = Self::encode_tagged(ACL_MAGIC, ACL_FORMAT_VERSION, &record, "ACL")?;
            ddl.put(key, &value)?;
        }
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Drop every ACL record naming `grantee`. Not used by DROP ROLE (which
    /// refuses while grants exist, PostgreSQL-style); provided so a future
    /// `DROP OWNED BY` / `DROP ROLE … CASCADE` has one implementation to call.
    pub fn delete_acls_for_grantee(&self, grantee: &str) -> Result<()> {
        let acls = self.list_acls_for_grantee(grantee)?;
        if acls.is_empty() {
            return Ok(());
        }
        let mut ddl = super::DdlBatch::new(self.storage);
        for acl in acls {
            ddl.delete(Self::acl_key(&acl.object_type, &acl.object_name, &acl.grantee));
        }
        ddl.on_commit_engine(|s| s.bump_schema_generation());
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Build counter key for table row IDs
    fn table_counter_key(table_name: &str) -> Vec<u8> {
        format!("counter:{}", table_name).into_bytes()
    }

    /// Build compression config key for a table
    fn compression_config_key(table_name: &str) -> Vec<u8> {
        format!("compression:config:{}", table_name).into_bytes()
    }

    /// Build compression stats key for a table
    fn compression_stats_key(table_name: &str) -> Vec<u8> {
        format!("compression:stats:{}", table_name).into_bytes()
    }

    /// Build statistics key for a table
    fn table_statistics_key(table_name: &str) -> Vec<u8> {
        format!("statistics:table:{}", table_name).into_bytes()
    }

    /// Set compression configuration for a table
    pub fn set_compression_config(&self, table_name: &str, config: &CompressionConfig) -> Result<()> {
        let key = Self::compression_config_key(table_name);
        let value = bincode::serialize(config)
            .map_err(|e| Error::storage(format!("Failed to serialize compression config: {}", e)))?;
        self.storage.put(&key, &value)
    }

    /// Get compression configuration for a table
    pub fn get_compression_config(&self, table_name: &str) -> Result<Option<CompressionConfig>> {
        let key = Self::compression_config_key(table_name);
        match self.storage.get(&key)? {
            Some(data) => {
                let config = bincode::deserialize(&data)
                    .map_err(|e| Error::storage(format!("Failed to deserialize compression config: {}", e)))?;
                Ok(Some(config))
            }
            None => Ok(None),
        }
    }

    /// Set compression statistics for a table
    pub fn set_compression_stats(&self, table_name: &str, stats: &CompressionStats) -> Result<()> {
        let key = Self::compression_stats_key(table_name);
        let value = bincode::serialize(stats)
            .map_err(|e| Error::storage(format!("Failed to serialize compression stats: {}", e)))?;
        self.storage.put(&key, &value)
    }

    /// Get compression statistics for a table
    pub fn get_compression_stats(&self, table_name: &str) -> Result<Option<CompressionStats>> {
        let key = Self::compression_stats_key(table_name);
        match self.storage.get(&key)? {
            Some(data) => {
                let stats = bincode::deserialize(&data)
                    .map_err(|e| Error::storage(format!("Failed to deserialize compression stats: {}", e)))?;
                Ok(Some(stats))
            }
            None => Ok(None),
        }
    }

    /// Set table statistics
    pub fn set_table_statistics(&self, table_name: &str, stats: &TableStatistics) -> Result<()> {
        let key = Self::table_statistics_key(table_name);
        let value = bincode::serialize(stats)
            .map_err(|e| Error::storage(format!("Failed to serialize table statistics: {}", e)))?;
        self.storage.put(&key, &value)
    }

    /// Get table statistics
    pub fn get_table_statistics(&self, table_name: &str) -> Result<Option<TableStatistics>> {
        // Try cache first, which knows only what is committed.
        let cache = self.storage.statistics_cache();
        let changed_here =
            super::ddl_journal::current_non_empty().is_some_and(|journal| journal.touched_table(table_name));
        if !changed_here {
            if let Some(cached_stats) = cache.get(table_name)? {
                return Ok(Some((*cached_stats).clone()));
            }
        }

        // Cache miss - load from storage
        let key = Self::table_statistics_key(table_name);
        match self.storage.get(&key)? {
            Some(data) => {
                let stats: TableStatistics = bincode::deserialize(&data)
                    .map_err(|e| Error::storage(format!("Failed to deserialize table statistics: {}", e)))?;

                // Store in cache
                if !changed_here {
                    cache.put(table_name.to_string(), stats.clone())?;
                }

                Ok(Some(stats))
            }
            None => Ok(None),
        }
    }

    /// Analyze a table and update statistics
    ///
    /// Performs a full table scan to collect statistics for query planning.
    /// This should be called periodically or after significant data changes.
    pub fn analyze_table(&self, table_name: &str) -> Result<()> {
        use super::statistics::StatisticsAnalyzer;

        // Get table schema
        let schema = self.get_table_schema(table_name)?;

        // Scan all tuples
        let tuples = self.storage.scan_table(table_name)?;

        // Analyze and collect statistics
        let stats = StatisticsAnalyzer::analyze_table(table_name, &tuples, &schema)?;

        // Invalidate cache before storing new statistics
        let cache = self.storage.statistics_cache();
        cache.invalidate(table_name)?;

        // Store statistics
        self.set_table_statistics(table_name, &stats)?;

        tracing::info!("Analyzed table '{}' and invalidated statistics cache", table_name);

        Ok(())
    }

    // === Trigger Persistence Methods ===

    /// Build trigger metadata key
    fn trigger_metadata_key(table_name: &str, trigger_name: &str) -> Vec<u8> {
        format!("trigger:{}:{}", table_name, trigger_name).into_bytes()
    }

    /// Save a trigger to persistent storage
    pub fn save_trigger(&self, definition: &crate::sql::TriggerDefinition) -> Result<()> {
        let key = Self::trigger_metadata_key(&definition.table_name, &definition.name);
        let value = bincode::serialize(definition)
            .map_err(|e| Error::storage(format!("Failed to serialize trigger definition: {}", e)))?;
        self.storage.put(&key, &value)
    }

    /// Load a trigger from persistent storage
    pub fn load_trigger(&self, table_name: &str, trigger_name: &str) -> Result<Option<crate::sql::TriggerDefinition>> {
        let key = Self::trigger_metadata_key(table_name, trigger_name);
        match self.storage.get(&key)? {
            Some(data) => {
                let definition = bincode::deserialize(&data)
                    .map_err(|e| Error::storage(format!("Failed to deserialize trigger definition: {}", e)))?;
                Ok(Some(definition))
            }
            None => Ok(None),
        }
    }

    /// Delete a trigger from persistent storage
    pub fn delete_trigger(&self, table_name: &str, trigger_name: &str) -> Result<()> {
        let key = Self::trigger_metadata_key(table_name, trigger_name);
        self.storage.delete(&key)
    }

    /// Load all triggers from persistent storage.
    ///
    /// Values are fetched through [`StorageEngine::meta_blobs_with_prefix`],
    /// i.e. through `StorageEngine::get`, NOT off a raw RocksDB iterator: on a
    /// TDE data dir the raw iterator hands back ciphertext (`save_trigger`
    /// writes through `put`, which encrypts), so the previous raw-iterator read
    /// could only ever have produced a deserialize error on an encrypted
    /// database. It had no callers, so nothing noticed.
    ///
    /// An unreadable entry is warned about and SKIPPED rather than failing the
    /// whole load: the caller is the open-time loader, and one corrupt trigger
    /// record must degrade to "that trigger is missing", never to "the database
    /// will not open".
    ///
    /// The `trigger:` prefix does NOT collide with the `trigger_rowmut:`
    /// sidecar namespace — they diverge at byte 7 (`:` 0x3A vs `_` 0x5F).
    pub fn load_all_triggers(&self) -> Result<Vec<crate::sql::TriggerDefinition>> {
        let mut triggers = Vec::new();
        for (suffix, value) in self.storage.meta_blobs_with_prefix("trigger:")? {
            match bincode::deserialize::<crate::sql::TriggerDefinition>(&value) {
                Ok(definition) => triggers.push(definition),
                Err(e) => tracing::warn!("persisted trigger 'trigger:{}' is unreadable, skipped: {}", suffix, e),
            }
        }
        Ok(triggers)
    }

    /// Delete all triggers of a table whose `DropTable` the WAL replay arm finds
    /// already applied (`StorageEngine::apply_wal_operation`). A live DROP
    /// TABLE deletes the same keys inside its own write group
    /// (`stage_table_records_drop`).
    ///
    /// Removes BOTH the `trigger:{table}:*` definitions and the
    /// `trigger_rowmut:{table}:*` rewrite recipes — the two are always written
    /// and deleted together.
    pub fn delete_table_triggers(&self, table_name: &str) -> Result<usize> {
        let count = self.delete_keys_with_prefix(&format!("trigger:{}:", table_name))?;
        self.delete_keys_with_prefix(&format!("trigger_rowmut:{}:", table_name))?;
        Ok(count)
    }

    /// Every user-created index definition that belongs to `table_name`: the
    /// `meta:index:<name>` records [`Catalog::drop_table`] deletes (in its one
    /// write group) after tearing down each index's physical structure via
    /// [`teardown_index_structures`].
    ///
    /// Called from [`Catalog::drop_table`], the one funnel every table removal
    /// goes through — see the comment at that call site for why this cannot live
    /// one layer up in `EmbeddedDatabase::on_table_dropped`.
    ///
    /// Reads through [`Catalog::list_index_definitions`] and NOT a raw RocksDB
    /// iterator: `save_index_definition` writes through `StorageEngine::put`,
    /// which ENCRYPTS when a key manager is configured, so a raw iterator would
    /// hand back ciphertext and this teardown would silently do nothing on every
    /// encrypted data directory (the v4.21.0 TDE fix — do not "optimize" it back).
    ///
    /// `table_name` is matched with `==`, the same comparison
    /// `rebuild_all_indexes` uses to decide which definitions belong to a table.
    /// One rule: if that ever becomes case-insensitive it must change in both
    /// places together, or an index would be rebuilt for a table whose drop had
    /// not removed it.
    ///
    /// UNDECODABLE records are deliberately left alone. `list_index_definitions`
    /// skips them (by design: one bad record must not abort the rebuild of every
    /// other index), and a record that cannot be decoded carries no `table_name`
    /// — so there is no way to tell whether it belonged to THIS table, and
    /// deleting it would be a guess that can destroy another table's index. Such
    /// a record is not undeletable: `DROP INDEX <name>` removes it by name
    /// (`sql::executor::ddl::handle_drop_index`'s undecodable arm).
    ///
    /// Live vector-index registrations created by the LIBRARY `create_vector_store`
    /// API are also deliberately untouched: they have no `meta:index:` record and
    /// are not indexes ON a table (their `table_name` is the store's own name),
    /// so sweeping `VectorIndexManager::indexes_on_table` here would silently
    /// destroy a user's vector store the moment a table happened to share its
    /// name. `delete_vector_store` owns those.
    ///
    /// WAL: DROP TABLE emits NO per-index `log_drop_index` record. It is
    /// already logged once (`log_drop_table`) and its replay arm re-enters
    /// `Catalog::drop_table`, so a standby runs this same teardown. Per-index
    /// records would double-log and could race the replayed
    /// `WalOperation::CreateIndex` — the hazard the trigger teardown documents.
    ///
    /// Reads only `table_name`'s records, by name, while the write gate's map
    /// of which record names which table is current
    /// (`StorageEngine::index_definitions_of_table`); otherwise it walks every
    /// record once and leaves the map for the next statement.
    pub(crate) fn table_index_definitions(&self, table_name: &str) -> Result<Vec<(String, PersistedIndexDefinition)>> {
        if let Some(names) = self.storage.index_definitions_of_table(table_name) {
            let mut definitions = Vec::with_capacity(names.len());
            for name in names {
                let Some(value) = self.storage.get(&Self::index_metadata_key(&name))? else {
                    continue;
                };
                if let Some(definition) = Self::decode_persisted_index_definition(&name, &value) {
                    if definition.table_name == table_name {
                        definitions.push((name, definition));
                    }
                }
            }
            return Ok(definitions);
        }
        let stamp = self.storage.write_gate().index_definition_write_stamp();
        let mut definitions = self.list_index_definitions()?;
        if let Some(stamp) = stamp {
            let pairs = definitions
                .iter()
                .map(|(name, definition)| (name.clone(), definition.table_name.clone()))
                .collect();
            self.storage.remember_index_definition_tables(stamp, pairs);
        }
        definitions.retain(|(_, definition)| definition.table_name == table_name);
        Ok(definitions)
    }

    /// Carry a renamed table's TRIGGER records across to the new name — both the
    /// `trigger:{table}:*` definitions and the `trigger_rowmut:{table}:*` rewrite
    /// recipes. Returns how many definitions moved.
    ///
    /// Called from `Catalog::rename_table_inner`, the one funnel every rename
    /// goes through (`ALTER TABLE … RENAME TO`, `ALTER TABLE … SET SCHEMA`, the MV
    /// refresh swap and WAL replay), for the same reason the drop-side teardown
    /// lives in `Catalog::drop_table`. (`ALTER TABLE … RENAME TO` is text-family
    /// only today — `Executor::plan_to_operator` has no `AlterTableRename` arm —
    /// but the funnel placement means the params family is covered for free the
    /// moment that arm exists.)
    ///
    /// Both registries are keyed by TABLE NAME, so without this the records are
    /// stranded under a name that no longer exists: the trigger stops firing, and
    /// — the sharp edge — a later `CREATE TABLE <old_name>` INHERITS them, because
    /// `load_all_triggers` / `load_all_trigger_row_mutations` repopulate the live
    /// registry from these keys at every open with no table-existence filter.
    /// That is the same resurrection class `delete_table_triggers` closes for
    /// DROP TABLE.
    ///
    /// The definition payload carries its own `table_name` field, so it is
    /// REWRITTEN, not merely re-keyed — `load_all_triggers` registers by the
    /// field, not by the key. `TriggerRowMutation` has no such field, so its
    /// value moves verbatim.
    ///
    /// Best effort per record: an unreadable definition is warned about and left
    /// in place rather than failing the rename (matching `load_all_triggers`'s
    /// per-record resilience), because a rename that half-succeeded is worse than
    /// a stranded record the user can drop by name.
    ///
    /// SCOPE: this moves the DURABLE half only. The live in-memory registry the
    /// executor consults is `EmbeddedDatabase::trigger_registry`, which the
    /// storage layer has no handle on, so within the renaming process the trigger
    /// still fires under the old key until the next open. Deregistering/
    /// re-registering it needs a `TriggerRegistry` rename plus a caller at the
    /// `EmbeddedDatabase` layer.
    pub fn move_table_triggers(&self, old_name: &str, new_name: &str) -> Result<usize> {
        let mut moved = 0usize;
        let mut moved_triggers = std::collections::HashSet::new();

        let definition_prefix = format!("trigger:{}:", old_name);
        for (trigger_name, value) in self.storage.meta_blobs_with_prefix(&definition_prefix)? {
            let mut definition: crate::sql::TriggerDefinition = match bincode::deserialize(&value) {
                Ok(definition) => definition,
                Err(e) => {
                    tracing::warn!(
                        "RENAME TABLE '{}' -> '{}': trigger record '{}{}' is unreadable ({}); \
                         left under the old name",
                        old_name,
                        new_name,
                        definition_prefix,
                        trigger_name,
                        e
                    );
                    continue;
                }
            };
            if definition.table_name != old_name {
                continue;
            }
            definition.table_name = new_name.to_string();
            if let Err(e) = self.save_trigger(&definition) {
                tracing::warn!(
                    "RENAME TABLE '{}' -> '{}': failed to write trigger '{}' under the new name ({}); \
                     left under the old name",
                    old_name,
                    new_name,
                    trigger_name,
                    e
                );
                continue;
            }
            // Delete by the SCANNED key suffix, not by `definition.name`: if the
            // two ever disagreed, deleting by the field would leave the old key
            // behind — the exact orphan this function exists to remove.
            if let Err(e) = self
                .storage
                .delete(&Self::trigger_metadata_key(old_name, &trigger_name))
            {
                tracing::warn!(
                    "RENAME TABLE '{}' -> '{}': trigger '{}' was copied to the new name but the old \
                     record could not be deleted ({})",
                    old_name,
                    new_name,
                    trigger_name,
                    e
                );
                continue;
            }
            moved_triggers.insert(trigger_name);
            moved += 1;
        }

        // `trigger_rowmut:` does NOT collide with the `trigger:` scan above —
        // the two prefixes diverge at byte 7 (`_` 0x5F vs `:` 0x3A).
        let recipe_prefix = format!("trigger_rowmut:{}:", old_name);
        for (trigger_name, value) in self.storage.meta_blobs_with_prefix(&recipe_prefix)? {
            if !moved_triggers.contains(&trigger_name) {
                continue;
            }
            // The value is the tagged `TriggerRowMutation` blob and carries no
            // table name, so it moves verbatim — no decode, no re-encode. It came
            // back from `get` (decrypted) and goes out through `put` (sealed), so
            // it lands in the canonical stored form on an encrypted data dir.
            let new_key = Self::trigger_row_mutation_key(new_name, &trigger_name);
            if let Err(e) = self.storage.put(&new_key, &value) {
                tracing::warn!(
                    "RENAME TABLE '{}' -> '{}': failed to write the row-rewrite recipe for trigger \
                     '{}' under the new name ({}); left under the old name",
                    old_name,
                    new_name,
                    trigger_name,
                    e
                );
                continue;
            }
            if let Err(e) = self
                .storage
                .delete(&Self::trigger_row_mutation_key(old_name, &trigger_name))
            {
                tracing::warn!(
                    "RENAME TABLE '{}' -> '{}': the row-rewrite recipe for trigger '{}' was copied to \
                     the new name but the old record could not be deleted ({})",
                    old_name,
                    new_name,
                    trigger_name,
                    e
                );
            }
        }

        Ok(moved)
    }

    /// Delete every key under `prefix`, returning how many were removed.
    fn delete_keys_with_prefix(&self, prefix: &str) -> Result<usize> {
        let prefix_bytes = prefix.as_bytes();
        let mut keys_to_delete = Vec::new();

        // Seek to the prefix instead of scanning from the keyspace start.
        let iter = self.storage.db.iterator_opt(
            rocksdb::IteratorMode::From(prefix_bytes, rocksdb::Direction::Forward),
            super::time_travel::bounded_read_options(prefix_bytes),
        );
        for item in iter {
            let (key, _) = item.map_err(|e| Error::storage(format!("Iterator error: {}", e)))?;

            if !key.starts_with(prefix_bytes) {
                break;
            }
            keys_to_delete.push(key.to_vec());
        }

        let count = keys_to_delete.len();
        for key in keys_to_delete {
            self.storage.delete(&key)?;
        }

        Ok(count)
    }

    // === BEFORE-row rewrite recipe (`TriggerRowMutation`) persistence ===
    //
    // A SEPARATE, purely ADDITIVE key namespace, deliberately not a field on
    // `TriggerDefinition`. That struct is bincode-POSITIONAL and is stored both
    // in `trigger:{table}:{name}` and inside `WalOperation::CreateTrigger`, and
    // is replicated to standbys as a `SchemaChange` — adding a field to it
    // would break replay of every record an older build wrote. Do not
    // "simplify" this by folding the recipe into the definition.

    /// Build the rewrite-recipe key: `trigger_rowmut:{table}:{trigger}`.
    fn trigger_row_mutation_key(table_name: &str, trigger_name: &str) -> Vec<u8> {
        format!("trigger_rowmut:{}:{}", table_name, trigger_name).into_bytes()
    }

    /// Persist a trigger's BEFORE-row rewrite recipe.
    pub fn save_trigger_row_mutation(
        &self,
        table_name: &str,
        trigger_name: &str,
        mutation: &crate::sql::triggers::TriggerRowMutation,
    ) -> Result<()> {
        let key = Self::trigger_row_mutation_key(table_name, trigger_name);
        let value = Self::encode_tagged(
            TRIGGER_ROWMUT_MAGIC,
            TRIGGER_ROWMUT_FORMAT_VERSION,
            mutation,
            "trigger row mutation",
        )?;
        self.storage.put(&key, &value)
    }

    /// Spec R5.3: a `CREATE TRIGGER`'s durable records, staged into the
    /// statement's `ddl` batch with its logical-WAL `CreateTrigger` entry: the
    /// definition, and the BEFORE-row rewrite recipe when it has one. One group.
    pub(crate) fn stage_trigger(
        &self,
        definition: &crate::sql::TriggerDefinition,
        mutation: Option<&crate::sql::triggers::TriggerRowMutation>,
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<()> {
        let value = bincode::serialize(definition)
            .map_err(|e| Error::storage(format!("Failed to serialize trigger definition: {}", e)))?;
        ddl.put(
            Self::trigger_metadata_key(&definition.table_name, &definition.name),
            &value,
        )?;
        if let Some(mutation) = mutation {
            let recipe = Self::encode_tagged(
                TRIGGER_ROWMUT_MAGIC,
                TRIGGER_ROWMUT_FORMAT_VERSION,
                mutation,
                "trigger row mutation",
            )?;
            ddl.put(
                Self::trigger_row_mutation_key(&definition.table_name, &definition.name),
                &recipe,
            )?;
        }
        ddl.log(super::WalOperation::CreateTrigger {
            name: definition.name.clone(),
            table: definition.table_name.clone(),
            definition: value,
        });
        Ok(())
    }

    /// Spec R5.3: a `DROP TRIGGER`'s durable removals (the definition and the
    /// recipe) and its logical-WAL `DropTrigger` entry, staged into the statement's
    /// batch.
    pub(crate) fn stage_trigger_drop(table_name: &str, trigger_name: &str, ddl: &mut super::DdlBatch<'_>) {
        ddl.delete(Self::trigger_metadata_key(table_name, trigger_name));
        ddl.delete(Self::trigger_row_mutation_key(table_name, trigger_name));
        ddl.log(super::WalOperation::DropTrigger {
            name: trigger_name.to_string(),
            table: Some(table_name.to_string()),
        });
    }

    /// Remove a trigger's BEFORE-row rewrite recipe.
    pub fn delete_trigger_row_mutation(&self, table_name: &str, trigger_name: &str) -> Result<()> {
        let key = Self::trigger_row_mutation_key(table_name, trigger_name);
        self.storage.delete(&key)
    }

    /// One trigger's persisted rewrite recipe, or `None` when it has none — the
    /// per-key twin of [`Catalog::load_all_trigger_row_mutations`], for a
    /// physical standby that reloads the recipe its applier just changed (spec
    /// P1.4). An unreadable record is an error here; the caller decides.
    pub fn load_trigger_row_mutation(
        &self,
        table_name: &str,
        trigger_name: &str,
    ) -> Result<Option<crate::sql::triggers::TriggerRowMutation>> {
        let key = Self::trigger_row_mutation_key(table_name, trigger_name);
        match self.storage.get(&key)? {
            Some(value) if value.starts_with(TRIGGER_EXEC_MAGIC) => Ok(None),
            Some(value) => Self::decode_tagged(
                TRIGGER_ROWMUT_MAGIC,
                TRIGGER_ROWMUT_FORMAT_VERSION,
                &value,
                "trigger row mutation",
            )
            .map(Some),
            None => Ok(None),
        }
    }

    fn trigger_key_pair_map(&self) -> Result<std::collections::HashMap<String, (String, String)>> {
        let mut map = std::collections::HashMap::new();
        for def in self.load_all_triggers()? {
            map.insert(format!("{}:{}", def.table_name, def.name), (def.table_name, def.name));
        }
        Ok(map)
    }

    fn trigger_key_pair_map_strict(&self) -> Result<std::collections::HashMap<String, (String, String)>> {
        let mut map = std::collections::HashMap::new();
        for def in self.load_all_triggers_strict()? {
            map.insert(format!("{}:{}", def.table_name, def.name), (def.table_name, def.name));
        }
        Ok(map)
    }

    /// Every persisted rewrite recipe, as `(table_name, trigger_name, recipe)`.
    ///
    /// Unreadable entries are warned about and skipped, for the same reason
    /// [`Catalog::load_all_triggers`] skips them.
    pub fn load_all_trigger_row_mutations(
        &self,
    ) -> Result<Vec<(String, String, crate::sql::triggers::TriggerRowMutation)>> {
        let mut out = Vec::new();
        let entries = self.storage.meta_blobs_with_prefix("trigger_rowmut:")?;
        let has_rowmut = entries.iter().any(|(_, value)| !value.starts_with(TRIGGER_EXEC_MAGIC));
        let pair_map = if has_rowmut {
            self.trigger_key_pair_map()?
        } else {
            std::collections::HashMap::new()
        };
        for (suffix, value) in entries {
            if value.starts_with(TRIGGER_EXEC_MAGIC) {
                continue;
            }
            let Some((table_name, trigger_name)) = pair_map
                .get(&suffix)
                .map(|(t, n)| (t.as_str(), n.as_str()))
                .or_else(|| suffix.rsplit_once(':').filter(|(t, n)| !t.is_empty() && !n.is_empty()))
            else {
                tracing::warn!(
                    "malformed trigger row-mutation key 'trigger_rowmut:{}' — skipped",
                    suffix
                );
                continue;
            };
            match Self::decode_tagged::<crate::sql::triggers::TriggerRowMutation>(
                TRIGGER_ROWMUT_MAGIC,
                TRIGGER_ROWMUT_FORMAT_VERSION,
                &value,
                "trigger row mutation",
            ) {
                Ok(mutation) => out.push((table_name.to_string(), trigger_name.to_string(), mutation)),
                Err(e) => tracing::warn!(
                    "persisted trigger row mutation 'trigger_rowmut:{}' is unreadable and was skipped: {}",
                    suffix,
                    e
                ),
            }
        }
        Ok(out)
    }

    // === What a trigger runs (`TriggerExecInfo`) ===

    /// Stage the record of what a trigger runs into the statement's batch
    /// (the same write group as its definition).
    pub(crate) fn stage_trigger_exec(
        table_name: &str,
        trigger_name: &str,
        info: &crate::sql::trigger_exec::TriggerExecInfo,
        ddl: &mut super::DdlBatch<'_>,
    ) -> Result<()> {
        let value = Self::encode_tagged(
            TRIGGER_EXEC_MAGIC,
            TRIGGER_EXEC_FORMAT_VERSION,
            info,
            "trigger function reference",
        )?;
        ddl.put(Self::trigger_row_mutation_key(table_name, trigger_name), &value)
    }

    /// What one trigger runs, when that was recorded.
    pub fn load_trigger_exec(
        &self,
        table_name: &str,
        trigger_name: &str,
    ) -> Result<Option<crate::sql::trigger_exec::TriggerExecInfo>> {
        let key = Self::trigger_row_mutation_key(table_name, trigger_name);
        match self.storage.get(&key)? {
            Some(value) if value.starts_with(TRIGGER_EXEC_MAGIC) => Self::decode_tagged(
                TRIGGER_EXEC_MAGIC,
                TRIGGER_EXEC_FORMAT_VERSION,
                &value,
                "trigger function reference",
            )
            .map(Some),
            _ => Ok(None),
        }
    }

    pub(crate) fn is_trigger_exec_bytes(bytes: &[u8]) -> bool {
        bytes.starts_with(TRIGGER_EXEC_MAGIC)
    }

    pub(crate) fn decode_trigger_definition_bytes(bytes: &[u8]) -> Option<crate::sql::TriggerDefinition> {
        bincode::deserialize(bytes).ok()
    }

    pub(crate) fn decode_trigger_row_mutation_bytes(bytes: &[u8]) -> Option<crate::sql::triggers::TriggerRowMutation> {
        if bytes.starts_with(TRIGGER_EXEC_MAGIC) {
            return None;
        }
        Self::decode_tagged(
            TRIGGER_ROWMUT_MAGIC,
            TRIGGER_ROWMUT_FORMAT_VERSION,
            bytes,
            "trigger row mutation",
        )
        .ok()
    }

    pub(crate) fn decode_trigger_exec_bytes(bytes: &[u8]) -> Option<crate::sql::trigger_exec::TriggerExecInfo> {
        if !bytes.starts_with(TRIGGER_EXEC_MAGIC) {
            return None;
        }
        Self::decode_tagged(
            TRIGGER_EXEC_MAGIC,
            TRIGGER_EXEC_FORMAT_VERSION,
            bytes,
            "trigger function reference",
        )
        .ok()
    }

    /// Every recorded `(table, trigger, what it runs)`. An unreadable record is
    /// warned about and skipped: its trigger then does not fire and is listed
    /// with the triggers that need re-creating.
    pub fn load_all_trigger_exec(&self) -> Result<Vec<(String, String, crate::sql::trigger_exec::TriggerExecInfo)>> {
        let mut out = Vec::new();
        let entries = self.storage.meta_blobs_with_prefix("trigger_rowmut:")?;
        let has_exec = entries.iter().any(|(_, value)| value.starts_with(TRIGGER_EXEC_MAGIC));
        let pair_map = if has_exec {
            self.trigger_key_pair_map()?
        } else {
            std::collections::HashMap::new()
        };
        for (suffix, value) in entries {
            if !value.starts_with(TRIGGER_EXEC_MAGIC) {
                continue;
            }
            let Some((table_name, trigger_name)) = pair_map
                .get(&suffix)
                .map(|(t, n)| (t.as_str(), n.as_str()))
                .or_else(|| suffix.rsplit_once(':').filter(|(t, n)| !t.is_empty() && !n.is_empty()))
            else {
                continue;
            };
            match Self::decode_tagged::<crate::sql::trigger_exec::TriggerExecInfo>(
                TRIGGER_EXEC_MAGIC,
                TRIGGER_EXEC_FORMAT_VERSION,
                &value,
                "trigger function reference",
            ) {
                Ok(info) => out.push((table_name.to_string(), trigger_name.to_string(), info)),
                Err(e) => tracing::warn!(
                    "the record of what trigger '{}' runs is unreadable and was skipped: {}",
                    suffix,
                    e
                ),
            }
        }
        Ok(out)
    }

    // === Constraint Persistence Methods ===

    /// Build constraint metadata key
    fn constraint_key(table_name: &str, constraint_name: &str) -> Vec<u8> {
        format!("constraint:{}:{}", table_name, constraint_name).into_bytes()
    }

    /// Build table constraints key (for storing all constraints of a table)
    fn table_constraints_key(table_name: &str) -> Vec<u8> {
        format!("table_constraints:{}", table_name).into_bytes()
    }

    /// Save table constraints to persistent storage
    ///
    /// Spec R5.3: the record and its logical-WAL `AddConstraint` entry are ONE
    /// write group ([`Self::stage_table_constraints`]); the entry used to be an
    /// append of its own after the record. GH#36: the blob is the COMPLETE
    /// TableConstraints set, so replaying it is idempotent and covers ADD
    /// CONSTRAINT, DROP CONSTRAINT (which re-saves the reduced set) and the
    /// constraint half of CREATE TABLE, on both executor families.
    pub fn save_table_constraints(&self, table_name: &str, constraints: &crate::sql::TableConstraints) -> Result<()> {
        let mut ddl = super::DdlBatch::new(self.storage);
        self.stage_table_constraints(table_name, constraints, &mut ddl)?;
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Spec R5.3: [`Self::save_table_constraints`], staged into the statement's
    /// `ddl` batch: the record and its logical-WAL `AddConstraint` entry (GH#36) in
    /// the batch, the caches published after its write.
    pub(crate) fn stage_table_constraints<'d>(
        &self,
        table_name: &str,
        constraints: &crate::sql::TableConstraints,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        self.stage_table_constraints_beside(table_name, constraints, None, ddl)
    }

    /// [`Self::stage_table_constraints`] for a record rewritten by a statement that
    /// changes a table the record's foreign keys reference: `staged_parent` is that
    /// table and the schema the same `ddl` batch stages for it. The published schema
    /// still has the old column names until the batch is written, so a reference to
    /// the staged parent is checked against what the statement is about to publish
    /// (`ALTER TABLE parent RENAME COLUMN` over an inbound foreign key).
    pub(crate) fn stage_table_constraints_beside<'d>(
        &self,
        table_name: &str,
        constraints: &crate::sql::TableConstraints,
        staged_parent: Option<(&str, &Schema)>,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        // sprinter 6bc4a4040eb7 (B3 second fix pass): a table an unfinished merge
        // holds is refused (55006), whatever route got here. Held until the write.
        let scope = self.storage.table_locks().statement_scope();
        let mut tables: Vec<&str> = if crate::partition_exec::is_empty_cluster_creation() {
            Vec::new()
        } else {
            constraints
                .foreign_keys
                .iter()
                .map(|fk| fk.references_table.as_str())
                .collect()
        };
        tables.push(table_name);
        let locks = self.storage.table_locks();
        if locks.current_statement_holds_any()
            && tables
                .iter()
                .any(|table| !locks.current_statement_holds_exclusively(super::table_locks::MAIN_LEVEL, table))
        {
            return Err(super::layout_epochs::layout_changed(table_name));
        }
        ddl.hold_until_published(scope);
        let guard = self.storage.main_catalog_write(&tables, "ALTER TABLE constraints")?;
        ddl.hold_until_published(guard);
        // A public metadata writer may have waited behind DROP/RENAME. It
        // must not recreate an incoming edge after that parent disappeared.
        // A CREATE's self-reference names its own not-yet-published schema.
        for fk in &constraints.foreign_keys {
            if fk.references_table != table_name {
                let published;
                let parent = match staged_parent {
                    Some((staged, schema)) if staged == fk.references_table => schema,
                    _ => {
                        published = self.main_table_schema(&fk.references_table)?;
                        &published
                    }
                };
                for column in &fk.references_columns {
                    if parent.get_column_index(column).is_none() {
                        return Err(Error::query_execution(format!(
                            "Column '{}' not found in referenced table '{}'",
                            column, fk.references_table
                        )));
                    }
                }
            }
        }
        let value = bincode::serialize(constraints)
            .map_err(|e| Error::storage(format!("Failed to serialize table constraints: {}", e)))?;
        ddl.put(Self::table_constraints_key(table_name), &value)?;
        ddl.log(super::WalOperation::AddConstraint {
            table: table_name.to_string(),
            constraint: value,
        });
        // R5 decision 11: write, bump, publish.
        let table = table_name.to_string();
        let published = constraints.clone();
        ddl.on_commit_engine(move |s| {
            s.bump_schema_generation_for_new_table(&table);
            s.cache_table_constraints(&table, published);
            s.clear_referencing_fk_cache();
        });
        Ok(())
    }

    /// Load table constraints from persistent storage
    ///
    /// sprinter 6bc4a4040eb7 (phase B3): on a branch, a table a level of the
    /// chain defines answers with that definition's constraints (never cached
    /// under the name — it is not main's), one the chain dropped with none.
    pub fn load_table_constraints(&self, table_name: &str) -> Result<crate::sql::TableConstraints> {
        if let Some(resolution) = self.storage.session_branch_table(table_name)? {
            let mut constraints = match resolution.exists() {
                Some(true) => resolution
                    .definition()
                    .map(|definition| definition.constraints.clone())
                    .unwrap_or_default(),
                Some(false) => return Ok(crate::sql::TableConstraints::default()),
                None => self.main_table_constraints(table_name)?,
            };
            if self.storage.has_partitions() {
                if let Some(parent) = super::partition_catalog::parent_of(self.storage, table_name)? {
                    if !constraints
                        .check_constraints
                        .iter()
                        .any(|c| c.name == crate::sql::partition::BOUND_CONSTRAINT_NAME)
                    {
                        if let Some(pt) = super::partition_catalog::partitioned_table(self.storage, &parent)? {
                            let key_columns =
                                super::partition_catalog::ancestor_key_columns(self.storage, &parent, &pt.key)?;
                            let expr_json = serde_json::to_string(&crate::sql::partition::bound_check_expr(
                                table_name,
                                &key_columns,
                            ))
                            .unwrap_or_default();
                            constraints.add_check(crate::sql::CheckConstraint::new(
                                crate::sql::partition::BOUND_CONSTRAINT_NAME.to_string(),
                                table_name.to_string(),
                                expr_json,
                            ));
                        }
                    }
                } else {
                    constraints
                        .check_constraints
                        .retain(|c| c.name != crate::sql::partition::BOUND_CONSTRAINT_NAME);
                }
            }
            return Ok(constraints);
        }
        self.main_table_constraints(table_name)
    }

    /// MAIN's constraint record of `table_name`, whatever branch the running
    /// statement is on.
    pub(crate) fn main_table_constraints(&self, table_name: &str) -> Result<crate::sql::TableConstraints> {
        if let Some(constraints) = self.storage.get_cached_table_constraints(table_name) {
            return Ok(constraints);
        }

        // R5 decision 11: the generation before the durable read.
        let generation = self.storage.schema_generation();
        let key = Self::table_constraints_key(table_name);
        let constraints = match self.storage.get(&key)? {
            Some(data) => bincode::deserialize(&data)
                .map_err(|e| Error::storage(format!("Failed to deserialize table constraints: {}", e)))?,
            None => crate::sql::TableConstraints::default(),
        };
        self.storage
            .cache_table_constraints_if_current(table_name, constraints.clone(), generation);
        Ok(constraints)
    }

    /// Add a foreign key constraint to a table
    ///
    /// Spec R5.3: the constraint record and its logical-WAL entry are ONE write
    /// group; the FK lookup index is built after it ([`Self::stage_add_foreign_key`]).
    pub fn add_foreign_key(&self, fk: crate::sql::ForeignKeyConstraint) -> Result<()> {
        let mut ddl = super::DdlBatch::new(self.storage);
        self.stage_add_foreign_key(fk, &mut ddl)?;
        ddl.commit()?.wait_replicated();
        Ok(())
    }

    /// Spec R5.3: [`Self::add_foreign_key`], staged into the statement's `ddl`
    /// batch. The FK's ART lookup index (derived state: enforcement probes the
    /// parent's key index, never this one) is registered and backfilled in the
    /// publication after the write, hidden until its backfill is done, so no reader
    /// takes it while it is empty.
    pub(crate) fn stage_add_foreign_key<'d>(
        &self,
        fk: crate::sql::ForeignKeyConstraint,
        ddl: &mut super::DdlBatch<'d>,
    ) -> Result<()>
    where
        'a: 'd,
    {
        let owners = self.main_constraint_result_owners(vec![fk.table_name.clone(), fk.references_table.clone()])?;
        ddl.hold_until_published(self.main_constraint_owner_guard(owners)?);
        let mut constraints = self.load_table_constraints(&fk.table_name)?;
        constraints.add_foreign_key(fk.clone());
        self.stage_table_constraints(&fk.table_name, &constraints, ddl)?;
        ddl.on_commit_engine(move |s| Catalog::new(s).register_foreign_key_index(&fk));
        Ok(())
    }

    /// The FK lookup index of `fk`, registered and backfilled from the rows already
    /// in the table. An FK added after the data is loaded (the common
    /// bulk-migration order) would otherwise leave an empty index, and equality
    /// lookups / FK-column joins that the planner answers from it silently return
    /// zero matches. CREATE INDEX backfills the same way. Best effort, as before:
    /// the constraint is enforced through the parent's key index whatever happens
    /// here.
    pub(crate) fn register_foreign_key_index(&self, fk: &crate::sql::ForeignKeyConstraint) {
        let art_manager = self.storage.art_indexes();
        match art_manager.create_fk_index_hidden(
            &fk.table_name,
            &fk.columns,
            &fk.references_table,
            &fk.references_columns,
            Some(&fk.name),
        ) {
            Ok(index_name) => {
                match self.get_table_schema(&fk.table_name) {
                    Ok(schema) => match self.storage.scan_table_with_schema(&fk.table_name, &schema) {
                        Ok(tuples) => {
                            if !tuples.is_empty() {
                                if let Err(e) = art_manager.backfill_fk_index(&index_name, &schema, &tuples) {
                                    tracing::warn!(
                                        "Failed to backfill FK ART index '{}' on '{}': {}",
                                        index_name,
                                        fk.table_name,
                                        e
                                    );
                                }
                            }
                        }
                        Err(e) => tracing::warn!(
                            "Failed to scan '{}' to backfill FK index '{}': {}",
                            fk.table_name,
                            index_name,
                            e
                        ),
                    },
                    Err(e) => tracing::warn!(
                        "Failed to load schema of '{}' to backfill FK index '{}': {}",
                        fk.table_name,
                        index_name,
                        e
                    ),
                }
                tracing::debug!(
                    "Created FK ART index for constraint '{}' on table '{}'",
                    fk.name,
                    fk.table_name
                );
                art_manager.reveal_index(&index_name);
            }
            Err(e) => {
                tracing::warn!("Failed to create FK ART index for constraint '{}': {}", fk.name, e);
            }
        }
    }

    /// Get all foreign key constraints referencing a specific table
    ///
    /// sprinter 6bc4a4040eb7 (phase B3): on a branch whose chain holds table
    /// entries, the children are main's tables the chain does not redefine or
    /// drop, plus the tables the chain defines — computed, never cached (the
    /// reverse-FK cache is keyed by the referenced name alone and describes
    /// main).
    pub fn get_referencing_fks(&self, referenced_table: &str) -> Result<Vec<crate::sql::ForeignKeyConstraint>> {
        if let Some(chain) = self.storage.session_branch_chain() {
            // sprinter 6bc4a4040eb7 (B3 fix pass): asked once per deleted or
            // updated row, and answering it decodes every level's records and
            // every constraint blob: cached per (branch, table), validated by
            // the schema generation every branch-catalog write bumps (read
            // BEFORE the answer is computed), and emptied with main's cache.
            let branch = chain.last().copied().unwrap_or(0);
            let generation = self.storage.schema_generation();
            if let Some(cached) = self
                .storage
                .cached_branch_referencing_fks(branch, referenced_table, generation)
            {
                #[cfg(test)]
                BRANCH_FK_CACHE_HITS.with(|hits| hits.set(hits.get() + 1));
                return Ok(cached);
            }
            let entries = self.storage.branch_tables_in_chain(&chain)?;
            let result = if entries.is_empty() {
                self.main_referencing_fks(referenced_table)?
            } else {
                let mut result = Vec::new();
                for (table_name, value) in self.storage.meta_blobs_with_prefix("table_constraints:")? {
                    if entries.contains_key(&table_name) {
                        continue;
                    }
                    let constraints: crate::sql::TableConstraints = bincode::deserialize(&value).map_err(|e| {
                        Error::storage(format!("Failed to deserialize constraints for '{}': {}", table_name, e))
                    })?;
                    result.extend(
                        constraints
                            .foreign_keys
                            .into_iter()
                            .filter(|fk| fk.references_table == referenced_table),
                    );
                }
                for entry in entries.values() {
                    if let Some(definition) = entry.definition() {
                        result.extend(
                            definition
                                .constraints
                                .foreign_keys
                                .iter()
                                .filter(|fk| fk.references_table == referenced_table)
                                .cloned(),
                        );
                    }
                }
                result
            };
            self.storage
                .cache_branch_referencing_fks(branch, referenced_table, generation, result.clone());
            return Ok(result);
        }
        self.main_referencing_fks(referenced_table)
    }

    /// Refuse a foreign key to a partition whose table moves its rows to other partitions
    /// by itself (`PARTITION BY VECTOR`, `PARTITION BY REFERENCE`): the key would lose them.
    pub(crate) fn refuse_fk_to_moving_rows(&self, referenced: &str) -> Result<()> {
        let mut at = referenced.to_string();
        while let Some(parent) = super::partition_catalog::parent_of(self.storage, &at)? {
            if super::partition_catalog::partitioned_table(self.storage, &parent)?
                .is_some_and(|table| table.makes_its_partitions())
            {
                let bare = |name: &str| name.rsplit('.').next().unwrap_or(name).to_string();
                return Err(crate::sql::partition::unsupported(format!(
                    "a foreign key to partition \"{}\", whose rows move to other partitions of \"{}\" (reference that \
                     table)",
                    bare(referenced),
                    bare(&parent)
                )));
            }
            at = parent;
        }
        Ok(())
    }

    /// Foreign keys referencing `table` OR any partitioned ancestor above it
    /// (PG 12+ inbound FKs declared against a partitioned parent).
    /// Zero extra allocations/lookups for ordinary non-partitioned tables.
    pub fn get_referencing_fks_with_ancestors(&self, table: &str) -> Result<Vec<crate::sql::ForeignKeyConstraint>> {
        let mut fks = self.get_referencing_fks(table)?;
        let Some(mut parent) = super::partition_catalog::parent_of(self.storage, table)? else {
            return Ok(fks);
        };
        for _ in 0..64 {
            for fk in self.get_referencing_fks(&parent)? {
                if !fks
                    .iter()
                    .any(|existing| existing.table_name == fk.table_name && existing.name == fk.name)
                {
                    fks.push(fk);
                }
            }
            match super::partition_catalog::parent_of(self.storage, &parent)? {
                Some(next) => parent = next,
                None => break,
            }
        }
        Ok(fks)
    }

    /// Main's foreign keys that reference `referenced_table`.
    fn main_referencing_fks(&self, referenced_table: &str) -> Result<Vec<crate::sql::ForeignKeyConstraint>> {
        if let Some(cached) = self.storage.get_cached_referencing_fks(referenced_table) {
            return Ok(cached);
        }

        // R5 decision 11: the generation before the durable read.
        let generation = self.storage.schema_generation();
        let mut result = Vec::new();

        // Read through `meta_blobs_with_prefix`, which fetches each value with
        // `StorageEngine::get` — the one place a stored value is decoded. This
        // keyspace is written by `save_table_constraints` through
        // `self.storage.put`, which seals whatever key it is handed, so a raw
        // iterator over the VALUES here reads ciphertext on an encrypted data
        // directory and this lookup runs on every reverse-FK check, i.e. every
        // DELETE. That read discipline (engine.rs) also replaces the old manual
        // prefix seek: it does the `total_order_seek` this keyspace needs,
        // instead of the `IteratorMode::Start` walk over every `data:` row key
        // that made the lookup O(table rows).
        for (table_name, value) in self.storage.meta_blobs_with_prefix("table_constraints:")? {
            let constraints: crate::sql::TableConstraints = bincode::deserialize(&value).map_err(|e| {
                Error::storage(format!("Failed to deserialize constraints for '{}': {}", table_name, e))
            })?;

            for fk in constraints.foreign_keys {
                if fk.references_table == referenced_table {
                    result.push(fk);
                }
            }
        }

        self.storage
            .cache_referencing_fks_if_current(referenced_table, result.clone(), generation);
        Ok(result)
    }

    /// Delete all constraints for a table (called when table is dropped)
    pub fn delete_table_constraints(&self, table_name: &str) -> Result<()> {
        let key = Self::table_constraints_key(table_name);
        self.storage.delete(&key)?;
        // R5 decision 11: write, bump, invalidate.
        self.storage.bump_schema_generation();
        self.storage.invalidate_table_constraints_cache(table_name);
        Ok(())
    }

    /// Drop a specific constraint by name
    pub fn drop_constraint(&self, table_name: &str, constraint_name: &str) -> Result<bool> {
        let owners = self.main_constraint_result_owners(vec![table_name.to_string()])?;
        let _ownership = self.main_constraint_owner_guard(owners)?;
        let mut constraints = self.load_table_constraints(table_name)?;
        let initial_fk_len = constraints.foreign_keys.len();
        let initial_unique_len = constraints.unique_constraints.len();
        let initial_check_len = constraints.check_constraints.len();

        // Find FK constraint to drop its ART index
        let fk_to_drop = constraints
            .foreign_keys
            .iter()
            .find(|fk| fk.name.eq_ignore_ascii_case(constraint_name))
            .cloned();

        // Find unique constraint to drop its ART index
        let unique_to_drop = constraints
            .unique_constraints
            .iter()
            .find(|u| u.name.eq_ignore_ascii_case(constraint_name))
            .cloned();

        constraints
            .foreign_keys
            .retain(|fk| !fk.name.eq_ignore_ascii_case(constraint_name));
        constraints
            .check_constraints
            .retain(|c| !c.name.eq_ignore_ascii_case(constraint_name));
        constraints
            .unique_constraints
            .retain(|u| !u.name.eq_ignore_ascii_case(constraint_name));

        let final_len =
            constraints.foreign_keys.len() + constraints.check_constraints.len() + constraints.unique_constraints.len();
        let initial_len = initial_fk_len + initial_check_len + initial_unique_len;

        if initial_len != final_len {
            self.save_table_constraints(table_name, &constraints)?;

            // Drop associated ART indexes
            let art_manager = self.storage.art_indexes();

            // Drop FK ART index if constraint was a foreign key
            if let Some(fk) = fk_to_drop {
                for fk_index_name in art_manager.fk_indexes_for_constraint(table_name, &fk.name) {
                    if let Err(e) = art_manager.drop_index(&fk_index_name) {
                        tracing::warn!("Failed to drop FK ART index '{}': {}", fk_index_name, e);
                    }
                }
            }

            // Drop the UNIQUE ART index through the same helper the SQL
            // `ALTER TABLE ... DROP CONSTRAINT` executor uses, so the two agree
            // about which index names back a unique constraint.
            if let Some(unique) = unique_to_drop {
                self.drop_unique_constraint_indexes(table_name, std::slice::from_ref(&unique));
            }

            Ok(true)
        } else {
            Ok(false)
        }
    }
}

/// Implement TriggerPersistence trait for Catalog
impl TriggerPersistence for Catalog<'_> {
    fn save_trigger(&self, definition: &TriggerDefinition) -> Result<()> {
        self.save_trigger(definition)
    }

    fn load_trigger(&self, table_name: &str, trigger_name: &str) -> Result<Option<TriggerDefinition>> {
        self.load_trigger(table_name, trigger_name)
    }

    fn delete_trigger(&self, table_name: &str, trigger_name: &str) -> Result<()> {
        self.delete_trigger(table_name, trigger_name)
    }

    fn load_all_triggers(&self) -> Result<Vec<TriggerDefinition>> {
        self.load_all_triggers()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::{Column, Config, DataType};

    #[cfg(all(feature = "vector-search", not(feature = "vector-persist")))]
    #[test]
    fn persistent_definition_without_feature_fences_only_its_table_without_downgrade() {
        use crate::EmbeddedDatabase;

        let root = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.storage.path = Some(root.path().to_path_buf());
        cfg.storage.memory_only = false;
        cfg.storage.flush_on_close = false;
        cfg.storage.wal_checkpoint_on_close = false;
        cfg.storage.version_gc_interval_secs = Some(0);
        let seed = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        seed.storage.set_index_snapshots_on_close(false);
        seed.storage.set_row_counter_flush_on_close(false);
        for sql in [
            "CREATE TABLE needs_feature (id INT PRIMARY KEY, v VECTOR(2))",
            "CREATE TABLE unaffected (id INT PRIMARY KEY, v VECTOR(2))",
            "INSERT INTO needs_feature VALUES (1,'[1,0]')",
            "INSERT INTO unaffected VALUES (7,'[0,1]')",
            "CREATE INDEX a_recorded_persistent ON needs_feature USING hnsw(v)",
            "CREATE INDEX z_same_table ON needs_feature USING hnsw(v)",
            "CREATE INDEX b_unaffected ON unaffected USING hnsw(v)",
        ] {
            seed.execute(sql).unwrap();
        }
        // Complete ordinary healthy startup before changing the recorded family.
        // Counter-floor housekeeping is not an unsupported-backend repair write.
        drop(seed);
        let seed = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        seed.storage.set_index_snapshots_on_close(false);
        seed.storage.set_row_counter_flush_on_close(false);
        assert_eq!(
            seed.query("SELECT id FROM needs_feature", &[])
                .unwrap()
                .first()
                .expect("needs_feature must contain its seeded row")
                .values,
            vec![Value::Int4(1)]
        );
        assert_eq!(
            seed.query("SELECT id FROM unaffected", &[])
                .unwrap()
                .first()
                .expect("unaffected must contain its seeded row")
                .values,
            vec![Value::Int4(7)]
        );
        assert!(seed.storage.vector_indexes().index_exists("a_recorded_persistent"));
        assert!(seed.storage.vector_indexes().index_exists("b_unaffected"));
        {
            let catalog = seed.storage.catalog();
            let mut recorded = catalog.get_index_definition("a_recorded_persistent").unwrap().unwrap();
            // This build cannot create or validate a real persistent graph.
            // Plant only its recorded family through the actual catalog writer
            // to exercise unsupported-definition admission on the next open.
            recorded.index_type = Some("persistent_hnsw".into());
            catalog
                .save_index_definition("a_recorded_persistent", &recorded)
                .unwrap();
        }
        drop(seed);

        let image = |engine: &StorageEngine| {
            let mut options = rocksdb::ReadOptions::default();
            options.set_total_order_seek(true);
            engine
                .db()
                .iterator_opt(rocksdb::IteratorMode::Start, options)
                .map(|entry| {
                    let (key, value) = entry.unwrap();
                    (key.to_vec(), value.to_vec())
                })
                .collect::<Vec<_>>()
        };
        for readonly in [true, false] {
            let engine = if readonly {
                StorageEngine::open_read_only(root.path(), &cfg).unwrap()
            } else {
                StorageEngine::open(root.path(), &cfg).unwrap()
            };
            let before = image(&engine);
            let sequence = engine.db().latest_sequence_number();
            engine.catalog().rebuild_all_indexes().unwrap();
            assert_eq!(
                image(&engine),
                before,
                "unsupported family handling performs no repair writes"
            );
            assert_eq!(engine.db().latest_sequence_number(), sequence);
            assert_eq!(engine.write_gate().refusals(), 0, "no attempted closed-gate repair");
            let manager = engine.vector_indexes();
            assert!(!manager.index_exists("a_recorded_persistent"), "no Standard fallback");
            assert!(manager.get_metadata("a_recorded_persistent").is_err());
            assert!(manager.find_indexes("needs_feature", "v").is_empty());
            assert!(
                !manager.index_exists("z_same_table"),
                "later graph cannot resurrect the fenced table"
            );
            assert!(manager.degraded_indexes().iter().any(|(name, reason)| {
                name == "a_recorded_persistent" && reason.contains("requires the vector-persist feature")
            }));
            let error = engine.check_table_readable("needs_feature").unwrap_err();
            assert!(error.to_string().contains("unavailable"), "{error}");
            assert!(engine.write_gate().check_table_available("needs_feature").is_err());
            assert!(engine
                .art_indexes()
                .list_indexes()
                .iter()
                .all(|(_, table, _, _)| table != "needs_feature"));
            assert!(manager.index_exists("b_unaffected"));
            assert!(engine.check_table_readable("unaffected").is_ok());
            let schema = engine.catalog().get_table_schema("unaffected").unwrap();
            let rows = engine.scan_table_with_schema("unaffected", &schema).unwrap();
            assert_eq!(rows.len(), 1);
            assert_eq!(rows.first().unwrap().values.first(), Some(&Value::Int4(7)));
        }

        let primary = EmbeddedDatabase::with_config(cfg).unwrap();
        primary.storage.set_index_snapshots_on_close(false);
        primary.storage.set_row_counter_flush_on_close(false);
        assert!(primary
            .storage
            .vector_indexes()
            .degraded_indexes()
            .iter()
            .any(|(name, reason)| {
                name == "a_recorded_persistent" && reason.contains("requires the vector-persist feature")
            }));
        for sql in [
            "SELECT id FROM needs_feature",
            "SELECT id FROM needs_feature ORDER BY v <-> '[1,0]' LIMIT 1",
        ] {
            let error = primary.query(sql, &[]).unwrap_err();
            assert!(
                error.to_string().contains("table 'needs_feature' is unavailable"),
                "{error}"
            );
        }
        let before = image(&primary.storage);
        let sequence = primary.storage.db().latest_sequence_number();
        for params in [false, true] {
            let sql = "INSERT INTO needs_feature VALUES (2,'[0,1]')";
            let error = if params {
                primary.execute_params(sql, &[])
            } else {
                primary.execute(sql)
            }
            .unwrap_err();
            assert!(error.to_string().contains("unavailable"), "{error}");
            assert_eq!(primary.storage.db().latest_sequence_number(), sequence);
            assert_eq!(
                image(&primary.storage),
                before,
                "refused table write changes no native key"
            );
        }
        assert!(primary
            .storage
            .vector_indexes()
            .find_indexes("needs_feature", "v")
            .is_empty());
        assert_eq!(
            primary
                .query("SELECT id FROM unaffected", &[])
                .unwrap()
                .first()
                .expect("unaffected must contain its seeded row")
                .values,
            vec![Value::Int4(7)]
        );
        primary
            .execute_params("INSERT INTO unaffected VALUES (8,'[1,0]')", &[])
            .unwrap();
        let rows = primary.query("SELECT id FROM unaffected ORDER BY id", &[]).unwrap();
        assert_eq!(
            rows.iter().map(|row| row.values.clone()).collect::<Vec<_>>(),
            vec![vec![Value::Int4(7)], vec![Value::Int4(8)]]
        );
        assert!(primary.storage.vector_indexes().index_exists("b_unaffected"));
        eprintln!("persistent-feature-off-receipt raw_modes=2 public_modes=1 refused_write_families=2 healthy_rows=2");
    }

    #[cfg(feature = "vector-persist")]
    #[test]
    fn mismatched_persistent_reopen_fences_only_its_table_without_downgrade_or_repair_writes() {
        use crate::EmbeddedDatabase;
        let root = tempfile::tempdir().unwrap();
        let mut cfg = Config::default();
        cfg.storage.path = Some(root.path().to_path_buf());
        cfg.storage.memory_only = false;
        cfg.storage.flush_on_close = false;
        cfg.storage.wal_checkpoint_on_close = false;
        cfg.storage.version_gc_interval_secs = Some(0);
        let seed = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        seed.storage.set_index_snapshots_on_close(false);
        seed.storage.set_row_counter_flush_on_close(false);
        for sql in [
            "CREATE TABLE bad_rows (id INT PRIMARY KEY, v VECTOR(2))",
            "CREATE TABLE healthy_rows (id INT PRIMARY KEY, v VECTOR(2))",
            "INSERT INTO bad_rows VALUES (1,'[1,0]')",
            "INSERT INTO healthy_rows VALUES (7,'[0,1]')",
            "CREATE INDEX a_persistent_bad ON bad_rows USING hnsw(v) WITH (persistent=true)",
            "CREATE INDEX z_later_same_table ON bad_rows USING hnsw(v)",
            "CREATE INDEX b_healthy ON healthy_rows USING hnsw(v)",
        ] {
            seed.execute(sql).unwrap();
        }
        // Establish normal successful startup housekeeping while all definitions
        // are still healthy. Scan-fallback rebuild may legitimately persist the
        // row-counter floor; that is separate from failed graph reopen handling.
        drop(seed);
        let seed = EmbeddedDatabase::with_config(cfg.clone()).unwrap();
        seed.storage.set_index_snapshots_on_close(false);
        seed.storage.set_row_counter_flush_on_close(false);
        assert_eq!(
            seed.query("SELECT id FROM bad_rows", &[])
                .unwrap()
                .first()
                .expect("bad_rows must contain its seeded row")
                .values,
            vec![Value::Int4(1)]
        );
        assert_eq!(
            seed.query("SELECT id FROM healthy_rows", &[])
                .unwrap()
                .first()
                .expect("healthy_rows must contain its seeded row")
                .values,
            vec![Value::Int4(7)]
        );
        assert!(seed.storage.vector_indexes().index_exists("a_persistent_bad"));
        assert!(seed.storage.vector_indexes().index_exists("b_healthy"));
        let catalog = seed.storage.catalog();
        let mut mismatch = catalog.get_index_definition("a_persistent_bad").unwrap().unwrap();
        mismatch
            .options
            .retain(|option| !matches!(option, crate::sql::logical_plan::IndexOption::DistanceMetric(_)));
        mismatch
            .options
            .push(crate::sql::logical_plan::IndexOption::DistanceMetric("cosine".into()));
        // Actual supported metadata writer plants a catalog/backend disagreement;
        // the persistent backend remains durably L2 with its original rows.
        catalog.save_index_definition("a_persistent_bad", &mismatch).unwrap();
        drop(seed);
        let image = |engine: &StorageEngine| {
            let mut options = rocksdb::ReadOptions::default();
            options.set_total_order_seek(true);
            engine
                .db()
                .iterator_opt(rocksdb::IteratorMode::Start, options)
                .map(|entry| {
                    let (key, value) = entry.unwrap();
                    (key.to_vec(), value.to_vec())
                })
                .collect::<Vec<_>>()
        };
        // Both raw ordinary modes use the same rebuild. Measure its complete
        // error path separately from legitimate open-time housekeeping.
        for readonly in [true, false] {
            let engine = if readonly {
                StorageEngine::open_read_only(root.path(), &cfg).unwrap()
            } else {
                StorageEngine::open(root.path(), &cfg).unwrap()
            };
            let before = image(&engine);
            let sequence = engine.db().latest_sequence_number();
            engine.catalog().rebuild_all_indexes().unwrap();
            assert_eq!(
                image(&engine),
                before,
                "no failure-path graph/marker/metadata repair writes"
            );
            assert_eq!(engine.db().latest_sequence_number(), sequence);
            assert_eq!(engine.write_gate().refusals(), 0, "no attempted read-only repairs");
            let manager = engine.vector_indexes();
            assert!(!manager.index_exists("a_persistent_bad"));
            assert!(
                !manager.index_exists("z_later_same_table"),
                "later definition cannot resurrect a quarantined table graph"
            );
            assert!(manager.index_exists("b_healthy"));
            assert!(manager
                .degraded_indexes()
                .iter()
                .any(|(name, why)| name == "a_persistent_bad" && why.contains("does not match durable graph")));
            assert!(engine.check_table_readable("bad_rows").is_err());
            assert!(engine.write_gate().check_table_available("bad_rows").is_err());
            assert!(engine
                .art_indexes()
                .list_indexes()
                .iter()
                .all(|(_, table, _, _)| table != "bad_rows"));
            assert!(engine.check_table_readable("healthy_rows").is_ok());
            let schema = engine.catalog().get_table_schema("healthy_rows").unwrap();
            assert_eq!(engine.scan_table_with_schema("healthy_rows", &schema).unwrap().len(), 1);
        }
        // The actual public primary opener keeps the healthy table available,
        // exposes the degraded cause, and refuses every read/write of bad_rows.
        let primary = EmbeddedDatabase::with_config(cfg).unwrap();
        primary.storage.set_index_snapshots_on_close(false);
        primary.storage.set_row_counter_flush_on_close(false);
        for sql in [
            "SELECT id FROM bad_rows",
            "SELECT id FROM bad_rows ORDER BY v <-> '[1,0]' LIMIT 1",
        ] {
            let error = primary.query(sql, &[]).unwrap_err();
            assert!(error.to_string().contains("table 'bad_rows' is unavailable"), "{error}");
        }
        let before = primary.storage.db().latest_sequence_number();
        let error = primary.execute("INSERT INTO bad_rows VALUES (2,'[0,1]')").unwrap_err();
        assert!(error.to_string().contains("unavailable"), "{error}");
        assert_eq!(primary.storage.db().latest_sequence_number(), before);
        assert_eq!(
            primary
                .query("SELECT id FROM healthy_rows", &[])
                .unwrap()
                .first()
                .expect("healthy_rows must contain its seeded row")
                .values,
            vec![Value::Int4(7)]
        );
        primary.execute("INSERT INTO healthy_rows VALUES (8,'[1,0]')").unwrap();
        assert_eq!(
            primary
                .query("SELECT id FROM healthy_rows ORDER BY id", &[])
                .unwrap()
                .len(),
            2
        );
        assert!(!primary.storage.vector_indexes().index_exists("a_persistent_bad"));
        assert!(!primary.storage.vector_indexes().index_exists("z_later_same_table"));
    }

    /// Every tag any writer persists into a `meta:index:` record must be
    /// classifiable, and must classify into the family whose manager actually
    /// owns that structure.
    ///
    /// `persistent_hnsw` is the reason this test exists: `handle_drop_index`
    /// shipped its first draft with a hand-written tag list that omitted it, so
    /// `CREATE INDEX … USING hnsw … WITH (persistent = true)` produced an index
    /// that `rebuild_vector_indexes` reopened at every start and NOTHING could
    /// drop — reported as "unsupported persisted index type", i.e. the engine
    /// telling the user their own catalog was corrupt.
    ///
    /// If you add an index type, add its tag to `index_family` and to this
    /// list. The literals below are the exact strings passed to
    /// `persist_index_definition` in `sql/executor/ddl.rs`.
    #[test]
    fn every_persisted_index_tag_is_classified() {
        for (tag, expected) in [
            // Legacy pre-v3.37.2 records carry no tag at all.
            (None, IndexFamily::Art),
            (Some("art"), IndexFamily::Art),
            // Accepted `USING` spellings, normalized to `art` when persisted.
            (Some("btree"), IndexFamily::Art),
            (Some("hash"), IndexFamily::Art),
            (Some("gin"), IndexFamily::DdlOnly),
            (Some("gist"), IndexFamily::DdlOnly),
            // GH#34: an index over an expression is recorded, never built.
            (Some("expression"), IndexFamily::DdlOnly),
            (Some("hnsw"), IndexFamily::Vector),
            (Some("hnsw_pq"), IndexFamily::Vector),
            (Some("persistent_hnsw"), IndexFamily::Vector),
        ] {
            assert_eq!(
                index_family(tag),
                Some(expected),
                "index tag {tag:?} must classify as {expected:?} — an unclassified tag makes \
                 every index of that type UNDROPPABLE"
            );
        }
    }

    /// An unknown tag is `None`, never a guess. `handle_drop_index` turns that
    /// into a named error rather than removing the wrong structure and
    /// reporting a drop that did not happen.
    #[test]
    fn an_unknown_index_tag_is_not_guessed() {
        for tag in ["brin", "spgist", "ivfflat", "", "HNSW"] {
            assert_eq!(
                index_family(Some(tag)),
                None,
                "'{tag}' is not an index type this build implements and must not be classified"
            );
        }
    }

    #[test]
    fn test_create_table() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");
        let catalog = Catalog::new(&storage);

        let schema = Schema::new(vec![
            Column {
                name: "id".to_string(),
                data_type: DataType::Int4,
                nullable: false,
                primary_key: true,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            },
            Column {
                name: "name".to_string(),
                data_type: DataType::Text,
                nullable: true,
                primary_key: false,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            },
        ]);

        catalog
            .create_table("users", schema.clone())
            .expect("Failed to create table");

        // Verify table exists
        assert!(catalog.table_exists("users").expect("Failed to check if table exists"));

        // Verify schema. B31: get_table_schema now stamps the owning table name on
        // every column (so qualified `t.col` resolution works regardless of the
        // on-disk format), so compare structurally and assert the stamp rather than
        // requiring exact equality with the unstamped input.
        let retrieved_schema = catalog.get_table_schema("users").expect("Failed to get table schema");
        assert_eq!(retrieved_schema.columns.len(), schema.columns.len());
        for (got, want) in retrieved_schema.columns.iter().zip(schema.columns.iter()) {
            assert_eq!(got.name, want.name);
            assert_eq!(got.data_type, want.data_type);
            assert_eq!(got.source_table_name.as_deref(), Some("users"));
        }
    }

    #[test]
    fn b31_get_table_schema_stamps_source_table_name() {
        // Regression for B31: tables persisted by older binaries stored columns with
        // `source_table_name = None`, which broke `SELECT t.col` resolution on the
        // extended-query schema-derivation path (`derive_result_schema` ->
        // `LogicalPlan::schema()`). get_table_schema must stamp the owning table name
        // so qualified resolution succeeds regardless of the on-disk format.
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");
        let catalog = Catalog::new(&storage);

        // Old-format schema: every column has source_table_name = None.
        let schema = Schema::new(vec![
            Column {
                name: "id".to_string(),
                data_type: DataType::Text,
                nullable: false,
                primary_key: true,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            },
            Column {
                name: "email".to_string(),
                data_type: DataType::Text,
                nullable: true,
                primary_key: false,
                source_table: None,
                source_table_name: None,
                default_expr: None,
                unique: false,
                storage_mode: crate::ColumnStorageMode::Default,
            },
        ]);
        catalog.create_table("leads", schema).expect("Failed to create table");

        let loaded = catalog.get_table_schema("leads").expect("Failed to get table schema");
        assert!(
            loaded.get_qualified_column_index(Some("leads"), "id").is_some(),
            "qualified resolution of leads.id must succeed after B31 stamping"
        );
        assert!(
            loaded.get_qualified_column_index(Some("leads"), "email").is_some(),
            "qualified resolution of leads.email must succeed after B31 stamping"
        );
        for col in &loaded.columns {
            assert_eq!(col.source_table_name.as_deref(), Some("leads"));
        }
    }

    #[test]
    fn test_next_row_id() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");
        let catalog = Catalog::new(&storage);

        let schema = Schema::new(vec![Column::new("id", DataType::Int4)]);

        catalog.create_table("test", schema).expect("Failed to create table");

        // Get sequential row IDs
        assert_eq!(catalog.next_row_id("test").expect("Failed to get row ID 1"), 1);
        assert_eq!(catalog.next_row_id("test").expect("Failed to get row ID 2"), 2);
        assert_eq!(catalog.next_row_id("test").expect("Failed to get row ID 3"), 3);
    }

    #[test]
    fn test_drop_table() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");
        let catalog = Catalog::new(&storage);

        let schema = Schema::new(vec![Column::new("id", DataType::Int4)]);

        catalog.create_table("temp", schema).expect("Failed to create table");
        assert!(catalog.table_exists("temp").expect("Failed to check if table exists"));

        catalog.drop_table("temp").expect("Failed to drop table");
        assert!(!catalog
            .table_exists("temp")
            .expect("Failed to check if table exists after drop"));
    }

    #[test]
    fn test_drop_table_deletes_data_rows() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("Failed to open in-memory storage");
        let catalog = Catalog::new(&storage);

        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4),
            Column::new("name", DataType::Text),
        ]);

        // Create table and insert some data
        catalog.create_table("users", schema).expect("Failed to create table");

        // Insert test data rows using the storage engine
        use crate::Value;
        let tuple1 = crate::Tuple::new(vec![Value::Int4(1), Value::String("Alice".to_string())]);
        let tuple2 = crate::Tuple::new(vec![Value::Int4(2), Value::String("Bob".to_string())]);

        storage.insert_tuple("users", tuple1).expect("Failed to insert tuple 1");
        storage.insert_tuple("users", tuple2).expect("Failed to insert tuple 2");

        // Verify data exists before drop
        let data_before = storage.scan_table("users").expect("Failed to scan table before drop");
        assert_eq!(data_before.len(), 2, "Should have 2 rows before drop");

        // Drop the table
        catalog.drop_table("users").expect("Failed to drop table");

        // Verify metadata is gone
        assert!(!catalog.table_exists("users").expect("Failed to check if table exists"));

        // Verify data rows are actually deleted by checking the raw database,
        // through a total-order seek: an absence probe that a prefix-mode walk
        // could cut short would pass by seeing nothing (spec P1.1b).
        let data_prefix = b"data:users:";
        let mut read = rocksdb::ReadOptions::default();
        read.set_total_order_seek(true);
        let iter = storage.db.iterator_opt(
            rocksdb::IteratorMode::From(data_prefix, rocksdb::Direction::Forward),
            read,
        );
        let mut orphaned_keys = Vec::new();

        for item in iter {
            let (key, _) = item.expect("Iterator error");
            if !key.starts_with(data_prefix) {
                break;
            }
            orphaned_keys.push(String::from_utf8_lossy(&key).to_string());
        }

        assert_eq!(
            orphaned_keys.len(),
            0,
            "Should have no orphaned data rows, found: {:?}",
            orphaned_keys
        );
    }

    /// Sprinter 746342a0bfbb (review of R4, item 3): stored construction
    /// parameters an older binary accepted are clamped into what an HNSW index
    /// can be built with — the parameter resolution both the open-time rebuild
    /// and a physical standby's strict hydration (`build_physical_vector_index`)
    /// use, so neither refuses such an index.
    #[test]
    fn stored_out_of_range_hnsw_params_are_clamped_not_refused() {
        use crate::sql::logical_plan::IndexOption;
        let config = Config::in_memory();
        let defaults = (config.vector.hnsw_m, config.vector.hnsw_ef_construction);
        for (options, expected) in [
            (vec![], defaults),
            (vec![IndexOption::HnswM(0), IndexOption::EfConstruction(0)], (2, 1)),
            (vec![IndexOption::HnswM(1)], (2, defaults.1)),
            (vec![IndexOption::HnswM(256)], (255, defaults.1)),
            (
                vec![IndexOption::HnswM(9000), IndexOption::EfConstruction(64)],
                (255, 64),
            ),
            (vec![IndexOption::HnswM(8), IndexOption::EfConstruction(64)], (8, 64)),
        ] {
            assert_eq!(
                hnsw_construction_params("legacy_idx", &options, &config),
                expected,
                "{options:?}"
            );
        }
    }

    #[test]
    fn list_index_definitions_is_resilient_to_bad_records() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("open in-memory");
        let catalog = Catalog::new(&storage);

        // A valid definition written through the normal (tagged) path.
        let good = PersistedIndexDefinition {
            table_name: "t".to_string(),
            column_name: "c".to_string(),
            index_type: Some("art".to_string()),
            options: Vec::new(),
        };
        catalog.save_index_definition("good_idx", &good).expect("save good");

        // A legacy untagged record (raw bincode, the pre-tag on-disk format)
        // must still load for back-compat across the upgrade boundary.
        let legacy = PersistedIndexDefinition {
            table_name: "t2".to_string(),
            column_name: "c2".to_string(),
            index_type: None,
            options: Vec::new(),
        };
        storage
            .put(
                &b"meta:index:legacy_idx".to_vec(),
                &bincode::serialize(&legacy).unwrap(),
            )
            .expect("put legacy");

        // A corrupt record — the kind a torn write or a future format change
        // could leave behind. It must be SKIPPED, not abort the whole listing
        // (the failure mode that silently un-indexed the database on upgrade).
        storage
            .put(&b"meta:index:corrupt_idx".to_vec(), &[0xde, 0xad, 0xbe, 0xef, 0x01])
            .expect("put corrupt");

        let defs = catalog.list_index_definitions().expect("list must not error");
        let names: Vec<&str> = defs.iter().map(|(n, _)| n.as_str()).collect();
        assert!(names.contains(&"good_idx"), "tagged index dropped: {names:?}");
        assert!(names.contains(&"legacy_idx"), "legacy index dropped: {names:?}");
        assert!(
            !names.contains(&"corrupt_idx"),
            "corrupt record should be skipped, not surfaced: {names:?}"
        );
    }

    /// #90, at the catalog layer: `drop_table` deletes the dropped table's
    /// `meta:index:` records and NOTHING else's. The `table_name` filter is the
    /// whole safety property — an over-broad match would silently un-index a
    /// surviving table.
    #[test]
    fn drop_table_removes_only_its_own_index_definitions() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("open in-memory");
        let catalog = Catalog::new(&storage);

        let schema = || {
            Schema::new(vec![
                Column::new("id", DataType::Int4),
                Column::new("c", DataType::Text),
            ])
        };
        catalog.create_table("gone", schema()).expect("create gone");
        catalog.create_table("keep", schema()).expect("create keep");
        // A table whose name is a PREFIX-adjacent neighbour: the filter is `==`,
        // not `starts_with`, and this pins that.
        catalog.create_table("gone2", schema()).expect("create gone2");

        for (index, table) in [("gone_idx", "gone"), ("keep_idx", "keep"), ("gone2_idx", "gone2")] {
            catalog
                .save_index_definition(
                    index,
                    &PersistedIndexDefinition {
                        table_name: table.to_string(),
                        column_name: "c".to_string(),
                        index_type: Some("art".to_string()),
                        options: Vec::new(),
                    },
                )
                .expect("save definition");
        }

        catalog.drop_table("gone").expect("drop table");

        let defs = catalog.list_index_definitions().expect("list");
        let names: Vec<&str> = defs.iter().map(|(n, _)| n.as_str()).collect();
        assert!(
            !names.contains(&"gone_idx"),
            "the dropped table's index definition survived: {names:?}"
        );
        assert!(
            names.contains(&"keep_idx"),
            "DROP TABLE deleted an unrelated table's index definition: {names:?}"
        );
        assert!(
            names.contains(&"gone2_idx"),
            "DROP TABLE matched a table name by prefix instead of equality: {names:?}"
        );
    }

    /// An UNDECODABLE `meta:index:` record carries no `table_name`, so there is no
    /// way to tell whether it belonged to the dropped table. It is deliberately
    /// LEFT ALONE — deleting it would be a guess that can destroy a surviving
    /// table's index — and it must not make the drop fail. It stays removable by
    /// name through `DROP INDEX`, whose undecodable arm handles exactly this.
    #[test]
    fn drop_table_leaves_an_undecodable_index_record_alone_and_still_succeeds() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("open in-memory");
        let catalog = Catalog::new(&storage);

        catalog
            .create_table("gone", Schema::new(vec![Column::new("id", DataType::Int4)]))
            .expect("create table");
        storage
            .put(&b"meta:index:corrupt_idx".to_vec(), &[0xde, 0xad, 0xbe, 0xef, 0x01])
            .expect("put corrupt record");

        catalog
            .drop_table("gone")
            .expect("an undecodable index record must not fail the drop");

        assert!(
            storage
                .get(&b"meta:index:corrupt_idx".to_vec())
                .expect("read back")
                .is_some(),
            "an undecodable record was deleted on a guess about which table owned it"
        );
    }

    /// The common case: a table with no user-created indexes drops exactly as it
    /// did before, and the new scan reports zero.
    #[test]
    fn drop_table_with_no_index_definitions_is_a_no_op_scan() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("open in-memory");
        let catalog = Catalog::new(&storage);

        catalog
            .create_table("plain", Schema::new(vec![Column::new("id", DataType::Int4)]))
            .expect("create table");
        assert!(
            catalog.table_index_definitions("plain").expect("scan").is_empty(),
            "a table with no indexes reported a teardown"
        );
        catalog.drop_table("plain").expect("drop table");
        assert!(!catalog.table_exists("plain").expect("exists"));
    }

    /// #85, at the catalog layer: `rename_table` carries the `trigger:{t}:*`
    /// definitions and the `trigger_rowmut:{t}:*` recipes to the new name, and
    /// rewrites the definition's own `table_name` field — the open-time loader
    /// registers by that field, not by the key.
    #[test]
    fn rename_table_moves_trigger_records_to_the_new_name() {
        use crate::sql::logical_plan::{TriggerEvent, TriggerFor, TriggerTiming};
        use crate::sql::triggers::TriggerRowMutation;

        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("open in-memory");
        let catalog = Catalog::new(&storage);

        catalog
            .create_table("ren_a", Schema::new(vec![Column::new("id", DataType::Int4)]))
            .expect("create ren_a");
        catalog
            .create_table("other", Schema::new(vec![Column::new("id", DataType::Int4)]))
            .expect("create other");

        let definition = |name: &str, table: &str| {
            TriggerDefinition::new(
                name.to_string(),
                table.to_string(),
                TriggerTiming::Before,
                vec![TriggerEvent::Insert],
                TriggerFor::Row,
                None,
                Vec::new(),
                Vec::new(),
            )
        };
        catalog.save_trigger(&definition("trg", "ren_a")).expect("save trigger");
        catalog
            .save_trigger(&definition("other_trg", "other"))
            .expect("save other trigger");

        catalog
            .save_trigger_row_mutation(
                "ren_a",
                "trg",
                &TriggerRowMutation {
                    events: vec![TriggerEvent::Insert],
                    assignments: Vec::new(),
                    returns_null: true,
                },
            )
            .expect("save recipe");

        catalog.rename_table("ren_a", "ren_b").expect("rename");

        let mut tables: Vec<String> = catalog
            .load_all_triggers()
            .expect("load triggers")
            .into_iter()
            .map(|t| t.table_name)
            .collect();
        tables.sort();
        assert_eq!(
            tables,
            vec!["other".to_string(), "ren_b".to_string()],
            "the trigger definition did not follow the rename (or an unrelated one moved)"
        );

        let recipes: Vec<String> = catalog
            .load_all_trigger_row_mutations()
            .expect("load recipes")
            .into_iter()
            .map(|(table, _trigger, _recipe)| table)
            .collect();
        assert_eq!(
            recipes,
            vec!["ren_b".to_string()],
            "the rewrite recipe did not follow the rename"
        );

        // The old keys are gone, not merely shadowed.
        assert!(
            storage
                .get(&b"trigger:ren_a:trg".to_vec())
                .expect("read back")
                .is_none(),
            "the trigger definition was copied but the old record was left behind"
        );
        assert!(
            storage
                .get(&b"trigger_rowmut:ren_a:trg".to_vec())
                .expect("read back")
                .is_none(),
            "the rewrite recipe was copied but the old record was left behind"
        );
    }

    #[test]
    fn trigger_loaders_handle_colons_in_trigger_and_table_names() {
        use crate::sql::logical_plan::{TriggerEvent, TriggerFor, TriggerTiming};
        use crate::sql::trigger_exec::TriggerExecInfo;
        use crate::sql::triggers::{TriggerDefinition, TriggerRowMutation};

        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("open in-memory");
        let catalog = Catalog::new(&storage);

        catalog
            .create_table("tbl", Schema::new(vec![Column::new("id", DataType::Int4)]))
            .expect("create tbl");
        catalog
            .create_table("s.t", Schema::new(vec![Column::new("id", DataType::Int4)]))
            .expect("create s.t");

        let mk_def = |table: &str, name: &str| {
            TriggerDefinition::new(
                name.to_string(),
                table.to_string(),
                TriggerTiming::Before,
                vec![TriggerEvent::Insert],
                TriggerFor::Row,
                None,
                Vec::new(),
                Vec::new(),
            )
        };
        catalog.save_trigger(&mk_def("tbl", "a:b")).expect("save tbl a:b");
        catalog.save_trigger(&mk_def("s.t", "x:y:z")).expect("save s.t x:y:z");

        catalog
            .save_trigger_row_mutation(
                "tbl",
                "a:b",
                &TriggerRowMutation {
                    events: vec![TriggerEvent::Insert],
                    assignments: Vec::new(),
                    returns_null: true,
                },
            )
            .expect("save rowmut");

        let mut ddl = super::super::DdlBatch::new(&storage);
        Catalog::stage_trigger_exec(
            "s.t",
            "x:y:z",
            &TriggerExecInfo {
                function: Some("fn_c".to_string()),
                args: Vec::new(),
                inline: None,
                when_source: None,
            },
            &mut ddl,
        )
        .expect("stage exec");
        let _ = ddl.commit().expect("commit exec");

        let rowmuts = catalog.load_all_trigger_row_mutations().expect("load rowmuts");
        assert_eq!(rowmuts.len(), 1);
        assert_eq!((rowmuts[0].0.as_str(), rowmuts[0].1.as_str()), ("tbl", "a:b"));

        let strict_rowmuts = catalog
            .load_all_trigger_row_mutations_strict()
            .expect("load strict rowmuts");
        assert_eq!(strict_rowmuts.len(), 1);
        assert_eq!(
            (strict_rowmuts[0].0.as_str(), strict_rowmuts[0].1.as_str()),
            ("tbl", "a:b")
        );

        let execs = catalog.load_all_trigger_exec().expect("load execs");
        assert_eq!(execs.len(), 1);
        assert_eq!((execs[0].0.as_str(), execs[0].1.as_str()), ("s.t", "x:y:z"));
    }
}
