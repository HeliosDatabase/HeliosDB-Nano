//! System Views Registry
//!
//! Provides schemas and execution for Phase 3 system views:
//! - pg_database_branches() - List all database branches
//! - pg_mv_staleness() - Materialized view staleness info
//! - pg_mv_cpu_usage() - MV refresh CPU usage
//! - pg_vector_index_stats() - Vector index statistics
//! - pg_current_scn() - Current System Change Number
//! - pg_compare_branches() - Compare two branches

#[cfg(test)]
#[path = "../../catalog_columns_scope_tests.rs"]
mod catalog_columns_scope_tests;

#[path = "comment_views.rs"]
pub(crate) mod comment_views;

use crate::sql::dict::oid::{DictOids, OidClass, OidScope};
use crate::sql::dict::DictContext;
use crate::storage::internal_relations::{is_internal_relation, materialized_view_of, InternalKind};
use crate::storage::{art_index::ArtIndexType, StorageEngine};
use crate::{Column, ColumnStorageMode, DataType, Error, Result, Schema, Tuple, Value};
use std::collections::{HashMap, HashSet};

#[cfg(test)]
struct ColumnsSchemaHook {
    table: &'static str,
    call: Box<dyn FnOnce() -> Result<()>>,
}

#[cfg(test)]
thread_local! {
    static NEXT_COLUMNS_SCHEMA: std::cell::RefCell<Option<ColumnsSchemaHook>> = const {
        std::cell::RefCell::new(None)
    };
}

#[cfg(test)]
fn next_after_columns_schema(table: &'static str, call: impl FnOnce() -> Result<()> + 'static) -> Result<()> {
    NEXT_COLUMNS_SCHEMA.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.is_some() {
            return Err(Error::internal("a columns-schema test hook is already armed"));
        }
        *slot = Some(ColumnsSchemaHook {
            table,
            call: Box::new(call),
        });
        Ok(())
    })
}

#[cfg(test)]
fn after_columns_schema(table: &str) -> Result<()> {
    let next = NEXT_COLUMNS_SCHEMA.with(|slot| {
        let mut slot = slot.borrow_mut();
        if slot.as_ref().is_some_and(|hook| hook.table == table) {
            slot.take()
        } else {
            None
        }
    });
    if let Some(hook) = next {
        (hook.call)()?;
    }
    Ok(())
}

/// System view registry
pub struct SystemViewRegistry {
    views: HashMap<String, SystemViewSchema>,
}

/// System view schema definition
pub struct SystemViewSchema {
    pub name: String,
    pub schema: Schema,
    pub description: String,
}

/// A unix-seconds instant as a TIMESTAMP value (NULL when absent or out of
/// range).
fn unix_timestamp(secs: Option<i64>) -> Value {
    use chrono::{TimeZone, Utc};
    secs.and_then(|secs| Utc.timestamp_opt(secs, 0).single())
        .map_or(Value::Null, Value::Timestamp)
}

/// A plain column of a status view: no key, no default, no storage mode.
fn status_column(name: &str, data_type: DataType, nullable: bool) -> Column {
    Column {
        name: name.to_string(),
        data_type,
        nullable,
        primary_key: false,
        source_table: None,
        source_table_name: None,
        default_expr: None,
        unique: false,
        storage_mode: ColumnStorageMode::Default,
    }
}

impl SystemViewRegistry {
    /// Create a new system view registry with Phase 3 views
    pub fn new() -> Self {
        let mut registry = Self { views: HashMap::new() };

        registry.register_phase3_views();
        registry
    }

    /// Borrow the process-global registry, built exactly once.
    ///
    /// The Phase-3 system-view set is static — `register_phase3_views` consumes
    /// no runtime/storage state, it only allocates string/enum literals — so a
    /// fresh `new()` produces a byte-identical 49-view, hundreds-of-`Column`
    /// HashMap every time. Table resolution (`Planner::table_factor_to_plan`
    /// and the executor scan twins) rebuilt it per query just to answer one
    /// `is_system_view()` membership test, which the profile showed hotter than
    /// the actual index lookup. Sharing one immutable `&'static` removes that
    /// per-query rebuild at no behavioral cost (only `&self` accessors are used
    /// after construction).
    pub fn shared() -> &'static Self {
        static SHARED: std::sync::LazyLock<SystemViewRegistry> = std::sync::LazyLock::new(SystemViewRegistry::new);
        &SHARED
    }

    /// Register all Phase 3 system views
    fn register_phase3_views(&mut self) {
        // pg_database_branches()
        self.register_view(SystemViewSchema {
            name: "pg_database_branches".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "branch_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "branch_id".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "parent_id".to_string(),
                        data_type: DataType::Int8,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "created_at".to_string(),
                        data_type: DataType::Timestamp,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "fork_point_lsn".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "size_mb".to_string(),
                        data_type: DataType::Int8,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "status".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "expires_at".to_string(),
                        data_type: DataType::Timestamp,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "label".to_string(),
                        data_type: DataType::Text,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Lists all database branches with metadata".to_string(),
        });

        // pg_mv_staleness()
        self.register_view(SystemViewSchema {
            name: "pg_mv_staleness".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "view_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "base_tables".to_string(),
                        data_type: DataType::Text, // JSON array
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "last_update".to_string(),
                        data_type: DataType::Timestamp,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "pending_changes".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "staleness_sec".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "status".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows staleness info for all materialized views".to_string(),
        });

        // pg_vector_index_stats()
        self.register_view(SystemViewSchema {
            name: "pg_vector_index_stats".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "index_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "num_vectors".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "dimensions".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "quantization".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "memory_bytes".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "recall_at_10".to_string(),
                        data_type: DataType::Float8,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Vector index statistics including PQ compression ratios".to_string(),
        });

        // pg_compare_branches()
        self.register_view(SystemViewSchema {
            name: "pg_compare_branches".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "key".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "source_value".to_string(),
                        data_type: DataType::Text,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "target_value".to_string(),
                        data_type: DataType::Text,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "difference_type".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "source_timestamp".to_string(),
                        data_type: DataType::Int8,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "target_timestamp".to_string(),
                        data_type: DataType::Int8,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Compare differences between two branches".to_string(),
        });

        // pg_branch_stats()
        self.register_view(SystemViewSchema {
            name: "pg_branch_stats".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "branch_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "modified_keys".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "storage_bytes".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "commit_count".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "last_modified".to_string(),
                        data_type: DataType::Timestamp,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "compression_ratio".to_string(),
                        data_type: DataType::Float8,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Statistics for database branches".to_string(),
        });

        // pg_class - Tables, indexes, sequences, views
        self.register_view(SystemViewSchema {
            name: "pg_class".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "oid".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "relname".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "relnamespace".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "reltype".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "relkind".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "relfilenode".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    // KanttBan v3.31.0 release-gate: drizzle-kit's
                    // tables-list query (bin.cjs:19810) reads
                    // `c.relrowsecurity AS rls_enabled`. Nano doesn't
                    // expose pg_catalog-level RLS — RLS lives in the
                    // TenantManager — so report `false` for every
                    // row. Pre-v3.31.0 the catalog short-circuit
                    // hid this; now that pg_class flows through the
                    // planner, the column needs to actually exist.
                    sv_col("relrowsecurity", DataType::Boolean),
                    // The bound of a partition, as `pg_get_expr(relpartbound, oid)`
                    // prints it (`FOR VALUES …` / `DEFAULT`); NULL for every
                    // other relation.
                    sv_col("relpartbound", DataType::Text),
                    // 5.0: `ALTER TABLE … FORCE ROW LEVEL SECURITY`.
                    sv_col("relforcerowsecurity", DataType::Boolean),
                    // True for a partition of a partitioned table.
                    sv_col("relispartition", DataType::Boolean),
                    sv_col("relowner", DataType::Int4),
                    sv_col("relam", DataType::Int4),
                    sv_col("reltuples", DataType::Float4),
                    sv_col("relhasindex", DataType::Boolean),
                    sv_col("relpersistence", DataType::Text),
                    sv_col("relhasrules", DataType::Boolean),
                ],
            },
            description: "Catalog of tables, indexes, sequences, and views".to_string(),
        });

        // pg_attribute - Column metadata
        self.register_view(SystemViewSchema {
            name: "pg_attribute".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "attrelid".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "attname".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "atttypid".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "attlen".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "attnotnull".to_string(),
                        data_type: DataType::Boolean,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "attnum".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "atttypmod".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    // KanttBan #23 phase 2.4: drizzle-kit reads these
                    // four per-column attributes. attisdropped is the
                    // most critical — drizzle filters on
                    // `NOT a.attisdropped` and would error out
                    // without it. attndims tracks array nesting (0
                    // for scalars). attidentity / attgenerated are
                    // CHAR(1) PG codes — '' (empty) when neither, 'd'
                    // for IDENTITY BY DEFAULT, 'a' for ALWAYS, 's' /
                    // 'v' for STORED / VIRTUAL generated columns.
                    sv_col("attisdropped", DataType::Boolean),
                    sv_col("attndims", DataType::Int4),
                    sv_col("attidentity", DataType::Text),
                    sv_col("attgenerated", DataType::Text),
                    sv_col("atthasdef", DataType::Boolean),
                    sv_col("attcollation", DataType::Int4),
                    // `ALTER COLUMN … SET STATISTICS n`; -1 is the default.
                    sv_col("attstattarget", DataType::Int4),
                ],
            },
            description: "Catalog of table columns and their attributes".to_string(),
        });

        // pg_type — data type definitions.
        //
        // HDB-011: the column SET and ORDER follow PostgreSQL's own
        // `pg_catalog.pg_type` prefix, so a client that projects `t.*`, reads
        // `typlen` as an int2, or JOINs `typelem`/`typarray` sees the layout it
        // expects. Rows come from `BUILTIN_TYPES` (see its rustdoc) — real
        // PostgreSQL OIDs, one `_<name>` array row per element type, plus
        // Nano's own `vector` (16385, HDB-002). Keep this list in lockstep with
        // the value order in `execute_pg_type`.
        self.register_view(SystemViewSchema {
            name: "pg_type".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("typname", DataType::Text),
                    sv_col("typnamespace", DataType::Int4),
                    sv_col("typowner", DataType::Int4),
                    sv_col("typlen", DataType::Int2),
                    sv_col("typbyval", DataType::Boolean),
                    sv_col("typtype", DataType::Text),
                    sv_col("typcategory", DataType::Text),
                    sv_col("typispreferred", DataType::Boolean),
                    sv_col("typisdefined", DataType::Boolean),
                    sv_col("typdelim", DataType::Text),
                    sv_col("typrelid", DataType::Int4),
                    sv_col("typelem", DataType::Int4),
                    sv_col("typarray", DataType::Int4),
                    sv_col("typinput", DataType::Text),
                    sv_col("typoutput", DataType::Text),
                    sv_col("typnotnull", DataType::Boolean),
                    sv_col("typbasetype", DataType::Int4),
                    sv_col("typtypmod", DataType::Int4),
                    sv_col("typndims", DataType::Int4),
                    sv_col("typcollation", DataType::Int4),
                    sv_col("typdefault", DataType::Text),
                ],
            },
            description: "Catalog of data types".to_string(),
        });

        // pg_namespace - Schemas
        self.register_view(SystemViewSchema {
            name: "pg_namespace".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "oid".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "nspname".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "nspowner".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Catalog of schemas (namespaces)".to_string(),
        });

        // pg_index - Indexes
        self.register_view(SystemViewSchema {
            name: "pg_index".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "indexrelid".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "indrelid".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "indisprimary".to_string(),
                        data_type: DataType::Boolean,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "indisunique".to_string(),
                        data_type: DataType::Boolean,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "indisexclusion".to_string(),
                        data_type: DataType::Boolean,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "indkey".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    sv_col("indnatts", DataType::Int2),
                    sv_col("indnkeyatts", DataType::Int2),
                    sv_col("indisclustered", DataType::Boolean),
                    sv_col("indisvalid", DataType::Boolean),
                    sv_col("indisready", DataType::Boolean),
                    sv_col("indisreplident", DataType::Boolean),
                    sv_col("indexprs", DataType::Text),
                    sv_col("indpred", DataType::Text),
                ],
            },
            description: "Catalog of indexes".to_string(),
        });

        // pg_constraint - Constraints
        self.register_view(SystemViewSchema {
            name: "pg_constraint".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "oid".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "conname".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "connamespace".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "contype".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "conrelid".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "confrelid".to_string(),
                        data_type: DataType::Int4,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    sv_col("conindid", DataType::Int4),
                    sv_col("conkey", DataType::Text),
                    sv_col("confkey", DataType::Text),
                    sv_col("confupdtype", DataType::Text),
                    sv_col("confdeltype", DataType::Text),
                    sv_col("confmatchtype", DataType::Text),
                    sv_col("condeferrable", DataType::Boolean),
                    sv_col("condeferred", DataType::Boolean),
                    sv_col("convalidated", DataType::Boolean),
                ],
            },
            description: "Catalog of constraints (primary key, foreign key, unique, check)".to_string(),
        });

        // information_schema.columns - Standard SQL
        self.register_view(SystemViewSchema {
            name: "information_schema.columns".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "table_schema".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "table_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "column_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "ordinal_position".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "column_default".to_string(),
                        data_type: DataType::Text,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "is_nullable".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "data_type".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    // KanttBan #23 (v3.31.1 phase 2): identity /
                    // generated-column fields that drizzle-kit's
                    // getColumnsInfoQuery reads.
                    sv_col("udt_name", DataType::Text),
                    sv_col("is_generated", DataType::Text), // 'NEVER' or 'ALWAYS'
                    sv_col("generation_expression", DataType::Text),
                    sv_col("is_identity", DataType::Text),         // 'YES' or 'NO'
                    sv_col("identity_generation", DataType::Text), // 'ALWAYS' or 'BY DEFAULT' or NULL
                    sv_col("identity_start", DataType::Text),
                    sv_col("identity_increment", DataType::Text),
                    sv_col("identity_maximum", DataType::Text),
                    sv_col("identity_minimum", DataType::Text),
                    sv_col("identity_cycle", DataType::Text), // 'YES' or 'NO'
                ],
            },
            description: "Information schema view of all table columns (ANSI SQL standard)".to_string(),
        });

        // heliosdb_compression_stats - Compression statistics by algorithm
        self.register_view(SystemViewSchema {
            name: "heliosdb_compression_stats".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "algorithm".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "uses".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "avg_ratio".to_string(),
                        data_type: DataType::Float8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "avg_compress_us".to_string(),
                        data_type: DataType::Float8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "avg_decompress_us".to_string(),
                        data_type: DataType::Float8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "total_bytes_in".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "total_bytes_out".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows compression statistics grouped by algorithm".to_string(),
        });

        // heliosdb_pattern_stats - Pattern detection statistics
        self.register_view(SystemViewSchema {
            name: "heliosdb_pattern_stats".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "pattern".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "detections".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "best_algorithm".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "avg_ratio".to_string(),
                        data_type: DataType::Float8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows pattern detection statistics".to_string(),
        });

        // heliosdb_compression_events - Recent compression events
        self.register_view(SystemViewSchema {
            name: "heliosdb_compression_events".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "timestamp".to_string(),
                        data_type: DataType::Timestamp,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "table_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "column_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "algorithm".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "ratio".to_string(),
                        data_type: DataType::Float8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "input_bytes".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "output_bytes".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "duration_us".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows recent compression events per table/column".to_string(),
        });

        // heliosdb_config - Configuration settings
        self.register_view(SystemViewSchema {
            name: "heliosdb_config".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "key".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "value".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "description".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows compression-related configuration settings".to_string(),
        });

        // ========== HA Replication System Views ==========

        // pg_replication_status - Current node's HA configuration and role
        self.register_view(SystemViewSchema {
            name: "pg_replication_status".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "node_id".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "role".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "sync_mode".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "is_read_only".to_string(),
                        data_type: DataType::Boolean,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "current_lsn".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "standby_count".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "primary_host".to_string(),
                        data_type: DataType::Text,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "listen_addr".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "replication_port".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "started_at".to_string(),
                        data_type: DataType::Timestamp,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows current node's HA replication status and configuration".to_string(),
        });

        // pg_replication_standbys - Connected standbys (on primary)
        self.register_view(SystemViewSchema {
            name: "pg_replication_standbys".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "node_id".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "address".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "state".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "sync_mode".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "current_lsn".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "flush_lsn".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "apply_lsn".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "lag_bytes".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "lag_ms".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "connected_at".to_string(),
                        data_type: DataType::Timestamp,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "last_heartbeat".to_string(),
                        data_type: DataType::Timestamp,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows connected standby nodes (run on primary)".to_string(),
        });

        // pg_replication_primary - Primary connection status (on standby)
        self.register_view(SystemViewSchema {
            name: "pg_replication_primary".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "primary_node_id".to_string(),
                        data_type: DataType::Text,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "primary_address".to_string(),
                        data_type: DataType::Text,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "connection_state".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "primary_lsn".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "local_lsn".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "lag_bytes".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "lag_ms".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "fencing_token".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "connected_at".to_string(),
                        data_type: DataType::Timestamp,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "last_heartbeat".to_string(),
                        data_type: DataType::Timestamp,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows primary connection status (run on standby)".to_string(),
        });

        // pg_replication_metrics - Replication performance metrics
        self.register_view(SystemViewSchema {
            name: "pg_replication_metrics".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "metric_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "metric_value".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "description".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows replication performance metrics".to_string(),
        });

        // Spec P1.3 (plan §D8): the replication block every surface shares —
        // `/health`'s `replication` object, `/ready`'s body and this view
        // carry one frozen field set (`standby_posture::ReplicationBlock`).
        // `cursor` / `primary_cursor` are PostgreSQL LSN text of the physical
        // sequence; `lag_bytes` is the sequence delta between them.
        self.register_view(SystemViewSchema {
            name: "heliosdb_standby_status".to_string(),
            schema: Schema {
                columns: vec![
                    status_column("role", DataType::Text, false),
                    status_column("state", DataType::Text, false),
                    status_column("ready", DataType::Boolean, false),
                    status_column("cursor", DataType::Text, false),
                    status_column("primary_cursor", DataType::Text, false),
                    status_column("lag_bytes", DataType::Int8, false),
                    status_column("lag_secs", DataType::Float8, true),
                    status_column("primary", DataType::Text, true),
                    status_column("sync_mode", DataType::Text, false),
                    status_column("last_ack_sequence", DataType::Int8, true),
                    status_column("epoch", DataType::Int8, false),
                    // Spec P2.2, additive after the frozen eleven.
                    status_column("tls", DataType::Boolean, false),
                    status_column("reason", DataType::Text, true),
                    status_column("progress", DataType::Text, true),
                ],
            },
            description: "Replication posture of this node (standby readiness, cursor, lag)".to_string(),
        });

        // Spec P1.3 (plan §D8): `SELECT timeline_id::bigint FROM
        // pg_control_checkpoint()` is how HeliosDB Proxy reads the
        // replication epoch. A subset of PostgreSQL's columns, one row; the
        // table-function call parses as a relation with arguments and lands
        // here. `timeline_id` is the epoch the store holds (spec P5.1: 1
        // until the first promotion, strictly higher after each one).
        self.register_view(SystemViewSchema {
            name: "pg_control_checkpoint".to_string(),
            schema: Schema {
                columns: vec![
                    status_column("checkpoint_lsn", DataType::Text, false),
                    status_column("redo_lsn", DataType::Text, false),
                    status_column("timeline_id", DataType::Int8, false),
                    status_column("prev_timeline_id", DataType::Int8, false),
                    status_column("full_page_writes", DataType::Boolean, false),
                ],
            },
            description: "Control data of this node's last checkpoint (replication epoch as timeline_id)".to_string(),
        });

        // Spec P3.1 §5: this node's archived WAL — the catalog of its sealed
        // segment files (RMAN's catalog of archived redo logs), the intervals
        // it lacks, and its recovery window. Process-wide state, like the
        // standby status; empty / `disabled` on a node that archives nothing.
        self.register_view(SystemViewSchema {
            name: "heliosdb_archived_wal".to_string(),
            schema: Schema {
                columns: vec![
                    status_column("history", DataType::Text, true),
                    status_column("epoch", DataType::Int8, true),
                    status_column("first_sequence", DataType::Int8, true),
                    status_column("last_sequence", DataType::Int8, true),
                    status_column("batches", DataType::Int8, true),
                    status_column("bytes", DataType::Int8, false),
                    status_column("first_observed_at", DataType::Timestamp, true),
                    status_column("last_observed_at", DataType::Timestamp, true),
                    status_column("sealed_at", DataType::Timestamp, true),
                    status_column("state", DataType::Text, false),
                    status_column("path", DataType::Text, false),
                    status_column("sha256", DataType::Text, true),
                ],
            },
            description: "Archived WAL segments of this node (one row per file; state available or corrupt)"
                .to_string(),
        });
        self.register_view(SystemViewSchema {
            name: "heliosdb_archive_gaps".to_string(),
            schema: Schema {
                columns: vec![
                    status_column("history", DataType::Text, false),
                    status_column("epoch", DataType::Int8, false),
                    status_column("from_sequence", DataType::Int8, false),
                    status_column("to_sequence", DataType::Int8, false),
                    status_column("reason", DataType::Text, false),
                ],
            },
            description: "Sequence intervals this node's WAL archive does not hold".to_string(),
        });
        self.register_view(SystemViewSchema {
            name: "heliosdb_recovery_window".to_string(),
            schema: Schema {
                columns: vec![
                    status_column("enabled", DataType::Boolean, false),
                    status_column("archive_dir", DataType::Text, true),
                    status_column("configured_window_secs", DataType::Int8, false),
                    status_column("effective_window_secs", DataType::Int8, false),
                    status_column("oldest_retained_at", DataType::Timestamp, true),
                    status_column("newest_sealed_at", DataType::Timestamp, true),
                    status_column("segments", DataType::Int8, false),
                    status_column("bytes_retained", DataType::Int8, false),
                    status_column("max_bytes", DataType::Int8, true),
                    status_column("disk_reserve_bytes", DataType::Int8, false),
                    status_column("free_bytes", DataType::Int8, true),
                    status_column("pruned_inside_window_total", DataType::Int8, false),
                    status_column("shortened", DataType::Boolean, false),
                    status_column("state", DataType::Text, false),
                ],
            },
            description: "This node's WAL recovery window: configured, effective, and why they differ".to_string(),
        });

        // heliosdb_art_indexes - ART index information
        self.register_view(SystemViewSchema {
            name: "heliosdb_art_indexes".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "index_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "table_name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "columns".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "index_type".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "key_count".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "memory_bytes".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "node_count".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "lookup_count".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows ART (Adaptive Radix Tree) index information".to_string(),
        });

        // heliosdb_simd_capabilities - SIMD CPU feature detection
        self.register_view(SystemViewSchema {
            name: "heliosdb_simd_capabilities".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "feature".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "available".to_string(),
                        data_type: DataType::Boolean,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "vector_width".to_string(),
                        data_type: DataType::Int4,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "description".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows CPU SIMD capabilities for query acceleration".to_string(),
        });

        // heliosdb_row_cache_stats - Row cache statistics
        self.register_view(SystemViewSchema {
            name: "heliosdb_row_cache_stats".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "metric".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "value".to_string(),
                        data_type: DataType::Int8,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "description".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Shows row cache statistics and hit rates".to_string(),
        });

        // heliosdb_lock_census - Read-hot-path lock-contention counters (W3.1).
        // Empty unless built with the `lock-census` feature AND enabled via
        // `[performance] lock_census`. One row per instrumented lock site.
        self.register_view(SystemViewSchema {
            name: "heliosdb_lock_census".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("lock_site", DataType::Text),
                    sv_col("acquisitions", DataType::Int8),
                    sv_col("contended", DataType::Int8),
                    sv_col("contended_wait_nanos", DataType::Int8),
                ],
            },
            description: "Read-hot-path lock-contention census (W3.1 plateau attribution)".to_string(),
        });

        // heliosdb_write_volume - Per-statement-class write-volume census (W3.2).
        // Zero unless `[performance] write_volume_stats` is enabled. One row per
        // statement class: data:/version/index-key byte totals + a row count.
        self.register_view(SystemViewSchema {
            name: "heliosdb_write_volume".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("stmt_class", DataType::Text),
                    sv_col("data_bytes", DataType::Int8),
                    sv_col("version_bytes", DataType::Int8),
                    sv_col("index_key_bytes", DataType::Int8),
                    sv_col("rows", DataType::Int8),
                ],
            },
            description: "Per-statement-class write-volume census (W3.2 version-format quantification)".to_string(),
        });

        // heliosdb_copy_phase_stats - COPY fast-path phase-timing census (W3.4).
        // Zero unless `[performance] copy_phase_stats` is enabled. One row per
        // funnel phase: cumulative wall nanos, a call count, and a row count.
        self.register_view(SystemViewSchema {
            name: "heliosdb_copy_phase_stats".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("phase", DataType::Text),
                    sv_col("total_nanos", DataType::Int8),
                    sv_col("calls", DataType::Int8),
                    sv_col("rows", DataType::Int8),
                ],
            },
            description: "COPY fast-path phase-timing census (W3.4 ART-maintenance attribution)".to_string(),
        });

        // pg_advisory_locks — who holds which advisory lock right now (spec 03).
        // A `pg_locks`-shaped answer to "a migration is hanging on
        // pg_advisory_lock(72707369); who has it?". One row per held key.
        // `objsubid` follows PostgreSQL's own lock-tag convention: 1 for the
        // `bigint` overload, 2 for the `(int, int)` overload, which is what
        // makes the two key forms distinct namespaces.
        self.register_view(SystemViewSchema {
            name: "pg_advisory_locks".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("key_kind", DataType::Text),
                    sv_col("classid", DataType::Int4),
                    sv_col("objid", DataType::Int8),
                    sv_col("objsubid", DataType::Int4),
                    sv_col("session_id", DataType::Int8),
                    sv_col("session_locks", DataType::Int8),
                    sv_col("xact_locks", DataType::Int8),
                    sv_col("mode", DataType::Text),
                ],
            },
            description: "Advisory locks (pg_advisory_lock family) currently held, by session".to_string(),
        });

        // pg_tables — PostgreSQL's eight columns, produced by
        // `sql::dict::tables` on every route.
        self.register_view(SystemViewSchema {
            name: "pg_tables".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "schemaname".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "tablename".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "tableowner".to_string(),
                        data_type: DataType::Text,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "tablespace".to_string(),
                        data_type: DataType::Text,
                        nullable: true,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "hasindexes".to_string(),
                        data_type: DataType::Boolean,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "hasrules".to_string(),
                        data_type: DataType::Boolean,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "hastriggers".to_string(),
                        data_type: DataType::Boolean,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "rowsecurity".to_string(),
                        data_type: DataType::Boolean,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Lists all user tables (schemaname split honours #188 namespacing)".to_string(),
        });

        // hdb_code_languages — code-graph track grammar inventory.
        // Always registered so the view is discoverable; the
        // executor returns an empty result when the code-graph
        // feature isn't compiled in.
        // ---- KanttBan #22 (v3.31.0) — pg_user for catalog JOINs ----
        // drizzle-kit / Postgres ORMs JOIN pg_namespace ⨝ pg_user on
        // `u.usesysid = n.nspowner` to attribute schemas to owners.
        // Pre-v3.31.0 the substring-routed short-circuit in
        // protocol/postgres/catalog.rs picked the first matching branch
        // (pg_roles) and discarded the pg_namespace side of the JOIN,
        // returning bogus rows. Now JOINs flow through the regular
        // operator pipeline; pg_user just needs to exist as a scannable
        // source with the standard shape.
        // HC4: the shape comes from `sql::acl_views`, the SAME module that
        // builds the rows for this registry AND for psql's `\du` on the wire,
        // so the two catalog surfaces cannot drift apart again.
        self.register_view(SystemViewSchema {
            name: "pg_user".to_string(),
            schema: Schema {
                columns: crate::sql::acl_views::pg_user_columns(),
            },
            description: "Login roles from the persisted role catalog".to_string(),
        });

        // pg_roles — PG's authoritative role list (different shape from
        // pg_user, includes rolinherit / rolreplication / rolconnlimit /
        // rolvaliduntil etc.). drizzle-kit queries this directly during
        // introspection.
        //
        // HC4: these rows used to be two FABRICATED all-privilege superusers.
        // They are now the two virtual built-ins (kept for compatibility, and
        // as meaningless as before) PLUS every persisted role with its REAL
        // attribute bits, which `crate::privileges` enforces.
        self.register_view(SystemViewSchema {
            name: "pg_roles".to_string(),
            schema: Schema {
                columns: crate::sql::acl_views::pg_roles_columns(),
            },
            description: "Persisted role catalog".to_string(),
        });

        // pg_authid — `pg_roles`'s twin. Previously it existed ONLY in a dead
        // second registry (since deleted), so `SELECT * FROM pg_authid`
        // was an unknown relation on every live route while a test asserted it
        // was "registered". Registering it here is what makes it reachable.
        self.register_view(SystemViewSchema {
            name: "pg_authid".to_string(),
            schema: Schema {
                columns: crate::sql::acl_views::pg_authid_columns(),
            },
            description: "Persisted role catalog; rolpassword is always masked".to_string(),
        });

        // ---- information_schema privilege / role views (HC4) ---------------
        //
        // `table_privileges` and `role_table_grants` are POPULATED from stored
        // GRANT records. The remaining eight are registered shape-correct and
        // EMPTY, deliberately and for stated reasons:
        //   * column_privileges / role_column_grants — column grants are
        //     stored and enforced, and not surfaced in these views yet;
        //   * usage_privileges / role_usage_grants / role_routine_grants — no
        //     sequence/routine grant surface in these views yet;
        //   * applicable_roles / enabled_roles /
        //     administrable_role_authorizations — role membership is stored
        //     and enforced, and not surfaced in these views yet.
        // `docs/compatibility/information_schema.md` lists them as empty.
        // Registering them here also closes a route divergence: they answered
        // (empty) on the PG wire and were UNKNOWN RELATIONS on the embedded /
        // REPL / Python routes.
        //
        // A row in table_privileges is a stored GRANT, which
        // `crate::privileges` enforces.
        for name in [
            "information_schema.table_privileges",
            "information_schema.role_table_grants",
            "information_schema.column_privileges",
            "information_schema.role_column_grants",
            "information_schema.usage_privileges",
            "information_schema.role_usage_grants",
            "information_schema.role_routine_grants",
        ] {
            self.register_view(SystemViewSchema {
                name: name.to_string(),
                schema: Schema {
                    columns: crate::sql::acl_views::table_privileges_columns(),
                },
                description: "SQL-standard privilege view over stored GRANTs".to_string(),
            });
        }
        for name in [
            "information_schema.applicable_roles",
            "information_schema.enabled_roles",
            "information_schema.administrable_role_authorizations",
        ] {
            self.register_view(SystemViewSchema {
                name: name.to_string(),
                schema: Schema {
                    columns: vec![
                        sv_col("grantee", DataType::Text),
                        sv_col("role_name", DataType::Text),
                        sv_col("is_grantable", DataType::Text),
                    ],
                },
                description: "Role-membership view (always empty: memberships are not surfaced here yet)".to_string(),
            });
        }

        // information_schema.table_constraints — drizzle reads this for
        // PK/UNIQUE/FK constraint info. 5-col PG-standard shape.
        self.register_view(SystemViewSchema {
            name: "information_schema.table_constraints".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("constraint_catalog", DataType::Text),
                    sv_col("constraint_schema", DataType::Text),
                    sv_col("constraint_name", DataType::Text),
                    sv_col("table_name", DataType::Text),
                    sv_col("constraint_type", DataType::Text),
                ],
            },
            description: "Standard SQL info_schema.table_constraints (PK/UNIQUE/FK)".to_string(),
        });

        // information_schema.key_column_usage — column-to-constraint
        // mapping. drizzle joins this with table_constraints to map
        // FK columns to their referenced table/column.
        self.register_view(SystemViewSchema {
            name: "information_schema.key_column_usage".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("constraint_catalog", DataType::Text),
                    sv_col("constraint_schema", DataType::Text),
                    sv_col("constraint_name", DataType::Text),
                    sv_col("table_name", DataType::Text),
                    sv_col("column_name", DataType::Text),
                    sv_col("ordinal_position", DataType::Int4),
                ],
            },
            description: "Standard SQL info_schema.key_column_usage".to_string(),
        });

        // information_schema.constraint_column_usage — columns used
        // BY a constraint (the target side for FKs; same as KCU for
        // PK/UNIQUE). drizzle reads this for FK target resolution.
        self.register_view(SystemViewSchema {
            name: "information_schema.constraint_column_usage".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("table_catalog", DataType::Text),
                    sv_col("table_schema", DataType::Text),
                    sv_col("table_name", DataType::Text),
                    sv_col("column_name", DataType::Text),
                    sv_col("constraint_catalog", DataType::Text),
                    sv_col("constraint_schema", DataType::Text),
                    sv_col("constraint_name", DataType::Text),
                ],
            },
            description: "Standard SQL info_schema.constraint_column_usage".to_string(),
        });

        // information_schema.referential_constraints — FK referential
        // actions (ON UPDATE / ON DELETE) per constraint.
        self.register_view(SystemViewSchema {
            name: "information_schema.referential_constraints".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("constraint_catalog", DataType::Text),
                    sv_col("constraint_schema", DataType::Text),
                    sv_col("constraint_name", DataType::Text),
                    sv_col("unique_constraint_catalog", DataType::Text),
                    sv_col("unique_constraint_schema", DataType::Text),
                    sv_col("unique_constraint_name", DataType::Text),
                    sv_col("match_option", DataType::Text),
                    sv_col("update_rule", DataType::Text),
                    sv_col("delete_rule", DataType::Text),
                ],
            },
            description: "Standard SQL info_schema.referential_constraints (FK actions)".to_string(),
        });

        // information_schema.tables — drizzle-kit / Prisma / Knex /
        // postgres-js all introspect through this. Same 4-column shape
        // as the catalog handler's query_information_schema_tables.
        self.register_view(SystemViewSchema {
            name: "information_schema.tables".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("table_catalog", DataType::Text),
                    sv_col("table_schema", DataType::Text),
                    sv_col("table_name", DataType::Text),
                    sv_col("table_type", DataType::Text),
                ],
            },
            description: "SQL-standard table catalogue, sourced from storage::catalog::list_tables".to_string(),
        });

        // ---- HC3 (catalog unification): views migrated OFF the wire-only
        // substring router in src/protocol/postgres/catalog.rs and onto the
        // planner. Registering them here is what makes `return Ok(None)` in
        // that router work: the PG wire (simple + extended) and the MySQL wire
        // both fall through to `execute_query`, which plans a Scan over these
        // entries. Every one of them was previously EITHER a fixed-shape wire
        // copy that could not filter/project/JOIN, OR an outright error on the
        // embedded/REPL/Python route. One implementation, five interfaces.

        // information_schema.schemata — real schemas, not three hardcoded rows.
        // Sourced from `all_schema_names`, the SAME enumeration pg_namespace
        // uses, so the two views can never disagree about which schemas exist.
        self.register_view(SystemViewSchema {
            name: "information_schema.schemata".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("catalog_name", DataType::Text),
                    sv_col("schema_name", DataType::Text),
                    sv_col("schema_owner", DataType::Text),
                    sv_col("default_character_set_catalog", DataType::Text),
                    sv_col("default_character_set_schema", DataType::Text),
                    sv_col("default_character_set_name", DataType::Text),
                    sv_col("sql_path", DataType::Text),
                ],
            },
            description: "SQL-standard schema catalogue, sourced from storage::catalog::list_schemas".to_string(),
        });

        // information_schema.catalog_name — the SQL-standard one-row view
        // naming the current catalog. SQLAlchemy-style optional probes read it;
        // before HC3 it raised the unknown-view ERROR instead of degrading.
        self.register_view(SystemViewSchema {
            name: "information_schema.catalog_name".to_string(),
            schema: Schema {
                columns: vec![sv_col("catalog_name", DataType::Text)],
            },
            description: "SQL-standard one-row view naming the current catalogue".to_string(),
        });

        // information_schema.views — REAL rows. View bodies are persisted in
        // `ViewCatalog` (src/storage/view_catalog.rs); the old wire stub's
        // "Nano does not persist view definitions" comment was simply false.
        self.register_view(SystemViewSchema {
            name: "information_schema.views".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("table_catalog", DataType::Text),
                    sv_col("table_schema", DataType::Text),
                    sv_col("table_name", DataType::Text),
                    sv_col("view_definition", DataType::Text),
                    sv_col("check_option", DataType::Text),
                    sv_col("is_updatable", DataType::Text),
                    sv_col("is_insertable_into", DataType::Text),
                    sv_col("is_trigger_updatable", DataType::Text),
                    sv_col("is_trigger_deletable", DataType::Text),
                    sv_col("is_trigger_insertable_into", DataType::Text),
                ],
            },
            description: "SQL-standard view catalogue, sourced from storage::ViewCatalog".to_string(),
        });

        // information_schema.check_constraints — REAL rows. `check_clause` is a
        // direct read of the already-persisted `CheckConstraint.expression`
        // (src/sql/constraints.rs) that
        // `execute_information_schema_table_constraints` already loads.
        self.register_view(SystemViewSchema {
            name: "information_schema.check_constraints".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("constraint_catalog", DataType::Text),
                    sv_col("constraint_schema", DataType::Text),
                    sv_col("constraint_name", DataType::Text),
                    sv_col("check_clause", DataType::Text),
                ],
            },
            description: "SQL-standard CHECK constraint catalogue, sourced from TableConstraints".to_string(),
        });

        // The trigger catalogs: real rows, from the stored definitions.
        self.register_view(SystemViewSchema {
            name: "information_schema.triggers".to_string(),
            schema: Schema {
                columns: crate::sql::trigger_views::information_schema_triggers_columns(),
            },
            description: "SQL-standard trigger catalogue: one row per trigger and event".to_string(),
        });
        self.register_view(SystemViewSchema {
            name: "pg_trigger".to_string(),
            schema: Schema {
                columns: crate::sql::trigger_views::pg_trigger_columns(),
            },
            description: "PG-compat trigger catalogue: one row per trigger".to_string(),
        });
        // pg_views — the PG-native view catalogue. Same 4-column shape the
        // deleted wire stub advertised, now with rows.
        self.register_view(SystemViewSchema {
            name: "pg_views".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("schemaname", DataType::Text),
                    sv_col("viewname", DataType::Text),
                    sv_col("viewowner", DataType::Text),
                    sv_col("definition", DataType::Text),
                ],
            },
            description: "PG-compat view catalogue, sourced from storage::ViewCatalog".to_string(),
        });

        // pg_indexes — ported verbatim (behaviour-wise) from the wire-only
        // `query_pg_indexes`: PK / UNIQUE / manual ART / HNSW vector indexes
        // with a rendered `indexdef`. Embedded / REPL / Python used to ERROR on
        // this view because it existed only on the wire.
        self.register_view(SystemViewSchema {
            name: "pg_indexes".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("schemaname", DataType::Text),
                    sv_col("tablename", DataType::Text),
                    sv_col("indexname", DataType::Text),
                    sv_col("tablespace", DataType::Text),
                    sv_col("indexdef", DataType::Text),
                ],
            },
            description: "PG-compat index catalogue (pkeys, unique keys, ART and HNSW indexes)".to_string(),
        });

        // ---- Empty-stub catalogue/view tables (KanttBan #22 v3.31.0 slice 5)
        // Nano doesn't implement these features (sequences as objects,
        // logical replication, RLS policies, extended stats, mat-view
        // catalogue, inheritance, server functions/procedures). Every
        // entry registers the standard PG-shape so introspection tools
        // see the expected column names through the planner pipeline.
        // execute returns vec![] — empty rowset.

        self.register_view(SystemViewSchema {
            name: "pg_sequences".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("schemaname", DataType::Text),
                    sv_col("sequencename", DataType::Text),
                    sv_col("sequenceowner", DataType::Text),
                    sv_col("data_type", DataType::Text),
                    sv_col("start_value", DataType::Int8),
                    sv_col("min_value", DataType::Int8),
                    sv_col("max_value", DataType::Int8),
                    sv_col("increment_by", DataType::Int8),
                    sv_col("cycle", DataType::Boolean),
                    sv_col("cache_size", DataType::Int8),
                    sv_col("last_value", DataType::Int8),
                ],
            },
            description: "PG-compat sequences view (real CREATE SEQUENCE defs + SERIAL/IDENTITY synthetics)"
                .to_string(),
        });

        // information_schema.sequences — SQL-standard 12-col shape. Lists REAL
        // CREATE SEQUENCE definitions only (PG excludes SERIAL/IDENTITY-owned
        // sequences from this view). a2h / ORMs / pg_dump discover sequences
        // through this surface; the prior count=0 break is fixed.
        self.register_view(SystemViewSchema {
            name: "information_schema.sequences".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("sequence_catalog", DataType::Text),
                    sv_col("sequence_schema", DataType::Text),
                    sv_col("sequence_name", DataType::Text),
                    sv_col("data_type", DataType::Text),
                    sv_col("numeric_precision", DataType::Int4),
                    sv_col("numeric_precision_radix", DataType::Int4),
                    sv_col("numeric_scale", DataType::Int4),
                    sv_col("start_value", DataType::Text),
                    sv_col("minimum_value", DataType::Text),
                    sv_col("maximum_value", DataType::Text),
                    sv_col("increment", DataType::Text),
                    sv_col("cycle_option", DataType::Text),
                ],
            },
            description: "SQL-standard sequences catalogue, sourced from storage::catalog::list_sequences".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_proc".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("proname", DataType::Text),
                    sv_col("pronamespace", DataType::Int4),
                    sv_col("proowner", DataType::Int4),
                    sv_col("prolang", DataType::Int4),
                    sv_col("prorettype", DataType::Int4),
                    sv_col("proargtypes", DataType::Text),
                    sv_col("prosrc", DataType::Text),
                    sv_col("prokind", DataType::Text),
                    sv_col("pronargs", DataType::Int4),
                ],
            },
            description: "User functions and procedures: name, schema, language, argument and return types, body"
                .to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_description".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("objoid", DataType::Int4),
                    sv_col("classoid", DataType::Int4),
                    sv_col("objsubid", DataType::Int4),
                    sv_col("description", DataType::Text),
                ],
            },
            description: "The comments stored by COMMENT ON, by object id".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_policies".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("schemaname", DataType::Text),
                    sv_col("tablename", DataType::Text),
                    sv_col("policyname", DataType::Text),
                    sv_col("permissive", DataType::Text),
                    sv_col("roles", DataType::Text),
                    sv_col("cmd", DataType::Text),
                    sv_col("qual", DataType::Text),
                    sv_col("with_check", DataType::Text),
                ],
            },
            description: "Row-level security policies".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_policy".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("polname", DataType::Text),
                    sv_col("polrelid", DataType::Int4),
                    sv_col("polcmd", DataType::Char(1)),
                    sv_col("polpermissive", DataType::Boolean),
                    sv_col("polroles", DataType::Text),
                    sv_col("polqual", DataType::Text),
                    sv_col("polwithcheck", DataType::Text),
                ],
            },
            description: "Row-level security policy catalogue".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_matviews".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("schemaname", DataType::Text),
                    sv_col("matviewname", DataType::Text),
                    sv_col("matviewowner", DataType::Text),
                    sv_col("tablespace", DataType::Text),
                    sv_col("hasindexes", DataType::Boolean),
                    sv_col("ispopulated", DataType::Boolean),
                    sv_col("definition", DataType::Text),
                ],
            },
            description: "PG-compat materialised-view catalogue, sourced from storage::MaterializedViewCatalog"
                .to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_inherits".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("inhrelid", DataType::Int4),
                    sv_col("inhparent", DataType::Int4),
                    sv_col("inhseqno", DataType::Int4),
                    sv_col("inhdetachpending", DataType::Boolean),
                ],
            },
            description: "PG-compat inheritance catalogue: one row per partition of a partitioned table".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_partitioned_table".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("partrelid", DataType::Int4),
                    sv_col("partstrat", DataType::Text),
                    sv_col("partnatts", DataType::Int2),
                    sv_col("partdefid", DataType::Int4),
                    sv_col("partattrs", DataType::Text),
                    sv_col("partexprs", DataType::Text),
                ],
            },
            description: "PG-compat catalogue of partitioned tables: strategy and key columns".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "hdb_partition_tiers".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("parent_table", DataType::Text),
                    sv_col("partition_name", DataType::Text),
                    sv_col("tier", DataType::Text),
                    sv_col("precision", DataType::Text),
                    sv_col("vector_index_count", DataType::Int4),
                    sv_col("vector_ram_bytes", DataType::Int8),
                    sv_col("policy", DataType::Text),
                    sv_col("updated_at_unix_secs", DataType::Int8),
                ],
            },
            description: "Lifecycle tier, vector precision, and live HNSW RAM usage per partition".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "hdb_vector_partitions".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("parent_table", DataType::Text),
                    sv_col("partition_name", DataType::Text),
                    sv_col("cluster_id", DataType::Int4),
                    sv_col("metric", DataType::Text),
                    sv_col("dimension", DataType::Int4),
                    sv_col("row_count", DataType::Int8),
                    sv_col("nprobe_default", DataType::Int4),
                    sv_col("auto_split_rows", DataType::Int8),
                    sv_col("centroid_initialized", DataType::Boolean),
                    sv_col("settled", DataType::Boolean),
                ],
            },
            description: "Learned Voronoi cluster centroids and routing metadata for VECTOR-partitioned tables"
                .to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "hdb_community_partitions".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("table_name", DataType::Text),
                    sv_col("partition_name", DataType::Text),
                    sv_col("community_partition", DataType::Int4),
                    sv_col("entities", DataType::Int8),
                    sv_col("row_count", DataType::Int8),
                    sv_col("settled", DataType::Boolean),
                ],
            },
            description: "Partition membership counts and settle status for COMMUNITY-partitioned tables"
                .to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "hdb_community_rebalance".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("table_name", DataType::Text),
                    sv_col("edges_table", DataType::Text),
                    sv_col("partitions", DataType::Int4),
                    sv_col("phase", DataType::Text),
                    sv_col("edges_read", DataType::Int8),
                    sv_col("rows_moved", DataType::Int8),
                    sv_col("algorithm", DataType::Text),
                    sv_col("nodes", DataType::Int8),
                    sv_col("edges", DataType::Int8),
                    sv_col("communities", DataType::Int4),
                    sv_col("modularity", DataType::Float8),
                    sv_col("cut_before", DataType::Float8),
                    sv_col("cut_after", DataType::Float8),
                    sv_col("rebalanced_at", DataType::Timestamptz),
                    sv_col("unsettled_partitions", DataType::Int4),
                ],
            },
            description: "Active progress and latest run metrics for COMMUNITY-partitioned tables"
                .to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "hdb_curve_partitions".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("parent_table", DataType::Text),
                    sv_col("partition_name", DataType::Text),
                    sv_col("cluster_id", DataType::Int4),
                    sv_col("curve", DataType::Text),
                    sv_col("live_rows", DataType::Int8),
                    sv_col("settled", DataType::Boolean),
                    sv_col("auto_split_rows", DataType::Int8),
                    sv_col("zones", DataType::Text),
                ],
            },
            description: "Space-filling curve partitions, row counts, settle status, and column zones"
                .to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_publication".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("pubname", DataType::Text),
                    sv_col("pubowner", DataType::Int4),
                    sv_col("puballtables", DataType::Boolean),
                    sv_col("pubinsert", DataType::Boolean),
                    sv_col("pubupdate", DataType::Boolean),
                    sv_col("pubdelete", DataType::Boolean),
                    sv_col("pubtruncate", DataType::Boolean),
                ],
            },
            description: "PG-compat logical replication publications (empty stub)".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_statistic_ext".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("stxrelid", DataType::Int4),
                    sv_col("stxnamespace", DataType::Int4),
                    sv_col("stxname", DataType::Text),
                    sv_col("stxkeys", DataType::Text),
                    sv_col("stxkind", DataType::Text),
                    sv_col("stxstattarget", DataType::Int4),
                ],
            },
            description: "PG-compat extended stats catalogue (empty stub)".to_string(),
        });

        // pg_range / pg_enum — HDB-011: registered EMPTY, with PostgreSQL's
        // column names, so the introspection queries every driver runs
        // alongside `pg_type` get a correct zero-row answer instead of
        // "relation does not exist". tokio-postgres' TYPEINFO lookup
        // (`LEFT OUTER JOIN pg_catalog.pg_range r ON r.rngtypid = t.oid`) and
        // drizzle-kit / Prisma enum introspection (`JOIN pg_enum e ON
        // t.oid = e.enumtypid`) both tolerate an empty table and both used to
        // fail outright. Nano has no range types (the six `*range` rows in
        // `BUILTIN_TYPES` are name/OID compatibility only, with no subtype
        // registered) and cannot enumerate enums: `storage::catalog` stores
        // them under a per-name key with no list accessor, so `pg_enum` stays
        // empty until that accessor exists.
        self.register_view(SystemViewSchema {
            name: "pg_range".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("rngtypid", DataType::Int4),
                    sv_col("rngsubtype", DataType::Int4),
                    sv_col("rngmultitypid", DataType::Int4),
                    sv_col("rngcollation", DataType::Int4),
                    sv_col("rngsubopc", DataType::Int4),
                    sv_col("rngcanonical", DataType::Int4),
                    sv_col("rngsubdiff", DataType::Int4),
                ],
            },
            description: "PG-compat range-type catalogue (empty — Nano registers no range subtypes)".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_enum".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("enumtypid", DataType::Int4),
                    sv_col("enumsortorder", DataType::Float4),
                    sv_col("enumlabel", DataType::Text),
                ],
            },
            description: "PG-compat enum-label catalogue sourced from CREATE TYPE ... AS ENUM".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_am".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("amname", DataType::Text),
                    sv_col("amhandler", DataType::Text),
                    sv_col("amtype", DataType::Text),
                ],
            },
            description: "PG-compat access method catalogue".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_collation".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("collname", DataType::Text),
                    sv_col("collnamespace", DataType::Int4),
                    sv_col("collowner", DataType::Int4),
                    sv_col("collprovider", DataType::Text),
                    sv_col("collisdeterministic", DataType::Boolean),
                    sv_col("collencoding", DataType::Int4),
                    sv_col("collcollate", DataType::Text),
                    sv_col("collctype", DataType::Text),
                    sv_col("colliculocale", DataType::Text),
                ],
            },
            description: "PG-compat collation catalogue".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_rewrite".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("rulename", DataType::Text),
                    sv_col("ev_class", DataType::Int4),
                    sv_col("ev_type", DataType::Text),
                    sv_col("ev_enabled", DataType::Text),
                    sv_col("is_instead", DataType::Boolean),
                    sv_col("ev_qual", DataType::Text),
                    sv_col("ev_action", DataType::Text),
                ],
            },
            description: "PG-compat rule/rewrite catalogue".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_depend".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("classid", DataType::Int4),
                    sv_col("objid", DataType::Int4),
                    sv_col("objsubid", DataType::Int4),
                    sv_col("refclassid", DataType::Int4),
                    sv_col("refobjid", DataType::Int4),
                    sv_col("refobjsubid", DataType::Int4),
                    sv_col("deptype", DataType::Text),
                ],
            },
            description: "PG-compat object dependency catalogue".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_extension".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("extname", DataType::Text),
                    sv_col("extowner", DataType::Int4),
                    sv_col("extnamespace", DataType::Int4),
                    sv_col("extrelocatable", DataType::Boolean),
                    sv_col("extversion", DataType::Text),
                    sv_col("extconfig", DataType::Text),
                    sv_col("extcondition", DataType::Text),
                ],
            },
            description: "PG-compat installed extensions catalogue".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "pg_available_extensions".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("name", DataType::Text),
                    sv_col("default_version", DataType::Text),
                    sv_col("installed_version", DataType::Text),
                    sv_col("comment", DataType::Text),
                ],
            },
            description: "PG-compat available virtual extensions catalogue".to_string(),
        });

        // pg_attrdef — column-default catalogue. KanttBan #23
        // (v3.31.1 phase 1): drizzle-kit's getColumnsInfoQuery joins
        // here in an EXISTS subquery to detect SERIAL columns. Empty
        // stub means the EXISTS is false → drizzle's SERIAL-detection
        // CASE falls through to format_type, which is what we want.
        // Phase 2 populates from real column defaults to make the
        // SERIAL/IDENTITY detection accurate.
        self.register_view(SystemViewSchema {
            name: "pg_attrdef".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("adrelid", DataType::Int4),
                    sv_col("adnum", DataType::Int2),
                    sv_col("adbin", DataType::Text),
                    sv_col("adsrc", DataType::Text),
                ],
            },
            description: "PG-compat column-default catalogue (empty stub; phase-2 will populate)".to_string(),
        });

        // pg_database — \l, ORM connection introspection. Minimal
        // implementation returns only the implicit 'heliosdb' row;
        // tenant enumeration (the v3.25 CREATE DATABASE wrap) needs
        // EmbeddedDatabase access which the registry execute()
        // signature doesn't expose today — flag for v3.31.x follow-up.
        self.register_view(SystemViewSchema {
            name: "pg_database".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("oid", DataType::Int4),
                    sv_col("datname", DataType::Text),
                    sv_col("datdba", DataType::Int4),
                    sv_col("encoding", DataType::Int4),
                    sv_col("datcollate", DataType::Text),
                    sv_col("datctype", DataType::Text),
                    sv_col("datistemplate", DataType::Boolean),
                    sv_col("datallowconn", DataType::Boolean),
                    sv_col("datconnlimit", DataType::Int4),
                    sv_col("dattablespace", DataType::Int4),
                ],
            },
            description: "PG-compat database list (registry-stub; tenant enumeration deferred)".to_string(),
        });

        self.register_view(SystemViewSchema {
            name: "hdb_code_languages".to_string(),
            schema: Schema {
                columns: vec![
                    Column {
                        name: "name".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                    Column {
                        name: "source".to_string(),
                        data_type: DataType::Text,
                        nullable: false,
                        primary_key: false,
                        source_table: None,
                        source_table_name: None,
                        default_expr: None,
                        unique: false,
                        storage_mode: ColumnStorageMode::Default,
                    },
                ],
            },
            description: "Lists every tree-sitter grammar the indexer can parse".to_string(),
        });

        // sprinter f4f5d450e816: pg_stat_activity — one row per LIVE backend.
        //
        // This registry (`sql::phase3::SystemViewRegistry`) is the one the
        // planner and the executor scan; an older second registry (since
        // deleted) also declared a `pg_stat_activity`, but nothing routed SQL to
        // it, so `SELECT * FROM pg_stat_activity` simply did not resolve. It has to
        // exist here for `pg_backend_pid()` to be joinable at all, which is the
        // whole point of the function: `... WHERE pid = pg_backend_pid()` is how
        // a pool, a health check and a test suite prove statement A and
        // statement B ran on the same backend.
        //
        // Column set and order are PostgreSQL's. `query` is always NULL and `state` is
        // reported per the executor's own row only: stamping the current
        // statement text onto shared state for EVERY statement would be a wire
        // hot-path cost paid by workloads that never read this view.
        self.register_view(SystemViewSchema {
            name: "pg_stat_activity".to_string(),
            schema: Schema {
                columns: vec![
                    sv_col("datid", DataType::Int4),
                    sv_col("datname", DataType::Text),
                    sv_col("pid", DataType::Int4),
                    sv_col("usesysid", DataType::Int4),
                    sv_col("usename", DataType::Text),
                    sv_col("application_name", DataType::Text),
                    sv_col("client_addr", DataType::Text),
                    sv_col("client_port", DataType::Int4),
                    sv_col("backend_start", DataType::Timestamp),
                    sv_col("state_change", DataType::Timestamp),
                    sv_col("state", DataType::Text),
                    sv_col("query", DataType::Text),
                    // Who is administering: the listener the session arrived
                    // on and how it logged in (`crate::admin`). After
                    // PostgreSQL's columns, so positions before them hold.
                    sv_col("listener", DataType::Text),
                    sv_col("auth_method", DataType::Text),
                ],
            },
            description: "One row per live backend (connection), joinable on pg_backend_pid()".to_string(),
        });

        // pg_cursors: the SQL cursors the session reading it has open.
        self.register_view(SystemViewSchema {
            name: "pg_cursors".to_string(),
            schema: crate::cursor::pg_cursors_schema(),
            description: "The cursors this session has open (DECLARE ... CURSOR)".to_string(),
        });

        // pg_prepared_statements: what the session reading it has prepared.
        self.register_view(SystemViewSchema {
            name: "pg_prepared_statements".to_string(),
            schema: crate::sql_prepared::pg_prepared_statements_schema(),
            description: "The prepared statements of this session (PREPARE and the protocol's Parse)".to_string(),
        });

        // v07.2: pg_settings — one row per parameter of the ONE registry
        // (`sql::params`), PostgreSQL's column set, this session's values. The
        // embedded engine had no pg_settings at all, and the wire answered
        // four canned rows (one of them a wrong server_version).
        self.register_view(SystemViewSchema {
            name: "pg_settings".to_string(),
            schema: Schema {
                columns: crate::sql::params::PG_SETTINGS_COLUMNS
                    .iter()
                    .map(|name| {
                        let data_type = if *name == "pending_restart" {
                            DataType::Boolean
                        } else {
                            DataType::Text
                        };
                        sv_col(name, data_type)
                    })
                    .collect(),
            },
            description: "Run-time parameters: one row per setting SHOW and current_setting() know".to_string(),
        });

        // The canonical `hdb_*` views of the dictionary foundation:
        // `hdb_dictionary`, and `hdb_features` (v07.6: the Cargo features this
        // binary contains; `heliosdb_features` is its alias).
        crate::sql::dict::dictionary::register(self);
    }

    /// Register a system view
    pub(crate) fn register_view(&mut self, view: SystemViewSchema) {
        self.views.insert(view.name.clone(), view);
    }

    /// Every registered view with its description, in no particular order.
    pub fn described_views(&self) -> Vec<(&str, &str)> {
        self.views
            .values()
            .map(|view| (view.name.as_str(), view.description.as_str()))
            .collect()
    }
}

/// KanttBan #23 (v3.31.1 phase 2): map a Nano DataType to the
/// canonical PG udt_name string. Matches `format_pg_type_oid` in
/// `src/sql/evaluator.rs` (different surface, same OID-to-name
/// table) — kept in sync by convention.
fn format_pg_type_name(dt: &DataType) -> String {
    match dt {
        DataType::Boolean => "bool".into(),
        DataType::Int2 => "int2".into(),
        DataType::Int4 => "int4".into(),
        DataType::Int8 => "int8".into(),
        DataType::Float4 => "float4".into(),
        DataType::Float8 => "float8".into(),
        DataType::Numeric => "numeric".into(),
        DataType::Varchar(_) => "varchar".into(),
        DataType::Text => "text".into(),
        DataType::Char(_) => "bpchar".into(),
        DataType::Bytea => "bytea".into(),
        DataType::Date => "date".into(),
        DataType::Time => "time".into(),
        DataType::Timestamp => "timestamp".into(),
        DataType::Timestamptz => "timestamptz".into(),
        DataType::Interval => "interval".into(),
        DataType::Uuid => "uuid".into(),
        DataType::Json => "json".into(),
        DataType::Jsonb => "jsonb".into(),
        DataType::Array(inner) => format!("_{}", format_pg_type_name(inner)),
        DataType::Vector(_) => "vector".into(),
        DataType::TsVector => "tsvector".into(),
        DataType::TsQuery => "tsquery".into(),
        dt => dt.to_string().to_ascii_lowercase(),
    }
}

/// Build a non-PK, non-unique nullable column with default storage —
/// the shape system-view columns take. Reduces the per-column boilerplate
/// from 9 fields to 2.
#[inline]
fn sv_col(name: &str, data_type: DataType) -> Column {
    Column {
        name: name.to_string(),
        data_type,
        nullable: true,
        primary_key: false,
        source_table: None,
        source_table_name: None,
        default_expr: None,
        unique: false,
        storage_mode: ColumnStorageMode::Default,
    }
}

/// One PostgreSQL built-in type, as `pg_type` reports it (HDB-011).
///
/// `array_oid` is the OID of this type's `_<name>` array type, or `0` for the
/// pseudo-types and for `vector`, which have no array form.
struct BuiltinType {
    name: &'static str,
    oid: i32,
    array_oid: i32,
    len: i16,
    byval: bool,
    category: &'static str,
    preferred: bool,
    delim: &'static str,
}

/// The authoritative `pg_type` inventory (HDB-011).
///
/// Every OID here is PostgreSQL's real OID, so a client that hard-codes
/// `int4 = 23` — or that resolves an unfamiliar RowDescription OID by querying
/// `pg_type` — gets the same answer it would get from PostgreSQL. Each entry
/// with a non-zero `array_oid` additionally emits its array type `_<name>`:
/// the array row carries `typelem` = the element type's OID and `typarray` = 0,
/// so `typarray`/`typelem` round-trip in both directions. Nano's own `vector`
/// type is listed as an ordinary base row — on a PRIVATE user-band OID
/// (16385), since PostgreSQL has no `vector` and the OID it used to take
/// (3614) is PostgreSQL's `tsvector` (HDB-002).
///
/// User-defined types are NOT represented: enum labels are stored under a
/// per-name catalog key with no list accessor, and `CREATE DOMAIN` is a
/// parse-and-accept no-op that persists nothing, so neither can be enumerated
/// from here without new catalog accessors.
const BUILTIN_TYPES: &[BuiltinType] = &[
    BuiltinType {
        name: "bool",
        oid: 16,
        array_oid: 1000,
        len: 1,
        byval: true,
        category: "B",
        preferred: true,
        delim: ",",
    },
    BuiltinType {
        name: "bytea",
        oid: 17,
        array_oid: 1001,
        len: -1,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "char",
        oid: 18,
        array_oid: 1002,
        len: 1,
        byval: true,
        category: "Z",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "name",
        oid: 19,
        array_oid: 1003,
        len: 64,
        byval: false,
        category: "S",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "int8",
        oid: 20,
        array_oid: 1016,
        len: 8,
        byval: true,
        category: "N",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "int2",
        oid: 21,
        array_oid: 1005,
        len: 2,
        byval: true,
        category: "N",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "int4",
        oid: 23,
        array_oid: 1007,
        len: 4,
        byval: true,
        category: "N",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "regproc",
        oid: 24,
        array_oid: 1008,
        len: 4,
        byval: true,
        category: "N",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "text",
        oid: 25,
        array_oid: 1009,
        len: -1,
        byval: false,
        category: "S",
        preferred: true,
        delim: ",",
    },
    BuiltinType {
        name: "oid",
        oid: 26,
        array_oid: 1028,
        len: 4,
        byval: true,
        category: "N",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "tid",
        oid: 27,
        array_oid: 1010,
        len: 6,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "xid",
        oid: 28,
        array_oid: 1011,
        len: 4,
        byval: true,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "cid",
        oid: 29,
        array_oid: 1012,
        len: 4,
        byval: true,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "json",
        oid: 114,
        array_oid: 199,
        len: -1,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "xml",
        oid: 142,
        array_oid: 143,
        len: -1,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "point",
        oid: 600,
        array_oid: 1017,
        len: 16,
        byval: false,
        category: "G",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "cidr",
        oid: 650,
        array_oid: 651,
        len: -1,
        byval: false,
        category: "I",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "float4",
        oid: 700,
        array_oid: 1021,
        len: 4,
        byval: true,
        category: "N",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "float8",
        oid: 701,
        array_oid: 1022,
        len: 8,
        byval: true,
        category: "N",
        preferred: true,
        delim: ",",
    },
    BuiltinType {
        name: "unknown",
        oid: 705,
        array_oid: 0,
        len: -2,
        byval: false,
        category: "X",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "money",
        oid: 790,
        array_oid: 791,
        len: 8,
        byval: true,
        category: "N",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "macaddr",
        oid: 829,
        array_oid: 1040,
        len: 6,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "inet",
        oid: 869,
        array_oid: 1041,
        len: -1,
        byval: false,
        category: "I",
        preferred: true,
        delim: ",",
    },
    BuiltinType {
        name: "bpchar",
        oid: 1042,
        array_oid: 1014,
        len: -1,
        byval: false,
        category: "S",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "varchar",
        oid: 1043,
        array_oid: 1015,
        len: -1,
        byval: false,
        category: "S",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "date",
        oid: 1082,
        array_oid: 1182,
        len: 4,
        byval: true,
        category: "D",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "time",
        oid: 1083,
        array_oid: 1183,
        len: 8,
        byval: true,
        category: "D",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "timestamp",
        oid: 1114,
        array_oid: 1115,
        len: 8,
        byval: true,
        category: "D",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "timestamptz",
        oid: 1184,
        array_oid: 1185,
        len: 8,
        byval: true,
        category: "D",
        preferred: true,
        delim: ",",
    },
    BuiltinType {
        name: "interval",
        oid: 1186,
        array_oid: 1187,
        len: 16,
        byval: false,
        category: "T",
        preferred: true,
        delim: ",",
    },
    BuiltinType {
        name: "timetz",
        oid: 1266,
        array_oid: 1270,
        len: 12,
        byval: false,
        category: "D",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "bit",
        oid: 1560,
        array_oid: 1561,
        len: -1,
        byval: false,
        category: "V",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "varbit",
        oid: 1562,
        array_oid: 1563,
        len: -1,
        byval: false,
        category: "V",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "numeric",
        oid: 1700,
        array_oid: 1231,
        len: -1,
        byval: false,
        category: "N",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "refcursor",
        oid: 1790,
        array_oid: 2201,
        len: -1,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "regclass",
        oid: 2205,
        array_oid: 2210,
        len: 4,
        byval: true,
        category: "N",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "regtype",
        oid: 2206,
        array_oid: 2211,
        len: 4,
        byval: true,
        category: "N",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "record",
        oid: 2249,
        array_oid: 2287,
        len: -1,
        byval: false,
        category: "P",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "cstring",
        oid: 2275,
        array_oid: 1263,
        len: -2,
        byval: false,
        category: "P",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "any",
        oid: 2276,
        array_oid: 0,
        len: 4,
        byval: true,
        category: "P",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "anyarray",
        oid: 2277,
        array_oid: 0,
        len: -1,
        byval: false,
        category: "P",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "void",
        oid: 2278,
        array_oid: 0,
        len: 4,
        byval: true,
        category: "P",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "uuid",
        oid: 2950,
        array_oid: 2951,
        len: 16,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    // HDB-002: PostgreSQL's real FTS types. Nano stores both as a JSON token
    // array, but they are declared, advertised and printed as themselves.
    BuiltinType {
        name: "tsvector",
        oid: 3614,
        array_oid: 3643,
        len: -1,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "tsquery",
        oid: 3615,
        array_oid: 3645,
        len: -1,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "jsonb",
        oid: 3802,
        array_oid: 3807,
        len: -1,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "int4range",
        oid: 3904,
        array_oid: 3905,
        len: -1,
        byval: false,
        category: "R",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "numrange",
        oid: 3906,
        array_oid: 3907,
        len: -1,
        byval: false,
        category: "R",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "tsrange",
        oid: 3908,
        array_oid: 3909,
        len: -1,
        byval: false,
        category: "R",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "tstzrange",
        oid: 3910,
        array_oid: 3911,
        len: -1,
        byval: false,
        category: "R",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "daterange",
        oid: 3912,
        array_oid: 3913,
        len: -1,
        byval: false,
        category: "R",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "int8range",
        oid: 3926,
        array_oid: 3927,
        len: -1,
        byval: false,
        category: "R",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "jsonpath",
        oid: 4072,
        array_oid: 4073,
        len: -1,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "regnamespace",
        oid: 4089,
        array_oid: 4090,
        len: 4,
        byval: true,
        category: "N",
        preferred: false,
        delim: ",",
    },
    // HDB-002: Nano's own `vector`. Every row above carries PostgreSQL's real
    // OID; this one cannot, because PostgreSQL has no `vector` type — it is an
    // extension type, and an extension type takes an OID from the first user
    // band (16384+) at install time, which is where pgvector itself typically
    // lands. It used to squat on 3614 here (PostgreSQL's `tsvector`) while the
    // wire advertised 1000 (PostgreSQL's `_bool`!) and pg_attribute reported
    // 25; `pg_type`, `get_type_oid` and `pg_attribute` now agree on 16385, while
    // the PG wire deliberately advertises `text` (25) — see
    // `handler::datatype_to_oid` for why. `typnamespace` is `public`
    // (2200) rather than `pg_catalog`, because that is where a CREATE
    // EXTENSION type lives — see `builtin_type_namespace`.
    BuiltinType {
        name: "lseg",
        oid: 601,
        array_oid: 1018,
        len: 32,
        byval: false,
        category: "G",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "path",
        oid: 602,
        array_oid: 1019,
        len: -1,
        byval: false,
        category: "G",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "box",
        oid: 603,
        array_oid: 1020,
        len: 32,
        byval: false,
        category: "G",
        preferred: false,
        delim: ";",
    },
    BuiltinType {
        name: "polygon",
        oid: 604,
        array_oid: 1027,
        len: -1,
        byval: false,
        category: "G",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "line",
        oid: 628,
        array_oid: 629,
        len: 24,
        byval: false,
        category: "G",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "circle",
        oid: 718,
        array_oid: 719,
        len: 24,
        byval: false,
        category: "G",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "macaddr8",
        oid: 774,
        array_oid: 775,
        len: 8,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "pg_lsn",
        oid: 3220,
        array_oid: 3221,
        len: 8,
        byval: true,
        category: "U",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "int4multirange",
        oid: 4451,
        array_oid: 6150,
        len: -1,
        byval: false,
        category: "M",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "nummultirange",
        oid: 4532,
        array_oid: 6151,
        len: -1,
        byval: false,
        category: "M",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "tsmultirange",
        oid: 4533,
        array_oid: 6152,
        len: -1,
        byval: false,
        category: "M",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "tstzmultirange",
        oid: 4534,
        array_oid: 6153,
        len: -1,
        byval: false,
        category: "M",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "datemultirange",
        oid: 4535,
        array_oid: 6155,
        len: -1,
        byval: false,
        category: "M",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "int8multirange",
        oid: 4536,
        array_oid: 6157,
        len: -1,
        byval: false,
        category: "M",
        preferred: false,
        delim: ",",
    },
    BuiltinType {
        name: "vector",
        oid: 16385,
        array_oid: 16386,
        len: -1,
        byval: false,
        category: "U",
        preferred: false,
        delim: ",",
    },
];

/// `typinput` / `typoutput` for a built-in type, spelled the way PostgreSQL
/// spells them. Most are `<name>in` / `<name>out`; the ones that are not are
/// listed explicitly (PostgreSQL uses `textin`/`textout` for `refcursor`, and
/// one shared `range_in`/`range_out` pair for every range type).
///
/// Every pair is `&'static str` — spelled out rather than `format!`ed —
/// because `execute_pg_type` runs on EVERY scan of the view and materialises
/// ~100 rows each time (HDB-011 review NIT-5). The `_` arm is unreachable for
/// the current table and is pinned as such by
/// `hdb011_pg_type_inventory_is_consistent`: a new `BUILTIN_TYPES` entry that
/// forgets to add itself here reports `unknownin`, which that test rejects.
fn builtin_type_io(name: &str) -> (&'static str, &'static str) {
    match name {
        // Regular `<name>in` / `<name>out`.
        "bool" => ("boolin", "boolout"),
        "bytea" => ("byteain", "byteaout"),
        "char" => ("charin", "charout"),
        "name" => ("namein", "nameout"),
        "int8" => ("int8in", "int8out"),
        "int2" => ("int2in", "int2out"),
        "int4" => ("int4in", "int4out"),
        "regproc" => ("regprocin", "regprocout"),
        "text" => ("textin", "textout"),
        "oid" => ("oidin", "oidout"),
        "tid" => ("tidin", "tidout"),
        "xid" => ("xidin", "xidout"),
        "cid" => ("cidin", "cidout"),
        "float4" => ("float4in", "float4out"),
        "float8" => ("float8in", "float8out"),
        "unknown" => ("unknownin", "unknownout"),
        "bpchar" => ("bpcharin", "bpcharout"),
        "varchar" => ("varcharin", "varcharout"),
        "regclass" => ("regclassin", "regclassout"),
        "regtype" => ("regtypein", "regtypeout"),
        "regnamespace" => ("regnamespacein", "regnamespaceout"),
        // Irregular spellings.
        "json" => ("json_in", "json_out"),
        "xml" => ("xml_in", "xml_out"),
        "point" => ("point_in", "point_out"),
        "cidr" => ("cidr_in", "cidr_out"),
        "money" => ("cash_in", "cash_out"),
        "macaddr" => ("macaddr_in", "macaddr_out"),
        "inet" => ("inet_in", "inet_out"),
        "date" => ("date_in", "date_out"),
        "time" => ("time_in", "time_out"),
        "timestamp" => ("timestamp_in", "timestamp_out"),
        "timestamptz" => ("timestamptz_in", "timestamptz_out"),
        "interval" => ("interval_in", "interval_out"),
        "timetz" => ("timetz_in", "timetz_out"),
        "bit" => ("bit_in", "bit_out"),
        "varbit" => ("varbit_in", "varbit_out"),
        "numeric" => ("numeric_in", "numeric_out"),
        "refcursor" => ("textin", "textout"),
        "record" => ("record_in", "record_out"),
        "cstring" => ("cstring_in", "cstring_out"),
        "any" => ("any_in", "any_out"),
        "anyarray" => ("anyarray_in", "anyarray_out"),
        "void" => ("void_in", "void_out"),
        "uuid" => ("uuid_in", "uuid_out"),
        "jsonb" => ("jsonb_in", "jsonb_out"),
        "jsonpath" => ("jsonpath_in", "jsonpath_out"),
        "tsvector" => ("tsvectorin", "tsvectorout"),
        "tsquery" => ("tsqueryin", "tsqueryout"),
        "vector" => ("vector_in", "vector_out"),
        "int4range" | "numrange" | "tsrange" | "tstzrange" | "daterange" | "int8range" => ("range_in", "range_out"),
        "int4multirange" | "nummultirange" | "tsmultirange" | "tstzmultirange" | "datemultirange"
        | "int8multirange" => ("multirange_in", "multirange_out"),
        "line" => ("line_in", "line_out"),
        "lseg" => ("lseg_in", "lseg_out"),
        "box" => ("box_in", "box_out"),
        "path" => ("path_in", "path_out"),
        "polygon" => ("poly_in", "poly_out"),
        "circle" => ("circle_in", "circle_out"),
        "macaddr8" => ("macaddr8_in", "macaddr8_out"),
        "pg_lsn" => ("pg_lsn_in", "pg_lsn_out"),
        _ => ("unknownin", "unknownout"),
    }
}

/// `typtype` for a built-in type, derived from its `typcategory` — in
/// PostgreSQL the two are not independent: category `P`/`X` is exactly the
/// pseudo-type set (`record`, `cstring`, `any`, `anyarray`, `void`,
/// `unknown`), category `R` is exactly the range set, and everything else in
/// this table is an ordinary base type.
///
/// HDB-011 review FIX-3: this used to be a hard-coded `'b'` for every base
/// row, so `WHERE typtype = 'r'` found none of the six range types and
/// `WHERE typtype = 'p'` none of the six pseudo-types — and a driver that
/// classifies by `typtype` (Npgsql's type loader branches on
/// `'b'`/`'r'`/`'m'`/`'e'`/`'d'`) misfiled every range as a base type.
/// Array rows are `'b'` like PostgreSQL's.
fn builtin_type_typtype(category: &str) -> &'static str {
    match category {
        "P" | "X" => "p",
        "R" => "r",
        "M" => "m",
        _ => "b",
    }
}

/// `typelem` for a NON-array built-in type: 0 for almost everything, since a
/// scalar has no element type. `point` is PostgreSQL's exception in this
/// inventory — it is a pair of `float8`s and reports `typelem = 701`
/// (HDB-011 review NIT-4). Array rows get their element OID in
/// `execute_pg_type` instead.
fn builtin_type_elem(name: &str) -> i32 {
    match name {
        "point" | "line" => 701,
        "lseg" | "box" => 600,
        _ => 0,
    }
}

/// `typcollation` for a built-in type: PostgreSQL's default collation (100)
/// for the collatable text family, 0 for everything else. An array type
/// inherits its element type's collation.
///
/// `name` is the exception PostgreSQL makes: it collates `C` (OID 950), not
/// the database default (HDB-011 review NIT-4).
fn builtin_type_collation(name: &str) -> i32 {
    match name {
        "name" => 950,
        "text" | "varchar" | "bpchar" | "char" => 100,
        _ => 0,
    }
}

/// `typnamespace` for a built-in type (HDB-002).
///
/// Every PostgreSQL built-in lives in `pg_catalog` (OID 11). Nano's `vector`
/// does not: it is the shape of a `CREATE EXTENSION` type, and pgvector
/// installs `vector` into `public` (OID 2200). A client that resolves the
/// type by `(nspname, typname)` — which is how extension types are looked up,
/// precisely because their OIDs are not fixed — must find it there.
fn builtin_type_namespace(name: &str) -> i32 {
    match name {
        "vector" | "_vector" => 2200,
        _ => 11,
    }
}

/// Canonical virtual extensions surfaced in `pg_available_extensions` and `CREATE EXTENSION`.
pub(crate) const AVAILABLE_PG_EXTENSIONS: &[(&str, &str, &str)] = &[
    ("plpgsql", "1.0", "PL/pgSQL procedural language"),
    (
        "vector",
        "0.8.0",
        "vector data type and HNSW/PQ approximate nearest neighbor search",
    ),
    ("uuid-ossp", "1.1", "generate universally unique identifiers (UUIDs)"),
    ("pgcrypto", "1.3", "cryptographic functions"),
    (
        "pg_trgm",
        "1.6",
        "text similarity measurement and index searching based on trigrams",
    ),
    (
        "fuzzystrmatch",
        "1.2",
        "determine similarities and distance between strings",
    ),
    ("unaccent", "1.1", "text search dictionary that removes accents"),
    ("citext", "1.6", "data type for case-insensitive character strings"),
    ("hstore", "1.8", "data type for storing sets of (key, value) pairs"),
    ("ltree", "1.3", "data type for hierarchical tree-like structures"),
    (
        "intarray",
        "1.5",
        "functions, operators, and index support for 1-D arrays of integers",
    ),
    ("btree_gist", "1.7", "support for indexing common datatypes in GiST"),
    ("btree_gin", "1.3", "support for indexing common datatypes in GIN"),
    (
        "postgis",
        "3.5.0",
        "PostGIS geometry and geography spatial types and functions (pure Rust)",
    ),
    (
        "postgis_core",
        "3.5.0",
        "PostGIS core geometry and geography spatial types and functions (pure Rust)",
    ),
];

/// Deterministic user/object OID in `50_000..99_000`, disjoint from built-ins and `DictOids`.
pub(crate) fn pg_user_object_oid(tag: u8, name: &str) -> i32 {
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325 ^ u64::from(tag);
    for b in name.to_ascii_lowercase().bytes() {
        hash ^= u64::from(b);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    50_000 + i32::try_from(hash % 49_000).unwrap_or(0)
}

fn builtin_type_name_to_oid(name: &str) -> i32 {
    let lower = name
        .trim()
        .strip_prefix("pg_catalog.")
        .unwrap_or(name.trim())
        .trim_matches('"')
        .to_ascii_lowercase();
    let canon = match lower.as_str() {
        "int" | "integer" | "serial" => "int4",
        "bigint" | "bigserial" => "int8",
        "smallint" | "smallserial" => "int2",
        "boolean" => "bool",
        "real" => "float4",
        "double precision" => "float8",
        "decimal" => "numeric",
        "character varying" => "varchar",
        "character" => "bpchar",
        "timestamp without time zone" => "timestamp",
        "timestamp with time zone" => "timestamptz",
        "time without time zone" => "time",
        "time with time zone" => "timetz",
        other => other,
    };
    BUILTIN_TYPES.iter().find(|t| t.name == canon).map_or(25, |t| t.oid)
}

// Relation, index, sequence, view and constraint identifiers are derived
// from names by `sql::dict::oid` (`DictOids`), the same in every producer:
// clients JOIN `pg_class.oid` to `pg_attribute.attrelid`, `pg_index.indrelid`
// and `pg_constraint.conrelid`, and an identifier must not move when another
// object is created or dropped.
const PG_PUBLIC_NAMESPACE_OID: i32 = 2200;

/// The catalogue (database) name every introspection surface reports. One
/// constant so `pg_database.datname`, `information_schema.catalog_name` and the
/// `*_catalog` columns can never drift apart.
const HELIOS_CATALOG_NAME: &str = "heliosdb";

/// The table `pg_class` lists under `oid`, if any.
pub(crate) fn pg_table_name_for_oid(storage: &StorageEngine, oid: i64) -> Option<String> {
    let target = i32::try_from(oid).ok()?;
    let oids = DictOids::load(storage, OidScope::Tables).ok()?;
    storage
        .catalog()
        .list_tables()
        .ok()?
        .into_iter()
        .find(|table| oids.table(table) == Some(target))
}

/// Spec R5.3 (review F11): how many more builds `pg_indexes` makes looking for two
/// consecutive ones that agree before it answers with the last.
const PG_INDEXES_READ_ATTEMPTS: usize = 3;

pub(crate) fn sorted_art_indexes(storage: &StorageEngine) -> Vec<(String, String, ArtIndexType, Vec<String>)> {
    let art = storage.art_indexes();
    let mut indexes = art.list_indexes();
    // sprinter 6bc4a4040eb7 (B3 fix pass): main's index of a table the session's
    // branch defined or dropped does not serve the branch's rows (a definition's
    // PRIMARY KEY / UNIQUE rows come from its schema, in the callers).
    let catalog = storage.catalog();
    indexes.retain(|(name, table, _, _)| {
        !table.contains('\x01') && !art.is_index_hidden(name) && !catalog.branch_overrides(table)
    });
    indexes.sort_by(|left, right| left.1.cmp(&right.1).then(left.0.cmp(&right.0)));
    indexes
}

/// sprinter cec8ab163448: HNSW / vector indexes live in a DIFFERENT registry
/// from ART indexes — `storage.vector_indexes()`, not `storage.art_indexes()`
/// — which is precisely why every catalogue surface built on
/// [`sorted_art_indexes`] reported a `CREATE INDEX … USING HNSW` index as not
/// existing at all.
///
/// Sorted by (table, index name) exactly like `sorted_art_indexes`, because
/// `list_all_metadata` walks a `HashMap` and would otherwise hand pg_class a
/// different OID to the same index on every call.
pub(crate) fn sorted_vector_indexes(storage: &StorageEngine) -> Vec<crate::storage::VectorIndexMetadata> {
    let mut indexes = storage.vector_indexes().list_all_metadata();
    // sprinter 6bc4a4040eb7 (B3 fix pass): main's vector index of a table the
    // session's branch defined or dropped does not serve the branch's rows.
    let catalog = storage.catalog();
    indexes.retain(|metadata| !catalog.branch_overrides(&metadata.table_name));
    indexes.sort_by(|left, right| left.table_name.cmp(&right.table_name).then(left.name.cmp(&right.name)));
    indexes
}

/// The pgvector operator class a vector index's distance metric corresponds
/// to. ONE spelling, shared by `pg_indexes.indexdef` and the `\d` / `\di`
/// wire shapes, so the two can never disagree about the same index.
pub(crate) fn vector_index_opclass(metadata: &crate::storage::VectorIndexMetadata) -> &'static str {
    match metadata.distance_metric() {
        crate::vector::DistanceMetric::Cosine => "vector_cosine_ops",
        crate::vector::DistanceMetric::L2 => "vector_l2_ops",
        crate::vector::DistanceMetric::InnerProduct => "vector_ip_ops",
    }
}

/// `pg_get_indexdef()` for a vector index, in pgvector's own spelling.
pub(crate) fn vector_indexdef(metadata: &crate::storage::VectorIndexMetadata) -> String {
    let (schema_name, bare_table) = crate::sql::Planner::split_schema_key(&metadata.table_name);
    format!(
        "CREATE INDEX {} ON {}.{} USING hnsw ({} {})",
        metadata.name,
        schema_name,
        bare_table,
        metadata.column_name,
        vector_index_opclass(metadata)
    )
}

/// Every schema name the catalogue surfaces: the three namespaces PostgreSQL
/// always exposes, plus every user schema — whether implied by a
/// `schema.table` storage key or DECLARED empty via `CREATE SCHEMA`
/// (`list_schemas` unions the `meta:schema:` markers).
///
/// ONE implementation shared by `pg_namespace` and
/// `information_schema.schemata`: before HC3 the wire served `schemata` from
/// three hardcoded rows while `pg_namespace` enumerated the real set, so
/// `CREATE SCHEMA app` was visible in one view and invisible in the other.
/// A `list_schemas` failure propagates — an unreadable catalogue must not be
/// reported as "this database has only the built-in schemas".
fn all_schema_names(storage: &StorageEngine) -> Result<std::collections::BTreeSet<String>> {
    use std::collections::BTreeSet;
    let mut all: BTreeSet<String> = BTreeSet::new();
    all.insert("pg_catalog".to_string());
    all.insert("information_schema".to_string());
    all.insert("public".to_string());
    for s in storage.catalog().list_schemas()? {
        all.insert(s);
    }
    Ok(all)
}

/// Every regular (non-materialised) view as `(schema, bare_name, metadata)`,
/// sorted by stored key so `pg_class` / `pg_attribute` view OIDs are stable for
/// a given catalogue state within a process.
///
/// Views are stored FLAT: `Planner::normalize_nontable_name` collapses
/// `app.v` to the bare key `v` (unlike tables, whose key is `schema.table`).
/// So the display schema comes from `ViewMetadata.creator_schema` — the
/// session `search_path` captured at CREATE — and only falls back to a dotted
/// key split (defensive) and then `public`. A pre-namespacing blob deserialises
/// with `creator_schema = None` via `LegacyViewMetadata` and therefore reports
/// `public`, which is exactly the schema it was created under.
pub(crate) fn sorted_views(storage: &StorageEngine) -> Result<Vec<(String, String, crate::storage::ViewMetadata)>> {
    let view_catalog = storage.view_catalog();
    let mut names = view_catalog.list_views()?;
    names.sort();
    let mut out = Vec::with_capacity(names.len());
    for name in names {
        let metadata = view_catalog.get_view(&name)?;
        let (schema_name, bare_name) = if name.contains('.') {
            crate::sql::Planner::split_schema_key(&name)
        } else {
            (
                metadata.creator_schema.clone().unwrap_or_else(|| "public".to_string()),
                name.clone(),
            )
        };
        out.push((schema_name, bare_name, metadata));
    }
    Ok(out)
}

/// Map a SERIAL/IDENTITY column's integer type to its synthetic
/// owned-sequence `(data_type, max_value)`. Non-integer columns (shouldn't
/// happen for an identity column) fall back to bigint.
fn serial_type_bounds(dt: &DataType) -> (&'static str, i64) {
    match dt {
        DataType::Int2 => ("smallint", i16::MAX as i64),
        DataType::Int4 => ("integer", i32::MAX as i64),
        _ => ("bigint", i64::MAX),
    }
}

fn pg_attnums(schema: &Schema, columns: &[String]) -> Vec<i32> {
    columns
        .iter()
        .filter_map(|wanted| {
            schema
                .columns
                .iter()
                .position(|col| col.name.eq_ignore_ascii_case(wanted))
                .map(|idx| idx as i32 + 1)
        })
        .collect()
}

fn pg_indkey(schema: &Schema, columns: &[String]) -> String {
    pg_attnums(schema, columns)
        .into_iter()
        .map(|attnum| attnum.to_string())
        .collect::<Vec<_>>()
        .join(" ")
}

fn pg_conkey(schema: &Schema, columns: &[String]) -> Value {
    let attnums = pg_attnums(schema, columns);
    if attnums.is_empty() {
        Value::Null
    } else {
        Value::String(format!(
            "{{{}}}",
            attnums
                .into_iter()
                .map(|attnum| attnum.to_string())
                .collect::<Vec<_>>()
                .join(",")
        ))
    }
}

fn pg_fk_action_code(action: crate::sql::ReferentialAction) -> &'static str {
    match action {
        crate::sql::ReferentialAction::NoAction => "a",
        crate::sql::ReferentialAction::Restrict => "r",
        crate::sql::ReferentialAction::Cascade => "c",
        crate::sql::ReferentialAction::SetNull => "n",
        crate::sql::ReferentialAction::SetDefault => "d",
    }
}

#[allow(clippy::too_many_arguments)]
fn push_pg_constraint_row(
    rows: &mut Vec<Tuple>,
    oids: &mut DictOids,
    seen: &mut HashSet<String>,
    table: &str,
    name: String,
    contype: &str,
    conrelid: i32,
    confrelid: Option<i32>,
    conindid: i32,
    conkey: Value,
    confkey: Value,
    on_update: Option<crate::sql::ReferentialAction>,
    on_delete: Option<crate::sql::ReferentialAction>,
    deferrable: bool,
    deferred: bool,
    validated: bool,
) {
    let seen_key = format!("{conrelid}:{name}");
    if !seen.insert(seen_key) {
        return;
    }

    let oid = oids.claim_constraint(table, &name);
    rows.push(Tuple::new(vec![
        Value::Int4(oid),
        Value::String(name),
        Value::Int4(PG_PUBLIC_NAMESPACE_OID),
        Value::String(contype.to_string()),
        Value::Int4(conrelid),
        confrelid.map(Value::Int4).unwrap_or(Value::Null),
        Value::Int4(conindid),
        conkey,
        confkey,
        on_update
            .map(pg_fk_action_code)
            .map(|code| Value::String(code.to_string()))
            .unwrap_or(Value::Null),
        on_delete
            .map(pg_fk_action_code)
            .map(|code| Value::String(code.to_string()))
            .unwrap_or(Value::Null),
        if contype == "f" {
            Value::String("s".to_string())
        } else {
            Value::Null
        },
        Value::Boolean(deferrable),
        Value::Boolean(deferred),
        Value::Boolean(validated),
    ]));
}

impl SystemViewRegistry {
    /// sprinter f4f5d450e816: the `pg_stat_activity` rows — one per backend of
    /// THIS open database registered in `session::scoped::live_backends()`.
    ///
    /// `pid` here is the SAME number `pg_backend_pid()` returns, because both
    /// read the one `SessionScopedState` the connection owns; a catalog that
    /// disagreed with the function would be worse than no catalog at all, since
    /// the join a client writes would silently return zero rows.
    ///
    /// # Scope — sprinter 32ed4b9e0002
    ///
    /// This used to scan the registry with NO filter, under a doc comment that
    /// stated the false premise out loud ("Nano has one database"). It does
    /// not: any library caller may hold two `EmbeddedDatabase` handles, and
    /// `cargo test` opens dozens. So database A's `pg_stat_activity` listed
    /// database B's backends — pid, `usename`, `application_name`,
    /// `client_addr`, `client_port` — to a principal with no connection to B.
    ///
    /// The answer is TWO mechanisms on two different axes, and the split is
    /// deliberate:
    ///
    /// * **Rows are scoped to the open database**, by
    ///   `StorageEngine::instance_id()` of the engine serving this very query.
    ///   This is NOT "filtering the view by database" in PostgreSQL's sense.
    ///   PostgreSQL's view is cluster-wide because one postmaster owns one
    ///   shared-memory backend array; it has no view into a SECOND postmaster,
    ///   and two open `EmbeddedDatabase`s in one process are two servers that
    ///   happen to share an address space, not two databases of one cluster.
    ///   Scoping here restores the view's real extent rather than narrowing it.
    /// * **Within this database every backend is still listed**, and what is
    ///   withheld is COLUMNS, exactly as `pg_stat_get_activity` withholds them:
    ///   a backend owned by a different login role reports NULL for
    ///   `client_addr`, `client_port`, `state`, the timestamps and `query`,
    ///   while `datid`, `datname`, `pid`, `usesysid`, `usename` and
    ///   `application_name` stay visible to everyone — PostgreSQL's own split.
    ///
    /// Masking is by ROLE and never by the database/tenant the connection
    /// named, and that is the whole reason PostgreSQL does it this way: the
    /// database in a startup packet is chosen by the CLIENT, and this server
    /// accepts the reserved names (`postgres`, `heliosdb`) from everyone
    /// without binding a tenant at all (`EmbeddedDatabase::bind_session_tenant`).
    /// A per-tenant row filter would therefore be bypassed by reconnecting with
    /// `dbname=postgres` — security theatre. The login identity is the only
    /// principal this server actually authenticates, so it is the only one the
    /// masking may turn on.
    ///
    /// Divergences from PostgreSQL, all deliberate and cheap-by-design:
    /// * `state` is `active` for the backend running THIS scan and `idle` for
    ///   every other one it may see — true at the instant of the scan for the
    ///   row that matters (your own), and not worth a per-statement write to
    ///   make exact for the others.
    /// * `query` is always NULL, for the same reason; PostgreSQL substitutes the
    ///   literal `<insufficient privilege>` when masking, which would imply a
    ///   query text is being withheld when there is none to withhold.
    /// * `datid` / `usesysid` are constants: this build reports no database or
    ///   role OIDs.
    fn execute_pg_stat_activity(ctx: &DictContext<'_>) -> Vec<Tuple> {
        let storage = ctx.storage();
        // The backend performing this scan. `session_scoped_state_tls` is the
        // per-statement handle the engine's `_for_session` entry points AND the
        // embedded funnels install (`SessionScopedStateGuard::install_if_absent`),
        // and reading it here is sound for the same reason the `state` column
        // already does: a system view is only ever executed from INSIDE
        // statement execution. There is no pre-parse wire interceptor for
        // `pg_stat_activity` (the PostgreSQL catalog handler deliberately
        // intercepts nothing here), so no caller reaches this ahead of the
        // guard.
        let viewer = crate::session_scoped_state_tls();
        let self_pid = viewer.as_ref().map(|s| s.backend_pid());
        // Compared RAW, before the `heliosdb` display fallback below: two
        // backends that have published no identity are the same principal (the
        // service user), which is what the fallback already tells the client.
        // `None` — a scan with no session context at all — matches no backend,
        // so every row masks. Fail closed.
        let viewer_role = viewer.as_ref().map(|s| s.username());
        crate::session::scoped::snapshot_live_backends(storage.instance_id())
            .into_iter()
            .map(|b| {
                let start = chrono::DateTime::from_timestamp(b.backend_start, 0).unwrap_or_default();
                // PostgreSQL's `HasPrivsOfRole(GetUserId(), beentry->st_userid)`:
                // your own backends, and every other backend of your own role.
                let own = self_pid == Some(b.pid) || viewer_role.as_deref() == Some(b.username.as_str());
                Tuple::new(vec![
                    Value::Int4(1),                        // datid
                    Value::String("heliosdb".to_string()), // datname
                    Value::Int4(b.pid),                    // pid
                    Value::Int4(1),                        // usesysid
                    // Empty == a connection that has not published a login
                    // identity (`create_session_unchecked`, the embedded
                    // funnels). Report the SAME documented service user
                    // `current_user` falls back to, so a client joining this row
                    // never sees the view and the scalar disagree.
                    Value::String(if b.username.is_empty() {
                        "heliosdb".to_string()
                    } else {
                        b.username
                    }), // usename
                    Value::String(b.application_name), // application_name
                    // --- masked for another role, exactly as pg_stat_get_activity does ---
                    if own {
                        b.client_addr.map(Value::String).unwrap_or(Value::Null)
                    } else {
                        Value::Null
                    },
                    if own {
                        b.client_port.map(Value::Int4).unwrap_or(Value::Null)
                    } else {
                        Value::Null
                    },
                    if own { Value::Timestamp(start) } else { Value::Null }, // backend_start
                    if own { Value::Timestamp(start) } else { Value::Null }, // state_change
                    if own {
                        Value::String(if self_pid == Some(b.pid) { "active" } else { "idle" }.to_string())
                    } else {
                        Value::Null
                    },
                    Value::Null, // query
                    // Shown for every backend, like `usename`: who is on the
                    // admin path is what an operator reads this view for.
                    b.listener.map_or(Value::Null, |name| Value::String(name.to_string())),
                    b.auth_method
                        .map_or(Value::Null, |name| Value::String(name.to_string())),
                ])
            })
            .collect()
    }

    /// Get system view schema
    pub fn get_schema(&self, view_name: &str) -> Option<&Schema> {
        self.views.get(view_name).map(|v| &v.schema)
    }

    /// Check if a view is a system view
    pub fn is_system_view(&self, view_name: &str) -> bool {
        self.views.contains_key(view_name)
    }

    /// List all system views
    pub fn list_views(&self) -> Vec<&str> {
        self.views.keys().map(|s| s.as_str()).collect()
    }

    /// Execute a system view query
    ///
    /// Queries storage metadata and returns results based on the view type
    ///
    /// `ctx` carries the storage engine and whatever else the database gave
    /// its producers: the routine and trigger registries, the tenant manager,
    /// the session running the statement.
    pub fn execute(&self, view_name: &str, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        if !self.is_system_view(view_name) {
            return Err(Error::query_execution(format!("Unknown system view: {}", view_name)));
        }
        let storage = ctx.storage();
        // The canonical `hdb_*` views are projections and joins of the views below.
        if let Some(rows) = crate::sql::dict::views::produce(self, view_name, ctx) {
            return rows;
        }

        match view_name {
            "pg_database_branches" => Self::execute_pg_database_branches(ctx),
            // sprinter f4f5d450e816: not catalog state — live connections are
            // process state. It takes `storage` all the same (sprinter
            // 32ed4b9e0002): the engine serving this query is what says WHICH
            // open database's backends the scan may see.
            "pg_stat_activity" => Ok(Self::execute_pg_stat_activity(ctx)),
            "pg_cursors" => Ok(crate::cursor::pg_cursors_rows()),
            "pg_prepared_statements" => Ok(crate::sql_prepared::pg_prepared_statements_rows()),
            "pg_mv_staleness" => Self::execute_pg_mv_staleness(ctx),
            "pg_vector_index_stats" => Self::execute_pg_vector_index_stats(ctx),
            // Read as a view (no arguments) it has no branches to compare: the
            // table function `pg_compare_branches(source, target [, table])`,
            // an alias of `hdb_branch_diff`, does the comparing.
            "pg_compare_branches" => Err(Error::query_execution(
                "pg_compare_branches takes two branch names: SELECT * FROM pg_compare_branches('source', 'target') \
                 (the same as hdb_branch_diff)",
            )),
            "pg_branch_stats" => Self::execute_pg_branch_stats(ctx),
            "pg_class" => Self::execute_pg_class(ctx),
            "pg_attribute" => Self::execute_pg_attribute(ctx),
            "pg_type" => Self::execute_pg_type(ctx),
            "pg_namespace" => Self::execute_pg_namespace(ctx),
            // HC4: role/privilege views are built by `sql::acl_views`, the
            // single row-builder shared with the PG-wire surface. They report
            // the persisted role/ACL catalog, which `crate::privileges`
            // enforces.
            "pg_user" => crate::sql::acl_views::pg_user_rows(&storage.catalog()),
            "pg_roles" => crate::sql::acl_views::pg_roles_rows(&storage.catalog()),
            "pg_authid" => crate::sql::acl_views::pg_authid_rows(&storage.catalog()),
            "information_schema.table_privileges" => crate::sql::acl_views::table_privileges_rows(&storage.catalog()),
            "information_schema.role_table_grants" => crate::sql::acl_views::role_table_grants_rows(&storage.catalog()),
            // Empty, each for the reason stated at registration: what they
            // would report is stored and enforced, and not surfaced here yet.
            "information_schema.column_privileges"
            | "information_schema.role_column_grants"
            | "information_schema.usage_privileges"
            | "information_schema.role_usage_grants"
            | "information_schema.role_routine_grants"
            | "information_schema.applicable_roles"
            | "information_schema.enabled_roles"
            | "information_schema.administrable_role_authorizations" => Ok(vec![]),
            "information_schema.tables" => Self::execute_information_schema_tables(ctx),
            "information_schema.schemata" => Self::execute_information_schema_schemata(ctx),
            "information_schema.catalog_name" => Self::execute_information_schema_catalog_name(),
            "information_schema.views" => Self::execute_information_schema_views(ctx),
            "information_schema.check_constraints" => Self::execute_information_schema_check_constraints(ctx),
            "information_schema.triggers" => {
                crate::sql::trigger_views::information_schema_triggers_rows(&ctx.storage().catalog())
            }
            "pg_trigger" => crate::sql::trigger_views::pg_trigger_rows(&ctx.storage().catalog()),
            "pg_views" => Self::execute_pg_views(ctx),
            "pg_indexes" => Self::execute_pg_indexes(ctx),
            "information_schema.sequences" => Self::execute_information_schema_sequences(ctx),
            "information_schema.table_constraints" => Self::execute_information_schema_table_constraints(ctx),
            "information_schema.key_column_usage" => Self::execute_information_schema_key_column_usage(ctx),
            "information_schema.constraint_column_usage" => {
                Self::execute_information_schema_constraint_column_usage(ctx)
            }
            "information_schema.referential_constraints" => {
                Self::execute_information_schema_referential_constraints(ctx)
            }
            "pg_database" => Self::execute_pg_database(ctx),
            // Empty-stub catalogue tables (v3.31.0 slice 5). Schema
            // already registered; rows are always empty because Nano
            // doesn't model these concepts.
            "pg_sequences" => Self::execute_pg_sequences(ctx),
            "pg_attrdef" => Self::execute_pg_attrdef(ctx),
            "pg_matviews" => Self::execute_pg_matviews(ctx),
            "pg_inherits" => Self::execute_pg_inherits(ctx.storage()),
            "pg_partitioned_table" => Self::execute_pg_partitioned_table(ctx.storage()),
            "hdb_partition_tiers" => Self::execute_hdb_partition_tiers(ctx.storage()),
            "hdb_vector_partitions" => Self::execute_hdb_vector_partitions(ctx.storage()),
            "hdb_community_partitions" => Self::execute_hdb_community_partitions(ctx.storage()),
            "hdb_community_rebalance" => Self::execute_hdb_community_rebalance(ctx.storage()),
            "hdb_curve_partitions" => Self::execute_hdb_curve_partitions(ctx.storage()),
            "pg_description" => comment_views::execute_pg_description(ctx.storage()),
            "pg_publication" | "pg_statistic_ext" => Ok(vec![]),
            // 5.0: policies are stored with the database (`crate::rls`).
            "pg_policies" => crate::rls::catalog::pg_policies_rows(ctx.storage()),
            "pg_policy" => {
                let oids = DictOids::load(ctx.storage(), OidScope::Tables)?;
                crate::rls::catalog::pg_policy_rows(ctx.storage(), &|table| oids.table(table))
            }
            // User functions and procedures, from the routine registry the
            // context carries.
            "pg_proc" => crate::sql::dict::routines::pg_proc_rows(ctx),
            // Empty for the reasons given at registration (HDB-011): no range
            // subtypes are registered, and enum types cannot be enumerated
            // from the catalog. A driver's `LEFT OUTER JOIN pg_range` / enum
            // introspection needs the RELATION to exist, not rows in it.
            "pg_range" => Self::execute_pg_range(ctx),
            "pg_enum" => Self::execute_pg_enum(ctx),
            "pg_index" => Self::execute_pg_index(ctx),
            "pg_constraint" => Self::execute_pg_constraint(ctx),
            "information_schema.columns" => Self::execute_information_schema_columns(ctx, None),
            // Compression monitoring views
            "heliosdb_compression_stats" => Self::execute_heliosdb_compression_stats(ctx),
            "heliosdb_pattern_stats" => Self::execute_heliosdb_pattern_stats(ctx),
            "heliosdb_compression_events" => Self::execute_heliosdb_compression_events(ctx),
            "heliosdb_config" => Self::execute_heliosdb_config(ctx),
            // HA Replication monitoring views
            "pg_replication_status" => Self::execute_pg_replication_status(),
            "pg_replication_standbys" => Self::execute_pg_replication_standbys(),
            "pg_replication_primary" => Self::execute_pg_replication_primary(),
            "pg_replication_metrics" => Self::execute_pg_replication_metrics(),
            // Spec P1.3: this node's replication posture and control data.
            "heliosdb_standby_status" => Ok(vec![Self::execute_heliosdb_standby_status(ctx)]),
            "pg_control_checkpoint" => Ok(vec![Self::execute_pg_control_checkpoint(ctx)]),
            // Spec P3.1: this node's archived WAL.
            "heliosdb_archived_wal" => Ok(Self::execute_heliosdb_archived_wal()),
            "heliosdb_archive_gaps" => Ok(Self::execute_heliosdb_archive_gaps()),
            "heliosdb_recovery_window" => Ok(vec![Self::execute_heliosdb_recovery_window()]),
            // ART index monitoring
            "heliosdb_art_indexes" => Self::execute_heliosdb_art_indexes(ctx),
            // SIMD capabilities
            "heliosdb_simd_capabilities" => Self::execute_heliosdb_simd_capabilities(),
            // Row cache stats
            "heliosdb_row_cache_stats" => Self::execute_heliosdb_row_cache_stats(ctx),
            // Read-hot-path lock-contention census (W3.1)
            "heliosdb_lock_census" => Self::execute_heliosdb_lock_census(),
            // Advisory locks currently held (spec 03), scoped to the open
            // database serving this query (sprinter 564e9ac1d762).
            "pg_advisory_locks" => Self::execute_pg_advisory_locks(ctx),
            // Per-statement-class write-volume census (W3.2)
            "heliosdb_write_volume" => Self::execute_heliosdb_write_volume(),
            // COPY fast-path phase-timing census (W3.4)
            "heliosdb_copy_phase_stats" => Self::execute_heliosdb_copy_phase_stats(),
            // Code-graph track grammar inventory.
            "hdb_code_languages" => Self::execute_hdb_code_languages(),
            // The dictionary's own listing, and the compiled features.
            "hdb_dictionary" => Ok(crate::sql::dict::dictionary::dictionary_rows(self)),
            "hdb_features" => Ok(crate::sql::dict::dictionary::features_rows(Some(ctx.storage()))),
            // v07.2: the one parameter registry.
            "pg_settings" => Ok(crate::sql::params::pg_settings_rows()
                .into_iter()
                .map(Tuple::new)
                .collect()),
            "pg_am" => Ok(Self::execute_pg_am()),
            "pg_collation" => Self::execute_pg_collation(ctx),
            "pg_rewrite" => Self::execute_pg_rewrite(ctx),
            "pg_depend" => Self::execute_pg_depend(ctx),
            "pg_extension" => Self::execute_pg_extension(ctx),
            "pg_available_extensions" => Self::execute_pg_available_extensions(ctx),
            "pg_tables" => crate::sql::dict::tables::pg_tables_rows(ctx),
            // A registered view without a producer is a defect, never an empty
            // answer: a view that is empty on purpose has its own arm above.
            _ => Err(Error::internal(format!(
                "system view '{view_name}' is registered but has no producer"
            ))),
        }
    }

    /// Execute `information_schema.columns` for one proven bare table name.
    /// The caller still evaluates the complete SQL predicate over these rows;
    /// this only avoids resolving unrelated table layouts while materializing
    /// the system view.
    pub(crate) fn execute_information_schema_columns_for_table(
        &self,
        ctx: &DictContext<'_>,
        table_name: &str,
    ) -> Result<Vec<Tuple>> {
        Self::execute_information_schema_columns(ctx, Some(table_name))
    }

    /// Materialise `hdb_code_languages`: one row per static
    /// `SupportedLanguage` variant + one row per
    /// runtime-registered grammar.  Sorted by name for stable
    /// output. Returns an empty set when the `code-graph` feature
    /// isn't compiled in.
    fn execute_hdb_code_languages() -> Result<Vec<Tuple>> {
        #[cfg(feature = "code-graph")]
        {
            use crate::code_graph::{parse, SupportedLanguage};
            let mut rows: Vec<(String, &'static str)> = SupportedLanguage::all()
                .iter()
                .map(|l| (l.as_str().to_string(), "static"))
                .collect();
            for name in parse::registered_grammars() {
                if let Some(idx) = rows.iter().position(|(n, _)| n == &name) {
                    rows[idx].1 = "runtime";
                } else {
                    rows.push((name, "runtime"));
                }
            }
            rows.sort_by(|a, b| a.0.cmp(&b.0));
            Ok(rows
                .into_iter()
                .map(|(n, s)| Tuple::new(vec![Value::String(n), Value::String(s.to_string())]))
                .collect())
        }
        #[cfg(not(feature = "code-graph"))]
        {
            Ok(vec![])
        }
    }

    /// Execute pg_database_branches() system view
    ///
    /// Returns information about all database branches
    fn execute_pg_database_branches(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let branches = storage.list_branches_for_catalog()?;
        let mut results = Vec::new();

        for branch in branches {
            let tuple = Tuple::new(vec![
                Value::String(branch.name.clone()),
                Value::Int8(branch.branch_id as i64),
                Value::Int8(branch.parent_id.map(|id| id as i64).unwrap_or(0)),
                // v10.2: wall-clock creation time, NULL when not recorded
                // (`created_at` is a logical counter, not a time).
                branch
                    .created_at_wall_clock()
                    .map(Value::Timestamp)
                    .unwrap_or(Value::Null),
                Value::Int8(branch.created_from_snapshot as i64),
                // Storage size is not measured: NULL, never 0-as-fact.
                Value::Null,
                Value::String(format!("{:?}", branch.state)),
                // v10.7: trailing, so the existing columns keep their positions.
                branch
                    .expires_at_unix_ms()
                    .and_then(chrono::DateTime::from_timestamp_millis)
                    .map(Value::Timestamp)
                    .unwrap_or(Value::Null),
                branch
                    .label()
                    .map(|l| Value::String(l.to_string()))
                    .unwrap_or(Value::Null),
            ]);
            results.push(tuple);
        }

        Ok(results)
    }

    /// Execute pg_mv_staleness() system view
    ///
    /// Returns staleness information for all materialized views
    fn execute_pg_mv_staleness(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let mv_catalog = storage.mv_catalog();
        let view_names = mv_catalog.list_views()?;
        let mut results = Vec::new();

        for view_name in view_names {
            match mv_catalog.get_view(&view_name) {
                Ok(metadata) => {
                    // Format base tables as JSON array string
                    let base_tables = format!(
                        "[{}]",
                        metadata
                            .base_tables
                            .iter()
                            .map(|t| format!("\"{}\"", t))
                            .collect::<Vec<_>>()
                            .join(", ")
                    );

                    // Calculate staleness
                    let last_update = metadata.last_refresh.map(|dt| dt.timestamp()).unwrap_or(0);

                    let staleness_sec = metadata.staleness_seconds().unwrap_or(0);

                    // Estimate pending changes (0 for now - would need change tracking)
                    let pending_changes = 0i64;

                    // Determine status
                    let status = if metadata.is_stale() {
                        "STALE"
                    } else if staleness_sec > 3600 {
                        "OUTDATED"
                    } else {
                        "FRESH"
                    };

                    let tuple = Tuple::new(vec![
                        Value::String(metadata.view_name.clone()),
                        Value::String(base_tables),
                        Value::Timestamp(chrono::DateTime::from_timestamp(last_update, 0).unwrap_or_default()),
                        Value::Int8(pending_changes),
                        Value::Int8(staleness_sec),
                        Value::String(status.to_string()),
                    ]);
                    results.push(tuple);
                }
                Err(e) => {
                    tracing::warn!("Failed to get metadata for view '{}': {}", view_name, e);
                    continue;
                }
            }
        }

        Ok(results)
    }

    /// Execute pg_vector_index_stats() system view
    ///
    /// Returns statistics for all vector indexes
    fn execute_pg_vector_index_stats(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let vector_indexes = storage.vector_indexes();
        let all_metadata = vector_indexes.list_all_metadata();
        let mut results = Vec::new();

        for metadata in all_metadata {
            // Get statistics for this index
            match vector_indexes.get_index_stats(&metadata.name) {
                Ok(stats) => {
                    let tuple = Tuple::new(vec![
                        Value::String(stats.index_name),
                        Value::Int8(stats.num_vectors),
                        Value::Int4(stats.dimensions),
                        Value::String(stats.quantization),
                        Value::Int8(stats.memory_bytes),
                        stats.recall_at_10.map(Value::Float8).unwrap_or(Value::Null),
                    ]);
                    results.push(tuple);
                }
                Err(e) => {
                    tracing::warn!("Failed to get stats for index '{}': {}", metadata.name, e);
                    continue;
                }
            }
        }

        Ok(results)
    }

    /// Execute pg_branch_stats() system view
    ///
    /// Returns detailed statistics for all database branches
    fn execute_pg_branch_stats(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let branches = storage.list_branches_for_catalog()?;
        let mut results = Vec::new();
        let to_i64 = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);

        for branch in branches {
            let is_main = branch.branch_id == crate::storage::branch_freeze::MAIN_LEVEL;
            let telemetry = if is_main {
                None
            } else {
                storage.branch_telemetry(&branch).ok()
            };
            let modified = telemetry.as_ref().and_then(|t| t.modified_rows).unwrap_or(0);
            let frozen = telemetry.as_ref().and_then(|t| t.frozen_bytes).unwrap_or(0);
            let live = telemetry.as_ref().map(|t| t.live_bytes).unwrap_or(0);
            let commits = telemetry.as_ref().and_then(|t| t.commit_count).unwrap_or(0);

            let (modified_keys, storage_bytes, commit_count) = if is_main {
                (Value::Null, Value::Null, Value::Null)
            } else if modified > 0 {
                (
                    Value::Int8(to_i64(modified)),
                    Value::Int8(to_i64(live.max(1))),
                    Value::Int8(to_i64(commits.max(1))),
                )
            } else if frozen > 0 {
                (Value::Null, Value::Int8(to_i64(live.max(1))), Value::Null)
            } else {
                (Value::Null, Value::Null, Value::Null)
            };

            let tuple = Tuple::new(vec![
                Value::String(branch.name.clone()),
                modified_keys,
                storage_bytes,
                commit_count,
                branch
                    .created_at_wall_clock()
                    .map(Value::Timestamp)
                    .unwrap_or(Value::Null),
                Value::Null,
            ]);
            results.push(tuple);
        }

        Ok(results)
    }

    /// `pg_inherits`: one row per partition or `INHERITS` child->parent link.
    fn execute_pg_inherits(storage: &StorageEngine) -> Result<Vec<Tuple>> {
        let catalog = storage.catalog();
        let tables = catalog.list_tables()?;
        let oids = DictOids::load(storage, OidScope::Relations)?;
        let mut rows = Vec::new();
        for table in &tables {
            let Some(child_oid) = oids.table(table) else {
                continue;
            };
            let Some(parent) = crate::storage::partition_catalog::parent_of(storage, table)? else {
                continue;
            };
            let Some(parent_oid) = oids.table(&parent) else {
                continue;
            };
            let is_pending = crate::storage::partition_catalog::detach_pending_ts(storage, table)?.is_some();
            rows.push(Tuple::new(vec![
                Value::Int4(child_oid),
                Value::Int4(parent_oid),
                Value::Int4(1),
                Value::Boolean(is_pending),
            ]));
        }
        // Index inheritance rows (partition index -> parent partitioned index).
        let idx_links = crate::storage::partition_catalog::all_index_parents(storage)?;
        if !idx_links.is_empty() {
            let defs = catalog.list_index_definitions()?;
            let mut by_name: HashMap<String, String> = HashMap::with_capacity(defs.len());
            for (name, def) in defs {
                by_name.insert(name, def.table_name);
            }
            for (child_idx, parent_idx) in idx_links {
                let (Some(child_tbl), Some(parent_tbl)) = (by_name.get(&child_idx), by_name.get(&parent_idx)) else {
                    continue;
                };
                if let (Some(child_oid), Some(parent_oid)) = (
                    oids.index(child_tbl, &child_idx),
                    oids.index(parent_tbl, &parent_idx),
                ) {
                    rows.push(Tuple::new(vec![
                        Value::Int4(child_oid),
                        Value::Int4(parent_oid),
                        Value::Int4(1),
                        Value::Boolean(false),
                    ]));
                }
            }
        }
        for (child, parents) in catalog.list_all_inherits()? {
            let Some(child_oid) = oids.table(&child) else {
                continue;
            };
            for (idx, parent) in parents.iter().enumerate() {
                let Some(parent_oid) = oids.table(parent) else {
                    continue;
                };
                let seqno = i32::try_from(idx + 1).unwrap_or(i32::MAX);
                rows.push(Tuple::new(vec![
                    Value::Int4(child_oid),
                    Value::Int4(parent_oid),
                    Value::Int4(seqno),
                    Value::Boolean(false),
                ]));
            }
        }
        Ok(rows)
    }

    /// `pg_partitioned_table`: strategy and key of every partitioned table.
    fn execute_pg_partitioned_table(storage: &StorageEngine) -> Result<Vec<Tuple>> {
        let tables = storage.catalog().list_tables()?;
        let oids = DictOids::load(storage, OidScope::Tables)?;
        let mut rows = Vec::new();
        for table in &tables {
            let Some(table_oid) = oids.table(table) else {
                continue;
            };
            let Some(record) = crate::storage::partition_catalog::key_record(storage, table)? else {
                continue;
            };
            let schema = storage.catalog().get_table_schema(table)?;
            let elems = record.key.effective_elems();
            let attrs: Vec<String> = elems
                .iter()
                .map(|elem| match &elem.column {
                    Some(c) => schema
                        .columns
                        .iter()
                        .position(|s| s.name.eq_ignore_ascii_case(c))
                        .map_or_else(|| "0".to_string(), |i| (i + 1).to_string()),
                    None => "0".to_string(),
                })
                .collect();
            let exprs: Vec<String> = elems.iter().filter_map(|e| e.expr_sql.clone()).collect();
            let partexprs = if exprs.is_empty() {
                Value::Null
            } else {
                Value::String(exprs.join(", "))
            };
            let default_oid = crate::storage::partition_catalog::partitioned_table(storage, table)?
                .and_then(|t| {
                    t.partitions
                        .iter()
                        .find(|p| p.bound.is_default())
                        .map(|p| p.name.clone())
                })
                .and_then(|name| oids.table(&name))
                .unwrap_or(0);
            rows.push(Tuple::new(vec![
                Value::Int4(table_oid),
                Value::String(record.key.strategy.pg_char().to_string()),
                Value::Int2(i16::try_from(elems.len()).unwrap_or(i16::MAX)),
                Value::Int4(default_oid),
                Value::String(attrs.join(" ")),
                partexprs,
            ]));
        }
        Ok(rows)
    }

    /// `hdb_partition_tiers`: lifecycle tier, vector precision, and live HNSW RAM usage per partition.
    fn execute_hdb_partition_tiers(storage: &StorageEngine) -> Result<Vec<Tuple>> {
        if !storage.has_partitions() {
            return Ok(Vec::new());
        }
        let catalog = storage.catalog();
        let tables = catalog.list_tables()?;
        let all_indexes = catalog.list_index_definitions()?;
        let vindexes = storage.vector_indexes();
        let mut rows = Vec::new();
        for table in &tables {
            let Some(pt) = crate::storage::partition_catalog::partitioned_table(storage, table)? else {
                continue;
            };
            let policy = crate::storage::partition_catalog::lifecycle_policy(storage, table)?;
            let policy_val = policy
                .as_ref()
                .map_or(Value::Null, |p| Value::String(p.to_sql()));
            let default_prec = policy
                .as_ref()
                .map_or(crate::sql::partition::TierPrecision::F32, |p| p.hot_precision);
            for part in &pt.partitions {
                let tier_state = crate::storage::partition_catalog::partition_tier(storage, &part.name)?;
                let (tier_str, prec_str, updated_val) = match tier_state {
                    Some(st) => (
                        st.tier.as_str(),
                        st.precision.as_str(),
                        Value::Int8(st.updated_at_unix_secs),
                    ),
                    None => (
                        crate::sql::partition::PartitionTier::Hot.as_str(),
                        default_prec.as_str(),
                        Value::Null,
                    ),
                };
                let mut vec_idx_count: i32 = 0;
                let mut vec_ram_bytes: i64 = 0;
                for (idx_name, def) in &all_indexes {
                    if def.table_name == part.name
                        && crate::storage::index_family(def.index_type.as_deref())
                            == Some(crate::storage::IndexFamily::Vector)
                        && vindexes.index_exists(idx_name)
                    {
                        vec_idx_count = vec_idx_count.saturating_add(1);
                        if let Ok(stats) = vindexes.get_index_stats(idx_name) {
                            vec_ram_bytes = vec_ram_bytes.saturating_add(stats.memory_bytes);
                        }
                    }
                }
                rows.push(Tuple::new(vec![
                    Value::String(table.clone()),
                    Value::String(part.name.clone()),
                    Value::String(tier_str.to_string()),
                    Value::String(prec_str.to_string()),
                    Value::Int4(vec_idx_count),
                    Value::Int8(vec_ram_bytes),
                    policy_val.clone(),
                    updated_val,
                ]));
            }
        }
        Ok(rows)
    }

    /// `hdb_vector_partitions`: the clusters of each `PARTITION BY VECTOR` table.
    fn execute_hdb_vector_partitions(storage: &StorageEngine) -> Result<Vec<Tuple>> {
        use crate::sql::partition::PartitionBound;
        use crate::storage::partition_catalog::partitioned_tables;

        fn int4<T>(n: T) -> Value
        where
            i32: TryFrom<T>,
        {
            Value::Int4(i32::try_from(n).unwrap_or(i32::MAX))
        }
        fn int8<T>(n: T) -> Value
        where
            i64: TryFrom<T>,
        {
            Value::Int8(i64::try_from(n).unwrap_or(i64::MAX))
        }

        if !storage.has_partitions() {
            return Ok(Vec::new());
        }
        let mut rows = Vec::new();
        for table in partitioned_tables(storage)? {
            let (Some(spec), Some(centroids)) = (&table.vector_spec, &table.centroids) else {
                continue;
            };
            let points: std::collections::HashMap<u32, &[f32]> = centroids.clusters().into_iter().collect();
            for partition in &table.partitions {
                let PartitionBound::VectorCluster { cluster_id } = &partition.bound else {
                    continue;
                };
                rows.push(Tuple::new(vec![
                    Value::String(table.name.clone()),
                    Value::String(partition.name.clone()),
                    int4(*cluster_id),
                    Value::String(spec.metric.as_str().to_string()),
                    int4(centroids.dim()),
                    int8(storage.count_table_rows(&partition.name)?),
                    int4(spec.nprobe_default),
                    spec.auto_split_rows.map_or(Value::Null, int8),
                    Value::Boolean(points.contains_key(cluster_id)),
                    Value::Boolean(!centroids.unsettled.contains(cluster_id)),
                ]));
            }
        }
        Ok(rows)
    }

    /// `hdb_community_partitions`: partitions and entity/row counts for each `PARTITION BY COMMUNITY` table.
    fn execute_hdb_community_partitions(storage: &StorageEngine) -> Result<Vec<Tuple>> {
        use crate::sql::partition::PartitionBound;
        use crate::storage::partition_catalog::partitioned_tables;

        fn int4<T>(n: T) -> Value
        where
            i32: TryFrom<T>,
        {
            Value::Int4(i32::try_from(n).unwrap_or(i32::MAX))
        }
        fn int8<T>(n: T) -> Value
        where
            i64: TryFrom<T>,
        {
            Value::Int8(i64::try_from(n).unwrap_or(i64::MAX))
        }

        if !storage.has_partitions() {
            return Ok(Vec::new());
        }
        let mut rows = Vec::new();
        for table in partitioned_tables(storage)? {
            if table.community_spec.is_none() {
                continue;
            }
            let head = table.community.as_deref();
            for partition in &table.partitions {
                let PartitionBound::Community { id } = &partition.bound else {
                    continue;
                };
                let entities = head
                    .and_then(|h| h.entities.get(*id as usize).copied())
                    .unwrap_or(0);
                let settled = head.is_none_or(|h| !h.unsettled.contains(id));
                rows.push(Tuple::new(vec![
                    Value::String(table.name.clone()),
                    Value::String(partition.name.clone()),
                    int4(*id),
                    int8(entities),
                    int8(storage.count_table_rows(&partition.name)?),
                    Value::Boolean(settled),
                ]));
            }
        }
        Ok(rows)
    }

    /// `hdb_curve_partitions`: clusters and column zone summaries for each
    /// `PARTITION BY HILBERT` / `ZORDER` table.
    fn execute_hdb_curve_partitions(storage: &StorageEngine) -> Result<Vec<Tuple>> {
        use crate::privileges::gate::Gate;
        use crate::sql::partition::PartitionBound;
        use crate::storage::partition_catalog::partitioned_tables;
        use crate::storage::partition_curve::format_zones;

        fn int4<T>(n: T) -> Value
        where
            i32: TryFrom<T>,
        {
            Value::Int4(i32::try_from(n).unwrap_or(i32::MAX))
        }
        fn int8<T>(n: T) -> Value
        where
            i64: TryFrom<T>,
        {
            Value::Int8(i64::try_from(n).unwrap_or(i64::MAX))
        }

        if !storage.has_partitions() {
            return Ok(Vec::new());
        }
        let gate = Gate::current(storage)?;
        let mut rows = Vec::new();
        for table in partitioned_tables(storage)? {
            let (Some(spec), Some(cached)) = (&table.curve_spec, &table.curve_layout) else {
                continue;
            };
            let show_zones = match &gate {
                None => true,
                Some(g) => g.is_superuser() || g.require_relation_owner(&table.name).is_ok(),
            };
            let curve_name = cached.layout.kind.as_str();
            let zones_cache = if show_zones { Some(cached.zones()) } else { None };
            for partition in &table.partitions {
                let PartitionBound::VectorCluster { cluster_id } = &partition.bound else {
                    continue;
                };
                let zones_val = match zones_cache
                    .and_then(|z| format_zones(&cached.layout, z, &table.key.columns, *cluster_id))
                {
                    Some(text) => Value::String(text),
                    None => Value::Null,
                };
                rows.push(Tuple::new(vec![
                    Value::String(table.name.clone()),
                    Value::String(partition.name.clone()),
                    int4(*cluster_id),
                    Value::String(curve_name.to_string()),
                    int8(storage.count_table_rows(&partition.name)?),
                    Value::Boolean(!cached.layout.state.unsettled.contains(cluster_id)),
                    int8(spec.auto_split_rows),
                    zones_val,
                ]));
            }
        }
        Ok(rows)
    }

    /// `hdb_community_rebalance`: active phase and latest REBALANCE stats per `PARTITION BY COMMUNITY` table.
    fn execute_hdb_community_rebalance(storage: &StorageEngine) -> Result<Vec<Tuple>> {
        use crate::storage::partition_catalog::partitioned_tables;
        use chrono::TimeZone;

        fn int4<T>(n: T) -> Value
        where
            i32: TryFrom<T>,
        {
            Value::Int4(i32::try_from(n).unwrap_or(i32::MAX))
        }
        fn int8<T>(n: T) -> Value
        where
            i64: TryFrom<T>,
        {
            Value::Int8(i64::try_from(n).unwrap_or(i64::MAX))
        }

        if !storage.has_partitions() {
            return Ok(Vec::new());
        }
        let mut rows = Vec::new();
        let registry = storage.community_rebalance();
        for table in partitioned_tables(storage)? {
            let Some(spec) = &table.community_spec else {
                continue;
            };
            let head = table.community.as_deref();
            let last = head.and_then(|h| h.last.as_ref());
            let live = registry.active_snapshot(&table.name);
            let phase = live
                .as_ref()
                .map_or(Value::Null, |l| Value::String(l.phase.to_string()));
            let edges_read = live
                .as_ref()
                .map(|l| int8(l.edges_read))
                .or_else(|| last.map(|r| int8(r.edges)))
                .unwrap_or(Value::Null);
            let rows_moved = live
                .as_ref()
                .map(|l| int8(l.rows_moved))
                .or_else(|| last.map(|r| int8(r.rows_moved)))
                .unwrap_or(Value::Null);
            let algorithm = live
                .as_ref()
                .map(|l| Value::String(l.algorithm.clone()))
                .or_else(|| last.map(|r| Value::String(r.algorithm.clone())))
                .unwrap_or(Value::Null);
            let nodes = live
                .as_ref()
                .filter(|l| l.nodes > 0)
                .map(|l| int8(l.nodes))
                .or_else(|| last.map(|r| int8(r.nodes)))
                .unwrap_or(Value::Null);
            let edges = live
                .as_ref()
                .filter(|l| l.edges > 0)
                .map(|l| int8(l.edges))
                .or_else(|| last.map(|r| int8(r.edges)))
                .unwrap_or(Value::Null);
            let communities = last.map_or(Value::Null, |r| int4(r.communities));
            let modularity = last.map_or(Value::Null, |r| Value::Float8(r.modularity));
            let cut_before = last.map_or(Value::Null, |r| Value::Float8(r.cut_before));
            let cut_after = last.map_or(Value::Null, |r| Value::Float8(r.cut_after));
            let rebalanced_at = last
                .and_then(|r| chrono::Utc.timestamp_micros(r.finished_at).single())
                .map_or(Value::Null, Value::Timestamp);
            let unsettled = int4(head.map_or(0, |h| h.unsettled.len()));
            rows.push(Tuple::new(vec![
                Value::String(table.name.clone()),
                Value::String(spec.edges.clone()),
                int4(spec.partitions),
                phase,
                edges_read,
                rows_moved,
                algorithm,
                nodes,
                edges,
                communities,
                modularity,
                cut_before,
                cut_after,
                rebalanced_at,
                unsettled,
            ]));
        }
        Ok(rows)
    }

    /// Execute pg_class() system view
    ///
    /// Returns information about all tables, indexes, sequences, and views
    fn execute_pg_class(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let tables = catalog.list_tables()?;
        let oids = DictOids::load(storage, OidScope::Relations)?;
        let switches = crate::rls::catalog::table_switches(storage)?;
        let art_indexes = sorted_art_indexes(storage);
        let vec_indexes = sorted_vector_indexes(storage);
        let mut indexed_tables: HashSet<String> = HashSet::new();
        for (_, tbl, _, _) in &art_indexes {
            indexed_tables.insert(tbl.to_ascii_lowercase());
        }
        for meta in &vec_indexes {
            indexed_tables.insert(meta.table_name.to_ascii_lowercase());
        }
        let mut rules_tables: HashSet<String> = HashSet::new();
        for rule in catalog.list_all_rules()? {
            rules_tables.insert(rule.table_name.to_ascii_lowercase());
        }
        let mut results = Vec::new();

        for table_name in &tables {
            let Some(oid) = oids.table(table_name) else {
                continue;
            };
            // Schema namespacing: the storage key is `schema.table` for a
            // non-`public` table; `relname` is the BARE table (PostgreSQL keeps
            // the schema in `relnamespace`, not `relname`), so two coexisting
            // `a.t` / `b.t` both surface as `relname = 't'`.
            let partitioned = crate::storage::partition_catalog::key_record(storage, table_name)?.is_some();
            let bound = match crate::storage::partition_catalog::parent_of(storage, table_name)? {
                Some(_) => crate::storage::partition_catalog::bound_text(storage, table_name)?,
                None => None,
            };
            let security = switches.get(table_name).copied().unwrap_or_default();
            //
            // The table that stores a materialized view's rows is that view's
            // row here: relkind `m`, under the view's name and schema, with
            // the identifier `pg_attribute` gives its columns.
            let (relschema, relname, relkind) =
                match (is_internal_relation(table_name), materialized_view_of(table_name)) {
                    (Some(InternalKind::MaterializedViewData), Some(view)) => {
                        let (schema, name) = crate::sql::Planner::split_schema_key(view);
                        (schema, name, "m")
                    }
                    _ => {
                        let (schema, name) = crate::sql::Planner::split_schema_key(table_name);
                        (schema, name, if partitioned { "p" } else { "r" })
                    }
                };
            let reltuples = storage
                .art_indexes()
                .pk_index_len(table_name)
                .map_or(0.0_f32, |n| n as f32);
            let tbl_lower = table_name.to_ascii_lowercase();
            let relhasindex = indexed_tables.contains(&tbl_lower) || storage.art_indexes().has_pk(table_name);
            let relpersistence = if crate::sql::temp_tables::is_temp_key(table_name) {
                "t"
            } else {
                "p"
            };
            let relhasrules = rules_tables.contains(&tbl_lower);
            let tuple = Tuple::new(vec![
                Value::Int4(oid),       // oid
                Value::String(relname), // relname
                // relnamespace = the table's REAL schema oid (public tables map
                // to 2200; a `s.t` key maps to s's oid), via the shared map that
                // also fills pg_namespace.oid so JOINs line up.
                Value::Int4(crate::sql::Planner::schema_name_to_oid(&relschema)),
                Value::Int4(oid + 1000),                                 // reltype
                Value::String(relkind.to_string()),                      // relkind (r = table, p = partitioned, m = mv)
                Value::Int4(oid),                                        // relfilenode
                Value::Boolean(security.enabled),                        // relrowsecurity
                bound.clone().map(Value::String).unwrap_or(Value::Null), // relpartbound
                Value::Boolean(security.forced),                         // relforcerowsecurity
                Value::Boolean(bound.is_some()),                         // relispartition
                Value::Int4(10),                                         // relowner
                Value::Int4(if partitioned { 0 } else { 2 }),            // relam
                Value::Float4(reltuples),                                // reltuples
                Value::Boolean(relhasindex),                             // relhasindex
                Value::String(relpersistence.to_string()),               // relpersistence
                Value::Boolean(relhasrules),                             // relhasrules
            ]);
            results.push(tuple);
        }

        for (index_name, table_name, _index_type, _columns) in &art_indexes {
            let Some(oid) = oids.index(table_name, index_name) else {
                continue;
            };
            let is_part_root = crate::storage::partition_catalog::key_record(storage, table_name)?.is_some();
            let is_part_child =
                crate::storage::partition_catalog::index_parent(storage, index_name)?.is_some();
            let relkind = if is_part_root { "I" } else { "i" };
            results.push(Tuple::new(vec![
                Value::Int4(oid),
                Value::String(index_name.clone()),
                Value::Int4(PG_PUBLIC_NAMESPACE_OID),
                Value::Int4(0),
                Value::String(relkind.to_string()),
                Value::Int4(oid),
                Value::Boolean(false),
                Value::Null,                    // relpartbound
                Value::Boolean(false),          // relforcerowsecurity
                Value::Boolean(is_part_child),  // relispartition
                Value::Int4(10),                // relowner
                Value::Int4(403),               // relam (btree/ART)
                Value::Float4(0.0),             // reltuples
                Value::Boolean(false),          // relhasindex
                Value::String("p".to_string()), // relpersistence
                Value::Boolean(false),          // relhasrules
            ]));
        }

        // sprinter cec8ab163448: HNSW / vector indexes. They are relations of
        // relkind 'i' in PostgreSQL exactly like btree indexes are, and pgvector
        // changes nothing about that — but they are held in a SEPARATE registry
        // (`storage.vector_indexes()`), so the ART loop above walked straight
        // past them and `\d`, `\di` and every ORM that enumerates relations
        // through pg_class reported that the index did not exist. Their
        // identifiers are derived from table and index name, in a class of
        // their own, so they can never collide with an ART index's.
        for metadata in &vec_indexes {
            let Some(oid) = oids.vector_index(&metadata.table_name, &metadata.name) else {
                continue;
            };
            let (index_schema, _) = crate::sql::Planner::split_schema_key(&metadata.table_name);
            results.push(Tuple::new(vec![
                Value::Int4(oid),
                Value::String(metadata.name.clone()),
                Value::Int4(crate::sql::Planner::schema_name_to_oid(&index_schema)),
                Value::Int4(0),
                Value::String("i".to_string()),
                Value::Int4(oid),
                Value::Boolean(false),
                Value::Null,                    // relpartbound
                Value::Boolean(false),          // relforcerowsecurity
                Value::Boolean(false),          // relispartition
                Value::Int4(10),                // relowner
                Value::Int4(783),               // relam
                Value::Float4(0.0),             // reltuples
                Value::Boolean(false),          // relhasindex
                Value::String("p".to_string()), // relpersistence
                Value::Boolean(false),          // relhasrules
            ]));
        }

        // Sequences (relkind='S'): real CREATE SEQUENCE defs first, then
        // SERIAL/IDENTITY synthetic owned-sequence names, deduped by name so
        // pg_class never reports a sequence twice. A sequence's identifier
        // comes from its name.
        let mut seen_seq: HashSet<String> = HashSet::new();
        for def in catalog.list_sequences()? {
            if !seen_seq.insert(def.name.to_lowercase()) {
                continue;
            }
            let Some(oid) = oids.sequence(&def.name) else {
                continue;
            };
            results.push(Tuple::new(vec![
                Value::Int4(oid),                     // oid
                Value::String(def.name.clone()),      // relname
                Value::Int4(PG_PUBLIC_NAMESPACE_OID), // relnamespace
                Value::Int4(oid),                     // reltype
                Value::String("S".to_string()),       // relkind (S = sequence)
                Value::Int4(oid),                     // relfilenode
                Value::Boolean(false),                // relrowsecurity
                Value::Null,                          // relpartbound
                Value::Boolean(false),                // relforcerowsecurity
                Value::Boolean(false),                // relispartition
                Value::Int4(10),                      // relowner
                Value::Int4(0),                       // relam
                Value::Float4(1.0),                   // reltuples
                Value::Boolean(false),                // relhasindex
                Value::String("p".to_string()),       // relpersistence
                Value::Boolean(false),                // relhasrules
            ]));
        }
        for table_name in &tables {
            for col_name in crate::serial_columns::counted_columns(&catalog, table_name)? {
                let seq_name = format!("{table_name}_{col_name}_seq");
                if !seen_seq.insert(seq_name.to_lowercase()) {
                    continue;
                }
                let Some(oid) = oids.sequence(&seq_name) else {
                    continue;
                };
                results.push(Tuple::new(vec![
                    Value::Int4(oid),
                    Value::String(seq_name),
                    Value::Int4(PG_PUBLIC_NAMESPACE_OID),
                    Value::Int4(oid),
                    Value::String("S".to_string()),
                    Value::Int4(oid),
                    Value::Boolean(false),
                    Value::Null,                    // relpartbound
                    Value::Boolean(false),          // relforcerowsecurity
                    Value::Boolean(false),          // relispartition
                    Value::Int4(10),                // relowner
                    Value::Int4(0),                 // relam
                    Value::Float4(1.0),             // reltuples
                    Value::Boolean(false),          // relhasindex
                    Value::String("p".to_string()), // relpersistence
                    Value::Boolean(false),          // relhasrules
                ]));
            }
        }

        for (view_schema, view_name, _metadata) in sorted_views(storage)? {
            let Some(oid) = oids.view(&view_schema, &view_name) else {
                continue;
            };
            let nsp_oid = crate::sql::Planner::schema_name_to_oid(&view_schema);
            results.push(Tuple::new(vec![
                Value::Int4(oid),               // oid
                Value::String(view_name),       // relname (bare)
                Value::Int4(nsp_oid),           // relnamespace
                Value::Int4(0),                 // reltype
                Value::String("v".to_string()), // relkind (v = view)
                Value::Int4(0),                 // relfilenode (a view has no storage)
                Value::Boolean(false),          // relrowsecurity
                Value::Null,                    // relpartbound
                Value::Boolean(false),          // relforcerowsecurity
                Value::Boolean(false),          // relispartition
                Value::Int4(10),                // relowner
                Value::Int4(0),                 // relam
                Value::Float4(0.0),             // reltuples
                Value::Boolean(false),          // relhasindex
                Value::String("p".to_string()), // relpersistence
                Value::Boolean(true),           // relhasrules (_RETURN)
            ]));
        }

        Ok(results)
    }

    /// Execute pg_attribute() system view
    ///
    /// Returns information about all table columns and their attributes
    fn execute_pg_attribute(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let tables = catalog.list_tables()?;
        let oids = DictOids::load(storage, OidScope::Views)?;
        let mut results = Vec::new();

        for table_name in &tables {
            let Some(table_oid) = oids.table(table_name) else {
                continue;
            };
            // KanttBan #23 phase 2.4: cache the IDENTITY column list
            // for this table so we can set attidentity ('a' for GENERATED
            // ALWAYS, 'd' for the others) on the right rows. Empty / missing record → no identity cols
            // → every column gets attidentity = ''.
            let identity_cols = catalog.identity_record(table_name).unwrap_or_default();
            let statistics_targets = catalog.column_statistics_targets(table_name).unwrap_or_default();

            match catalog.get_table_schema(table_name) {
                Ok(schema) => {
                    for (col_idx, column) in schema.columns.iter().enumerate() {
                        let type_oid = Self::get_type_oid(&column.data_type);
                        let is_identity_col = identity_cols.iter().any(|c| c.eq_ignore_ascii_case(&column.name));
                        let ndims: i32 = match &column.data_type {
                            DataType::Array(_) => 1,
                            _ => 0,
                        };
                        let attidentity = match crate::serial_columns::kind_in(&identity_cols, &column.name) {
                            Some(crate::serial_columns::IdentityKind::Always) => "a",
                            _ if is_identity_col => "d",
                            _ => "",
                        };
                        let has_default = column.default_expr.is_some() || is_identity_col;
                        let is_generated =
                            crate::generated_columns::is_generated_default(column.default_expr.as_deref());
                        let tuple = Tuple::new(vec![
                            Value::Int4(table_oid),                                                   // attrelid
                            Value::String(column.name.clone()),                                       // attname
                            Value::Int4(type_oid),                                                    // atttypid
                            Value::Int4(-1),                                                          // attlen
                            Value::Boolean(!column.nullable),                                         // attnotnull
                            Value::Int4((col_idx + 1) as i32),                                        // attnum
                            Value::Int4(-1),                                                          // atttypmod
                            Value::Boolean(false),                                                    // attisdropped
                            Value::Int4(ndims),                                                       // attndims
                            Value::String(attidentity.into()),                                        // attidentity
                            Value::String(if is_generated { "s".into() } else { String::new() }),     // attgenerated
                            Value::Boolean(has_default),                                              // atthasdef
                            Value::Int4(0), // attcollation (default)
                            Value::Int4(statistics_targets.get(&column.name).copied().unwrap_or(-1)), // attstattarget
                        ]);
                        results.push(tuple);
                    }
                }
                Err(_) => {
                    // Skip tables we can't read schema for
                    continue;
                }
            }
        }

        // Columns of regular views. `attrelid` is the identifier `execute_pg_class`
        // gives the same view (both derive it from the view's schema and name), so
        // `pg_class ⨝ pg_attribute ON oid = attrelid` resolves. Without these
        // rows the relkind='v' entries above would describe a column-less
        // relation and psql `\d v` / SQLAlchemy column reflection would break.
        for (view_schema, view_name, metadata) in sorted_views(storage)? {
            let Some(view_oid) = oids.view(&view_schema, &view_name) else {
                continue;
            };
            for (col_idx, column) in metadata.schema.columns.iter().enumerate() {
                let type_oid = Self::get_type_oid(&column.data_type);
                let ndims: i32 = match &column.data_type {
                    DataType::Array(_) => 1,
                    _ => 0,
                };
                results.push(Tuple::new(vec![
                    Value::Int4(view_oid),              // attrelid
                    Value::String(column.name.clone()), // attname
                    Value::Int4(type_oid),              // atttypid
                    Value::Int4(-1),                    // attlen
                    Value::Boolean(!column.nullable),   // attnotnull
                    Value::Int4((col_idx + 1) as i32),  // attnum
                    Value::Int4(-1),                    // atttypmod
                    Value::Boolean(false),              // attisdropped
                    Value::Int4(ndims),                 // attndims
                    Value::String(String::new()),       // attidentity (never for a view)
                    Value::String(String::new()),       // attgenerated
                    Value::Boolean(false),              // atthasdef
                    Value::Int4(0),                     // attcollation
                    Value::Int4(-1),                    // attstattarget
                ]));
            }
        }

        Ok(results)
    }

    /// Execute the `pg_type` system view (HDB-011).
    ///
    /// One row per [`BUILTIN_TYPES`] entry in PostgreSQL's column order, plus
    /// the `_<name>` array row for every entry that declares an array OID. The
    /// value order below MUST match the column order registered in
    /// `register_phase3_views`.
    fn execute_pg_type(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let mut results = Vec::with_capacity(BUILTIN_TYPES.len() * 2 + 32);
        for t in BUILTIN_TYPES {
            let (typinput, typoutput) = builtin_type_io(t.name);
            let collation = builtin_type_collation(t.name);
            let namespace = builtin_type_namespace(t.name);
            results.push(Tuple::new(vec![
                Value::Int4(t.oid),                                          // oid
                Value::String(t.name.to_string()),                           // typname
                Value::Int4(namespace),                                      // typnamespace (11 = pg_catalog)
                Value::Int4(10),                                             // typowner = postgres
                Value::Int2(t.len),                                          // typlen
                Value::Boolean(t.byval),                                     // typbyval
                Value::String(builtin_type_typtype(t.category).to_string()), // typtype: b / r / m / p
                Value::String(t.category.to_string()),                       // typcategory
                Value::Boolean(t.preferred),                                 // typispreferred
                Value::Boolean(true),                                        // typisdefined
                Value::String(t.delim.to_string()),                          // typdelim
                Value::Int4(0),                                              // typrelid (not composite)
                Value::Int4(builtin_type_elem(t.name)),                      // typelem (point -> float8)
                Value::Int4(t.array_oid),                                    // typarray
                Value::String(typinput.to_string()),                         // typinput
                Value::String(typoutput.to_string()),                        // typoutput
                Value::Boolean(false),                                       // typnotnull
                Value::Int4(0),                                              // typbasetype (not a domain)
                Value::Int4(-1),                                             // typtypmod
                Value::Int4(0),                                              // typndims
                Value::Int4(collation),                                      // typcollation
                Value::Null,                                                 // typdefault
            ]));
            if t.array_oid != 0 {
                results.push(Tuple::new(vec![
                    Value::Int4(t.array_oid),               // oid
                    Value::String(format!("_{}", t.name)),  // typname
                    Value::Int4(namespace),                 // typnamespace (inherited)
                    Value::Int4(10),                        // typowner
                    Value::Int2(-1),                        // typlen (varlena)
                    Value::Boolean(false),                  // typbyval
                    Value::String("b".to_string()),         // typtype
                    Value::String("A".to_string()),         // typcategory = array
                    Value::Boolean(false),                  // typispreferred
                    Value::Boolean(true),                   // typisdefined
                    Value::String(t.delim.to_string()),     // typdelim
                    Value::Int4(0),                         // typrelid
                    Value::Int4(t.oid),                     // typelem -> element type
                    Value::Int4(0),                         // typarray
                    Value::String("array_in".to_string()),  // typinput
                    Value::String("array_out".to_string()), // typoutput
                    Value::Boolean(false),                  // typnotnull
                    Value::Int4(0),                         // typbasetype
                    Value::Int4(-1),                        // typtypmod
                    Value::Int4(0),                         // typndims
                    Value::Int4(collation),                 // typcollation (inherited)
                    Value::Null,                            // typdefault
                ]));
            }
        }

        let catalog = ctx.storage().catalog();
        for (enum_name, _) in catalog.list_enum_types()? {
            let oid = pg_user_object_oid(b'E', &enum_name);
            results.push(Tuple::new(vec![
                Value::Int4(oid),
                Value::String(enum_name),
                Value::Int4(PG_PUBLIC_NAMESPACE_OID),
                Value::Int4(10),
                Value::Int2(4),
                Value::Boolean(true),
                Value::String("e".to_string()),
                Value::String("E".to_string()),
                Value::Boolean(false),
                Value::Boolean(true),
                Value::String(",".to_string()),
                Value::Int4(0),
                Value::Int4(0),
                Value::Int4(0),
                Value::String("enum_in".to_string()),
                Value::String("enum_out".to_string()),
                Value::Boolean(false),
                Value::Int4(0),
                Value::Int4(-1),
                Value::Int4(0),
                Value::Int4(0),
                Value::Null,
            ]));
        }
        for dom in catalog.list_domains()? {
            let oid = pg_user_object_oid(b'D', &dom.name);
            let base_oid = Self::get_type_oid(&dom.base_type);
            let coll_oid = if dom.collation.is_some() { 100 } else { 0 };
            results.push(Tuple::new(vec![
                Value::Int4(oid),
                Value::String(dom.name),
                Value::Int4(PG_PUBLIC_NAMESPACE_OID),
                Value::Int4(10),
                Value::Int2(-1),
                Value::Boolean(false),
                Value::String("d".to_string()),
                Value::String("U".to_string()),
                Value::Boolean(false),
                Value::Boolean(true),
                Value::String(",".to_string()),
                Value::Int4(0),
                Value::Int4(0),
                Value::Int4(0),
                Value::String("domain_in".to_string()),
                Value::String("domain_out".to_string()),
                Value::Boolean(dom.not_null),
                Value::Int4(base_oid),
                Value::Int4(-1),
                Value::Int4(0),
                Value::Int4(coll_oid),
                dom.default_sql.map(Value::String).unwrap_or(Value::Null),
            ]));
        }
        for ut in catalog.list_user_types()? {
            let oid = pg_user_object_oid(b'U', &ut.name);
            let mut is_defined = true;
            let (typtype, category, typin, typout) = match &ut.kind {
                crate::storage::pg_objects::UserTypeKind::Shell => {
                    is_defined = false;
                    ("p", "P", "-", "-")
                }
                crate::storage::pg_objects::UserTypeKind::Base { .. } => ("b", "U", "base_in", "base_out"),
                crate::storage::pg_objects::UserTypeKind::Composite { .. } => ("c", "C", "record_in", "record_out"),
                crate::storage::pg_objects::UserTypeKind::Range { .. } => ("r", "R", "range_in", "range_out"),
            };
            results.push(Tuple::new(vec![
                Value::Int4(oid),
                Value::String(ut.name),
                Value::Int4(PG_PUBLIC_NAMESPACE_OID),
                Value::Int4(10),
                Value::Int2(-1),
                Value::Boolean(false),
                Value::String(typtype.to_string()),
                Value::String(category.to_string()),
                Value::Boolean(false),
                Value::Boolean(is_defined),
                Value::String(",".to_string()),
                Value::Int4(0),
                Value::Int4(0),
                Value::Int4(0),
                Value::String(typin.to_string()),
                Value::String(typout.to_string()),
                Value::Boolean(false),
                Value::Int4(0),
                Value::Int4(-1),
                Value::Int4(0),
                Value::Int4(0),
                Value::Null,
            ]));
        }
        Ok(results)
    }

    fn execute_pg_enum(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let mut rows = Vec::new();
        for (enum_name, labels) in ctx.storage().catalog().list_enum_types()? {
            let enumtypid = pg_user_object_oid(b'E', &enum_name);
            for (idx, label) in labels.iter().enumerate() {
                let oid = pg_user_object_oid(b'e', &format!("{enum_name}:{idx}:{label}"));
                rows.push(Tuple::new(vec![
                    Value::Int4(oid),
                    Value::Int4(enumtypid),
                    Value::Float4((idx + 1) as f32),
                    Value::String(label.clone()),
                ]));
            }
        }
        Ok(rows)
    }

    fn execute_pg_range(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        const BUILTIN_RANGES: &[(i32, i32, i32, i32, i32, i32)] = &[
            (3904, 23, 4451, 1978, 3914, 3922),
            (3926, 20, 4536, 3124, 3928, 3923),
            (3906, 1700, 4532, 3125, 0, 3924),
            (3908, 1114, 4533, 3128, 0, 3925),
            (3910, 1184, 4534, 3127, 0, 3929),
            (3912, 1082, 4535, 3122, 3915, 3930),
        ];
        let mut rows: Vec<Tuple> = BUILTIN_RANGES
            .iter()
            .map(
                |&(rngtypid, rngsubtype, rngmultitypid, rngsubopc, rngcanonical, rngsubdiff)| {
                    Tuple::new(vec![
                        Value::Int4(rngtypid),
                        Value::Int4(rngsubtype),
                        Value::Int4(rngmultitypid),
                        Value::Int4(0),
                        Value::Int4(rngsubopc),
                        Value::Int4(rngcanonical),
                        Value::Int4(rngsubdiff),
                    ])
                },
            )
            .collect();

        for ut in ctx.storage().catalog().list_user_types()? {
            if let crate::storage::pg_objects::UserTypeKind::Range { subtype, .. } = ut.kind {
                let rngtypid = pg_user_object_oid(b'U', &ut.name);
                let sub_oid = builtin_type_name_to_oid(&subtype);
                rows.push(Tuple::new(vec![
                    Value::Int4(rngtypid),
                    Value::Int4(sub_oid),
                    Value::Int4(0),
                    Value::Int4(0),
                    Value::Int4(0),
                    Value::Int4(0),
                    Value::Int4(0),
                ]));
            }
        }
        Ok(rows)
    }

    fn execute_pg_am() -> Vec<Tuple> {
        const AMS: &[(i32, &str, &str, &str)] = &[
            (2, "heap", "heap_tableam_handler", "t"),
            (403, "btree", "bthandler", "i"),
            (405, "hash", "hashhandler", "i"),
            (783, "gist", "gisthandler", "i"),
            (2742, "gin", "ginhandler", "i"),
            (3580, "brin", "brinhandler", "i"),
        ];
        AMS.iter()
            .map(|&(oid, name, handler, amtype)| {
                Tuple::new(vec![
                    Value::Int4(oid),
                    Value::String(name.to_string()),
                    Value::String(handler.to_string()),
                    Value::String(amtype.to_string()),
                ])
            })
            .collect()
    }

    fn execute_pg_collation(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        const BUILTINS: &[(i32, &str, i32, &str, bool, i32, &str, &str, &str)] = &[
            (100, "default", 11, "d", true, -1, "", "", ""),
            (950, "C", 11, "c", true, -1, "C", "C", ""),
            (951, "POSIX", 11, "c", true, -1, "POSIX", "POSIX", ""),
            (952, "ucs_basic", 11, "b", true, 6, "C", "C", ""),
            (953, "C.UTF-8", 11, "c", true, 6, "C.UTF-8", "C.UTF-8", ""),
            (954, "en_US.utf8", 11, "i", true, 6, "en_US.utf8", "en_US.utf8", "en-US"),
        ];
        let mut rows: Vec<Tuple> = BUILTINS
            .iter()
            .map(|&(oid, name, nsp, prov, det, enc, col, ctype, icu)| {
                Tuple::new(vec![
                    Value::Int4(oid),
                    Value::String(name.to_string()),
                    Value::Int4(nsp),
                    Value::Int4(10),
                    Value::String(prov.to_string()),
                    Value::Boolean(det),
                    Value::Int4(enc),
                    Value::String(col.to_string()),
                    Value::String(ctype.to_string()),
                    Value::String(icu.to_string()),
                ])
            })
            .collect();

        for c in ctx.storage().catalog().list_collations()? {
            let oid = pg_user_object_oid(b'O', &c.name);
            let prov = if c.provider.as_deref().is_some_and(|p| p.eq_ignore_ascii_case("icu")) {
                "i"
            } else {
                "c"
            };
            rows.push(Tuple::new(vec![
                Value::Int4(oid),
                Value::String(c.name),
                Value::Int4(PG_PUBLIC_NAMESPACE_OID),
                Value::Int4(10),
                Value::String(prov.to_string()),
                Value::Boolean(c.deterministic),
                Value::Int4(6),
                Value::String(c.lc_collate.unwrap_or_default()),
                Value::String(c.lc_ctype.unwrap_or_default()),
                Value::String(c.locale.unwrap_or_default()),
            ]));
        }
        Ok(rows)
    }

    fn execute_pg_rewrite(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let table_oids = DictOids::load(storage, OidScope::Tables)?;
        let mut rows = Vec::new();
        for (view_schema, view_name, _meta) in sorted_views(storage)? {
            let Some(rel_oid) = table_oids.view(&view_schema, &view_name) else {
                continue;
            };
            let rule_oid = pg_user_object_oid(b'R', &format!("{view_schema}.{view_name}._RETURN"));
            rows.push(Tuple::new(vec![
                Value::Int4(rule_oid),
                Value::String("_RETURN".to_string()),
                Value::Int4(rel_oid),
                Value::String("1".to_string()),
                Value::String("O".to_string()),
                Value::Boolean(true),
                Value::String(String::new()),
                Value::String("(SELECT)".to_string()),
            ]));
        }
        for r in catalog.list_all_rules()? {
            let ev_class = table_oids
                .table(&r.table_name)
                .or_else(|| {
                    let (s, v) = crate::sql::Planner::split_schema_key(&r.table_name);
                    table_oids.view(&s, &v)
                })
                .unwrap_or(0);
            let ev_type = match r.event.to_ascii_uppercase().as_str() {
                "SELECT" => "1",
                "UPDATE" => "2",
                "INSERT" => "3",
                "DELETE" => "4",
                _ => "1",
            };
            let rule_oid = pg_user_object_oid(b'R', &format!("{}.{}", r.table_name, r.name));
            rows.push(Tuple::new(vec![
                Value::Int4(rule_oid),
                Value::String(r.name),
                Value::Int4(ev_class),
                Value::String(ev_type.to_string()),
                Value::String(r.enabled.to_string()),
                Value::Boolean(r.instead),
                Value::String(r.where_sql.unwrap_or_default()),
                Value::String(r.actions_sql.join("; ")),
            ]));
        }
        Ok(rows)
    }

    fn execute_pg_depend(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let oids = DictOids::load(storage, OidScope::Indexes)?;
        let mut rows = Vec::new();
        for (index_name, table_name, _, _) in sorted_art_indexes(storage) {
            if let (Some(idx_oid), Some(tbl_oid)) = (oids.index(&table_name, &index_name), oids.table(&table_name)) {
                rows.push(Tuple::new(vec![
                    Value::Int4(1259),
                    Value::Int4(idx_oid),
                    Value::Int4(0),
                    Value::Int4(1259),
                    Value::Int4(tbl_oid),
                    Value::Int4(0),
                    Value::String("a".to_string()),
                ]));
            }
        }
        Ok(rows)
    }

    fn execute_pg_extension(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let mut installed: std::collections::BTreeMap<String, (String, String)> = std::collections::BTreeMap::new();
        installed.insert("plpgsql".to_string(), ("1.0".to_string(), "pg_catalog".to_string()));
        installed.insert("vector".to_string(), ("0.8.0".to_string(), "public".to_string()));
        for (name, ver, schema) in ctx.storage().catalog().list_extensions()? {
            installed.insert(name, (ver, schema));
        }
        let rows = installed
            .into_iter()
            .map(|(name, (ver, schema))| {
                let oid = match name.as_str() {
                    "plpgsql" => 13596,
                    "vector" => 16384,
                    _ => pg_user_object_oid(b'X', &name),
                };
                let nsp_oid = if schema.eq_ignore_ascii_case("pg_catalog") {
                    11
                } else {
                    crate::sql::Planner::schema_name_to_oid(&schema)
                };
                Tuple::new(vec![
                    Value::Int4(oid),
                    Value::String(name),
                    Value::Int4(10),
                    Value::Int4(nsp_oid),
                    Value::Boolean(true),
                    Value::String(ver),
                    Value::Null,
                    Value::Null,
                ])
            })
            .collect();
        Ok(rows)
    }

    fn execute_pg_available_extensions(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let mut installed: std::collections::HashMap<String, String> = std::collections::HashMap::new();
        installed.insert("plpgsql".to_string(), "1.0".to_string());
        installed.insert("vector".to_string(), "0.8.0".to_string());
        for (name, ver, _) in ctx.storage().catalog().list_extensions()? {
            installed.insert(name.to_ascii_lowercase(), ver);
        }
        let rows = AVAILABLE_PG_EXTENSIONS
            .iter()
            .map(|&(name, default_ver, comment)| {
                let inst_val = installed
                    .get(name)
                    .map(|v| Value::String(v.clone()))
                    .unwrap_or(Value::Null);
                Tuple::new(vec![
                    Value::String(name.to_string()),
                    Value::String(default_ver.to_string()),
                    inst_val,
                    Value::String(comment.to_string()),
                ])
            })
            .collect();
        Ok(rows)
    }

    /// Execute pg_namespace() system view
    ///
    /// Returns information about all schemas (namespaces).
    /// Always exposes `public` + `information_schema`; other
    /// schemas (`_hdb_code` / `_hdb_graph` / user-created) come
    /// from the catalog's `list_schemas()` materialisation.
    /// KanttBan #23 (v3.31.1 phase 2): synthesise pg_sequences rows
    /// for every IDENTITY / SERIAL column registered in the catalog.
    /// Nano doesn't model sequences as separate objects (synthetic
    /// row counters on the column), so we project one synthetic
    /// sequence per identity column with name `<table>_<col>_seq`.
    /// drizzle-kit's sequence-diff path treats these as existing
    /// objects → no spurious "missing sequence" diffs.
    fn execute_pg_sequences(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let mut rows = Vec::new();
        // Track the names we've already emitted so a real CREATE SEQUENCE and a
        // SERIAL/IDENTITY synthetic row never both surface the same name —
        // pg_dump would otherwise see doubles.
        let mut seen: HashSet<String> = HashSet::new();

        // (1) REAL sequences from the durable catalog: full fidelity from each
        // PersistedSequence + its high-water state.
        for def in catalog.list_sequences()? {
            // PostgreSQL's `last_value` is the value last OBTAINED, not the
            // reserved CACHE-block end. The durable state stores the block end
            // (`last_reserved`), which would overstate by up to `cache - 1` and,
            // worse, move BACKWARD after a CYCLE wrap. So prefer the exact
            // value this session actually served (tracked in the live runtime);
            // fall back to the durable high-water only when this session has not
            // advanced the sequence (e.g. just after a reopen) — the documented
            // cached-sequence gap. NULL until the first nextval (is_called).
            // sprinter d15933f528b0: `_on(storage, ..)` — the runtime map is
            // per-database, and this view must report THIS database's counter.
            let last_value = match crate::sql::sequences::peek_last_served_on(storage, &def.name) {
                Some(v) => Value::Int8(v),
                None => match catalog.get_sequence_state(&def.name)? {
                    Some(st) if st.is_called => Value::Int8(st.last_reserved),
                    _ => Value::Null, // never advanced yet (is_called == false)
                },
            };
            seen.insert(def.name.to_lowercase());
            rows.push(Tuple::new(vec![
                Value::String("public".into()),       // schemaname
                Value::String(def.name.clone()),      // sequencename
                Value::String("postgres".into()),     // sequenceowner
                Value::String(def.data_type.clone()), // data_type
                Value::Int8(def.start_value),         // start_value
                Value::Int8(def.min_value),           // min_value
                Value::Int8(def.max_value),           // max_value
                Value::Int8(def.increment_by),        // increment_by
                Value::Boolean(def.cycle),            // cycle
                Value::Int8(def.cache),               // cache_size
                last_value,                           // last_value
            ]));
        }

        // (2) SYNTHETIC owned sequences for SERIAL / IDENTITY columns, named
        // `<table>_<col>_seq`. Type/start/max reflect the column's real integer
        // type (next_row_id-backed, so last_value is NULL). Skip any name a real
        // sequence already owns.
        for table_name in catalog.list_tables()? {
            let schema = catalog.get_table_schema(&table_name).ok();
            for col_name in crate::serial_columns::counted_columns(&catalog, &table_name)? {
                let seq_name = format!("{table_name}_{col_name}_seq");
                if !seen.insert(seq_name.to_lowercase()) {
                    continue;
                }
                let (data_type, max_value) = schema
                    .as_ref()
                    .and_then(|s| s.columns.iter().find(|c| c.name.eq_ignore_ascii_case(&col_name)))
                    .map(|c| serial_type_bounds(&c.data_type))
                    .unwrap_or(("bigint", i64::MAX));
                rows.push(Tuple::new(vec![
                    Value::String("public".into()),   // schemaname
                    Value::String(seq_name),          // sequencename
                    Value::String("postgres".into()), // sequenceowner
                    Value::String(data_type.into()),  // data_type
                    Value::Int8(1),                   // start_value
                    Value::Int8(1),                   // min_value
                    Value::Int8(max_value),           // max_value
                    Value::Int8(1),                   // increment_by
                    Value::Boolean(false),            // cycle
                    Value::Int8(1),                   // cache_size
                    Value::Null,                      // last_value (synthetic counter)
                ]));
            }
        }
        Ok(rows)
    }

    /// information_schema.sequences (SQL-standard, 12 cols). PG excludes
    /// SERIAL/IDENTITY-owned sequences here, so this lists REAL CREATE SEQUENCE
    /// definitions only. Numeric metadata + the value columns are decimal
    /// STRINGS per the standard.
    fn execute_information_schema_sequences(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let mut rows = Vec::new();
        for def in catalog.list_sequences()? {
            let precision = match def.data_type.as_str() {
                "smallint" => 16,
                "integer" => 32,
                _ => 64, // bigint (default)
            };
            rows.push(Tuple::new(vec![
                Value::String("heliosdb".into()),                           // sequence_catalog
                Value::String("public".into()),                             // sequence_schema
                Value::String(def.name.clone()),                            // sequence_name
                Value::String(def.data_type.clone()),                       // data_type
                Value::Int4(precision),                                     // numeric_precision
                Value::Int4(2),                                             // numeric_precision_radix
                Value::Int4(0),                                             // numeric_scale
                Value::String(def.start_value.to_string()),                 // start_value
                Value::String(def.min_value.to_string()),                   // minimum_value
                Value::String(def.max_value.to_string()),                   // maximum_value
                Value::String(def.increment_by.to_string()),                // increment
                Value::String(if def.cycle { "YES" } else { "NO" }.into()), // cycle_option
            ]));
        }
        Ok(rows)
    }

    /// KanttBan #23 (v3.31.1 phase 2): synthesise pg_attrdef rows for
    /// every IDENTITY / SERIAL column so drizzle's EXISTS subquery
    /// (joins pg_attrdef ON ad.adrelid + ad.adnum, filters where
    /// pg_get_expr(ad.adbin, ad.adrelid) = 'nextval(''<seq>''::regclass)')
    /// resolves to TRUE for those columns. The literal `adsrc` string
    /// matches the format drizzle's CASE arm looks for.
    fn execute_pg_attrdef(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let mut rows = Vec::new();
        let mut oids = DictOids::load(storage, OidScope::Tables)?;
        for table_name in &catalog.list_tables()? {
            let Some(adrelid) = oids.table(table_name) else {
                continue;
            };
            if let Ok(schema) = catalog.get_table_schema(table_name) {
                let identity_cols = catalog.list_identity_columns(table_name)?;
                for (col_idx, col) in schema.columns.iter().enumerate() {
                    // Emit a row for every column that HAS a default: an IDENTITY
                    // column (synthetic owned sequence) OR a column with an
                    // explicit `DEFAULT` expression (e.g. `DEFAULT nextval('seq')`,
                    // which is NOT an identity column). Previously only identity
                    // columns appeared, so pg_get_expr over an explicit-default
                    // column returned nothing.
                    let is_identity = identity_cols.iter().any(|c| c.eq_ignore_ascii_case(&col.name));
                    let adsrc = if is_identity {
                        format!(
                            "nextval('{}'::regclass)",
                            crate::serial_columns::shown_sequence(table_name, col)
                        )
                    } else if let Some(def) = &col.default_expr {
                        crate::sql::logical_plan::default_expr_json_to_sql(def).unwrap_or_else(|| def.clone())
                    } else {
                        continue;
                    };
                    let default_oid = oids.claim(OidClass::ColumnDefault, &format!("{table_name}\u{0}{}", col.name));
                    rows.push(Tuple::new(vec![
                        Value::Int4(default_oid),          // oid
                        Value::Int4(adrelid),              // adrelid
                        Value::Int2((col_idx + 1) as i16), // adnum (1-indexed)
                        Value::String(adsrc.clone()),      // adbin (node-tree text; same as adsrc for our purposes)
                        Value::String(adsrc),              // adsrc
                    ]));
                }
            }
        }
        Ok(rows)
    }

    // HC4: `execute_pg_roles` / `execute_pg_user` were two hard-coded
    // all-privilege superusers. Both are gone — `pg_roles`, `pg_user` and
    // `pg_authid` are now built by `sql::acl_views` from the persisted role
    // catalog, through the SAME builders the PG-wire `\du` response uses.

    /// KanttBan #23 phase 2.8: information_schema.table_constraints —
    /// PK + UNIQUE per table. Mirrors the legacy
    /// `query_information_schema_table_constraints` in
    /// protocol/postgres/catalog.rs.
    fn execute_information_schema_table_constraints(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let mut rows = Vec::new();
        for name in catalog.list_tables()? {
            let mut emitted = HashSet::new();
            if let Ok(tschema) = catalog.get_table_schema(&name) {
                if tschema.columns.iter().any(|c| c.primary_key) {
                    let constraint_name = format!("{}_pkey", name);
                    emitted.insert(constraint_name.clone());
                    rows.push(Tuple::new(vec![
                        Value::String("heliosdb".into()),
                        Value::String("public".into()),
                        Value::String(constraint_name),
                        Value::String(name.clone()),
                        Value::String("PRIMARY KEY".into()),
                    ]));
                }
                for col in &tschema.columns {
                    if col.unique && !col.primary_key {
                        let constraint_name = format!("{}_{}_key", name, col.name);
                        emitted.insert(constraint_name.clone());
                        rows.push(Tuple::new(vec![
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(constraint_name),
                            Value::String(name.clone()),
                            Value::String("UNIQUE".into()),
                        ]));
                    }
                }
            }
            if let Ok(constraints) = catalog.load_table_constraints(&name) {
                for unique in constraints.unique_constraints {
                    if emitted.insert(unique.name.clone()) {
                        rows.push(Tuple::new(vec![
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(unique.name),
                            Value::String(name.clone()),
                            Value::String(if unique.is_primary_key {
                                "PRIMARY KEY".into()
                            } else {
                                "UNIQUE".into()
                            }),
                        ]));
                    }
                }
                for fk in constraints.foreign_keys {
                    if emitted.insert(fk.name.clone()) {
                        rows.push(Tuple::new(vec![
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(fk.name),
                            Value::String(name.clone()),
                            Value::String("FOREIGN KEY".into()),
                        ]));
                    }
                }
                for check in constraints.check_constraints {
                    // A generated column's own CHECK is part of the column.
                    if crate::sql::partition::is_internal_constraint(&check.name)
                        || crate::generated_columns::is_implicit_check_of(storage, &name, &check.expression)
                    {
                        continue;
                    }
                    if emitted.insert(check.name.clone()) {
                        rows.push(Tuple::new(vec![
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(check.name),
                            Value::String(name.clone()),
                            Value::String("CHECK".into()),
                        ]));
                    }
                }
            }
        }
        Ok(rows)
    }

    /// KanttBan #23 phase 2.9: information_schema.constraint_column_usage.
    /// For PK/UNIQUE constraints, lists the same columns that form the
    /// constraint (same as KCU). For FK constraints, lists the
    /// REFERENCED (target) columns on the parent table. drizzle reads
    /// this to map FK definitions to their target table+column.
    fn execute_information_schema_constraint_column_usage(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let mut rows = Vec::new();
        for name in catalog.list_tables()? {
            // PK + UNIQUE columns (same shape as KCU)
            if let Ok(tschema) = catalog.get_table_schema(&name) {
                for col in &tschema.columns {
                    if col.primary_key {
                        rows.push(Tuple::new(vec![
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(name.clone()),
                            Value::String(col.name.clone()),
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(format!("{}_pkey", name)),
                        ]));
                    } else if col.unique {
                        rows.push(Tuple::new(vec![
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(name.clone()),
                            Value::String(col.name.clone()),
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(format!("{}_{}_key", name, col.name)),
                        ]));
                    }
                }
            }
            // FK target columns (references_table + references_columns)
            if let Ok(constraints) = catalog.load_table_constraints(&name) {
                for fk in &constraints.foreign_keys {
                    for refcol in &fk.references_columns {
                        rows.push(Tuple::new(vec![
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(fk.references_table.clone()),
                            Value::String(refcol.clone()),
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(fk.name.clone()),
                        ]));
                    }
                }
            }
        }
        Ok(rows)
    }

    /// KanttBan #23 phase 2.8: information_schema.key_column_usage.
    fn execute_information_schema_key_column_usage(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let mut rows = Vec::new();
        for name in catalog.list_tables()? {
            let mut emitted = HashSet::new();
            if let Ok(tschema) = catalog.get_table_schema(&name) {
                let mut pos: i32 = 1;
                for col in &tschema.columns {
                    if col.primary_key {
                        emitted.insert((format!("{}_pkey", name), col.name.clone()));
                        rows.push(Tuple::new(vec![
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(format!("{}_pkey", name)),
                            Value::String(name.clone()),
                            Value::String(col.name.clone()),
                            Value::Int4(pos),
                        ]));
                        pos += 1;
                    } else if col.unique {
                        emitted.insert((format!("{}_{}_key", name, col.name), col.name.clone()));
                        rows.push(Tuple::new(vec![
                            Value::String("heliosdb".into()),
                            Value::String("public".into()),
                            Value::String(format!("{}_{}_key", name, col.name)),
                            Value::String(name.clone()),
                            Value::String(col.name.clone()),
                            Value::Int4(1),
                        ]));
                    }
                }
            }
            if let Ok(constraints) = catalog.load_table_constraints(&name) {
                for unique in constraints.unique_constraints {
                    for (idx, col) in unique.columns.iter().enumerate() {
                        if emitted.insert((unique.name.clone(), col.clone())) {
                            rows.push(Tuple::new(vec![
                                Value::String("heliosdb".into()),
                                Value::String("public".into()),
                                Value::String(unique.name.clone()),
                                Value::String(name.clone()),
                                Value::String(col.clone()),
                                Value::Int4((idx + 1) as i32),
                            ]));
                        }
                    }
                }
                for fk in constraints.foreign_keys {
                    for (idx, col) in fk.columns.iter().enumerate() {
                        if emitted.insert((fk.name.clone(), col.clone())) {
                            rows.push(Tuple::new(vec![
                                Value::String("heliosdb".into()),
                                Value::String("public".into()),
                                Value::String(fk.name.clone()),
                                Value::String(name.clone()),
                                Value::String(col.clone()),
                                Value::Int4((idx + 1) as i32),
                            ]));
                        }
                    }
                }
            }
        }
        Ok(rows)
    }

    /// KanttBan #23 phase 2.8: information_schema.referential_constraints
    /// — FK ON UPDATE / ON DELETE rules per constraint.
    fn execute_information_schema_referential_constraints(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let mut rows = Vec::new();
        for table in catalog.list_tables()? {
            let constraints = match catalog.load_table_constraints(&table) {
                Ok(c) => c,
                Err(_) => continue,
            };
            for fk in &constraints.foreign_keys {
                rows.push(Tuple::new(vec![
                    Value::String("heliosdb".into()),
                    Value::String("public".into()),
                    Value::String(fk.name.clone()),
                    Value::String("heliosdb".into()),
                    Value::String("public".into()),
                    Value::String(format!("{}_pkey", fk.references_table)),
                    Value::String("NONE".into()),
                    Value::String(fk.on_update.to_string()),
                    Value::String(fk.on_delete.to_string()),
                ]));
            }
        }
        Ok(rows)
    }

    /// KanttBan #22 (v3.31.0): information_schema.tables backed by
    /// the storage catalogue. Mirrors the legacy
    /// `protocol/postgres/catalog.rs::query_information_schema_tables`
    /// (sans the substring LIKE filter — the planner handles WHERE
    /// LIKE natively now).
    fn execute_information_schema_tables(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let table_names = storage.catalog().list_tables()?;
        let mut rows = Vec::with_capacity(table_names.len());
        for name in &table_names {
            // The table that stores a materialized view's rows is not a base
            // table of the user's: PostgreSQL lists no materialized view here.
            if is_internal_relation(name) == Some(InternalKind::MaterializedViewData) {
                continue;
            }
            // Schema namespacing: `table_schema` is the real schema and
            // `table_name` the bare table (split the `schema.table` key).
            let (table_schema, table_name) = crate::sql::Planner::split_schema_key(name);
            rows.push(Tuple::new(vec![
                Value::String(HELIOS_CATALOG_NAME.into()),
                Value::String(table_schema),
                Value::String(table_name),
                Value::String("BASE TABLE".into()),
            ]));
        }
        // PostgreSQL lists views here too, with table_type='VIEW'. Omitting
        // them made every ORM that enumerates relations through this view miss
        // every view in the database.
        for (view_schema, view_name, _metadata) in sorted_views(storage)? {
            rows.push(Tuple::new(vec![
                Value::String(HELIOS_CATALOG_NAME.into()),
                Value::String(view_schema),
                Value::String(view_name),
                Value::String("VIEW".into()),
            ]));
        }
        Ok(rows)
    }

    /// HC3: `information_schema.schemata` — one row per REAL schema, from the
    /// same `all_schema_names` enumeration `pg_namespace` uses. Replaces the
    /// three hardcoded rows the wire router served (which never showed a
    /// `CREATE SCHEMA` schema) and, before this, did not exist at all on the
    /// embedded / REPL / Python route.
    fn execute_information_schema_schemata(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let mut rows = Vec::new();
        for schema_name in all_schema_names(storage)? {
            rows.push(Tuple::new(vec![
                Value::String(HELIOS_CATALOG_NAME.into()), // catalog_name
                Value::String(schema_name),                // schema_name
                Value::String(HELIOS_CATALOG_NAME.into()), // schema_owner
                Value::Null,                               // default_character_set_catalog
                Value::Null,                               // default_character_set_schema
                Value::Null,                               // default_character_set_name
                Value::Null,                               // sql_path
            ]));
        }
        Ok(rows)
    }

    /// HC3: `information_schema.catalog_name` — the SQL-standard one-row view
    /// naming the current catalogue. It used to raise the unknown-view ERROR,
    /// so SQLAlchemy-style optional probes raised instead of degrading.
    fn execute_information_schema_catalog_name() -> Result<Vec<Tuple>> {
        Ok(vec![Tuple::new(vec![Value::String(HELIOS_CATALOG_NAME.to_string())])])
    }

    /// HC3: `pg_views` — REAL rows from the persisted `ViewCatalog`. The
    /// deleted wire stub returned zero rows behind a comment claiming Nano does
    /// not persist view definitions; it always has (src/storage/view_catalog.rs).
    fn execute_pg_views(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let mut rows = Vec::new();
        for (view_schema, view_name, metadata) in sorted_views(storage)? {
            rows.push(Tuple::new(vec![
                Value::String(view_schema),                // schemaname
                Value::String(view_name),                  // viewname
                Value::String(HELIOS_CATALOG_NAME.into()), // viewowner
                Value::String(metadata.query_sql),         // definition
            ]));
        }
        Ok(rows)
    }

    /// HC3: `information_schema.views` — the SQL-standard rendering of the same
    /// `ViewCatalog` rows `pg_views` serves. Nano's views are read-only, so the
    /// updatability columns are honestly 'NO' rather than optimistically 'YES'.
    fn execute_information_schema_views(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let mut rows = Vec::new();
        for (view_schema, view_name, metadata) in sorted_views(storage)? {
            rows.push(Tuple::new(vec![
                Value::String(HELIOS_CATALOG_NAME.into()), // table_catalog
                Value::String(view_schema),                // table_schema
                Value::String(view_name),                  // table_name
                Value::String(metadata.query_sql),         // view_definition
                Value::String("NONE".into()),              // check_option
                Value::String("NO".into()),                // is_updatable
                Value::String("NO".into()),                // is_insertable_into
                Value::String("NO".into()),                // is_trigger_updatable
                Value::String("NO".into()),                // is_trigger_deletable
                Value::String("NO".into()),                // is_trigger_insertable_into
            ]));
        }
        Ok(rows)
    }

    /// HC3: `information_schema.check_constraints` — the clause of every
    /// persisted `CheckConstraint`, from the very blob
    /// `execute_information_schema_table_constraints` already loads to report
    /// the constraint's EXISTENCE. Reporting the name but never the clause is
    /// what made this view useless to migration tooling.
    ///
    /// `CheckConstraint.expression` is a serde_json `LogicalExpr` (src/lib.rs
    /// CREATE TABLE arm), NOT SQL text, so it goes through the SAME
    /// `default_expr_json_to_sql` renderer `column_default` / `pg_attrdef` use.
    /// A blob that will not deserialise falls back to the raw stored string
    /// rather than being dropped — a visible oddity beats a missing constraint.
    fn execute_information_schema_check_constraints(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let mut rows = Vec::new();
        for table_key in catalog.list_tables()? {
            // A table with no constraints blob is normal, not an error — same
            // tolerance `execute_information_schema_referential_constraints` uses.
            let Ok(constraints) = catalog.load_table_constraints(&table_key) else {
                continue;
            };
            let (constraint_schema, _bare_table) = crate::sql::Planner::split_schema_key(&table_key);
            for check in &constraints.check_constraints {
                if crate::sql::partition::is_internal_constraint(&check.name)
                    || crate::generated_columns::is_implicit_check_of(storage, &table_key, &check.expression)
                {
                    continue;
                }
                let check_clause = crate::sql::logical_plan::default_expr_json_to_sql(&check.expression)
                    .unwrap_or_else(|| check.expression.clone());
                rows.push(Tuple::new(vec![
                    Value::String(HELIOS_CATALOG_NAME.into()), // constraint_catalog
                    Value::String(constraint_schema.clone()),  // constraint_schema
                    Value::String(check.name.clone()),         // constraint_name
                    Value::String(check_clause),               // check_clause
                ]));
            }
        }
        Ok(rows)
    }

    /// HC3: `pg_matviews` — REAL materialised-view rows, replacing the
    /// `Ok(vec![])` arm. Sourced from `storage.mv_catalog()`, the same catalogue
    /// `REFRESH MATERIALIZED VIEW` writes.
    fn execute_pg_matviews(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let mv_catalog = storage.mv_catalog();
        let mut names = mv_catalog.list_views()?;
        names.sort();
        let mut rows = Vec::with_capacity(names.len());
        for name in names {
            let metadata = mv_catalog.get_view(&name)?;
            let (schemaname, matviewname) = crate::sql::Planner::split_schema_key(&metadata.view_name);
            rows.push(Tuple::new(vec![
                Value::String(schemaname),                 // schemaname
                Value::String(matviewname),                // matviewname
                Value::String(HELIOS_CATALOG_NAME.into()), // matviewowner
                Value::Null,                               // tablespace
                Value::Boolean(false),                     // hasindexes
                // A materialised view is POPULATED once it has been refreshed
                // at least once (CREATE ... WITH NO DATA leaves last_refresh
                // None). Same rule the legacy registry used.
                Value::Boolean(metadata.last_refresh.is_some()), // ispopulated
                Value::String(metadata.query_text.clone()),      // definition
            ]));
        }
        Ok(rows)
    }

    /// HC3: `pg_indexes` — ported from the wire-only `query_pg_indexes` so the
    /// embedded / REPL / Python routes stop erroring on it. Emits PRIMARY KEY
    /// and UNIQUE indexes derived from the table schema, user-created (Manual)
    /// ART indexes, and HNSW vector indexes with their opclass. ART indexes of
    /// kind PrimaryKey / Unique / ForeignKey are skipped because the schema-
    /// derived rows above already cover the first two and PostgreSQL has no
    /// index row for a bare FK.
    ///
    /// Spec R5.3 (review F11): one consistent set. The user indexes came from the
    /// in-memory ART registry while the tables came from the durable catalog, so
    /// while a `RENAME TO` or a `DROP TABLE` published its change (the durable
    /// group first, the registry after it) a reader saw a table with part of its
    /// index set. Both now come from the durable catalog — the `meta:index:`
    /// definitions change in the same write group as the `meta:table:` records —
    /// and only for tables in the same listing; and the view is built again until
    /// two builds agree, so a statement that commits between its reads is not
    /// half seen ([`PG_INDEXES_READ_ATTEMPTS`]).
    fn execute_pg_indexes(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let mut last = Self::build_pg_indexes(ctx)?;
        for _ in 0..PG_INDEXES_READ_ATTEMPTS {
            let again = Self::build_pg_indexes(ctx)?;
            if again == last {
                return Ok(again);
            }
            last = again;
        }
        Ok(last)
    }

    /// One read of [`Self::execute_pg_indexes`].
    fn build_pg_indexes(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let mut rows = Vec::new();
        let tables = catalog.list_tables()?;
        let listed: HashSet<&str> = tables.iter().map(String::as_str).collect();

        for table_key in &tables {
            let (schema_name, bare_table) = crate::sql::Planner::split_schema_key(table_key);
            let Ok(tschema) = catalog.get_table_schema(table_key) else {
                continue;
            };
            let pk_cols: Vec<String> = tschema
                .columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            if !pk_cols.is_empty() {
                let index_name = format!("{bare_table}_pkey");
                let indexdef = format!(
                    "CREATE UNIQUE INDEX {} ON {}.{} USING btree ({})",
                    index_name,
                    schema_name,
                    bare_table,
                    pk_cols.join(", ")
                );
                rows.push(Tuple::new(vec![
                    Value::String(schema_name.clone()),
                    Value::String(bare_table.clone()),
                    Value::String(index_name),
                    Value::Null,
                    Value::String(indexdef),
                ]));
            }
            for col in &tschema.columns {
                if col.unique && !col.primary_key {
                    let index_name = format!("{}_{}_key", bare_table, col.name);
                    let indexdef = format!(
                        "CREATE UNIQUE INDEX {} ON {}.{} USING btree ({})",
                        index_name, schema_name, bare_table, col.name
                    );
                    rows.push(Tuple::new(vec![
                        Value::String(schema_name.clone()),
                        Value::String(bare_table.clone()),
                        Value::String(index_name),
                        Value::Null,
                        Value::String(indexdef),
                    ]));
                }
            }
        }

        // The user's plain ART indexes (`CREATE INDEX`), from their durable
        // definitions: the ones the registry would list as Manual (an ART-family
        // definition that is not UNIQUE), of a table in this listing and not
        // redefined by the session's branch. An index still being built has no
        // definition until its group is written, exactly when it becomes visible.
        // A multi-column index lists every column; a partial one its predicate;
        // one over an expression its key text. A UNIQUE one is listed here when it
        // is partial or over an expression (`index_form`).
        let mut manual: Vec<(String, String, crate::storage::index_form::IndexDefinitionText)> = Vec::new();
        // GH#34: indexes over an expression, with their access method.
        let mut expression: Vec<(String, String, crate::storage::index_form::IndexDefinitionText)> = Vec::new();
        for (index_name, definition) in catalog.list_index_definitions()? {
            let text = crate::storage::index_form::IndexDefinitionText::of(&definition, &str::to_owned);
            if definition.index_type.as_deref() == Some("expression") {
                if !listed.contains(definition.table_name.as_str()) || catalog.branch_overrides(&definition.table_name)
                {
                    continue;
                }
                expression.push((definition.table_name.clone(), index_name.clone(), text));
                continue;
            }
            if crate::storage::index_family(definition.index_type.as_deref()) != Some(crate::storage::IndexFamily::Art)
            {
                continue;
            }
            if text.unique && text.predicate.is_none() {
                continue;
            }
            if !listed.contains(definition.table_name.as_str()) || catalog.branch_overrides(&definition.table_name) {
                continue;
            }
            manual.push((definition.table_name, index_name, text));
        }
        manual.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        expression.sort_by(|a, b| a.0.cmp(&b.0).then_with(|| a.1.cmp(&b.1)));
        for (table_key, index_name, text) in manual.into_iter().chain(expression) {
            let (schema_name, bare_table) = crate::sql::Planner::split_schema_key(&table_key);
            let indexdef = format!(
                "CREATE {}INDEX {} ON {}.{} USING {} ({}){}",
                if text.unique { "UNIQUE " } else { "" },
                index_name,
                schema_name,
                bare_table,
                text.method,
                text.key,
                text.where_clause()
            );
            rows.push(Tuple::new(vec![
                Value::String(schema_name),
                Value::String(bare_table),
                Value::String(index_name),
                Value::Null,
                Value::String(indexdef),
            ]));
        }

        // sprinter cec8ab163448: sorted, and through the SHARED indexdef
        // builder the `\d` / `\di` wire shapes also use — `list_all_metadata`
        // walks a HashMap, so the row order (and therefore the pg_class OID
        // derived from the same position) used to vary call to call. Spec R5.3:
        // only for a table in this listing (a dropped table's graph is torn down
        // after its group).
        for metadata in sorted_vector_indexes(storage) {
            if !listed.contains(metadata.table_name.as_str()) {
                continue;
            }
            let (schema_name, bare_table) = crate::sql::Planner::split_schema_key(&metadata.table_name);
            rows.push(Tuple::new(vec![
                Value::String(schema_name),
                Value::String(bare_table),
                Value::String(metadata.name.clone()),
                Value::Null,
                Value::String(vector_indexdef(&metadata)),
            ]));
        }

        Ok(rows)
    }

    /// KanttBan #22 (v3.31.0): pg_database minimal stub. Only the
    /// implicit `heliosdb` system database is enumerated — surfacing
    /// tenant databases registered via `CREATE DATABASE` needs
    /// `EmbeddedDatabase::tenant_manager` access, which the registry's
    /// `execute(&StorageEngine)` signature doesn't carry. Deferred to
    /// a follow-up that widens the executor context. `\l` already
    /// renders only `heliosdb` (via try_psql_metacommand's own
    /// matcher), so there's no current-behaviour regression.
    fn execute_pg_database(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let row = |oid: i32, name: String| {
            Tuple::new(vec![
                Value::Int4(oid),                // oid
                Value::String(name),             // datname
                Value::Int4(10),                 // datdba
                Value::Int4(6),                  // encoding = UTF8
                Value::String("C.UTF-8".into()), // datcollate
                Value::String("C.UTF-8".into()), // datctype
                Value::Boolean(false),           // datistemplate
                Value::Boolean(true),            // datallowconn
                Value::Int4(-1),                 // datconnlimit
                Value::Int4(1663),               // dattablespace = pg_default
            ])
        };
        // GH#48: and every database `CREATE DATABASE` recorded, in name order,
        // numbered from PostgreSQL's first user oid.
        let mut rows = vec![row(1, HELIOS_CATALOG_NAME.into())];
        for (position, name) in storage.catalog().list_databases()?.into_iter().enumerate() {
            rows.push(row(
                16384_i32.saturating_add(i32::try_from(position).unwrap_or(i32::MAX)),
                name,
            ));
        }
        Ok(rows)
    }

    fn execute_pg_namespace(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        // Schema enumeration lives in ONE place (`all_schema_names`); this view
        // and `information_schema.schemata` are two renderings of it.
        let mut results = Vec::new();
        for nspname in all_schema_names(storage)? {
            // Shared schema→oid map (also drives `pg_class.relnamespace`), so a
            // relation's relnamespace always matches its schema's oid here.
            let oid = crate::sql::Planner::schema_name_to_oid(&nspname);
            results.push(Tuple::new(vec![
                Value::Int4(oid),       // oid
                Value::String(nspname), // nspname
                Value::Int4(10),        // nspowner (postgres super-user)
            ]));
        }
        Ok(results)
    }

    /// Execute pg_index() system view
    ///
    /// Returns information about all indexes
    fn execute_pg_index(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let oids = DictOids::load(storage, OidScope::Indexes)?;
        let mut results = Vec::new();

        for (index_name, table_name, index_type, columns) in &sorted_art_indexes(storage) {
            let (Some(table_oid), Some(index_oid)) = (oids.table(table_name), oids.index(table_name, index_name))
            else {
                continue;
            };
            let schema = match catalog.get_table_schema(table_name) {
                Ok(schema) => schema,
                Err(_) => continue,
            };
            let effective_cols: std::borrow::Cow<'_, [String]> =
                if *index_type == ArtIndexType::PrimaryKey && columns.len() >= 2 {
                    match catalog.primary_key_columns(table_name) {
                        Ok(declared) if declared.len() == columns.len() => std::borrow::Cow::Owned(declared),
                        _ => std::borrow::Cow::Borrowed(columns.as_slice()),
                    }
                } else {
                    std::borrow::Cow::Borrowed(columns.as_slice())
                };
            let indkey = pg_indkey(&schema, &effective_cols);
            let column_count = effective_cols.len() as i16;
            results.push(Tuple::new(vec![
                Value::Int4(index_oid),                                  // indexrelid
                Value::Int4(table_oid),                                  // indrelid
                Value::Boolean(*index_type == ArtIndexType::PrimaryKey), // indisprimary
                Value::Boolean(matches!(*index_type, ArtIndexType::PrimaryKey | ArtIndexType::Unique)), // indisunique
                Value::Boolean(false),                                   // indisexclusion
                Value::String(indkey),                                   // indkey (space-separated attnums)
                Value::Int2(column_count),                               // indnatts
                Value::Int2(column_count),                               // indnkeyatts
                Value::Boolean(false),                                   // indisclustered
                Value::Boolean(true),                                    // indisvalid
                Value::Boolean(true),                                    // indisready
                Value::Boolean(false),                                   // indisreplident
                Value::Null,                                             // indexprs
                Value::Null,                                             // indpred
            ]));
        }

        // sprinter cec8ab163448: the vector-index registry, under the SAME
        // `indexrelid` OIDs `execute_pg_class` gives these relations, so a
        // client that JOINs pg_index to pg_class (which is how psql's `\d`
        // resolves an index's name) lands on the right row. An HNSW index is
        // neither primary nor unique and indexes exactly one column.
        for metadata in &sorted_vector_indexes(storage) {
            let (Some(table_oid), Some(index_oid)) = (
                oids.table(&metadata.table_name),
                oids.vector_index(&metadata.table_name, &metadata.name),
            ) else {
                continue;
            };
            let Ok(schema) = catalog.get_table_schema(&metadata.table_name) else {
                continue;
            };
            let indkey = pg_indkey(&schema, std::slice::from_ref(&metadata.column_name));
            results.push(Tuple::new(vec![
                Value::Int4(index_oid), // indexrelid
                Value::Int4(table_oid), // indrelid
                Value::Boolean(false),  // indisprimary
                Value::Boolean(false),  // indisunique
                Value::Boolean(false),  // indisexclusion
                Value::String(indkey),  // indkey
                Value::Int2(1),         // indnatts
                Value::Int2(1),         // indnkeyatts
                Value::Boolean(false),  // indisclustered
                Value::Boolean(true),   // indisvalid
                Value::Boolean(true),   // indisready
                Value::Boolean(false),  // indisreplident
                Value::Null,            // indexprs
                Value::Null,            // indpred
            ]));
        }

        Ok(results)
    }

    /// Execute pg_constraint() system view
    ///
    /// Returns information about all constraints
    fn execute_pg_constraint(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let tables = catalog.list_tables()?;
        let mut oids = DictOids::load(storage, OidScope::Indexes)?;
        let mut results = Vec::new();
        let mut seen = HashSet::new();

        for table_name in &tables {
            let Some(table_oid) = oids.table(table_name) else {
                continue;
            };
            let schema = match catalog.get_table_schema(table_name) {
                Ok(schema) => schema,
                Err(_) => continue,
            };

            let pk_columns: Vec<String> = schema
                .columns
                .iter()
                .filter(|col| col.primary_key)
                .map(|col| col.name.clone())
                .collect();
            if !pk_columns.is_empty() {
                let constraint_name = format!("{}_pkey", table_name);
                let conindid = oids.index_named(&constraint_name);
                push_pg_constraint_row(
                    &mut results,
                    &mut oids,
                    &mut seen,
                    table_name,
                    constraint_name.clone(),
                    "p",
                    table_oid,
                    None,
                    conindid,
                    pg_conkey(&schema, &pk_columns),
                    Value::Null,
                    None,
                    None,
                    false,
                    false,
                    true,
                );
            }

            for col in &schema.columns {
                if col.unique && !col.primary_key {
                    let constraint_name = format!("{}_{}_key", table_name, col.name);
                    let conindid = oids.index_named(&constraint_name);
                    push_pg_constraint_row(
                        &mut results,
                        &mut oids,
                        &mut seen,
                        table_name,
                        constraint_name.clone(),
                        "u",
                        table_oid,
                        None,
                        conindid,
                        pg_conkey(&schema, std::slice::from_ref(&col.name)),
                        Value::Null,
                        None,
                        None,
                        false,
                        false,
                        true,
                    );
                }
            }

            let constraints = match catalog.load_table_constraints(table_name) {
                Ok(constraints) => constraints,
                Err(_) => continue,
            };

            for unique in constraints.unique_constraints {
                let conindid = oids.index_named(&unique.name);
                push_pg_constraint_row(
                    &mut results,
                    &mut oids,
                    &mut seen,
                    table_name,
                    unique.name.clone(),
                    if unique.is_primary_key { "p" } else { "u" },
                    table_oid,
                    None,
                    conindid,
                    pg_conkey(&schema, &unique.columns),
                    Value::Null,
                    None,
                    None,
                    false,
                    false,
                    true,
                );
            }

            for check in constraints.check_constraints {
                if crate::sql::partition::is_internal_constraint(&check.name)
                    || crate::generated_columns::is_implicit_check(&check.expression, &schema)
                {
                    continue;
                }
                push_pg_constraint_row(
                    &mut results,
                    &mut oids,
                    &mut seen,
                    table_name,
                    check.name,
                    "c",
                    table_oid,
                    None,
                    0,
                    Value::Null,
                    Value::Null,
                    None,
                    None,
                    false,
                    false,
                    true,
                );
            }

            for fk in constraints.foreign_keys {
                let ref_oid = oids.table(&fk.references_table);
                let ref_key = match catalog.get_table_schema(&fk.references_table) {
                    Ok(ref_schema) => pg_conkey(&ref_schema, &fk.references_columns),
                    Err(_) => Value::Null,
                };
                push_pg_constraint_row(
                    &mut results,
                    &mut oids,
                    &mut seen,
                    table_name,
                    fk.name.clone(),
                    "f",
                    table_oid,
                    ref_oid,
                    0,
                    pg_conkey(&schema, &fk.columns),
                    ref_key,
                    Some(fk.on_update),
                    Some(fk.on_delete),
                    fk.deferrable,
                    fk.initially_deferred,
                    !matches!(fk.enforcement, crate::sql::ConstraintEnforcement::NotEnforced),
                );
            }
        }

        Ok(results)
    }

    /// Execute information_schema.columns() system view
    ///
    /// Returns ANSI SQL standard view of all table columns
    fn execute_information_schema_columns(ctx: &DictContext<'_>, table_filter: Option<&str>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let tables = catalog.list_tables()?;
        let mut results = Vec::new();

        for table_name in tables.iter() {
            if table_filter.is_some_and(|filter| crate::sql::Planner::split_schema_key(table_name).1 != filter) {
                continue;
            }
            // Schema namespacing: `table_name` is the raw storage key (used for
            // the schema/identity lookups below); the introspection ROW shows
            // the real schema and the bare table name.
            let (disp_schema, disp_table) = crate::sql::Planner::split_schema_key(table_name);
            let identity_cols = catalog.identity_record(table_name).unwrap_or_default();
            match catalog.get_table_schema(table_name) {
                Ok(schema) => {
                    #[cfg(test)]
                    after_columns_schema(table_name)?;
                    for (col_idx, column) in schema.columns.iter().enumerate() {
                        let is_nullable = if column.nullable { "YES" } else { "NO" };
                        let data_type = format!("{:?}", column.data_type);
                        let pg_type_name = format_pg_type_name(&column.data_type);
                        let is_identity_col = identity_cols.iter().any(|c| c.eq_ignore_ascii_case(&column.name));
                        // KanttBan #23 (v3.31.1 phase 2): identity
                        // metadata. SERIAL maps to BY DEFAULT.
                        // identity_start / identity_increment /
                        // identity_maximum / identity_minimum are those of
                        // the column's own sequence, or the bigint
                        // defaults (1 / 1 / max / 1).
                        let own = if is_identity_col {
                            crate::serial_columns::own_sequence(&catalog, table_name, column)?
                        } else {
                            None
                        };
                        let always = crate::serial_columns::kind_in(&identity_cols, &column.name)
                            == Some(crate::serial_columns::IdentityKind::Always);
                        let (is_identity_str, id_gen, id_start, id_incr, id_max, id_min, id_cycle) = if is_identity_col
                        {
                            (
                                Value::String("YES".into()),
                                Value::String(if always { "ALWAYS" } else { "BY DEFAULT" }.into()),
                                Value::String(own.as_ref().map_or(1, |s| s.start_value).to_string()),
                                Value::String(own.as_ref().map_or(1, |s| s.increment_by).to_string()),
                                Value::String(own.as_ref().map_or(i64::MAX, |s| s.max_value).to_string()),
                                Value::String(own.as_ref().map_or(1, |s| s.min_value).to_string()),
                                Value::String(
                                    if own.as_ref().is_some_and(|s| s.cycle) {
                                        "YES"
                                    } else {
                                        "NO"
                                    }
                                    .into(),
                                ),
                            )
                        } else {
                            (
                                Value::Null,
                                Value::Null,
                                Value::Null,
                                Value::Null,
                                Value::Null,
                                Value::Null,
                                Value::Null,
                            )
                        };
                        let generation = crate::generated_columns::generation_sql(column.default_expr.as_deref());
                        let column_default = if is_identity_col {
                            Value::String(format!(
                                "nextval('{}'::regclass)",
                                crate::serial_columns::shown_sequence(table_name, column)
                            ))
                        } else if generation.is_some() {
                            Value::Null
                        } else {
                            column
                                .default_expr
                                .as_ref()
                                .map(|s| {
                                    Value::String(
                                        crate::sql::logical_plan::default_expr_json_to_sql(s)
                                            .unwrap_or_else(|| s.clone()),
                                    )
                                })
                                .unwrap_or(Value::Null)
                        };

                        let tuple = Tuple::new(vec![
                            Value::String(disp_schema.clone()),     // table_schema
                            Value::String(disp_table.clone()),      // table_name
                            Value::String(column.name.clone()),     // column_name
                            Value::Int4((col_idx + 1) as i32),      // ordinal_position
                            column_default,                         // column_default
                            Value::String(is_nullable.to_string()), // is_nullable
                            Value::String(data_type),               // data_type
                            Value::String(pg_type_name),            // udt_name
                            Value::String(if generation.is_some() { "ALWAYS" } else { "NEVER" }.into()), // is_generated
                            generation.map_or(Value::Null, Value::String), // generation_expression
                            is_identity_str,                        // is_identity
                            id_gen,                                 // identity_generation
                            id_start,                               // identity_start
                            id_incr,                                // identity_increment
                            id_max,                                 // identity_maximum
                            id_min,                                 // identity_minimum
                            id_cycle,                               // identity_cycle
                        ]);
                        results.push(tuple);
                    }
                }
                Err(_) => {
                    // Skip tables we can't read schema for
                    continue;
                }
            }
        }

        Ok(results)
    }

    /// Helper function to get PostgreSQL type OID for HeliosDB data types
    pub(crate) fn get_type_oid(data_type: &DataType) -> i32 {
        match data_type {
            DataType::Boolean => 16,
            DataType::Int2 => 21,
            DataType::Int4 => 23,
            DataType::Int8 => 20,
            DataType::Float4 => 700,
            DataType::Float8 => 701,
            DataType::Numeric => 1700,
            DataType::Varchar(_) => 1043,
            DataType::Text => 25,
            DataType::Char(_) => 1042,
            DataType::Bytea => 17,
            DataType::Date => 1082,
            DataType::Time => 1083,
            DataType::Timestamp => 1114,
            DataType::Timestamptz => 1184,
            DataType::Interval => 1186,
            DataType::Uuid => 2950,
            DataType::Json => 114,
            DataType::Jsonb => 3802,
            DataType::Array(_) => 2277,
            // HDB-002: `vector` moved off 3614 (PostgreSQL's `tsvector` OID,
            // which it was squatting on) to its own private user-band OID, in
            // lockstep with the pg_attribute map and `BUILTIN_TYPES`. The PG
            // wire RowDescription deliberately advertises `text` (25) for
            // vector columns instead — see `handler::datatype_to_oid`.
            DataType::Vector(_) => 16385,
            DataType::TsVector => 3614,
            DataType::TsQuery => 3615,
            DataType::Jsonpath => 4072,
            DataType::Int4Range => 3904,
            DataType::NumRange => 3906,
            DataType::TsRange => 3908,
            DataType::TstzRange => 3910,
            DataType::DateRange => 3912,
            DataType::Int8Range => 3926,
            DataType::Int4Multirange => 4451,
            DataType::NumMultirange => 4532,
            DataType::TsMultirange => 4533,
            DataType::TstzMultirange => 4534,
            DataType::DateMultirange => 4535,
            DataType::Int8Multirange => 4536,
            DataType::Inet => 869,
            DataType::Cidr => 650,
            DataType::Macaddr => 829,
            DataType::Macaddr8 => 774,
            DataType::Point => 600,
            DataType::Lseg => 601,
            DataType::GeoPath => 602,
            DataType::Box2D => 603,
            DataType::Polygon => 604,
            DataType::Line => 628,
            DataType::Circle => 718,
            DataType::Oid => 26,
            DataType::RegClass => 2205,
            DataType::RegType => 2206,
            DataType::RegProc => 24,
            DataType::Money => 790,
            DataType::PgLsn => 3220,
        }
    }

    // === Compression Monitoring View Executors ===

    /// Execute heliosdb_compression_stats view
    fn execute_heliosdb_compression_stats(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let tables = catalog.list_tables()?;
        let mut results = Vec::new();

        // Aggregate stats by codec
        let mut alp_stats = (0i64, 0i64, 0i64, 0.0f64); // (uses, bytes_in, bytes_out, total_ratio)
        let mut fsst_stats = (0i64, 0i64, 0i64, 0.0f64);
        let mut none_stats = (0i64, 0i64, 0i64, 0.0f64);

        for table_name in &tables {
            if let Some(stats) = catalog.get_compression_stats(table_name)? {
                for col_stats in stats.column_stats.values() {
                    let codec_name = format!("{:?}", col_stats.codec);
                    match codec_name.as_str() {
                        "ALP" => {
                            alp_stats.0 += col_stats.value_count as i64;
                            alp_stats.1 += col_stats.original_size as i64;
                            alp_stats.2 += col_stats.compressed_size as i64;
                            alp_stats.3 += col_stats.compression_ratio;
                        }
                        "FSST" => {
                            fsst_stats.0 += col_stats.value_count as i64;
                            fsst_stats.1 += col_stats.original_size as i64;
                            fsst_stats.2 += col_stats.compressed_size as i64;
                            fsst_stats.3 += col_stats.compression_ratio;
                        }
                        _ => {
                            none_stats.0 += col_stats.value_count as i64;
                            none_stats.1 += col_stats.original_size as i64;
                            none_stats.2 += col_stats.compressed_size as i64;
                        }
                    }
                }
            }
        }

        // Add ALP row if used
        if alp_stats.0 > 0 {
            results.push(Tuple::new(vec![
                Value::String("ALP".to_string()),
                Value::Int8(alp_stats.0),
                Value::Float8(if alp_stats.2 > 0 {
                    alp_stats.1 as f64 / alp_stats.2 as f64
                } else {
                    1.0
                }),
                Value::Float8(0.0), // avg_compress_us (not tracked yet)
                Value::Float8(0.0), // avg_decompress_us
                Value::Int8(alp_stats.1),
                Value::Int8(alp_stats.2),
            ]));
        }

        // Add FSST row if used
        if fsst_stats.0 > 0 {
            results.push(Tuple::new(vec![
                Value::String("FSST".to_string()),
                Value::Int8(fsst_stats.0),
                Value::Float8(if fsst_stats.2 > 0 {
                    fsst_stats.1 as f64 / fsst_stats.2 as f64
                } else {
                    1.0
                }),
                Value::Float8(0.0),
                Value::Float8(0.0),
                Value::Int8(fsst_stats.1),
                Value::Int8(fsst_stats.2),
            ]));
        }

        // Add None row if exists
        if none_stats.0 > 0 {
            results.push(Tuple::new(vec![
                Value::String("None".to_string()),
                Value::Int8(none_stats.0),
                Value::Float8(1.0),
                Value::Float8(0.0),
                Value::Float8(0.0),
                Value::Int8(none_stats.1),
                Value::Int8(none_stats.2),
            ]));
        }

        Ok(results)
    }

    /// Execute heliosdb_pattern_stats view
    fn execute_heliosdb_pattern_stats(_ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        // Pattern detection statistics - returns predefined patterns based on data type affinity
        let results = vec![
            Tuple::new(vec![
                Value::String("FloatingPointData".to_string()),
                Value::Int8(0), // Will be populated when pattern detection is tracked
                Value::String("ALP".to_string()),
                Value::Float8(3.8),
            ]),
            Tuple::new(vec![
                Value::String("StringData".to_string()),
                Value::Int8(0),
                Value::String("FSST".to_string()),
                Value::Float8(6.2),
            ]),
        ];
        Ok(results)
    }

    /// Execute heliosdb_compression_events view
    fn execute_heliosdb_compression_events(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let tables = catalog.list_tables()?;
        let mut results = Vec::new();
        let now = chrono::Utc::now();

        for table_name in &tables {
            // No rows for storage the user did not create as a table. A user
            // table called `mv_<x>` is a user table.
            if is_internal_relation(table_name).is_some_and(|kind| kind.is_hidden_storage()) {
                continue;
            }

            if let Some(stats) = catalog.get_compression_stats(table_name)? {
                for (col_name, col_stats) in &stats.column_stats {
                    let tuple = Tuple::new(vec![
                        Value::Timestamp(now),
                        Value::String(table_name.clone()),
                        Value::String(col_name.clone()),
                        Value::String(format!("{:?}", col_stats.codec)),
                        Value::Float8(col_stats.compression_ratio),
                        Value::Int8(col_stats.original_size as i64),
                        Value::Int8(col_stats.compressed_size as i64),
                        Value::Int8(0), // duration_us (not tracked)
                    ]);
                    results.push(tuple);
                }
            }
        }

        Ok(results)
    }

    /// Execute heliosdb_config view
    fn execute_heliosdb_config(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let catalog = storage.catalog();
        let tables = catalog.list_tables()?;
        let mut results = Vec::new();

        // Global compression settings
        results.push(Tuple::new(vec![
            Value::String("compression.enabled".to_string()),
            Value::String("true".to_string()),
            Value::String("Enable automatic compression".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("compression.algorithm".to_string()),
            Value::String("auto".to_string()),
            Value::String("Default compression algorithm (auto selects best)".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("compression.auto.min_rows".to_string()),
            Value::String("1000".to_string()),
            Value::String("Minimum rows before compression is applied".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("compression.auto.min_data_size".to_string()),
            Value::String("1024".to_string()),
            Value::String("Minimum data size in bytes for compression".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("compression.level".to_string()),
            Value::String("6".to_string()),
            Value::String("Compression level (1-9, higher = better ratio)".to_string()),
        ]));

        // Add per-table compression configs
        for table_name in &tables {
            // No rows for storage the user did not create as a table. A user
            // table called `mv_<x>` is a user table.
            if is_internal_relation(table_name).is_some_and(|kind| kind.is_hidden_storage()) {
                continue;
            }

            if let Some(config) = catalog.get_compression_config(table_name)? {
                results.push(Tuple::new(vec![
                    Value::String(format!("compression.table.{}.enabled", table_name)),
                    Value::String(config.enabled.to_string()),
                    Value::String(format!("Compression enabled for table {}", table_name)),
                ]));

                results.push(Tuple::new(vec![
                    Value::String(format!("compression.table.{}.level", table_name)),
                    Value::String(config.compression_level.to_string()),
                    Value::String(format!("Compression level for table {}", table_name)),
                ]));
            }
        }

        Ok(results)
    }

    // ========== HA Replication System View Execution ==========

    /// Execute pg_replication_status() system view
    ///
    /// Returns current node's HA replication status and configuration
    #[cfg(feature = "ha-tier1")]
    fn execute_pg_replication_status() -> Result<Vec<Tuple>> {
        use crate::replication::ha_state;
        use chrono::{TimeZone, Utc};

        let state = ha_state();
        let config = state.get_config().unwrap_or_default();
        let lsn = state.get_lsn();
        let standby_count = state.standby_count();
        let is_read_only = state.is_read_only();

        let started_at = Utc
            .timestamp_opt(config.started_at, 0)
            .single()
            .map(|dt| Value::Timestamp(dt))
            .unwrap_or(Value::Null);

        Ok(vec![Tuple::new(vec![
            Value::String(config.node_id.to_string()),
            Value::String(config.role.as_str().to_string()),
            Value::String(config.sync_mode.as_str().to_string()),
            Value::Boolean(is_read_only),
            Value::Int8(lsn as i64),
            Value::Int4(standby_count as i32),
            config.primary_host.map(Value::String).unwrap_or(Value::Null),
            Value::String(format!("{}:{}", config.listen_addr, config.port)),
            Value::Int4(config.replication_port as i32),
            started_at,
        ])])
    }

    #[cfg(not(feature = "ha-tier1"))]
    fn execute_pg_replication_status() -> Result<Vec<Tuple>> {
        Ok(vec![Tuple::new(vec![
            Value::String("N/A".to_string()),
            Value::String("standalone".to_string()),
            Value::String("N/A".to_string()),
            Value::Boolean(false),
            Value::Int8(0),
            Value::Int4(0),
            Value::Null,
            Value::String("N/A".to_string()),
            Value::Int4(0),
            Value::Null,
        ])])
    }

    /// Execute pg_replication_standbys() system view
    ///
    /// Returns connected standby nodes (run on primary)
    #[cfg(feature = "ha-tier1")]
    fn execute_pg_replication_standbys() -> Result<Vec<Tuple>> {
        use crate::replication::ha_state;
        use chrono::{TimeZone, Utc};

        let state = ha_state();
        let standbys = state.get_standbys();

        let mut results = Vec::new();
        for standby in standbys {
            let connected_at = Utc
                .timestamp_opt(standby.connected_at, 0)
                .single()
                .map(|dt| Value::Timestamp(dt))
                .unwrap_or(Value::Null);
            let last_heartbeat = Utc
                .timestamp_opt(standby.last_seen, 0)
                .single()
                .map(|dt| Value::Timestamp(dt))
                .unwrap_or(Value::Null);

            results.push(Tuple::new(vec![
                Value::String(standby.node_id.to_string()),
                Value::String(standby.address.clone()),
                Value::String(standby.state.as_str().to_string()),
                Value::String(standby.sync_mode.as_str().to_string()),
                // Physical sequences (spec P2.1): received = applied, flushed = durable.
                Value::Int8(standby.applied_seq as i64),
                Value::Int8(standby.durable_seq as i64),
                Value::Int8(standby.applied_seq as i64),
                Value::Int8(standby.lag_bytes as i64),
                Value::Int8(standby.lag_ms as i64),
                connected_at,
                last_heartbeat,
            ]));
        }

        Ok(results)
    }

    #[cfg(not(feature = "ha-tier1"))]
    fn execute_pg_replication_standbys() -> Result<Vec<Tuple>> {
        Ok(vec![])
    }

    /// Execute pg_replication_primary() system view
    ///
    /// Returns primary connection status (run on standby)
    #[cfg(feature = "ha-tier1")]
    fn execute_pg_replication_primary() -> Result<Vec<Tuple>> {
        use crate::replication::ha_state;
        use chrono::{TimeZone, Utc};

        let state = ha_state();

        if let Some(primary) = state.get_primary() {
            let connected_at = Utc
                .timestamp_opt(primary.connected_at, 0)
                .single()
                .map(|dt| Value::Timestamp(dt))
                .unwrap_or(Value::Null);
            let last_heartbeat = Utc
                .timestamp_opt(primary.last_heartbeat, 0)
                .single()
                .map(|dt| Value::Timestamp(dt))
                .unwrap_or(Value::Null);

            Ok(vec![Tuple::new(vec![
                Value::String(primary.node_id.to_string()),
                Value::String(primary.address.clone()),
                Value::String(primary.state.as_str().to_string()),
                Value::Int8(primary.primary_lsn as i64),
                Value::Int8(primary.local_lsn as i64),
                Value::Int8(primary.lag_bytes as i64),
                Value::Int8(primary.lag_ms as i64),
                Value::Int8(primary.fencing_token as i64),
                connected_at,
                last_heartbeat,
            ])])
        } else {
            // No primary connection - return a row indicating disconnected state
            Ok(vec![Tuple::new(vec![
                Value::Null,
                Value::Null,
                Value::String("disconnected".to_string()),
                Value::Int8(0),
                Value::Int8(state.get_lsn() as i64),
                Value::Int8(0),
                Value::Int8(0),
                Value::Int8(0),
                Value::Null,
                Value::Null,
            ])])
        }
    }

    #[cfg(not(feature = "ha-tier1"))]
    fn execute_pg_replication_primary() -> Result<Vec<Tuple>> {
        Ok(vec![Tuple::new(vec![
            Value::Null,
            Value::Null,
            Value::String("N/A".to_string()),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Null,
            Value::Null,
        ])])
    }

    /// Execute pg_replication_metrics() system view
    ///
    /// Returns replication performance metrics
    #[cfg(feature = "ha-tier1")]
    fn execute_pg_replication_metrics() -> Result<Vec<Tuple>> {
        use crate::replication::ha_state;

        let state = ha_state();
        let metrics = state.get_metrics();

        let mut results = Vec::new();

        // Add each metric as a row
        let metrics_data = vec![
            ("wal_writes", metrics.wal_writes, "Total WAL write operations"),
            (
                "wal_bytes_written",
                metrics.wal_bytes_written,
                "Total bytes written to WAL",
            ),
            (
                "records_replicated",
                metrics.records_replicated,
                "Total records replicated to standbys",
            ),
            (
                "bytes_replicated",
                metrics.bytes_replicated,
                "Total bytes replicated to standbys",
            ),
            ("heartbeats_sent", metrics.heartbeats_sent, "Total heartbeats sent"),
            (
                "heartbeats_received",
                metrics.heartbeats_received,
                "Total heartbeats received",
            ),
            (
                "reconnect_count",
                metrics.reconnect_count,
                "Number of reconnection attempts",
            ),
            ("current_lsn", state.get_lsn(), "Current Log Sequence Number"),
            (
                "standby_count",
                state.standby_count() as u64,
                "Number of connected standbys",
            ),
        ];

        for (name, value, description) in metrics_data {
            results.push(Tuple::new(vec![
                Value::String(name.to_string()),
                Value::Int8(value as i64),
                Value::String(description.to_string()),
            ]));
        }

        // Add timestamp metrics
        if let Some(last_write) = metrics.last_wal_write {
            results.push(Tuple::new(vec![
                Value::String("last_wal_write_epoch".to_string()),
                Value::Int8(last_write),
                Value::String("Unix timestamp of last WAL write".to_string()),
            ]));
        }

        if let Some(last_repl) = metrics.last_replication {
            results.push(Tuple::new(vec![
                Value::String("last_replication_epoch".to_string()),
                Value::Int8(last_repl),
                Value::String("Unix timestamp of last replication".to_string()),
            ]));
        }

        Ok(results)
    }

    #[cfg(not(feature = "ha-tier1"))]
    fn execute_pg_replication_metrics() -> Result<Vec<Tuple>> {
        Ok(vec![Tuple::new(vec![
            Value::String("ha_enabled".to_string()),
            Value::Int8(0),
            Value::String("HA feature not enabled".to_string()),
        ])])
    }

    /// `heliosdb_standby_status`: the replication block of the node serving
    /// `storage` (spec P1.3) — the same values `/health` reports.
    fn execute_heliosdb_standby_status(ctx: &DictContext<'_>) -> Tuple {
        let storage = ctx.storage();
        let block = crate::standby_posture::status_block(storage);
        let optional_text = |value: Option<String>| value.map_or(Value::Null, Value::String);
        Tuple::new(vec![
            Value::String(block.role),
            Value::String(block.state),
            Value::Boolean(block.ready),
            Value::String(block.cursor),
            Value::String(block.primary_cursor),
            Value::Int8(i64::try_from(block.lag_bytes).unwrap_or(i64::MAX)),
            block.lag_secs.map_or(Value::Null, Value::Float8),
            optional_text(block.primary),
            Value::String(block.sync_mode),
            block.last_ack_sequence.map_or(Value::Null, |sequence| {
                Value::Int8(i64::try_from(sequence).unwrap_or(i64::MAX))
            }),
            Value::Int8(i64::try_from(block.epoch).unwrap_or(i64::MAX)),
            Value::Boolean(block.tls),
            optional_text(block.reason),
            optional_text(block.progress),
        ])
    }

    /// `heliosdb_archived_wal` (spec P3.1): one row per file of this node's
    /// archive, as its catalog lists it.
    #[cfg(feature = "ha-tier1")]
    fn execute_heliosdb_archived_wal() -> Vec<Tuple> {
        let int = |value: Option<u64>| {
            value.map_or(Value::Null, |value| {
                Value::Int8(i64::try_from(value).unwrap_or(i64::MAX))
            })
        };
        crate::replication::archive_catalog::archived_wal_rows()
            .into_iter()
            .map(|row| {
                Tuple::new(vec![
                    row.history
                        .map_or(Value::Null, |history| Value::String(history.to_string())),
                    int(row.epoch),
                    int(row.first_sequence),
                    int(row.last_sequence),
                    int(row.batches),
                    Value::Int8(i64::try_from(row.bytes).unwrap_or(i64::MAX)),
                    unix_timestamp(row.first_observed_at),
                    unix_timestamp(row.last_observed_at),
                    unix_timestamp(row.sealed_at),
                    Value::String(row.state.to_string()),
                    Value::String(row.path),
                    row.sha256.map_or(Value::Null, Value::String),
                ])
            })
            .collect()
    }

    /// Without `ha-tier1` no node archives anything.
    #[cfg(not(feature = "ha-tier1"))]
    fn execute_heliosdb_archived_wal() -> Vec<Tuple> {
        Vec::new()
    }

    /// `heliosdb_archive_gaps` (spec P3.1): the intervals this node's archive
    /// lacks.
    #[cfg(feature = "ha-tier1")]
    fn execute_heliosdb_archive_gaps() -> Vec<Tuple> {
        crate::replication::archive_catalog::archive_gap_rows()
            .into_iter()
            .map(|gap| {
                Tuple::new(vec![
                    Value::String(gap.history.to_string()),
                    Value::Int8(i64::try_from(gap.epoch).unwrap_or(i64::MAX)),
                    Value::Int8(i64::try_from(gap.from_sequence).unwrap_or(i64::MAX)),
                    Value::Int8(i64::try_from(gap.to_sequence).unwrap_or(i64::MAX)),
                    Value::String(gap.reason),
                ])
            })
            .collect()
    }

    #[cfg(not(feature = "ha-tier1"))]
    fn execute_heliosdb_archive_gaps() -> Vec<Tuple> {
        Vec::new()
    }

    /// `heliosdb_recovery_window` (spec P3.1): one row; `disabled` on a node
    /// that archives nothing.
    #[cfg(feature = "ha-tier1")]
    fn execute_heliosdb_recovery_window() -> Tuple {
        let row = crate::replication::archive_catalog::recovery_window_row();
        let int = |value: u64| Value::Int8(i64::try_from(value).unwrap_or(i64::MAX));
        Tuple::new(vec![
            Value::Boolean(row.enabled),
            row.archive_dir.map_or(Value::Null, Value::String),
            int(row.configured_window_secs),
            int(row.effective_window_secs),
            unix_timestamp(row.oldest_retained_at),
            unix_timestamp(row.newest_sealed_at),
            int(row.segments),
            int(row.bytes_retained),
            row.max_bytes.map_or(Value::Null, int),
            int(row.disk_reserve_bytes),
            row.free_bytes.map_or(Value::Null, int),
            int(row.pruned_inside_window_total),
            Value::Boolean(row.shortened),
            Value::String(row.state.to_string()),
        ])
    }

    #[cfg(not(feature = "ha-tier1"))]
    fn execute_heliosdb_recovery_window() -> Tuple {
        Tuple::new(vec![
            Value::Boolean(false),
            Value::Null,
            Value::Int8(0),
            Value::Int8(0),
            Value::Null,
            Value::Null,
            Value::Int8(0),
            Value::Int8(0),
            Value::Null,
            Value::Int8(0),
            Value::Null,
            Value::Int8(0),
            Value::Boolean(false),
            Value::String("disabled".to_string()),
        ])
    }

    /// `pg_control_checkpoint()`: one row whose LSNs are this node's physical
    /// position (a standby's applied cursor, a primary's written sequence) and
    /// whose `timeline_id` is the replication epoch (spec P1.3). Spec P5.1:
    /// the epoch the store holds (`repl:epoch`, 1 before any promotion), and
    /// `prev_timeline_id` the epoch it was promoted from (1 when never
    /// promoted, as PostgreSQL's timeline 1 reports).
    fn execute_pg_control_checkpoint(ctx: &DictContext<'_>) -> Tuple {
        let storage = ctx.storage();
        use crate::standby_posture::{current_sequence, epoch_and_previous, format_lsn};
        let lsn = format_lsn(current_sequence(Some(storage)));
        let (epoch, previous) = epoch_and_previous(Some(storage));
        let epoch = i64::try_from(epoch).unwrap_or(i64::MAX);
        let previous = i64::try_from(previous).unwrap_or(i64::MAX);
        Tuple::new(vec![
            Value::String(lsn.clone()),
            Value::String(lsn),
            Value::Int8(epoch),
            Value::Int8(previous),
            Value::Boolean(true),
        ])
    }

    /// Execute heliosdb_art_indexes view
    ///
    /// Returns information about all ART indexes
    fn execute_heliosdb_art_indexes(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let art_manager = storage.art_indexes();
        let indexes = art_manager.list_indexes();
        let mut results = Vec::new();

        for (name, table, index_type, columns) in indexes {
            // Get stats without cloning the entire tree
            if let Some(stats) = art_manager.index_stats(&name) {
                let columns_str = columns.join(", ");
                let node_count = stats.node4_count + stats.node16_count + stats.node48_count + stats.node256_count;

                results.push(Tuple::new(vec![
                    Value::String(name),
                    Value::String(table),
                    Value::String(columns_str),
                    Value::String(index_type.to_string()),
                    Value::Int8(stats.key_count as i64),
                    Value::Int8(stats.memory_bytes as i64),
                    Value::Int8(node_count as i64),
                    Value::Int8(stats.lookup_count as i64),
                ]));
            }
        }

        Ok(results)
    }

    /// Execute heliosdb_simd_capabilities view
    ///
    /// Returns information about CPU SIMD capabilities
    fn execute_heliosdb_simd_capabilities() -> Result<Vec<Tuple>> {
        use crate::storage::simd_filter::simd_capabilities;
        let caps = simd_capabilities();
        let mut results = Vec::new();

        // AVX-512
        results.push(Tuple::new(vec![
            Value::String("AVX-512".to_string()),
            Value::Boolean(caps.avx512f),
            Value::Int4(if caps.avx512f { 16 } else { 0 }),
            Value::String("512-bit SIMD (16 x i32/f32)".to_string()),
        ]));

        // AVX2
        results.push(Tuple::new(vec![
            Value::String("AVX2".to_string()),
            Value::Boolean(caps.avx2),
            Value::Int4(if caps.avx2 { 8 } else { 0 }),
            Value::String("256-bit SIMD (8 x i32/f32)".to_string()),
        ]));

        // SSE4.1
        results.push(Tuple::new(vec![
            Value::String("SSE4.1".to_string()),
            Value::Boolean(caps.sse41),
            Value::Int4(if caps.sse41 { 4 } else { 0 }),
            Value::String("128-bit SIMD (4 x i32/f32)".to_string()),
        ]));

        // Best available
        let best_level = caps.best_level();
        results.push(Tuple::new(vec![
            Value::String("BEST_AVAILABLE".to_string()),
            Value::Boolean(true),
            Value::Int4(best_level.i32_width() as i32),
            Value::String(caps.description()),
        ]));

        Ok(results)
    }

    /// Execute heliosdb_row_cache_stats view
    ///
    /// Returns row cache statistics
    fn execute_heliosdb_row_cache_stats(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let row_cache = storage.row_cache();
        let stats = row_cache.stats();
        let mut results = Vec::new();

        results.push(Tuple::new(vec![
            Value::String("lookups".to_string()),
            Value::Int8(stats.lookups as i64),
            Value::String("Total cache lookups".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("hits".to_string()),
            Value::Int8(stats.hits as i64),
            Value::String("Cache hits (found and not expired)".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("misses".to_string()),
            Value::Int8(stats.misses as i64),
            Value::String("Cache misses".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("expirations".to_string()),
            Value::Int8(stats.expirations as i64),
            Value::String("Expired entries encountered".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("evictions".to_string()),
            Value::Int8(stats.evictions as i64),
            Value::String("Entries evicted due to capacity".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("inserts".to_string()),
            Value::Int8(stats.inserts as i64),
            Value::String("Total entries inserted".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("current_entries".to_string()),
            Value::Int8(stats.current_entries as i64),
            Value::String("Current entry count".to_string()),
        ]));

        results.push(Tuple::new(vec![
            Value::String("hit_rate_pct".to_string()),
            Value::Int8((stats.hit_rate() * 100.0) as i64),
            Value::String("Cache hit rate percentage".to_string()),
        ]));

        Ok(results)
    }

    /// Execute heliosdb_lock_census view (W3.1 plateau attribution).
    ///
    /// One row per instrumented read-hot-path lock site: acquisitions,
    /// try-lock-contended count, and cumulative contended-wait nanos. Always
    /// empty unless the binary was built with the `lock-census` feature and
    /// `[performance] lock_census` is enabled — the counters are process-global
    /// (see `crate::lock_census`).
    fn execute_heliosdb_lock_census() -> Result<Vec<Tuple>> {
        let results = crate::lock_census::snapshot()
            .into_iter()
            .map(|site| {
                Tuple::new(vec![
                    Value::String(site.name.to_string()),
                    Value::Int8(site.acquisitions as i64),
                    Value::Int8(site.contended as i64),
                    Value::Int8(site.contended_wait_nanos as i64),
                ])
            })
            .collect();
        Ok(results)
    }

    /// Execute the `pg_advisory_locks` view (spec 03).
    ///
    /// Answers "who holds 72707369?" for every connection to THIS open
    /// database, not just the caller's — and not another open database's
    /// (sprinter 564e9ac1d762). The lock table is one process-global structure,
    /// but every key in it carries the `StorageEngine::instance_id()` it was
    /// taken under, and the engine serving this query is the one that may be
    /// reported. Listing a second `EmbeddedDatabase`'s holder session ids was
    /// the observability half of the unscoped-lock-table defect; an operator
    /// chasing a stuck migration needs the holder in the database they are
    /// connected to, and a session id from another one is worse than no row at
    /// all.
    ///
    /// Locks are exclusive-only in this build, so `mode` is a constant.
    fn execute_pg_advisory_locks(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
        let storage = ctx.storage();
        let results = crate::advisory_lock::manager()
            .snapshot_for_database(storage.instance_id())
            .into_iter()
            .map(|lock| {
                Tuple::new(vec![
                    Value::String(lock.key.kind().to_string()),
                    lock.key.classid().map_or(Value::Null, Value::Int4),
                    Value::Int8(lock.key.objid()),
                    // PostgreSQL lock-tag convention: 1 = bigint key, 2 = (int, int).
                    Value::Int4(if lock.key.classid().is_some() { 2 } else { 1 }),
                    Value::Int8(lock.owner.0 as i64),
                    Value::Int8(lock.session_count as i64),
                    Value::Int8(lock.xact_count as i64),
                    Value::String("ExclusiveLock".to_string()),
                ])
            })
            .collect();
        Ok(results)
    }

    /// Execute heliosdb_write_volume view (W3.2 version-format quantification).
    ///
    /// One row per statement class: bytes written to `data:`, to the
    /// `v:`/`v_idx:` version chain, and to secondary-index keys, plus a written-
    /// row count. All zero unless `[performance] write_volume_stats` is enabled;
    /// the counters are process-global (see `crate::write_volume`).
    fn execute_heliosdb_write_volume() -> Result<Vec<Tuple>> {
        let results = crate::write_volume::snapshot()
            .into_iter()
            .map(|stat| {
                Tuple::new(vec![
                    Value::String(stat.class.to_string()),
                    Value::Int8(stat.data_bytes as i64),
                    Value::Int8(stat.version_bytes as i64),
                    Value::Int8(stat.index_key_bytes as i64),
                    Value::Int8(stat.rows as i64),
                ])
            })
            .collect();
        Ok(results)
    }

    /// Execute heliosdb_copy_phase_stats view (W3.4 ART-maintenance attribution).
    ///
    /// One row per COPY fast-path funnel phase: cumulative wall nanos, a call
    /// count (COPY batches through the phase), and a processed-row count. All
    /// zero unless `[performance] copy_phase_stats` is enabled; the counters are
    /// process-global (see `crate::copy_phase_stats`).
    fn execute_heliosdb_copy_phase_stats() -> Result<Vec<Tuple>> {
        let results = crate::copy_phase_stats::snapshot()
            .into_iter()
            .map(|stat| {
                Tuple::new(vec![
                    Value::String(stat.phase.to_string()),
                    Value::Int8(stat.total_nanos as i64),
                    Value::Int8(stat.calls as i64),
                    Value::Int8(stat.rows as i64),
                ])
            })
            .collect();
        Ok(results)
    }
}

impl Default for SystemViewRegistry {
    fn default() -> Self {
        Self::new()
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;
    use crate::Config;

    #[test]
    fn test_registry_creation() {
        let registry = SystemViewRegistry::new();
        assert!(registry.is_system_view("pg_database_branches"));
        assert!(registry.is_system_view("pg_mv_staleness"));
        assert!(registry.is_system_view("pg_vector_index_stats"));
        assert!(!registry.is_system_view("nonexistent_view"));
    }

    #[test]
    fn test_get_schema() {
        let registry = SystemViewRegistry::new();
        let schema = registry.get_schema("pg_database_branches").unwrap();
        assert_eq!(schema.columns.len(), 9);
        assert_eq!(schema.columns[0].name, "branch_name");
    }

    #[test]
    fn test_list_views() {
        let registry = SystemViewRegistry::new();
        let views = registry.list_views();
        assert!(views.len() >= 3);
        assert!(views.contains(&"pg_database_branches"));
    }

    #[test]
    fn test_execute_pg_database_branches() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("Failed to create storage");

        // Create a test branch
        storage
            .create_branch("test_branch", Some("main"), crate::storage::BranchOptions::default())
            .expect("Failed to create branch");

        let registry = SystemViewRegistry::new();
        let results = registry
            .execute("pg_database_branches", &DictContext::new(&storage))
            .expect("Failed to execute pg_database_branches");

        // Should have at least 2 branches (main + test_branch)
        assert!(results.len() >= 2);

        // Verify first result has correct number of columns
        assert_eq!(results.first().map(|r| r.values.len()), Some(9));
    }

    #[test]
    fn test_execute_pg_mv_staleness() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("Failed to create storage");

        let registry = SystemViewRegistry::new();
        let results = registry
            .execute("pg_mv_staleness", &DictContext::new(&storage))
            .expect("Failed to execute pg_mv_staleness");

        // Should return empty results if no materialized views exist
        assert_eq!(results.len(), 0);
    }

    #[test]
    fn test_execute_pg_vector_index_stats() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("Failed to create storage");

        let registry = SystemViewRegistry::new();
        let results = registry
            .execute("pg_vector_index_stats", &DictContext::new(&storage))
            .expect("Failed to execute pg_vector_index_stats");

        // Should return empty results if no vector indexes exist
        assert_eq!(results.len(), 0);
    }

    /// HDB-011: the `pg_type` inventory must be internally consistent. Nothing
    /// downstream can tell two rows apart if they share an OID or a name, and a
    /// client that follows `typelem` needs the element row to exist.
    #[test]
    #[allow(clippy::indexing_slicing, clippy::panic)]
    fn hdb011_pg_type_inventory_is_consistent() {
        let config = Config::in_memory();
        let storage = StorageEngine::open_in_memory(&config).expect("storage");
        let registry = SystemViewRegistry::new();
        let rows = registry
            .execute("pg_type", &DictContext::new(&storage))
            .expect("pg_type");
        let schema = registry.get_schema("pg_type").expect("pg_type schema");

        assert_eq!(schema.columns.len(), 22, "pg_type column count");
        for row in &rows {
            assert_eq!(
                row.values.len(),
                schema.columns.len(),
                "every pg_type row must be as wide as the registered schema"
            );
        }

        let col = |name: &str| {
            schema
                .columns
                .iter()
                .position(|c| c.name == name)
                .unwrap_or_else(|| panic!("pg_type has no {name} column"))
        };
        let (oid_i, name_i, elem_i, arr_i) = (col("oid"), col("typname"), col("typelem"), col("typarray"));
        let (typtype_i, cat_i) = (col("typtype"), col("typcategory"));
        let (byval_i, coll_i) = (col("typbyval"), col("typcollation"));
        let (in_i, out_i) = (col("typinput"), col("typoutput"));

        let int4 = |t: &Tuple, i: usize| match &t.values[i] {
            Value::Int4(v) => *v,
            other => panic!("expected Int4, got {other:?}"),
        };
        let text = |t: &Tuple, i: usize| match &t.values[i] {
            Value::String(s) => s.clone(),
            other => panic!("expected text, got {other:?}"),
        };

        let mut by_oid: HashMap<i32, String> = HashMap::new();
        let mut names: HashSet<String> = HashSet::new();
        for row in &rows {
            let oid = int4(row, oid_i);
            let name = text(row, name_i);
            assert!(
                by_oid.insert(oid, name.clone()).is_none(),
                "duplicate pg_type oid {oid} ({name})"
            );
            assert!(names.insert(name.clone()), "duplicate pg_type name {name}");
        }

        for row in &rows {
            let name = text(row, name_i);
            let elem = int4(row, elem_i);
            if elem != 0 {
                let base = by_oid
                    .get(&elem)
                    .unwrap_or_else(|| panic!("{name}.typelem = {elem} names no pg_type row"));
                if text(row, cat_i) == "A" {
                    assert_eq!(name, format!("_{base}"), "an array row must be named _<element>");
                } else {
                    // PostgreSQL geometric non-array `typelem`s: point/line -> float8, lseg/box -> point.
                    assert!(
                        matches!(
                            (name.as_str(), base.as_str()),
                            ("point", "float8") | ("line", "float8") | ("lseg", "point") | ("box", "point")
                        ),
                        "unexpected non-array typelem: {name} -> {base}"
                    );
                }
            }
            let arr = int4(row, arr_i);
            if arr != 0 {
                let array_row = by_oid
                    .get(&arr)
                    .unwrap_or_else(|| panic!("{name}.typarray = {arr} names no pg_type row"));
                assert_eq!(*array_row, format!("_{name}"), "typarray must point at _<name>");
            }
        }

        // Review FIX-3: `typtype` is derived from `typcategory`, not hard-coded
        // to 'b'. A driver that classifies by it (Npgsql) must see the ranges
        // as ranges and the pseudo-types as pseudo-types.
        let row_index = |want: &str| {
            rows.iter()
                .position(|r| text(r, name_i) == want)
                .unwrap_or_else(|| panic!("pg_type has no {want} row"))
        };
        let str_of = |want: &str, col: usize| text(&rows[row_index(want)], col);
        let i32_of = |want: &str, col: usize| int4(&rows[row_index(want)], col);
        let bool_of =
            |want: &str, col: usize| matches!(rows[row_index(want)].values.get(col), Some(Value::Boolean(true)));

        assert_eq!(str_of("int4", typtype_i), "b", "a base type is typtype 'b'");
        assert_eq!(str_of("int4range", typtype_i), "r", "a range type is typtype 'r'");
        assert_eq!(str_of("void", typtype_i), "p", "a pseudo-type is typtype 'p'");
        assert_eq!(str_of("unknown", typtype_i), "p", "`unknown` is a pseudo-type too");
        assert_eq!(str_of("_int4", typtype_i), "b", "an array of a base type stays 'b'");

        // Review NIT-4: the divergences from `pg_type.dat` the first pass had.
        assert!(bool_of("xid", byval_i), "xid is pass-by-value in PostgreSQL");
        assert!(bool_of("cid", byval_i), "cid is pass-by-value in PostgreSQL");
        assert_eq!(i32_of("name", coll_i), 950, "name collates C (950)");
        assert_eq!(i32_of("text", coll_i), 100, "text takes the default collation");
        assert_eq!(i32_of("point", elem_i), 701, "point's element type is float8");

        // Review NIT-5: `builtin_type_io` is a `&'static` table, so a new
        // BUILTIN_TYPES entry that forgets to add itself there falls into the
        // `_` arm and reports `unknownin` — which only `unknown` may report.
        for row in &rows {
            let name = text(row, name_i);
            let (input, output) = (text(row, in_i), text(row, out_i));
            assert!(
                !input.is_empty() && !output.is_empty(),
                "{name} must report typinput/typoutput"
            );
            if name != "unknown" {
                assert_ne!(input, "unknownin", "{name} is missing from builtin_type_io");
            }
        }

        // The whole point of the rewrite: the legacy 7-row set is a strict
        // subset, and the inventory is big enough to answer real clients.
        assert!(rows.len() >= 90, "expected the full inventory, got {}", rows.len());
        for (name, oid) in [
            ("bool", 16),
            ("int8", 20),
            ("int2", 21),
            ("int4", 23),
            ("text", 25),
            ("json", 114),
            ("float4", 700),
            ("float8", 701),
            ("varchar", 1043),
            ("timestamp", 1114),
            ("numeric", 1700),
            ("uuid", 2950),
            // HDB-002: 3614/3615 are PostgreSQL's FTS OIDs, and `vector` has
            // its own private one instead of squatting on `tsvector`'s.
            ("tsvector", 3614),
            ("tsquery", 3615),
            ("vector", 16385),
            ("_vector", 16386),
            ("jsonb", 3802),
            ("_int4", 1007),
        ] {
            assert_eq!(
                by_oid.get(&oid).map(String::as_str),
                Some(name),
                "pg_type oid {oid} must be {name}"
            );
        }
    }
}
