//! The canonical `hdb_*` views.
//!
//! One normalized shape for every kind of object and every piece of server
//! state. Most views are a projection of the producer that already reads the
//! state (renamed columns, booleans where a catalog used `YES`/`NO`), so a
//! canonical view and the catalog name that later becomes its alias can never
//! disagree. A few need a join or the dictionary context and have their own
//! producer below.
//!
//! Column conventions: `snake_case`; `schema_name`, `table_name`,
//! `column_name`, `index_name`, `role_name`, `branch_name`, `database_name`,
//! `created_at`, `owner` mean the same thing in every view; booleans start
//! with `is_` or `has_`; sizes are bytes in `*_bytes`; an unmeasured value is
//! NULL, never 0.

use super::context::DictContext;
use super::oid::{stable_oid, DictOids, OidClass, OidScope};
use crate::privileges::catalog::{FUNCTION, TABLE};
use crate::privileges::gate::{routine_key, Gate};
use crate::sql::logical_plan::{ParamMode, TriggerEvent, TriggerFor, TriggerTiming};
use crate::sql::phase3::system_views::{SystemViewRegistry, SystemViewSchema};
use crate::storage::internal_relations::{
    engine_schema_and_name, is_internal_relation, materialized_view_of, InternalKind,
};
use crate::{Column, ColumnStorageMode, DataType, Result, Schema, Tuple, Value};

/// Where one output column comes from.
#[derive(Clone)]
enum Src {
    /// The source column of that name, unchanged.
    Col(&'static str),
    /// The source column of that name, read as `YES` / `NO` into a boolean.
    YesNo(&'static str),
    /// The source column of that name through a function, into the given type.
    Map(&'static str, DataType, fn(&Value) -> Value),
    /// A constant text.
    Text(&'static str),
}

/// A view that projects another view.
struct Projection {
    name: &'static str,
    description: &'static str,
    source: &'static str,
    /// Empty: every source column, under its own name.
    columns: &'static [(&'static str, Src)],
    /// The source columns naming the schema and the relation a row describes:
    /// the row is shown only to a session that may see that relation.
    relation: Option<(&'static str, &'static str)>,
}

fn yes_no(value: &Value) -> Value {
    match value {
        Value::String(text) => Value::Boolean(text.eq_ignore_ascii_case("YES")),
        _ => Value::Null,
    }
}

fn permissive(value: &Value) -> Value {
    match value {
        Value::String(text) => Value::Boolean(text.eq_ignore_ascii_case("PERMISSIVE")),
        _ => Value::Null,
    }
}

fn type_kind(value: &Value) -> Value {
    let name = match value {
        Value::String(kind) => match kind.as_str() {
            "b" => "base",
            "c" => "composite",
            "d" => "domain",
            "e" => "enum",
            "p" => "pseudo",
            "r" => "range",
            _ => "other",
        },
        _ => return Value::Null,
    };
    Value::String(name.to_string())
}

const PROJECTIONS: &[Projection] = &[
    Projection {
        name: "hdb_databases",
        description: "One row per database",
        source: "pg_database",
        columns: &[
            ("oid", Src::Col("oid")),
            ("database_name", Src::Col("datname")),
            ("encoding", Src::Col("encoding")),
            ("collation", Src::Col("datcollate")),
            ("ctype", Src::Col("datctype")),
            ("is_template", Src::Col("datistemplate")),
            ("allows_connections", Src::Col("datallowconn")),
            ("connection_limit", Src::Col("datconnlimit")),
        ],
        relation: None,
    },
    Projection {
        name: "hdb_columns",
        description: "One row per column of every table, including internal tables",
        source: "information_schema.columns",
        columns: &[
            ("table_catalog", Src::Text("heliosdb")),
            ("schema_name", Src::Col("table_schema")),
            ("table_name", Src::Col("table_name")),
            ("column_name", Src::Col("column_name")),
            ("ordinal_position", Src::Col("ordinal_position")),
            ("column_default", Src::Col("column_default")),
            ("is_nullable", Src::YesNo("is_nullable")),
            ("data_type", Src::Col("data_type")),
            ("udt_name", Src::Col("udt_name")),
            ("is_generated", Src::Col("is_generated")),
            ("generation_expression", Src::Col("generation_expression")),
            ("is_identity", Src::YesNo("is_identity")),
            ("identity_generation", Src::Col("identity_generation")),
            ("identity_start", Src::Col("identity_start")),
            ("identity_increment", Src::Col("identity_increment")),
            ("identity_maximum", Src::Col("identity_maximum")),
            ("identity_minimum", Src::Col("identity_minimum")),
            ("identity_cycle", Src::Col("identity_cycle")),
        ],
        relation: Some(("table_schema", "table_name")),
    },
    Projection {
        name: "hdb_constraints",
        description: "One row per constraint",
        source: "information_schema.table_constraints",
        columns: &[
            ("database_name", Src::Col("constraint_catalog")),
            ("schema_name", Src::Col("constraint_schema")),
            ("constraint_name", Src::Col("constraint_name")),
            ("table_name", Src::Col("table_name")),
            ("constraint_type", Src::Col("constraint_type")),
        ],
        relation: Some(("constraint_schema", "table_name")),
    },
    Projection {
        name: "hdb_foreign_keys",
        description: "One row per foreign key: the constraint it is, the one it references, and its rules",
        source: "information_schema.referential_constraints",
        columns: &[
            ("database_name", Src::Col("constraint_catalog")),
            ("schema_name", Src::Col("constraint_schema")),
            ("constraint_name", Src::Col("constraint_name")),
            ("referenced_schema_name", Src::Col("unique_constraint_schema")),
            ("referenced_constraint_name", Src::Col("unique_constraint_name")),
            ("match_option", Src::Col("match_option")),
            ("update_rule", Src::Col("update_rule")),
            ("delete_rule", Src::Col("delete_rule")),
        ],
        relation: None,
    },
    Projection {
        name: "hdb_views",
        description: "One row per view, with its definition",
        source: "pg_views",
        columns: &[
            ("schema_name", Src::Col("schemaname")),
            ("view_name", Src::Col("viewname")),
            ("owner", Src::Col("viewowner")),
            ("definition", Src::Col("definition")),
        ],
        relation: Some(("schemaname", "viewname")),
    },
    Projection {
        name: "hdb_sequences",
        description: "One row per sequence",
        source: "pg_sequences",
        columns: &[
            ("schema_name", Src::Col("schemaname")),
            ("sequence_name", Src::Col("sequencename")),
            ("owner", Src::Col("sequenceowner")),
            ("data_type", Src::Col("data_type")),
            ("start_value", Src::Col("start_value")),
            ("min_value", Src::Col("min_value")),
            ("max_value", Src::Col("max_value")),
            ("increment_by", Src::Col("increment_by")),
            ("is_cycle", Src::Col("cycle")),
            ("cache_size", Src::Col("cache_size")),
            ("last_value", Src::Col("last_value")),
        ],
        relation: None,
    },
    Projection {
        name: "hdb_types",
        description: "One row per type: built-in, domain, enum",
        source: "pg_type",
        columns: &[
            ("oid", Src::Col("oid")),
            ("type_name", Src::Col("typname")),
            ("type_kind", Src::Map("typtype", DataType::Text, type_kind)),
            ("category", Src::Col("typcategory")),
            ("length_bytes", Src::Col("typlen")),
            ("element_oid", Src::Col("typelem")),
            ("base_type_oid", Src::Col("typbasetype")),
        ],
        relation: None,
    },
    Projection {
        name: "hdb_sessions",
        description: "One row per live session",
        source: "pg_stat_activity",
        columns: &[
            ("pid", Src::Col("pid")),
            ("database_name", Src::Col("datname")),
            ("role_name", Src::Col("usename")),
            ("application_name", Src::Col("application_name")),
            ("client_address", Src::Col("client_addr")),
            ("client_port", Src::Col("client_port")),
            ("listener", Src::Col("listener")),
            ("authentication_method", Src::Col("auth_method")),
            ("state", Src::Col("state")),
            ("current_statement", Src::Col("query")),
            ("started_at", Src::Col("backend_start")),
            ("state_changed_at", Src::Col("state_change")),
            ("branch_name", Src::Col("branch")),
            ("transaction_started_at", Src::Col("xact_start")),
            ("statement_started_at", Src::Col("query_start")),
            ("wait_event_type", Src::Col("wait_event_type")),
            ("wait_event", Src::Col("wait_event")),
        ],
        relation: None,
    },
    Projection {
        name: "hdb_settings",
        description: "One row per run-time parameter",
        source: "pg_settings",
        columns: &[
            ("name", Src::Col("name")),
            ("value", Src::Col("setting")),
            ("unit", Src::Col("unit")),
            ("category", Src::Col("category")),
            ("description", Src::Col("short_desc")),
            ("context", Src::Col("context")),
            ("value_type", Src::Col("vartype")),
            ("source", Src::Col("source")),
            ("min_value", Src::Col("min_val")),
            ("max_value", Src::Col("max_val")),
            ("allowed_values", Src::Col("enumvals")),
            ("default_value", Src::Col("boot_val")),
            ("reset_value", Src::Col("reset_val")),
            ("source_file", Src::Col("sourcefile")),
            ("is_pending_restart", Src::Col("pending_restart")),
        ],
        relation: None,
    },
    Projection {
        name: "hdb_roles",
        description: "One row per role",
        source: "pg_roles",
        columns: &[
            ("oid", Src::Col("oid")),
            ("role_name", Src::Col("rolname")),
            ("is_superuser", Src::Col("rolsuper")),
            ("has_inherit", Src::Col("rolinherit")),
            ("has_create_role", Src::Col("rolcreaterole")),
            ("has_create_database", Src::Col("rolcreatedb")),
            ("has_login", Src::Col("rolcanlogin")),
            ("has_replication", Src::Col("rolreplication")),
            ("has_bypass_row_level_security", Src::Col("rolbypassrls")),
            ("connection_limit", Src::Col("rolconnlimit")),
            ("valid_until", Src::Col("rolvaliduntil")),
        ],
        relation: None,
    },
    Projection {
        name: "hdb_privileges",
        description: "One row per privilege granted on a table",
        source: "information_schema.table_privileges",
        columns: &[
            ("grantor", Src::Col("grantor")),
            ("grantee", Src::Col("grantee")),
            ("database_name", Src::Col("table_catalog")),
            ("schema_name", Src::Col("table_schema")),
            ("table_name", Src::Col("table_name")),
            ("privilege_type", Src::Col("privilege_type")),
            ("is_grantable", Src::YesNo("is_grantable")),
        ],
        relation: Some(("table_schema", "table_name")),
    },
    Projection {
        name: "hdb_policies",
        description: "One row per row-level-security policy",
        source: "pg_policies",
        columns: &[
            ("schema_name", Src::Col("schemaname")),
            ("table_name", Src::Col("tablename")),
            ("policy_name", Src::Col("policyname")),
            ("is_permissive", Src::Map("permissive", DataType::Boolean, permissive)),
            ("roles", Src::Col("roles")),
            ("command", Src::Col("cmd")),
            ("using_expression", Src::Col("qual")),
            ("check_expression", Src::Col("with_check")),
        ],
        relation: Some(("schemaname", "tablename")),
    },
    Projection {
        name: "hdb_replication_nodes",
        description: "One row per node known to this node's replication",
        source: "pg_replication_standbys",
        columns: &[],
        relation: None,
    },
    Projection {
        name: "hdb_replication_status",
        description: "This node's replication state",
        source: "pg_replication_status",
        columns: &[],
        relation: None,
    },
    Projection {
        name: "hdb_archive_segments",
        description: "One row per archived WAL segment",
        source: "heliosdb_archived_wal",
        columns: &[],
        relation: None,
    },
    Projection {
        name: "hdb_archive_gaps",
        description: "One row per interval the archive lacks",
        source: "heliosdb_archive_gaps",
        columns: &[],
        relation: None,
    },
    Projection {
        name: "hdb_recovery_window",
        description: "The window the archive can recover",
        source: "heliosdb_recovery_window",
        columns: &[],
        relation: None,
    },
];

fn column(name: &str, data_type: DataType) -> Column {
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

fn source_type(registry: &SystemViewRegistry, view: &str, name: &str) -> Option<DataType> {
    registry
        .get_schema(view)?
        .columns
        .iter()
        .find(|c| c.name == name)
        .map(|c| c.data_type.clone())
}

fn projection_schema(registry: &SystemViewRegistry, projection: &Projection) -> Option<Schema> {
    let source = registry.get_schema(projection.source)?;
    if projection.columns.is_empty() {
        return Some(source.clone());
    }
    let mut columns = Vec::new();
    for (name, src) in projection.columns {
        let data_type = match src {
            Src::Col(from) => source_type(registry, projection.source, from)?,
            Src::YesNo(from) => {
                source_type(registry, projection.source, from)?;
                DataType::Boolean
            }
            Src::Map(from, data_type, _) => {
                source_type(registry, projection.source, from)?;
                data_type.clone()
            }
            Src::Text(_) => DataType::Text,
        };
        columns.push(column(name, data_type));
    }
    Some(Schema { columns })
}

/// The rows of a view with its column names, for joins in a producer.
struct Rel {
    names: Vec<String>,
    rows: Vec<Tuple>,
}

impl Rel {
    fn read(registry: &SystemViewRegistry, view: &str, ctx: &DictContext<'_>) -> Result<Self> {
        let names = registry
            .get_schema(view)
            .map(|schema| schema.columns.iter().map(|c| c.name.clone()).collect())
            .unwrap_or_default();
        Ok(Self {
            names,
            rows: registry.execute(view, ctx)?,
        })
    }

    fn get(&self, row: &Tuple, name: &str) -> Value {
        self.names
            .iter()
            .position(|n| n == name)
            .and_then(|i| row.values.get(i))
            .cloned()
            .unwrap_or(Value::Null)
    }
}

fn text(value: &Value) -> String {
    match value {
        Value::String(text) => text.clone(),
        other => other.to_string(),
    }
}

/// The storage key of a relation: `schema.name`, the bare name in `public`.
fn relation_key(schema: &str, name: &str) -> String {
    if schema.is_empty() || schema.eq_ignore_ascii_case("public") {
        name.to_string()
    } else {
        format!("{schema}.{name}")
    }
}

/// Which relations the session running the statement may see: every one for
/// an unrestricted caller or a superuser, otherwise the ones it owns or holds
/// a privilege on (the gate of `crate::privileges`).
struct Visibility<'a> {
    gate: Option<Gate<'a>>,
}

impl<'a> Visibility<'a> {
    fn of(ctx: &DictContext<'a>) -> Result<Self> {
        let gate = Gate::current(ctx.storage())?.filter(|gate| !gate.is_superuser());
        Ok(Self { gate })
    }

    fn is_unrestricted(&self) -> bool {
        self.gate.is_none()
    }

    /// True if the session may see the relation with this storage key.
    fn sees(&self, key: &str) -> bool {
        self.gate.as_ref().is_none_or(|gate| gate.may_see_relation(key))
    }

    /// True if the session may see the relation `schema`.`name`.
    fn sees_relation(&self, schema: &Value, name: &Value) -> bool {
        self.is_unrestricted() || self.sees(&relation_key(&text(schema), &text(name)))
    }
}

fn project(registry: &SystemViewRegistry, projection: &Projection, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let mut source = Rel::read(registry, projection.source, ctx)?;
    if let Some((schema, name)) = projection.relation {
        let visibility = Visibility::of(ctx)?;
        if !visibility.is_unrestricted() {
            let kept: Vec<Tuple> = source
                .rows
                .iter()
                .filter(|row| visibility.sees_relation(&source.get(row, schema), &source.get(row, name)))
                .cloned()
                .collect();
            source.rows = kept;
        }
    }
    if projection.columns.is_empty() {
        return Ok(source.rows);
    }
    Ok(source
        .rows
        .iter()
        .map(|row| {
            Tuple::new(
                projection
                    .columns
                    .iter()
                    .map(|(_, src)| match src {
                        Src::Col(from) => source.get(row, from),
                        Src::YesNo(from) => yes_no(&source.get(row, from)),
                        Src::Map(from, _, map) => map(&source.get(row, from)),
                        Src::Text(constant) => Value::String((*constant).to_string()),
                    })
                    .collect(),
            )
        })
        .collect())
}

/// Views with their own producer: a join, or state only the context holds.
const CUSTOM: &[(&str, &str)] = &[
    ("hdb_schemas", "One row per schema"),
    (
        "hdb_tables",
        "One row per table, including the engine's internal tables",
    ),
    (
        "hdb_materialized_views",
        "One row per materialized view, with staleness and last refresh",
    ),
    (
        "hdb_indexes",
        "One row per index, ordinary and vector, with its definition",
    ),
    (
        "hdb_index_columns",
        "One row per key part of an index: a column, or an expression",
    ),
    ("hdb_routines", "One row per user function or procedure"),
    (
        "hdb_routine_parameters",
        "One row per parameter of a user function or procedure",
    ),
    ("hdb_triggers", "One row per trigger"),
    ("hdb_tenants", "One row per tenant"),
    (
        "hdb_branches",
        "One row per branch, with its parent, state and statistics",
    ),
    (
        "hdb_storage_stats",
        "Engine-level counters: one row per component and metric",
    ),
    (
        "hdb_schema_objects",
        "One row per user table, index, view, materialized view and trigger, with the SQL that creates it",
    ),
    (
        "hdb_encryption_status",
        "Envelope encryption hierarchy, active and retiring data keys, invocation counters, and re-encryption progress",
    ),
    (
        "hdb_backup_progress",
        "In-flight online BACKUP DATABASE operations with phase and byte progress",
    ),
    (
        "hdb_backups",
        "Completed, cancelled, and failed online and scheduled backups",
    ),
    (
        "hdb_table_stats",
        "Per-table row count, MVCC history byte footprint, oldest readable snapshot, and retention setting",
    ),
    (
        "hdb_vector_indexes",
        "One row per vector index, with its target table, state, HNSW parameters, quantization, and persistence",
    ),
    (
        "hdb_locks",
        "One row per held or awaited relation, row, or advisory lock",
    ),
    (
        "hdb_audit_log",
        "Tamper-evident audit log records in hash-chain sequence order (superuser only)",
    ),
    (
        "hdb_audit_verify",
        "Verification report of the tamper-evident audit hash chain (superuser only)",
    ),
    (
        "hdb_shard_identity",
        "Cluster, shard, and node identity, authority epoch, writability, and capabilities",
    ),
    (
        "hdb_shards",
        "One row per hash-slot range covering all 16,384 slots on this node",
    ),
    (
        "hdb_shard_keys",
        "One row per declared shard-key column of a sharded user table",
    ),
    (
        "hdb_shard_tables",
        "One row per user table with its sharding class and reference content version",
    ),
    (
        "hdb_shard_moves",
        "Active and historical online slot-range move and drop jobs on this node",
    ),
    (
        "hdb_shard_rebalancer",
        "Automatic shard rebalancer leadership, skew evaluation, and last move status",
    ),
];

fn custom_schema(registry: &SystemViewRegistry, name: &str) -> Option<Schema> {
    let t = DataType::Text;
    let b = DataType::Boolean;
    let cols: Vec<(&str, DataType)> = match name {
        "hdb_schemas" => vec![
            ("oid", DataType::Int4),
            ("database_name", t.clone()),
            ("schema_name", t.clone()),
            ("owner", t.clone()),
        ],
        "hdb_tables" => vec![
            ("oid", DataType::Int4),
            ("schema_name", t.clone()),
            ("table_name", t.clone()),
            ("kind", t.clone()),
            ("is_internal", b),
            ("owner", t.clone()),
            ("column_count", DataType::Int4),
        ],
        "hdb_materialized_views" => {
            let mv = |c: &str| source_type(registry, "pg_mv_staleness", c);
            vec![
                ("schema_name", t.clone()),
                ("view_name", t.clone()),
                ("owner", t.clone()),
                ("is_populated", b),
                ("definition", t.clone()),
                ("status", t.clone()),
                ("last_refreshed_at", mv("last_update")?),
                ("pending_changes", mv("pending_changes")?),
                ("staleness_seconds", mv("staleness_sec")?),
                ("last_refresh_duration_ms", DataType::Int8),
                ("next_refresh_at", DataType::Timestamp),
                ("last_error", t.clone()),
                ("last_refresh_mode", t.clone()),
            ]
        }
        "hdb_indexes" => vec![
            ("oid", DataType::Int4),
            ("schema_name", t.clone()),
            ("table_name", t.clone()),
            ("index_name", t.clone()),
            ("method", t.clone()),
            ("is_unique", b.clone()),
            ("is_primary", b.clone()),
            ("key_count", DataType::Int4),
            ("definition", t.clone()),
        ],
        "hdb_index_columns" => vec![
            ("index_oid", DataType::Int4),
            ("schema_name", t.clone()),
            ("table_name", t.clone()),
            ("index_name", t.clone()),
            ("ordinal_position", DataType::Int4),
            ("column_name", t.clone()),
            ("expression", t.clone()),
        ],
        "hdb_routines" => vec![
            ("oid", DataType::Int4),
            ("schema_name", t.clone()),
            ("routine_name", t.clone()),
            ("routine_kind", t.clone()),
            ("owner", t.clone()),
            ("language", t.clone()),
            ("return_type", t.clone()),
            ("argument_types", t.clone()),
            ("argument_count", DataType::Int4),
            ("volatility", t.clone()),
            ("source", t.clone()),
            ("created_at", DataType::Timestamp),
        ],
        "hdb_routine_parameters" => vec![
            ("routine_oid", DataType::Int4),
            ("schema_name", t.clone()),
            ("routine_name", t.clone()),
            ("routine_kind", t.clone()),
            ("ordinal_position", DataType::Int4),
            ("parameter_name", t.clone()),
            ("parameter_mode", t.clone()),
            ("data_type", t.clone()),
            ("has_default", b),
        ],
        "hdb_triggers" => vec![
            ("schema_name", t.clone()),
            ("trigger_name", t.clone()),
            ("table_name", t.clone()),
            ("timing", t.clone()),
            ("events", t.clone()),
            ("for_each", t.clone()),
            ("is_enabled", b),
            ("created_at", DataType::Timestamp),
        ],
        "hdb_tenants" => vec![
            ("tenant_id", t.clone()),
            ("tenant_name", t.clone()),
            ("plan_id", t.clone()),
            ("isolation_mode", t.clone()),
            ("has_row_level_security", b),
            ("created_at", t.clone()),
        ],
        "hdb_branches" => {
            let br = |c: &str| source_type(registry, "pg_database_branches", c);
            let st = |c: &str| source_type(registry, "pg_branch_stats", c);
            vec![
                ("branch_name", t.clone()),
                ("branch_id", br("branch_id")?),
                ("parent_branch", t.clone()),
                ("created_at", br("created_at")?),
                ("state", br("status")?),
                ("expires_at", br("expires_at")?),
                ("label", br("label")?),
                ("fork_point_lsn", br("fork_point_lsn")?),
                ("size_bytes", st("storage_bytes")?),
                ("modified_keys", st("modified_keys")?),
                ("commit_count", st("commit_count")?),
                ("last_modified_at", st("last_modified")?),
                ("branch_mode", t.clone()),
                ("storage_status", t),
                ("live_bytes", DataType::Int8),
                ("delta_bytes", DataType::Int8),
                ("frozen_bytes", DataType::Int8),
                ("hwm_bytes", DataType::Int8),
            ]
        }
        "hdb_storage_stats" => vec![("component", t.clone()), ("metric", t.clone()), ("value", t.clone())],
        "hdb_schema_objects" => vec![
            ("object_type", t.clone()),
            ("schema_name", t.clone()),
            ("object_name", t.clone()),
            ("table_name", t.clone()),
            ("rootpage", DataType::Int4),
            ("sql", t.clone()),
            ("is_temporary", b),
        ],
        "hdb_encryption_status" => vec![
            ("enabled", b.clone()),
            ("envelope_enabled", b.clone()),
            ("active_key_id", DataType::Int4),
            ("kek_fingerprint", t.clone()),
            ("key_id", DataType::Int4),
            ("state", t.clone()),
            ("fingerprint", t.clone()),
            ("invocations", DataType::Int8),
            ("invocation_warn_threshold", DataType::Int8),
            ("rotation_due", b),
            ("rotation_due_reason", t.clone()),
            ("reencrypt_percent", DataType::Float8),
        ],
        "hdb_backup_progress" => vec![
            ("backup_id", DataType::Int8),
            ("format", t.clone()),
            ("path", t.clone()),
            ("phase", t.clone()),
            ("bytes_written", DataType::Int8),
            ("tables_done", DataType::Int8),
            ("tables_total", DataType::Int8),
            ("started_at", DataType::Int8),
        ],
        "hdb_backups" => vec![
            ("backup_id", DataType::Int8),
            ("started_at", DataType::Int8),
            ("finished_at", DataType::Int8),
            ("format", t.clone()),
            ("path", t.clone()),
            ("status", t.clone()),
            ("bytes", DataType::Int8),
            ("wal_lsn", DataType::Int8),
            ("encrypted", b.clone()),
            ("scheduled", b),
            ("error", t.clone()),
        ],
        "hdb_table_stats" => vec![
            ("table_name", t.clone()),
            ("row_count", DataType::Int8),
            ("history_version_keys", DataType::Int8),
            ("history_bytes", DataType::Int8),
            ("history_horizon", DataType::Int8),
            ("oldest_readable_scn", DataType::Int8),
            ("history_retention_secs", DataType::Int8),
        ],
        "hdb_vector_indexes" => vec![
            ("table_name", t.clone()),
            ("column_name", t.clone()),
            ("index_name", t.clone()),
            ("vector_count", DataType::Int8),
            ("dimensions", DataType::Int4),
            ("state", t.clone()),
            ("m", DataType::Int4),
            ("ef_construction", DataType::Int4),
            ("ef_search", DataType::Int4),
            ("quantization", t.clone()),
            ("is_persistent", b),
            ("memory_bytes", DataType::Int8),
        ],
        "hdb_locks" => super::sessions_locks_audit::hdb_locks_columns(),
        "hdb_audit_log" => super::sessions_locks_audit::hdb_audit_log_columns(),
        "hdb_audit_verify" => super::sessions_locks_audit::hdb_audit_verify_columns(),
        other => crate::shard::views::view_columns(other)?,
    };
    Some(Schema {
        columns: cols.into_iter().map(|(n, d)| column(n, d)).collect(),
    })
}

/// Register every canonical view whose source is registered.
pub(crate) fn register(registry: &mut SystemViewRegistry) {
    super::sessions_locks_audit::register_pg_views(registry);
    super::pg_stats::register_pg_stat_views(registry);
    let mut found = Vec::new();
    for projection in PROJECTIONS {
        if let Some(schema) = projection_schema(registry, projection) {
            found.push(SystemViewSchema {
                name: projection.name.to_string(),
                schema,
                description: projection.description.to_string(),
            });
        }
    }
    for (name, description) in CUSTOM {
        if let Some(schema) = custom_schema(registry, name) {
            found.push(SystemViewSchema {
                name: (*name).to_string(),
                schema,
                description: (*description).to_string(),
            });
        }
    }
    for view in found {
        registry.register_view(view);
    }
}

/// The rows of a canonical view of this module; `None` when `name` is not one.
pub(crate) fn produce(registry: &SystemViewRegistry, name: &str, ctx: &DictContext<'_>) -> Option<Result<Vec<Tuple>>> {
    if let Some(projection) = PROJECTIONS.iter().find(|p| p.name == name) {
        return Some(project(registry, projection, ctx));
    }
    Some(match name {
        "hdb_schemas" => schemas(registry, ctx),
        "hdb_tables" => tables(ctx),
        "hdb_materialized_views" => materialized_views(registry, ctx),
        "hdb_indexes" => hdb_indexes(registry, ctx),
        "hdb_index_columns" => index_columns(registry, ctx),
        "hdb_routines" => routines(registry, ctx),
        "hdb_routine_parameters" => routine_parameters(registry, ctx),
        "hdb_triggers" => triggers(ctx),
        "hdb_tenants" => Ok(tenants(ctx)),
        "hdb_branches" => branches(registry, ctx),
        "hdb_storage_stats" => storage_stats(registry, ctx),
        "hdb_schema_objects" => schema_objects(ctx),
        "hdb_encryption_status" => Ok(encryption_status_view(ctx)),
        "hdb_backup_progress" => Ok(backup_progress_view(ctx)),
        "hdb_backups" => backups_view(ctx),
        "hdb_table_stats" => table_stats_view(ctx),
        "hdb_vector_indexes" => vector_indexes_view(ctx),
        "pg_stat_activity" => super::sessions_locks_audit::pg_stat_activity_rows(ctx),
        "pg_locks" => super::sessions_locks_audit::pg_locks_rows(ctx),
        "hdb_locks" => super::sessions_locks_audit::hdb_locks_rows(ctx),
        "hdb_audit_log" => super::sessions_locks_audit::hdb_audit_log_rows(ctx),
        "hdb_audit_verify" => super::sessions_locks_audit::hdb_audit_verify_rows(ctx),
        other => {
            if let Some(res) = super::pg_stats::produce_pg_stat_view(other, ctx) {
                return Some(res);
            }
            return crate::shard::views::produce_view(other, ctx);
        }
    })
}

fn schemas(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let schemata = Rel::read(registry, "information_schema.schemata", ctx)?;
    let namespaces = Rel::read(registry, "pg_namespace", ctx)?;
    Ok(schemata
        .rows
        .iter()
        .map(|row| {
            let name = schemata.get(row, "schema_name");
            let oid = namespaces
                .rows
                .iter()
                .find(|n| namespaces.get(n, "nspname") == name)
                .map_or(Value::Null, |n| namespaces.get(n, "oid"));
            Tuple::new(vec![
                oid,
                schemata.get(row, "catalog_name"),
                name,
                schemata.get(row, "schema_owner"),
            ])
        })
        .collect())
}

fn tables(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let storage = ctx.storage();
    let catalog = storage.catalog();
    let oids = DictOids::load(storage, OidScope::Tables)?;
    let owners = crate::privileges::catalog::snapshot(storage)?;
    let visibility = Visibility::of(ctx)?;
    let mut rows = Vec::new();
    for table in catalog.list_tables()? {
        if !visibility.sees(&table) {
            continue;
        }
        let internal = is_internal_relation(&table);
        let (schema_name, table_name) = match (internal, engine_schema_and_name(&table)) {
            // The rows of a materialized view live under the view's schema.
            (Some(InternalKind::MaterializedViewData), _) => match materialized_view_of(&table) {
                Some(view) => {
                    let (schema, bare) = crate::sql::Planner::split_schema_key(view);
                    (
                        schema,
                        format!("{}{bare}", table.strip_suffix(view).unwrap_or_default()),
                    )
                }
                None => crate::sql::Planner::split_schema_key(&table),
            },
            (_, Some((schema, bare))) => (schema.to_string(), bare.to_string()),
            _ => crate::sql::Planner::split_schema_key(&table),
        };
        let kind = match internal {
            None => "table",
            Some(InternalKind::SessionTemp) => "temp",
            Some(_) => "internal",
        };
        let is_internal = !matches!(internal, None | Some(InternalKind::SessionTemp));
        let columns = catalog.get_table_schema(&table).map_or(Value::Null, |schema| {
            Value::Int4(i32::try_from(schema.columns.len()).unwrap_or(i32::MAX))
        });
        rows.push(Tuple::new(vec![
            oids.table(&table).map_or(Value::Null, Value::Int4),
            Value::String(schema_name),
            Value::String(table_name),
            Value::String(kind.to_string()),
            Value::Boolean(is_internal),
            Value::String(owners.owner_of(TABLE, &table).to_string()),
            columns,
        ]));
    }
    Ok(rows)
}

fn materialized_views(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let views = Rel::read(registry, "pg_matviews", ctx)?;
    let staleness = Rel::read(registry, "pg_mv_staleness", ctx)?;
    let visibility = Visibility::of(ctx)?;
    let storage = ctx.storage();
    let mv_catalog = storage.mv_catalog();
    let delta_tracker = storage.mv_delta_tracker();
    Ok(views
        .rows
        .iter()
        .filter(|row| visibility.sees_relation(&views.get(row, "schemaname"), &views.get(row, "matviewname")))
        .map(|row| {
            let name = views.get(row, "matviewname");
            let name_str = text(&name);
            let stale = staleness
                .rows
                .iter()
                .find(|s| text(&staleness.get(s, "view_name")) == name_str);
            let from = |column: &str| stale.map_or(Value::Null, |s| staleness.get(s, column));

            let meta_opt = mv_catalog.get_view(&name_str).ok();
            let last_refreshed_at = match meta_opt.as_ref().and_then(|m| m.last_refresh) {
                Some(dt) => Value::Timestamp(dt),
                None => Value::Null,
            };
            let staleness_seconds = match meta_opt.as_ref().and_then(|m| m.staleness_seconds()) {
                Some(sec) => Value::Int8(sec),
                None => Value::Null,
            };
            let pending_changes = match meta_opt.as_ref() {
                Some(m) => {
                    let after_id = m
                        .metadata
                        .get("last_delta_id")
                        .and_then(|s| s.parse::<u64>().ok())
                        .unwrap_or(0);
                    Value::Int8(
                        delta_tracker
                            .count_deltas_after_id(&m.base_tables, after_id)
                            .unwrap_or(0) as i64,
                    )
                }
                None => from("pending_changes"),
            };
            let duration_ms = meta_opt
                .as_ref()
                .and_then(|m| m.metadata.get("last_refresh_duration_ms"))
                .and_then(|s| s.parse::<i64>().ok())
                .map_or(Value::Null, Value::Int8);
            let next_refresh_at = meta_opt
                .as_ref()
                .and_then(|m| {
                    if let Some(raw) = m.metadata.get("next_refresh_at") {
                        if let Ok(dt) = chrono::DateTime::parse_from_rfc3339(raw) {
                            return Some(dt.with_timezone(&chrono::Utc));
                        }
                    }
                    let auto = m
                        .metadata
                        .get("auto_refresh")
                        .and_then(|v| v.parse::<bool>().ok())
                        .unwrap_or(false);
                    if auto {
                        let interval = m
                            .metadata
                            .get("refresh_interval_secs")
                            .and_then(|v| v.parse::<i64>().ok())
                            .unwrap_or(60)
                            .max(1);
                        m.last_refresh.map(|last| last + chrono::Duration::seconds(interval))
                    } else {
                        None
                    }
                })
                .map_or(Value::Null, Value::Timestamp);
            let last_error = meta_opt
                .as_ref()
                .and_then(|m| m.metadata.get("last_error"))
                .filter(|s| !s.is_empty())
                .map_or(Value::Null, |s| Value::String(s.clone()));
            let last_refresh_mode = meta_opt
                .as_ref()
                .and_then(|m| m.metadata.get("last_refresh_mode"))
                .filter(|s| !s.is_empty())
                .map_or(Value::Null, |s| Value::String(s.clone()));

            Tuple::new(vec![
                views.get(row, "schemaname"),
                name,
                views.get(row, "matviewowner"),
                views.get(row, "ispopulated"),
                views.get(row, "definition"),
                from("status"),
                last_refreshed_at,
                pending_changes,
                staleness_seconds,
                duration_ms,
                next_refresh_at,
                last_error,
                last_refresh_mode,
            ])
        })
        .collect())
}

/// The parts of an index definition (`CREATE [UNIQUE] INDEX n ON s.t USING m (k1, k2)`).
struct IndexDef {
    is_unique: bool,
    method: Option<String>,
    /// The key parts, split at the top-level commas.
    keys: Vec<String>,
}

fn parse_index_definition(definition: &str) -> IndexDef {
    let is_unique = definition
        .trim_start()
        .to_ascii_uppercase()
        .starts_with("CREATE UNIQUE");
    let after_using = definition.split_once(" USING ").map(|(_, rest)| rest);
    let method = after_using.and_then(|rest| {
        rest.split(|c: char| c.is_whitespace() || c == '(')
            .next()
            .filter(|word| !word.is_empty())
            .map(str::to_ascii_lowercase)
    });
    // The key list is the parenthesized group after `USING m` (or after the
    // table when there is no method), to its matching parenthesis.
    let mut keys = Vec::new();
    if let Some((_, inner)) = after_using.unwrap_or(definition).split_once('(') {
        let mut depth = 0usize;
        let mut current = String::new();
        for c in inner.chars() {
            match c {
                '(' => {
                    depth += 1;
                    current.push(c);
                }
                ')' if depth == 0 => break,
                ')' => {
                    depth -= 1;
                    current.push(c);
                }
                ',' if depth == 0 => keys.push(std::mem::take(&mut current).trim().to_string()),
                _ => current.push(c),
            }
        }
        if !current.trim().is_empty() {
            keys.push(current.trim().to_string());
        }
    }
    IndexDef {
        is_unique,
        method,
        keys,
    }
}

/// One row of `pg_indexes` with its identifier and parsed definition.
struct IndexRow {
    oid: Value,
    schema: Value,
    table: Value,
    name: Value,
    parsed: IndexDef,
    definition: Value,
}

/// The rows of `pg_indexes` the session may see.
fn index_rows(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<IndexRow>> {
    let indexes = Rel::read(registry, "pg_indexes", ctx)?;
    let oids = DictOids::load(ctx.storage(), OidScope::Indexes)?;
    let visibility = Visibility::of(ctx)?;
    let mut rows = Vec::new();
    for row in &indexes.rows {
        let schema = indexes.get(row, "schemaname");
        let table = indexes.get(row, "tablename");
        if !visibility.sees_relation(&schema, &table) {
            continue;
        }
        let name = indexes.get(row, "indexname");
        let key = relation_key(&text(&schema), &text(&table));
        let index_name = text(&name);
        let oid = oids
            .index(&key, &index_name)
            .or_else(|| oids.vector_index(&key, &index_name))
            .map_or(Value::Null, Value::Int4);
        let definition = indexes.get(row, "indexdef");
        let parsed = parse_index_definition(&text(&definition));
        rows.push(IndexRow {
            oid,
            schema,
            table,
            name,
            parsed,
            definition,
        });
    }
    Ok(rows)
}

fn hdb_indexes(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    Ok(index_rows(registry, ctx)?
        .into_iter()
        .map(|row| {
            // The primary key's index is the one `pg_indexes` names `<table>_pkey`.
            let is_primary = row.parsed.is_unique && text(&row.name) == format!("{}_pkey", text(&row.table));
            Tuple::new(vec![
                row.oid,
                row.schema,
                row.table,
                row.name,
                optional_text(row.parsed.method),
                Value::Boolean(row.parsed.is_unique),
                Value::Boolean(is_primary),
                Value::Int4(i32::try_from(row.parsed.keys.len()).unwrap_or(i32::MAX)),
                row.definition,
            ])
        })
        .collect())
}

fn index_columns(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let catalog = ctx.storage().catalog();
    let mut rows = Vec::new();
    for IndexRow {
        oid,
        schema,
        table,
        name,
        parsed,
        ..
    } in index_rows(registry, ctx)?
    {
        let columns: Vec<String> = catalog
            .get_table_schema(&relation_key(&text(&schema), &text(&table)))
            .map(|schema| schema.columns.iter().map(|c| c.name.clone()).collect())
            .unwrap_or_default();
        for (position, key) in parsed.keys.iter().enumerate() {
            // A key part is a column, optionally followed by an operator class
            // or an ordering (`embedding vector_cosine_ops`, `name DESC`).
            let first = key.split_whitespace().next().unwrap_or_default().trim_matches('"');
            let column = columns.iter().find(|c| c.eq_ignore_ascii_case(first)).cloned();
            rows.push(Tuple::new(vec![
                oid.clone(),
                schema.clone(),
                table.clone(),
                name.clone(),
                Value::Int4(i32::try_from(position + 1).unwrap_or(i32::MAX)),
                optional_text(column.clone()),
                if column.is_some() {
                    Value::Null
                } else {
                    Value::String(key.clone())
                },
            ]));
        }
    }
    Ok(rows)
}

/// A routine as the dictionary shows it.
struct RoutineRow {
    oid: Value,
    kind: &'static str,
    name: String,
    language: String,
    return_type: Option<DataType>,
    params: Vec<crate::sql::logical_plan::FunctionParam>,
    volatility: Option<String>,
    body: String,
    created_at: u64,
}

/// Every user routine, functions then procedures, each with the identifier
/// `pg_proc` gives it.
fn routine_rows(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<RoutineRow>> {
    let Some(functions) = ctx.functions() else {
        return Ok(Vec::new());
    };
    let proc = Rel::read(registry, "pg_proc", ctx)?;
    let oid_of = |kind: &str, name: &str| {
        proc.rows
            .iter()
            .find(|row| text(&proc.get(row, "prokind")) == kind && text(&proc.get(row, "proname")) == name)
            .map_or(Value::Null, |row| proc.get(row, "oid"))
    };
    let mut rows = Vec::new();
    for name in functions.list_functions() {
        if let Some(function) = functions.get_function(&name) {
            rows.push(RoutineRow {
                oid: oid_of("f", &function.name),
                kind: "function",
                name: function.name,
                language: function.language,
                return_type: function.return_type,
                params: function.params,
                volatility: function.volatility,
                body: function.body,
                created_at: function.created_at,
            });
        }
    }
    for name in functions.list_procedures() {
        if let Some(procedure) = functions.get_procedure(&name) {
            rows.push(RoutineRow {
                oid: oid_of("p", &procedure.name),
                kind: "procedure",
                name: procedure.name,
                language: procedure.language,
                return_type: None,
                params: procedure.params,
                volatility: None,
                body: procedure.body,
                created_at: procedure.created_at,
            });
        }
    }
    rows.sort_by(|a, b| (a.kind, &a.name).cmp(&(b.kind, &b.name)));
    Ok(rows)
}

/// A creation time in unix milliseconds; 0 (not recorded) is NULL.
fn millis(at: u64) -> Value {
    i64::try_from(at)
        .ok()
        .filter(|at| *at > 0)
        .and_then(chrono::DateTime::from_timestamp_millis)
        .map_or(Value::Null, Value::Timestamp)
}

fn optional_text(value: Option<String>) -> Value {
    value.map_or(Value::Null, Value::String)
}

fn routines(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let owners = crate::privileges::catalog::snapshot(ctx.storage())?;
    Ok(routine_rows(registry, ctx)?
        .into_iter()
        .map(|routine| {
            let inputs: Vec<String> = routine
                .params
                .iter()
                .filter(|param| !matches!(param.mode, ParamMode::Out))
                .map(|param| param.data_type.to_string())
                .collect();
            Tuple::new(vec![
                routine.oid,
                Value::String("public".to_string()),
                Value::String(routine.name.clone()),
                Value::String(routine.kind.to_string()),
                Value::String(owners.owner_of(FUNCTION, &routine_key(&routine.name)).to_string()),
                Value::String(routine.language),
                optional_text(routine.return_type.map(|data_type| data_type.to_string())),
                Value::String(inputs.join(", ")),
                Value::Int4(i32::try_from(inputs.len()).unwrap_or(i32::MAX)),
                optional_text(routine.volatility),
                Value::String(routine.body),
                millis(routine.created_at),
            ])
        })
        .collect())
}

fn routine_parameters(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let mut rows = Vec::new();
    for routine in routine_rows(registry, ctx)? {
        for (position, param) in routine.params.iter().enumerate() {
            let mode = match param.mode {
                ParamMode::In => "IN",
                ParamMode::Out => "OUT",
                ParamMode::InOut => "INOUT",
            };
            rows.push(Tuple::new(vec![
                routine.oid.clone(),
                Value::String("public".to_string()),
                Value::String(routine.name.clone()),
                Value::String(routine.kind.to_string()),
                Value::Int4(i32::try_from(position + 1).unwrap_or(i32::MAX)),
                optional_text(Some(param.name.clone()).filter(|name| !name.is_empty())),
                Value::String(mode.to_string()),
                Value::String(param.data_type.to_string()),
                Value::Boolean(param.default.is_some()),
            ]));
        }
    }
    Ok(rows)
}

fn trigger_event(event: &TriggerEvent) -> String {
    match event {
        TriggerEvent::Insert => "INSERT".to_string(),
        TriggerEvent::Update(Some(columns)) if !columns.is_empty() => format!("UPDATE OF {}", columns.join(", ")),
        TriggerEvent::Update(_) => "UPDATE".to_string(),
        TriggerEvent::Delete => "DELETE".to_string(),
        TriggerEvent::Truncate => "TRUNCATE".to_string(),
    }
}

fn triggers(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let Some(registry) = ctx.triggers() else {
        return Ok(Vec::new());
    };
    let visibility = Visibility::of(ctx)?;
    Ok(registry
        .list_all_triggers()?
        .into_iter()
        .filter(|t| visibility.sees(&t.table_name))
        .map(|t| {
            let (schema_name, table_name) = crate::sql::Planner::split_schema_key(&t.table_name);
            let events: Vec<String> = t.events.iter().map(trigger_event).collect();
            let timing = match t.timing {
                TriggerTiming::Before => "BEFORE",
                TriggerTiming::After => "AFTER",
                TriggerTiming::InsteadOf => "INSTEAD OF",
            };
            let for_each = match t.for_each {
                TriggerFor::Row => "ROW",
                TriggerFor::Statement => "STATEMENT",
            };
            Tuple::new(vec![
                Value::String(schema_name),
                Value::String(t.name),
                Value::String(table_name),
                Value::String(timing.to_string()),
                Value::String(events.join(" OR ")),
                Value::String(for_each.to_string()),
                Value::Boolean(t.enabled),
                millis(t.created_at),
            ])
        })
        .collect())
}

fn tenants(ctx: &DictContext<'_>) -> Vec<Tuple> {
    let Some(manager) = ctx.tenants() else {
        return Vec::new();
    };
    manager
        .list_tenants()
        .into_iter()
        .map(|t| {
            Tuple::new(vec![
                Value::String(t.id.to_string()),
                Value::String(t.name),
                Value::String(t.plan_id),
                Value::String(format!("{:?}", t.isolation_mode)),
                Value::Boolean(t.rls_enabled),
                Value::String(t.created_at),
            ])
        })
        .collect()
}

fn branches(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let list = Rel::read(registry, "pg_database_branches", ctx)?;
    let stats = Rel::read(registry, "pg_branch_stats", ctx)?;
    let storage = ctx.storage();
    let catalog_branches = storage.list_branches_for_catalog()?;
    let to_i64 = |v: u64| i64::try_from(v).unwrap_or(i64::MAX);
    Ok(list
        .rows
        .iter()
        .map(|row| {
            let name = list.get(row, "branch_name");
            let branch_name_str = text(&name);
            let parent_id = list.get(row, "parent_id");
            let parent = if parent_id == Value::Null {
                Value::Null
            } else {
                list.rows
                    .iter()
                    .find(|p| text(&list.get(p, "branch_id")) == text(&parent_id))
                    .map_or(Value::Null, |p| list.get(p, "branch_name"))
            };
            let stat = stats
                .rows
                .iter()
                .find(|s| text(&stats.get(s, "branch_name")) == branch_name_str);
            let from = |column: &str| stat.map_or(Value::Null, |s| stats.get(s, column));
            let tel = catalog_branches
                .iter()
                .find(|b| b.name == branch_name_str)
                .and_then(|meta| storage.branch_telemetry(meta).ok());
            Tuple::new(vec![
                name,
                list.get(row, "branch_id"),
                parent,
                list.get(row, "created_at"),
                list.get(row, "status"),
                list.get(row, "expires_at"),
                list.get(row, "label"),
                list.get(row, "fork_point_lsn"),
                from("storage_bytes"),
                from("modified_keys"),
                from("commit_count"),
                from("last_modified"),
                tel.as_ref()
                    .map(|t| Value::String(t.branch_mode.to_string()))
                    .unwrap_or(Value::Null),
                tel.as_ref()
                    .map(|t| Value::String(t.storage_status.clone()))
                    .unwrap_or(Value::Null),
                tel.as_ref()
                    .map(|t| Value::Int8(to_i64(t.live_bytes)))
                    .unwrap_or(Value::Null),
                tel.as_ref()
                    .and_then(|t| t.delta_bytes.map(|b| Value::Int8(to_i64(b))))
                    .unwrap_or(Value::Null),
                tel.as_ref()
                    .and_then(|t| t.frozen_bytes.map(|b| Value::Int8(to_i64(b))))
                    .unwrap_or(Value::Null),
                tel.as_ref()
                    .map(|t| Value::Int8(to_i64(t.hwm_bytes)))
                    .unwrap_or(Value::Null),
            ])
        })
        .collect())
}

fn storage_stats(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let mut rows = Vec::new();
    let cache = Rel::read(registry, "heliosdb_row_cache_stats", ctx)?;
    for row in &cache.rows {
        rows.push(stat_row(
            "row_cache",
            &cache.get(row, "metric"),
            &cache.get(row, "value"),
        ));
    }
    let volume = Rel::read(registry, "heliosdb_write_volume", ctx)?;
    for row in &volume.rows {
        let class = text(&volume.get(row, "stmt_class"));
        for metric in ["data_bytes", "version_bytes", "index_key_bytes", "rows"] {
            rows.push(stat_row(
                "write_volume",
                &Value::String(format!("{class}.{metric}")),
                &volume.get(row, metric),
            ));
        }
    }
    let phases = Rel::read(registry, "heliosdb_copy_phase_stats", ctx)?;
    for row in &phases.rows {
        let phase = text(&phases.get(row, "phase"));
        for metric in ["total_nanos", "calls", "rows"] {
            rows.push(stat_row(
                "copy_phases",
                &Value::String(format!("{phase}.{metric}")),
                &phases.get(row, metric),
            ));
        }
    }
    let simd = Rel::read(registry, "heliosdb_simd_capabilities", ctx)?;
    for row in &simd.rows {
        rows.push(stat_row("simd", &simd.get(row, "feature"), &simd.get(row, "available")));
    }
    Ok(rows)
}

fn stat_row(component: &str, metric: &Value, value: &Value) -> Tuple {
    Tuple::new(vec![
        Value::String(component.to_string()),
        Value::String(text(metric)),
        if *value == Value::Null {
            Value::Null
        } else {
            Value::String(text(value))
        },
    ])
}

/// One row of `hdb_schema_objects`. An object is reported in the schema of the
/// table it belongs to (an index or trigger name carries no schema of its
/// own), and is temporary when that table is the session's temporary table.
fn schema_object_row(object_type: &str, key: &str, table_key: &str, class: OidClass, sql: Option<String>) -> Tuple {
    let (_, object_name) = crate::sql::Planner::split_schema_key(key);
    let (schema_name, table_name) = crate::sql::Planner::split_schema_key(table_key);
    let is_temporary = crate::sql::temp_tables::is_temp_key(table_key);
    Tuple::new(vec![
        Value::String(object_type.to_string()),
        Value::String(schema_name),
        Value::String(object_name),
        Value::String(table_name),
        Value::Int4(stable_oid(class, key)),
        sql.map_or(Value::Null, Value::String),
        Value::Boolean(is_temporary),
    ])
}

/// The bare name a temporary table is created under: its key without the
/// session's `pg_temp_<n>` schema, which no statement may spell.
fn temporary_bare_name(table_key: &str) -> Option<String> {
    crate::sql::temp_tables::is_temp_key(table_key).then(|| crate::sql::Planner::split_schema_key(table_key).1)
}

/// The user's schema objects, each with the statement that creates it again
/// (the text a SQL dump writes). Engine tables and hidden storage are left
/// out; the table holding a materialized view's rows is listed as the view.
/// The calling session's temporary tables are listed (`is_temporary`), with
/// `CREATE TEMPORARY TABLE` text; `Catalog::list_tables` never shows another
/// session's. A trigger's `sql` is NULL: its statement text is not kept.
///
/// A role is shown the objects of the relations it may see (it owns them or
/// holds a privilege on them), as in `hdb_tables`: the statement that creates
/// a table is not shown to a role that cannot see the table.
fn schema_objects(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    use crate::storage::dump::sql_text;
    let storage = ctx.storage();
    let catalog = storage.catalog();
    let tables = catalog.list_tables()?;
    let visibility = Visibility::of(ctx)?;
    let mut rows = Vec::new();
    let mut listed: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for table in &tables {
        match is_internal_relation(table) {
            Some(InternalKind::MaterializedViewData) => {
                let view = materialized_view_of(table).unwrap_or(table.as_str());
                if !visibility.sees(view) {
                    continue;
                }
                let definition = storage.mv_catalog().get_view(view).ok().map(|mv| {
                    format!(
                        "CREATE MATERIALIZED VIEW {} AS {};",
                        sql_text::quote_table_name(view),
                        mv.query_text.trim().trim_end_matches(';')
                    )
                });
                rows.push(schema_object_row("view", view, view, OidClass::View, definition));
            }
            None | Some(InternalKind::SessionTemp) => {
                // An index is listed with its table: `listed` is what the
                // index listing below is limited to.
                if !visibility.sees(table) {
                    continue;
                }
                listed.insert(table.as_str());
                let temporary = temporary_bare_name(table);
                let sql = catalog.get_table_schema(table).ok().and_then(|schema| {
                    let constraints = catalog.load_table_constraints(table).unwrap_or_default();
                    let identity = catalog.list_identity_columns(table).unwrap_or_default();
                    let written = temporary.as_deref().unwrap_or(table.as_str());
                    let ddl = sql_text::table_ddl_with_identity(written, &schema, &constraints, &identity).ok()?;
                    let temporary_ddl = temporary
                        .as_ref()
                        .and_then(|_| ddl.strip_prefix("CREATE TABLE "))
                        .map(|rest| format!("CREATE TEMPORARY TABLE {rest}"));
                    Some(temporary_ddl.unwrap_or(ddl))
                });
                rows.push(schema_object_row("table", table, table, OidClass::Table, sql));
            }
            Some(_) => {}
        }
    }
    let mut not_carried = Vec::new();
    let (indexes, views) = crate::embedded_db_dump::user_index_and_view_dumps(storage, &listed, &mut not_carried)?;
    for index in &indexes {
        // An index of a temporary table is created on its bare name.
        let sql = match temporary_bare_name(&index.table) {
            Some(bare) => sql_text::index_dump_ddl(&crate::storage::dump::IndexDump {
                table: bare,
                ..index.clone()
            }),
            None => sql_text::index_dump_ddl(index),
        };
        rows.push(schema_object_row(
            "index",
            &index.name,
            &index.table,
            OidClass::Index,
            Some(sql),
        ));
    }
    for view in &views {
        if !visibility.sees(&view.name) {
            continue;
        }
        let sql = sql_text::view_ddl(view);
        rows.push(schema_object_row(
            "view",
            &view.name,
            &view.name,
            OidClass::View,
            Some(sql),
        ));
    }
    if let Some(registry) = ctx.triggers() {
        for trigger in registry.list_all_triggers()? {
            if !visibility.sees(&trigger.table_name) {
                continue;
            }
            rows.push(schema_object_row(
                "trigger",
                &trigger.name,
                &trigger.table_name,
                OidClass::Routine,
                None,
            ));
        }
    }
    Ok(rows)
}

fn encryption_status_view(ctx: &DictContext<'_>) -> Vec<Tuple> {
    let storage = ctx.storage();
    let Some(km) = storage.key_manager_ref() else {
        return vec![Tuple::new(vec![
            Value::Boolean(false),
            Value::Boolean(false),
            Value::Null,
            Value::Null,
            Value::Null,
            Value::String("disabled".to_string()),
            Value::Null,
            Value::Int8(0),
            Value::Int8(0),
            Value::Boolean(false),
            Value::Null,
            Value::Float8(100.0),
        ])];
    };
    let envelope_enabled = km.envelope_enabled();
    let active_key_id = km.active_key_id();
    let warn_threshold = km.invocation_warn_threshold();
    let rows = storage.encryption_status_rows().unwrap_or_default();
    rows.into_iter()
        .map(|k| {
            let reason = if k.rotation_due {
                if k.invocations >= warn_threshold {
                    Some("invocation_threshold_reached".to_string())
                } else {
                    Some("rotation_interval_days_elapsed".to_string())
                }
            } else {
                None
            };
            Tuple::new(vec![
                Value::Boolean(true),
                Value::Boolean(envelope_enabled),
                Value::Int4(i32::from(active_key_id)),
                Value::String(k.kek_fingerprint),
                Value::Int4(i32::from(k.key_id)),
                Value::String(k.state),
                Value::String(k.fingerprint),
                Value::Int8(k.invocations as i64),
                Value::Int8(warn_threshold as i64),
                Value::Boolean(k.rotation_due),
                reason.map_or(Value::Null, Value::String),
                Value::Float8(f64::from(k.reencrypt_percent)),
            ])
        })
        .collect()
}

fn backup_progress_view(ctx: &DictContext<'_>) -> Vec<Tuple> {
    crate::storage::backup::active_backup_progress(ctx.storage())
        .into_iter()
        .map(|p| {
            Tuple::new(vec![
                Value::Int8(p.backup_id as i64),
                Value::String(p.format),
                Value::String(p.path),
                Value::String(p.phase),
                Value::Int8(p.bytes_written as i64),
                Value::Int8(p.tables_done as i64),
                Value::Int8(p.tables_total as i64),
                Value::Int8(p.started_at_secs as i64),
            ])
        })
        .collect()
}

fn backups_view(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let recs = crate::storage::backup::list_backup_history(ctx.storage())?;
    Ok(recs
        .into_iter()
        .map(|r| {
            Tuple::new(vec![
                Value::Int8(r.backup_id as i64),
                Value::Int8(r.started_at_secs as i64),
                Value::Int8(r.finished_at_secs as i64),
                Value::String(r.format),
                Value::String(r.path),
                Value::String(r.status),
                Value::Int8(r.bytes as i64),
                Value::Int8(r.wal_lsn as i64),
                Value::Boolean(r.encrypted),
                Value::Boolean(r.scheduled),
                r.error.map_or(Value::Null, Value::String),
            ])
        })
        .collect())
}

fn table_stats_view(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let storage = ctx.storage();
    let visibility = Visibility::of(ctx)?;
    let vgc = storage.version_gc();
    let mut rows = Vec::new();
    for table in storage.catalog().list_tables()? {
        if crate::storage::internal_relations::is_internal_relation(&table).is_some() || !visibility.sees(&table) {
            continue;
        }
        let row_count = storage.scan_table(&table).map(|r| r.len() as u64).unwrap_or(0);
        let hstats = vgc.table_history_stats(&table)?;
        rows.push(Tuple::new(vec![
            Value::String(table),
            Value::Int8(row_count as i64),
            Value::Int8(hstats.version_keys as i64),
            Value::Int8(hstats.approx_bytes as i64),
            Value::Int8(hstats.effective_horizon_ts as i64),
            hstats
                .oldest_version_ts
                .map_or(Value::Null, |ts| Value::Int8(ts as i64)),
            hstats.retention_secs.map_or(Value::Null, |s| Value::Int8(s as i64)),
        ]));
    }
    Ok(rows)
}

fn vector_indexes_view(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let storage = ctx.storage();
    let visibility = Visibility::of(ctx)?;
    let descriptors = storage.vector_indexes().describe_indexes();
    let mut rows = Vec::with_capacity(descriptors.len());
    for d in descriptors {
        if !d.table_name.is_empty() && !visibility.sees(&d.table_name) {
            continue;
        }
        rows.push(Tuple::new(vec![
            if d.table_name.is_empty() {
                Value::Null
            } else {
                Value::String(d.table_name)
            },
            if d.column_name.is_empty() {
                Value::Null
            } else {
                Value::String(d.column_name)
            },
            Value::String(d.index_name),
            d.vector_count.map_or(Value::Null, Value::Int8),
            d.dimensions.map_or(Value::Null, Value::Int4),
            Value::String(d.state),
            d.m.map_or(Value::Null, Value::Int4),
            d.ef_construction.map_or(Value::Null, Value::Int4),
            d.ef_search.map_or(Value::Null, Value::Int4),
            Value::String(d.quantization),
            Value::Boolean(d.is_persistent),
            d.memory_bytes.map_or(Value::Null, Value::Int8),
        ]));
    }
    Ok(rows)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn index_definitions() {
        let pk = parse_index_definition("CREATE UNIQUE INDEX t_pkey ON public.t USING btree (a, b)");
        assert!(pk.is_unique);
        assert_eq!(pk.method.as_deref(), Some("btree"));
        assert_eq!(pk.keys, vec!["a", "b"]);
        let expression = parse_index_definition("CREATE INDEX e ON public.t USING btree (lower(name), coalesce(a, b))");
        assert!(!expression.is_unique);
        assert_eq!(expression.keys, vec!["lower(name)", "coalesce(a, b)"]);
        let vector = parse_index_definition("CREATE INDEX v ON public.t USING hnsw (embedding vector_cosine_ops)");
        assert_eq!(vector.method.as_deref(), Some("hnsw"));
        assert_eq!(vector.keys, vec!["embedding vector_cosine_ops"]);
    }

    #[test]
    fn relation_keys() {
        assert_eq!(relation_key("public", "t"), "t");
        assert_eq!(relation_key("s", "t"), "s.t");
    }
}
