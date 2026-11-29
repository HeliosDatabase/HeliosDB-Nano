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
use crate::sql::phase3::system_views::{SystemViewRegistry, SystemViewSchema};
use crate::storage::internal_relations::{engine_schema_and_name, is_internal_relation};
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
}

fn yes_no(value: &Value) -> Value {
    match value {
        Value::String(text) => Value::Boolean(text.eq_ignore_ascii_case("YES")),
        _ => Value::Null,
    }
}

fn routine_kind(value: &Value) -> Value {
    match value {
        Value::String(kind) if kind == "p" => Value::String("procedure".to_string()),
        Value::String(_) => Value::String("function".to_string()),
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
    },
    Projection {
        name: "hdb_indexes",
        description: "One row per index, with its definition",
        source: "pg_indexes",
        columns: &[
            ("schema_name", Src::Col("schemaname")),
            ("table_name", Src::Col("tablename")),
            ("index_name", Src::Col("indexname")),
            ("tablespace", Src::Col("tablespace")),
            ("definition", Src::Col("indexdef")),
        ],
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
    },
    Projection {
        name: "hdb_routines",
        description: "One row per user function or procedure",
        source: "pg_proc",
        columns: &[
            ("oid", Src::Col("oid")),
            ("routine_name", Src::Col("proname")),
            ("schema_name", Src::Col("pronamespace")),
            ("owner", Src::Col("proowner")),
            ("routine_kind", Src::Map("prokind", DataType::Text, routine_kind)),
            ("language", Src::Col("prolang")),
            ("return_type", Src::Col("prorettype")),
            ("argument_types", Src::Col("proargtypes")),
            ("argument_count", Src::Col("pronargs")),
            ("source", Src::Col("prosrc")),
        ],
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
        ],
    },
    Projection {
        name: "hdb_locks",
        description: "One row per held or awaited lock",
        source: "pg_advisory_locks",
        columns: &[
            ("lock_kind", Src::Col("key_kind")),
            ("class_id", Src::Col("classid")),
            ("object_id", Src::Col("objid")),
            ("sub_id", Src::Col("objsubid")),
            ("session_id", Src::Col("session_id")),
            ("session_locks", Src::Col("session_locks")),
            ("transaction_locks", Src::Col("xact_locks")),
            ("lock_mode", Src::Col("mode")),
        ],
    },
    Projection {
        name: "hdb_settings",
        description: "One row per run-time parameter",
        source: "pg_settings",
        columns: &[],
    },
    Projection {
        name: "hdb_roles",
        description: "One row per role",
        source: "pg_roles",
        columns: &[],
    },
    Projection {
        name: "hdb_privileges",
        description: "One row per privilege granted on a table",
        source: "information_schema.table_privileges",
        columns: &[],
    },
    Projection {
        name: "hdb_policies",
        description: "One row per row-level-security policy",
        source: "pg_policies",
        columns: &[
            ("schema_name", Src::Col("schemaname")),
            ("table_name", Src::Col("tablename")),
            ("policy_name", Src::Col("policyname")),
            ("permissive", Src::Col("permissive")),
            ("roles", Src::Col("roles")),
            ("command", Src::Col("cmd")),
            ("using_expression", Src::Col("qual")),
            ("check_expression", Src::Col("with_check")),
        ],
    },
    Projection {
        name: "hdb_replication_nodes",
        description: "One row per node known to this node's replication",
        source: "pg_replication_standbys",
        columns: &[],
    },
    Projection {
        name: "hdb_replication_status",
        description: "This node's replication state",
        source: "pg_replication_status",
        columns: &[],
    },
    Projection {
        name: "hdb_archive_segments",
        description: "One row per archived WAL segment",
        source: "heliosdb_archived_wal",
        columns: &[],
    },
    Projection {
        name: "hdb_archive_gaps",
        description: "One row per interval the archive lacks",
        source: "heliosdb_archive_gaps",
        columns: &[],
    },
    Projection {
        name: "hdb_recovery_window",
        description: "The window the archive can recover",
        source: "heliosdb_recovery_window",
        columns: &[],
    },
    Projection {
        name: "hdb_vector_indexes",
        description: "One row per vector index, with its statistics",
        source: "pg_vector_index_stats",
        columns: &[],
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

fn project(registry: &SystemViewRegistry, projection: &Projection, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let source = Rel::read(registry, projection.source, ctx)?;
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
            ]
        }
        "hdb_triggers" => vec![
            ("trigger_name", t.clone()),
            ("table_name", t.clone()),
            ("timing", t.clone()),
            ("events", t.clone()),
            ("for_each", t.clone()),
            ("is_enabled", b),
            ("created_at", DataType::Int8),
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
        _ => return None,
    };
    Some(Schema {
        columns: cols.into_iter().map(|(n, d)| column(n, d)).collect(),
    })
}

/// Register every canonical view whose source is registered.
pub(crate) fn register(registry: &mut SystemViewRegistry) {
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
        "hdb_triggers" => triggers(ctx),
        "hdb_tenants" => Ok(tenants(ctx)),
        "hdb_branches" => branches(registry, ctx),
        "hdb_storage_stats" => storage_stats(registry, ctx),
        "hdb_schema_objects" => schema_objects(ctx),
        _ => return None,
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
    let oids = DictOids::load(storage, OidScope::Relations)?;
    let mut rows = Vec::new();
    for table in catalog.list_tables()? {
        let internal = is_internal_relation(&table).is_some();
        let (schema_name, table_name) = match engine_schema_and_name(&table) {
            Some((schema, bare)) => (schema.to_string(), bare.to_string()),
            None => crate::sql::Planner::split_schema_key(&table),
        };
        let columns = catalog.get_table_schema(&table).map_or(Value::Null, |schema| {
            Value::Int4(i32::try_from(schema.columns.len()).unwrap_or(i32::MAX))
        });
        rows.push(Tuple::new(vec![
            oids.table(&table).map_or(Value::Null, Value::Int4),
            Value::String(schema_name),
            Value::String(table_name),
            Value::String(if internal { "internal" } else { "table" }.to_string()),
            Value::Boolean(internal),
            Value::String("heliosdb".to_string()),
            columns,
        ]));
    }
    Ok(rows)
}

fn materialized_views(registry: &SystemViewRegistry, ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let views = Rel::read(registry, "pg_matviews", ctx)?;
    let staleness = Rel::read(registry, "pg_mv_staleness", ctx)?;
    Ok(views
        .rows
        .iter()
        .map(|row| {
            let name = views.get(row, "matviewname");
            let stale = staleness
                .rows
                .iter()
                .find(|s| text(&staleness.get(s, "view_name")) == text(&name));
            let from = |column: &str| stale.map_or(Value::Null, |s| staleness.get(s, column));
            Tuple::new(vec![
                views.get(row, "schemaname"),
                name,
                views.get(row, "matviewowner"),
                views.get(row, "ispopulated"),
                views.get(row, "definition"),
                from("status"),
                from("last_update"),
                from("pending_changes"),
                from("staleness_sec"),
            ])
        })
        .collect())
}

fn triggers(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let Some(registry) = ctx.triggers() else {
        return Ok(Vec::new());
    };
    Ok(registry
        .list_all_triggers()?
        .into_iter()
        .map(|t| {
            let events: Vec<String> = t.events.iter().map(|e| format!("{e:?}").to_uppercase()).collect();
            Tuple::new(vec![
                Value::String(t.name),
                Value::String(t.table_name),
                Value::String(format!("{:?}", t.timing).to_uppercase()),
                Value::String(events.join(" OR ")),
                Value::String(format!("{:?}", t.for_each).to_uppercase()),
                Value::Boolean(t.enabled),
                i64::try_from(t.created_at).map_or(Value::Null, Value::Int8),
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
    Ok(list
        .rows
        .iter()
        .map(|row| {
            let name = list.get(row, "branch_name");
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
                .find(|s| text(&stats.get(s, "branch_name")) == text(&name));
            let from = |column: &str| stat.map_or(Value::Null, |s| stats.get(s, column));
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
fn schema_objects(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    use crate::storage::dump::sql_text;
    use crate::storage::internal_relations::{materialized_view_of, InternalKind};
    let storage = ctx.storage();
    let catalog = storage.catalog();
    let tables = catalog.list_tables()?;
    let mut rows = Vec::new();
    let mut listed: std::collections::HashSet<&str> = std::collections::HashSet::new();
    for table in &tables {
        match is_internal_relation(table) {
            Some(InternalKind::MaterializedViewData) => {
                let view = materialized_view_of(table).unwrap_or(table.as_str());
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
                listed.insert(table.as_str());
                let temporary = temporary_bare_name(table);
                let sql = catalog.get_table_schema(table).ok().and_then(|schema| {
                    let constraints = catalog.load_table_constraints(table).unwrap_or_default();
                    let identity = catalog.list_identity_columns(table).unwrap_or_default();
                    let written = temporary.as_deref().unwrap_or(table.as_str());
                    let ddl = sql_text::table_ddl_with_identity(written, &schema, &constraints, &identity).ok()?;
                    Some(match (&temporary, ddl.strip_prefix("CREATE TABLE ")) {
                        (Some(_), Some(rest)) => format!("CREATE TEMPORARY TABLE {rest}"),
                        _ => ddl,
                    })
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
