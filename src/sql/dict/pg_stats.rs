//! PostgreSQL statistics dictionary views (`pg_stat_*`).
//!
//! Registers schemas and produces rows for:
//! - `pg_stat_bgwriter` (4 columns)
//! - `pg_stat_database` (30 columns)
//! - `pg_stat_statements` (20 columns)
//! - `pg_stat_user_tables` (30 columns)
//! - `pg_stat_all_tables` (30 columns)

use super::context::DictContext;
use super::oid::{stable_oid, DictOids, OidClass, OidScope};
use crate::sql::phase3::system_views::{SystemViewRegistry, SystemViewSchema};
use crate::storage::internal_relations::{engine_schema_and_name, is_internal_relation};
use crate::{Column, ColumnStorageMode, DataType, Result, Schema, Tuple, Value};

const PRIMARY_DATABASE_OID: i64 = 1;
const PRIMARY_DATABASE_NAME: &str = "heliosdb";
const FIRST_USER_DATABASE_OID: i64 = 16_384;

fn col(name: &str, data_type: DataType) -> Column {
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

fn schema_from_specs(specs: &[(&str, DataType)]) -> Schema {
    Schema {
        columns: specs.iter().map(|(name, dt)| col(name, dt.clone())).collect(),
    }
}

fn pg_stat_bgwriter_schema() -> Schema {
    schema_from_specs(&[
        ("buffers_clean", DataType::Int8),
        ("maxwritten_clean", DataType::Int8),
        ("buffers_alloc", DataType::Int8),
        ("stats_reset", DataType::Timestamptz),
    ])
}

fn pg_stat_database_schema() -> Schema {
    schema_from_specs(&[
        ("datid", DataType::Int8),
        ("datname", DataType::Text),
        ("numbackends", DataType::Int4),
        ("xact_commit", DataType::Int8),
        ("xact_rollback", DataType::Int8),
        ("blks_read", DataType::Int8),
        ("blks_hit", DataType::Int8),
        ("tup_returned", DataType::Int8),
        ("tup_fetched", DataType::Int8),
        ("tup_inserted", DataType::Int8),
        ("tup_updated", DataType::Int8),
        ("tup_deleted", DataType::Int8),
        ("conflicts", DataType::Int8),
        ("temp_files", DataType::Int8),
        ("temp_bytes", DataType::Int8),
        ("deadlocks", DataType::Int8),
        ("checksum_failures", DataType::Int8),
        ("checksum_last_failure", DataType::Timestamptz),
        ("blk_read_time", DataType::Float8),
        ("blk_write_time", DataType::Float8),
        ("session_time", DataType::Float8),
        ("active_time", DataType::Float8),
        ("idle_in_transaction_time", DataType::Float8),
        ("sessions", DataType::Int8),
        ("sessions_abandoned", DataType::Int8),
        ("sessions_fatal", DataType::Int8),
        ("sessions_killed", DataType::Int8),
        ("parallel_workers_to_launch", DataType::Int8),
        ("parallel_workers_launched", DataType::Int8),
        ("stats_reset", DataType::Timestamptz),
    ])
}

fn pg_stat_statements_schema() -> Schema {
    schema_from_specs(&[
        ("userid", DataType::Int8),
        ("dbid", DataType::Int8),
        ("toplevel", DataType::Boolean),
        ("queryid", DataType::Int8),
        ("query", DataType::Text),
        ("plans", DataType::Int8),
        ("total_plan_time", DataType::Float8),
        ("min_plan_time", DataType::Float8),
        ("max_plan_time", DataType::Float8),
        ("mean_plan_time", DataType::Float8),
        ("stddev_plan_time", DataType::Float8),
        ("calls", DataType::Int8),
        ("total_exec_time", DataType::Float8),
        ("min_exec_time", DataType::Float8),
        ("max_exec_time", DataType::Float8),
        ("mean_exec_time", DataType::Float8),
        ("stddev_exec_time", DataType::Float8),
        ("rows", DataType::Int8),
        ("shared_blks_hit", DataType::Int8),
        ("shared_blks_read", DataType::Int8),
    ])
}

fn pg_stat_tables_schema() -> Schema {
    schema_from_specs(&[
        ("relid", DataType::Int8),
        ("schemaname", DataType::Text),
        ("relname", DataType::Text),
        ("seq_scan", DataType::Int8),
        ("last_seq_scan", DataType::Timestamptz),
        ("seq_tup_read", DataType::Int8),
        ("idx_scan", DataType::Int8),
        ("last_idx_scan", DataType::Timestamptz),
        ("idx_tup_fetch", DataType::Int8),
        ("n_tup_ins", DataType::Int8),
        ("n_tup_upd", DataType::Int8),
        ("n_tup_del", DataType::Int8),
        ("n_tup_hot_upd", DataType::Int8),
        ("n_tup_newpage_upd", DataType::Int8),
        ("n_live_tup", DataType::Int8),
        ("n_dead_tup", DataType::Int8),
        ("n_mod_since_analyze", DataType::Int8),
        ("n_ins_since_vacuum", DataType::Int8),
        ("last_vacuum", DataType::Timestamptz),
        ("last_autovacuum", DataType::Timestamptz),
        ("last_analyze", DataType::Timestamptz),
        ("last_autoanalyze", DataType::Timestamptz),
        ("vacuum_count", DataType::Int8),
        ("autovacuum_count", DataType::Int8),
        ("analyze_count", DataType::Int8),
        ("autoanalyze_count", DataType::Int8),
        ("total_vacuum_time", DataType::Float8),
        ("total_autovacuum_time", DataType::Float8),
        ("total_analyze_time", DataType::Float8),
        ("total_autoanalyze_time", DataType::Float8),
    ])
}

fn pg_stat_smfi_schema() -> Schema {
    schema_from_specs(&[
        ("table_name", DataType::Text),
        ("column_name", DataType::Text),
        ("eq_queries", DataType::Int8),
        ("range_queries", DataType::Int8),
        ("topk_queries", DataType::Int8),
        ("has_bloom", DataType::Boolean),
        ("has_zone_map", DataType::Boolean),
        ("has_point_index", DataType::Boolean),
        ("has_dense_int", DataType::Boolean),
        ("micro_blocks", DataType::Int8),
        ("bloom_short_circuits", DataType::Int8),
        ("point_hits", DataType::Int8),
        ("blocks_evaluated", DataType::Int8),
        ("blocks_skipped", DataType::Int8),
        ("dense_topk_hits", DataType::Int8),
    ])
}

fn pg_stat_smfi_tiers_schema() -> Schema {
    schema_from_specs(&[
        ("table_name", DataType::Text),
        ("column_name", DataType::Text),
        ("index_tier", DataType::Text),
        ("distinct_estimate", DataType::Int8),
        ("null_grouped_rows", DataType::Int8),
        ("value_groups", DataType::Int8),
        ("paged_chunks", DataType::Int8),
        ("point_proj_hits", DataType::Int8),
        ("tier_transitions", DataType::Int8),
    ])
}

/// Register the `pg_stat_*` monitoring views on `registry`.
pub fn register_pg_stat_views(registry: &mut SystemViewRegistry) {
    registry.register_view(SystemViewSchema {
        name: "pg_stat_bgwriter".to_string(),
        schema: pg_stat_bgwriter_schema(),
        description: "Background writer activity statistics".to_string(),
    });
    registry.register_view(SystemViewSchema {
        name: "pg_stat_database".to_string(),
        schema: pg_stat_database_schema(),
        description: "Per-database statistics including backend counts and transaction/tuple counters".to_string(),
    });
    registry.register_view(SystemViewSchema {
        name: "pg_stat_statements".to_string(),
        schema: pg_stat_statements_schema(),
        description: "Execution statistics of SQL statements".to_string(),
    });
    registry.register_view(SystemViewSchema {
        name: "pg_stat_user_tables".to_string(),
        schema: pg_stat_tables_schema(),
        description: "Access and maintenance statistics for user tables".to_string(),
    });
    registry.register_view(SystemViewSchema {
        name: "pg_stat_all_tables".to_string(),
        schema: pg_stat_tables_schema(),
        description: "Access and maintenance statistics for all tables in the database".to_string(),
    });
    registry.register_view(SystemViewSchema {
        name: "pg_stat_smfi".to_string(),
        schema: pg_stat_smfi_schema(),
        description: "Self-maintaining implicit storage filter and micro-index statistics".to_string(),
    });
    registry.register_view(SystemViewSchema {
        name: "pg_stat_smfi_tiers".to_string(),
        schema: pg_stat_smfi_tiers_schema(),
        description: "Adaptive SMFI index tier selection, cardinality, NULL/value grouping, and live transition stats"
            .to_string(),
    });
}

/// Produce rows for one of the `pg_stat_*` views registered by [`register_pg_stat_views`].
///
/// Returns `None` if `name` is not one of the registered views.
pub fn produce_pg_stat_view(name: &str, ctx: &DictContext<'_>) -> Option<Result<Vec<Tuple>>> {
    match name {
        "pg_stat_bgwriter" => Some(Ok(pg_stat_bgwriter_rows(ctx))),
        "pg_stat_database" => Some(pg_stat_database_rows(ctx)),
        "pg_stat_statements" => Some(Ok(Vec::new())),
        "pg_stat_user_tables" => Some(pg_stat_tables_rows(ctx, false)),
        "pg_stat_all_tables" => Some(pg_stat_tables_rows(ctx, true)),
        "pg_stat_smfi" => Some(Ok(pg_stat_smfi_rows(ctx))),
        "pg_stat_smfi_tiers" => Some(Ok(pg_stat_smfi_tiers_rows(ctx))),
        _ => None,
    }
}

fn pg_stat_smfi_tiers_rows(ctx: &DictContext<'_>) -> Vec<Tuple> {
    ctx.storage()
        .implicit_smfi()
        .tier_snapshots()
        .into_iter()
        .map(|s| {
            Tuple::new(vec![
                Value::String(s.table_name),
                Value::String(s.column_name),
                Value::String(s.index_tier.to_string()),
                Value::Int8(u64_to_i64(s.distinct_estimate)),
                Value::Int8(u64_to_i64(s.null_grouped_rows)),
                Value::Int8(u64_to_i64(s.value_groups)),
                Value::Int8(u64_to_i64(s.paged_chunks)),
                Value::Int8(u64_to_i64(s.point_proj_hits)),
                Value::Int8(u64_to_i64(s.tier_transitions)),
            ])
        })
        .collect()
}

fn pg_stat_smfi_rows(ctx: &DictContext<'_>) -> Vec<Tuple> {
    ctx.storage()
        .implicit_smfi()
        .stats_snapshot(ctx.storage())
        .into_iter()
        .map(|s| {
            Tuple::new(vec![
                Value::String(s.table_name),
                Value::String(s.column_name),
                Value::Int8(u64_to_i64(s.eq_queries)),
                Value::Int8(u64_to_i64(s.range_queries)),
                Value::Int8(u64_to_i64(s.topk_queries)),
                Value::Boolean(s.has_bloom),
                Value::Boolean(s.has_zone_map),
                Value::Boolean(s.has_point_index),
                Value::Boolean(s.has_dense_int),
                Value::Int8(u64_to_i64(s.micro_blocks)),
                Value::Int8(u64_to_i64(s.bloom_short_circuits)),
                Value::Int8(u64_to_i64(s.point_hits)),
                Value::Int8(u64_to_i64(s.blocks_evaluated)),
                Value::Int8(u64_to_i64(s.blocks_skipped)),
                Value::Int8(u64_to_i64(s.dense_topk_hits)),
            ])
        })
        .collect()
}

fn u64_to_i64(val: u64) -> i64 {
    i64::try_from(val).unwrap_or(i64::MAX)
}

fn pg_stat_bgwriter_rows(ctx: &DictContext<'_>) -> Vec<Tuple> {
    let cache_stats = ctx.storage().row_cache().stats();
    vec![Tuple::new(vec![
        Value::Int8(0),
        Value::Int8(0),
        Value::Int8(u64_to_i64(cache_stats.inserts)),
        Value::Null,
    ])]
}

fn pg_stat_database_rows(ctx: &DictContext<'_>) -> Result<Vec<Tuple>> {
    let storage = ctx.storage();
    let backends = crate::session::scoped::snapshot_live_backends(storage.instance_id());
    let db_stats = storage.stats().snapshot();
    let cache_stats = storage.row_cache().stats();

    let mut databases = vec![(PRIMARY_DATABASE_OID, PRIMARY_DATABASE_NAME.to_string(), true)];
    for (pos, name) in storage.catalog().list_databases()?.into_iter().enumerate() {
        let oid = FIRST_USER_DATABASE_OID.saturating_add(i64::try_from(pos).unwrap_or(i64::MAX));
        databases.push((oid, name, false));
    }

    let mut rows = Vec::with_capacity(databases.len());
    for (datid, datname, is_primary) in databases {
        let backend_count = if is_primary {
            backends
                .iter()
                .filter(|b| b.database_name.is_empty() || b.database_name.eq_ignore_ascii_case(&datname))
                .count()
        } else {
            backends
                .iter()
                .filter(|b| b.database_name.eq_ignore_ascii_case(&datname))
                .count()
        };
        let numbackends = i32::try_from(backend_count).unwrap_or(i32::MAX);

        let (commits, rollbacks, blks_read, blks_hit, tup_ret, tup_fetch, tup_ins, tup_upd, tup_del) = if is_primary {
            (
                u64_to_i64(db_stats.xact_commit),
                u64_to_i64(db_stats.xact_rollback),
                u64_to_i64(db_stats.blks_read),
                u64_to_i64(db_stats.blks_hit.saturating_add(cache_stats.hits)),
                u64_to_i64(db_stats.tup_returned),
                u64_to_i64(db_stats.tup_fetched),
                u64_to_i64(db_stats.tup_inserted),
                u64_to_i64(db_stats.tup_updated),
                u64_to_i64(db_stats.tup_deleted),
            )
        } else {
            (0, 0, 0, 0, 0, 0, 0, 0, 0)
        };

        rows.push(Tuple::new(vec![
            Value::Int8(datid),
            Value::String(datname),
            Value::Int4(numbackends),
            Value::Int8(commits),
            Value::Int8(rollbacks),
            Value::Int8(blks_read),
            Value::Int8(blks_hit),
            Value::Int8(tup_ret),
            Value::Int8(tup_fetch),
            Value::Int8(tup_ins),
            Value::Int8(tup_upd),
            Value::Int8(tup_del),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Null,
            Value::Float8(0.0),
            Value::Float8(0.0),
            Value::Float8(0.0),
            Value::Float8(0.0),
            Value::Float8(0.0),
            Value::Int8(i64::from(numbackends)),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Null,
        ]));
    }

    Ok(rows)
}

fn is_system_schema(schema: &str) -> bool {
    matches!(schema, "pg_catalog" | "information_schema" | "pg_toast")
}

fn pg_stat_tables_rows(ctx: &DictContext<'_>, include_system: bool) -> Result<Vec<Tuple>> {
    let storage = ctx.storage();
    let tables = storage.catalog().list_tables()?;
    let oids = DictOids::load(storage, OidScope::Tables)?;
    let stats_cache = storage.statistics_cache();

    let mut rows = Vec::new();
    for table in tables {
        let internal = is_internal_relation(&table);
        if internal.is_some_and(|kind| kind.is_hidden_storage()) {
            continue;
        }
        if !include_system && internal.is_some_and(|kind| kind.is_engine_table()) {
            continue;
        }

        let (schema_name, relname) = match engine_schema_and_name(&table) {
            Some((schema, bare)) => (schema.to_string(), bare.to_string()),
            None => crate::sql::Planner::split_schema_key(&table),
        };
        if !include_system && is_system_schema(&schema_name) {
            continue;
        }

        let relid = i64::from(
            oids.table(&table)
                .unwrap_or_else(|| stable_oid(OidClass::Table, &table)),
        );
        let (n_live_tup, last_analyze, analyze_count) = match stats_cache.get(&table) {
            Ok(Some(cached)) => (
                u64_to_i64(cached.row_count),
                Value::Timestamp(cached.last_analyzed),
                1_i64,
            ),
            Ok(None) | Err(_) => (0_i64, Value::Null, 0_i64),
        };

        rows.push(Tuple::new(vec![
            Value::Int8(relid),
            Value::String(schema_name),
            Value::String(relname),
            Value::Int8(0),
            Value::Null,
            Value::Int8(0),
            Value::Int8(0),
            Value::Null,
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(n_live_tup),
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(0),
            Value::Null,
            Value::Null,
            last_analyze,
            Value::Null,
            Value::Int8(0),
            Value::Int8(0),
            Value::Int8(analyze_count),
            Value::Int8(0),
            Value::Float8(0.0),
            Value::Float8(0.0),
            Value::Float8(0.0),
            Value::Float8(0.0),
        ]));
    }

    Ok(rows)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing, clippy::expect_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::EmbeddedDatabase;

    #[test]
    fn registered_schemas_have_exact_column_counts() {
        let mut registry = SystemViewRegistry::new();
        register_pg_stat_views(&mut registry);

        assert_eq!(registry.get_schema("pg_stat_bgwriter").unwrap().columns.len(), 4);
        assert_eq!(registry.get_schema("pg_stat_database").unwrap().columns.len(), 30);
        assert_eq!(registry.get_schema("pg_stat_statements").unwrap().columns.len(), 20);
        assert_eq!(registry.get_schema("pg_stat_user_tables").unwrap().columns.len(), 30);
        assert_eq!(registry.get_schema("pg_stat_all_tables").unwrap().columns.len(), 30);
        assert_eq!(registry.get_schema("pg_stat_smfi").unwrap().columns.len(), 15);
        assert_eq!(registry.get_schema("pg_stat_smfi_tiers").unwrap().columns.len(), 9);
    }

    #[test]
    fn produced_rows_match_schema_widths_empty_and_populated() {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        let mut registry = SystemViewRegistry::new();
        register_pg_stat_views(&mut registry);

        let check_all = |label: &str| {
            let ctx = DictContext::for_engine(&db.storage);
            for view in [
                "pg_stat_bgwriter",
                "pg_stat_database",
                "pg_stat_statements",
                "pg_stat_user_tables",
                "pg_stat_all_tables",
                "pg_stat_smfi",
                "pg_stat_smfi_tiers",
            ] {
                let expected_width = registry.get_schema(view).unwrap().columns.len();
                let rows = produce_pg_stat_view(view, &ctx).unwrap().unwrap();
                for row in &rows {
                    assert_eq!(row.values.len(), expected_width, "{label}:{view}");
                }
            }
        };

        check_all("empty");

        db.execute("CREATE TABLE stats_test_tbl (id INT PRIMARY KEY, body TEXT)")
            .unwrap();
        db.execute("INSERT INTO stats_test_tbl VALUES (1, 'one'), (2, 'two')")
            .unwrap();
        db.execute("VACUUM ANALYZE").unwrap();

        check_all("populated");

        let ctx = DictContext::for_engine(&db.storage);
        let user_rows = produce_pg_stat_view("pg_stat_user_tables", &ctx).unwrap().unwrap();
        assert!(user_rows
            .iter()
            .any(|row| row.values[2] == Value::String("stats_test_tbl".into())));
        let all_rows = produce_pg_stat_view("pg_stat_all_tables", &ctx).unwrap().unwrap();
        assert!(all_rows.len() >= user_rows.len());
        assert!(produce_pg_stat_view("unknown_view", &ctx).is_none());
    }
}
