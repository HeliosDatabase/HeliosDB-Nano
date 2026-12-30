//! Schema and dictionary catalog cache for interactive REPL completion and Pipe SQL.
//!
//! Refreshed lazily from [`ShellSession`] (using `information_schema.columns`,
//! `information_schema.tables`, `hdb_branches`, `hdb_routines`, and `hdb_settings`
//! so both in-process and attached sessions share the identical catalog path).

use std::collections::{BTreeMap, BTreeSet};

use crate::repl::session::ShellSession;
use crate::{StatementOutcome, Value};

/// One column's name and SQL type label for completion display (`price  (numeric)`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ColumnEntry {
    pub name: String,
    pub data_type: String,
}

/// Cached completion metadata for the active session and branch.
#[derive(Debug, Clone, Default)]
pub struct CompletionCatalog {
    /// `(schema_epoch, branch_count, current_branch)` when last refreshed from an embedded handle.
    stamp: Option<(u64, usize, String)>,
    /// User tables and views (`public` unqualified + `schema.name` for non-public).
    pub relations: Vec<String>,
    /// Built-in dictionary views (`hdb_*`, key `pg_*`, `information_schema.*`).
    pub dictionary_views: Vec<String>,
    /// Lowercased relation key -> ordered columns.
    pub columns_by_relation: BTreeMap<String, Vec<ColumnEntry>>,
    /// Branch names (`main`, feature branches).
    pub branches: Vec<String>,
    /// User-defined and built-in routine names.
    pub functions: Vec<String>,
    /// Runtime and session setting names.
    pub settings: Vec<String>,
}

const BUILTIN_DICTIONARY_VIEWS: &[&str] = &[
    "hdb_tables",
    "hdb_columns",
    "hdb_indexes",
    "hdb_constraints",
    "hdb_views",
    "hdb_materialized_views",
    "hdb_sequences",
    "hdb_triggers",
    "hdb_routines",
    "hdb_routine_parameters",
    "hdb_roles",
    "hdb_grants",
    "hdb_policies",
    "hdb_branches",
    "hdb_settings",
    "hdb_sessions",
    "hdb_schema_objects",
    "pg_tables",
    "pg_views",
    "pg_indexes",
    "pg_roles",
    "pg_policies",
    "pg_trigger",
    "pg_stat_activity",
    "pg_stat_bgwriter",
    "pg_stat_database",
    "pg_stat_statements",
    "pg_stat_user_tables",
    "pg_stat_all_tables",
    "information_schema.tables",
    "information_schema.columns",
    "sqlite_master",
];

const BUILTIN_FUNCTIONS: &[&str] = &[
    "COUNT",
    "SUM",
    "AVG",
    "MIN",
    "MAX",
    "ARRAY_AGG",
    "STRING_AGG",
    "JSON_AGG",
    "JSONB_BUILD_OBJECT",
    "JSON_TABLE",
    "JSON_OBJECT",
    "JSON_ARRAY",
    "JSON_VALUE",
    "JSON_QUERY",
    "JSON_EXISTS",
    "REGEXP_COUNT",
    "REGEXP_INSTR",
    "REGEXP_SUBSTR",
    "ARRAY_POSITIONS",
    "FORMAT",
    "PIPE_SQL",
    "COALESCE",
    "NULLIF",
    "GREATEST",
    "LEAST",
    "UPPER",
    "LOWER",
    "LENGTH",
    "TRIM",
    "SUBSTRING",
    "REPLACE",
    "CONCAT",
    "NOW",
    "CURRENT_TIMESTAMP",
    "CURRENT_DATE",
    "DATE_TRUNC",
    "EXTRACT",
    "ABS",
    "ROUND",
    "CEIL",
    "FLOOR",
    "ROW_NUMBER",
    "RANK",
    "DENSE_RANK",
    "LAG",
    "LEAD",
    "TO_TSVECTOR",
    "PLAINTO_TSQUERY",
    "GEN_RANDOM_UUID",
];

impl CompletionCatalog {
    /// Construct a catalog seeded with built-in dictionary views and SQL functions.
    pub fn new() -> Self {
        Self {
            stamp: None,
            relations: Vec::new(),
            dictionary_views: BUILTIN_DICTIONARY_VIEWS.iter().map(|s| (*s).to_string()).collect(),
            columns_by_relation: BTreeMap::new(),
            branches: vec!["main".to_string()],
            functions: BUILTIN_FUNCTIONS.iter().map(|s| (*s).to_string()).collect(),
            settings: vec![
                "search_path".to_string(),
                "statement_timeout".to_string(),
                "lock_timeout".to_string(),
                "row_security".to_string(),
                "heliosdb.branch".to_string(),
                "storage.slow_query_threshold_ms".to_string(),
                "storage.statement_timeout_ms".to_string(),
                "performance.query_timeout_secs".to_string(),
            ],
        }
    }

    /// Refresh from `session` if the embedded `(schema_generation, branch_count, branch)` moved,
    /// or unconditionally when `force` is true (e.g. attached session after DDL).
    pub fn refresh_from_session(&mut self, session: &dyn ShellSession, force: bool) {
        if let Some(db) = session.embedded() {
            let branch_count = db.storage.list_branches().map_or(1, |b| b.len());
            let current_stamp = (db.storage.schema_generation(), branch_count, db.current_branch());
            if !force && self.stamp.as_ref() == Some(&current_stamp) {
                return;
            }
            self.refresh_from_embedded(db, current_stamp);
            return;
        }
        if !force && !self.relations.is_empty() {
            return;
        }
        self.refresh_via_sql(session);
    }

    fn refresh_from_embedded(&mut self, db: &crate::EmbeddedDatabase, stamp: (u64, usize, String)) {
        let _scope = db.embedded_catalog_scope();
        let catalog = db.storage.catalog();

        let mut rel_set = BTreeSet::new();
        let mut cols_map: BTreeMap<String, Vec<ColumnEntry>> = BTreeMap::new();

        if let Ok(tables) = catalog.list_tables() {
            for t in tables {
                if t.starts_with("__") {
                    continue;
                }
                let display_name = t.strip_prefix("public.").unwrap_or(&t).to_string();
                if let Ok(schema) = catalog.get_table_schema(&t) {
                    let entries: Vec<ColumnEntry> = schema
                        .columns
                        .iter()
                        .map(|c| ColumnEntry {
                            name: c.name.clone(),
                            data_type: format!("{:?}", c.data_type).to_ascii_lowercase(),
                        })
                        .collect();
                    cols_map.insert(display_name.to_ascii_lowercase(), entries.clone());
                    cols_map.insert(t.to_ascii_lowercase(), entries);
                }
                rel_set.insert(display_name);
            }
        }

        if let Ok(views) = db.storage.view_catalog().list_views() {
            for v in views {
                let display_name = v.strip_prefix("public.").unwrap_or(&v).to_string();
                rel_set.insert(display_name);
            }
        }

        self.relations = rel_set.into_iter().collect();
        self.columns_by_relation = cols_map;

        if let Ok(branches) = db.storage.list_branches() {
            let mut bset = BTreeSet::new();
            bset.insert("main".to_string());
            for b in branches {
                bset.insert(b.name);
            }
            self.branches = bset.into_iter().collect();
        }

        let mut fn_set: BTreeSet<String> = BUILTIN_FUNCTIONS.iter().map(|s| (*s).to_string()).collect();
        for f in db.function_registry.list_functions() {
            fn_set.insert(f);
        }
        for p in db.function_registry.list_procedures() {
            fn_set.insert(p);
        }
        self.functions = fn_set.into_iter().collect();

        let mut sset: BTreeSet<String> = self.settings.iter().cloned().collect();
        for def in crate::sql::params::PARAMS {
            sset.insert(crate::sql::params::display_name(def.name).to_string());
        }
        self.settings = sset.into_iter().collect();

        self.stamp = Some(stamp);
    }

    fn refresh_via_sql(&mut self, session: &dyn ShellSession) {
        let mut rel_set = BTreeSet::new();
        let mut cols_map: BTreeMap<String, Vec<ColumnEntry>> = BTreeMap::new();

        if let Ok(StatementOutcome::Rows { rows, .. }) = session.run_statement(
            "SELECT table_schema, table_name, column_name, data_type \
             FROM information_schema.columns \
             WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
        ) {
            for row in rows {
                let schema = str_col(&row.values, 0);
                let table = str_col(&row.values, 1);
                let col = str_col(&row.values, 2);
                let dtype = str_col(&row.values, 3);
                if table.is_empty() || col.is_empty() || table.starts_with("__") {
                    continue;
                }
                let display = if schema.is_empty() || schema == "public" {
                    table.clone()
                } else {
                    format!("{schema}.{table}")
                };
                rel_set.insert(display.clone());
                let entry = ColumnEntry {
                    name: col,
                    data_type: dtype,
                };
                cols_map
                    .entry(display.to_ascii_lowercase())
                    .or_default()
                    .push(entry.clone());
                if !schema.is_empty() {
                    cols_map
                        .entry(format!(
                            "{}.{}",
                            schema.to_ascii_lowercase(),
                            table.to_ascii_lowercase()
                        ))
                        .or_default()
                        .push(entry);
                }
            }
        }

        if let Ok(StatementOutcome::Rows { rows, .. }) = session.run_statement(
            "SELECT table_schema, table_name \
             FROM information_schema.views \
             WHERE table_schema NOT IN ('pg_catalog', 'information_schema')",
        ) {
            for row in rows {
                let schema = str_col(&row.values, 0);
                let view = str_col(&row.values, 1);
                if view.is_empty() || view.starts_with("__") {
                    continue;
                }
                let display = if schema.is_empty() || schema == "public" {
                    view
                } else {
                    format!("{schema}.{view}")
                };
                rel_set.insert(display);
            }
        }

        let mut fn_set: BTreeSet<String> = BUILTIN_FUNCTIONS.iter().map(|s| (*s).to_string()).collect();
        if let Ok(StatementOutcome::Rows { rows, .. }) = session.run_statement("SELECT routine_name FROM hdb_routines")
        {
            for row in rows {
                let name = str_col(&row.values, 0);
                if !name.is_empty() {
                    fn_set.insert(name);
                }
            }
        }
        self.functions = fn_set.into_iter().collect();

        if let Ok(StatementOutcome::Rows { rows, .. }) = session.run_statement("SELECT name FROM hdb_settings") {
            let mut sset: BTreeSet<String> = self.settings.iter().cloned().collect();
            for row in rows {
                let name = str_col(&row.values, 0);
                if !name.is_empty() {
                    sset.insert(name);
                }
            }
            self.settings = sset.into_iter().collect();
        }

        if let Ok(StatementOutcome::Rows { rows, .. }) = session.run_statement("SELECT branch_name FROM hdb_branches") {
            let mut bset = BTreeSet::new();
            bset.insert("main".to_string());
            for row in rows {
                let b = str_col(&row.values, 0);
                if !b.is_empty() {
                    bset.insert(b);
                }
            }
            self.branches = bset.into_iter().collect();
        }

        self.relations = rel_set.into_iter().collect();
        self.columns_by_relation = cols_map;
    }

    /// Replace user table names directly (compatibility helper for unit tests).
    pub fn set_table_names(&mut self, tables: Vec<String>) {
        self.relations = tables;
    }

    /// Look up column entries for `relation` (bare or `schema.table`, case-insensitive).
    pub fn columns_of(&self, relation: &str) -> Option<&[ColumnEntry]> {
        let key = relation.trim_matches('"').to_ascii_lowercase();
        self.columns_by_relation
            .get(&key)
            .or_else(|| {
                key.strip_prefix("public.")
                    .and_then(|bare| self.columns_by_relation.get(bare))
            })
            .map(Vec::as_slice)
    }

    /// Column names only, for Pipe SQL `SET` / `DROP` / `RENAME` desugaring.
    pub fn column_names_of(&self, relation: &str) -> Option<Vec<String>> {
        self.columns_of(relation)
            .map(|cols| cols.iter().map(|c| c.name.clone()).collect())
    }
}

fn str_col(values: &[Value], index: usize) -> String {
    match values.get(index) {
        Some(Value::String(s)) => s.clone(),
        _ => String::new(),
    }
}

#[cfg(test)]
#[allow(clippy::expect_used, clippy::unwrap_used, clippy::panic)]
mod tests {
    use super::*;
    use crate::tenant::{IsolationMode, TenantContext};
    use crate::EmbeddedDatabase;

    #[test]
    fn refresh_from_embedded_charges_zero_tenant_qps() {
        let db = EmbeddedDatabase::new_in_memory().expect("in-memory db");
        let tenant = db
            .tenant_manager
            .register_tenant("qps_free_catalog".to_string(), IsolationMode::SharedSchema);
        db.tenant_manager.set_current_context(TenantContext {
            tenant_id: tenant.id,
            user_id: "u1".to_string(),
            roles: Vec::new(),
            isolation_mode: IsolationMode::SharedSchema,
        });
        db.execute("CREATE TABLE catalog_t (id INT PRIMARY KEY, v TEXT)")
            .expect("create table");
        let before = db
            .tenant_manager
            .get_quota_tracking(tenant.id)
            .map_or(0, |q| q.queries_this_window);

        let mut catalog = CompletionCatalog::new();
        catalog.refresh_from_session(&db, false);
        catalog.refresh_from_session(&db, true);

        let after = db
            .tenant_manager
            .get_quota_tracking(tenant.id)
            .map_or(0, |q| q.queries_this_window);
        assert_eq!(after, before, "CompletionCatalog refresh must not charge tenant QPS");
        assert!(catalog.relations.iter().any(|r| r == "catalog_t"));
        assert!(catalog.branches.iter().any(|b| b == "main"));
        assert!(!catalog.functions.is_empty());
        assert!(!catalog.settings.is_empty());
    }
}
