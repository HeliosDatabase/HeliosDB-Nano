//! Projected primary-key point-lookup fast path (`SELECT col1 [, col2 ...] FROM t WHERE pk = <lit|$1>`).
//!
//! Bypasses sqlparser, planner construction, and `runtime_offload` for single-table
//! primary-key point reads that project a subset of columns (such as `pgbench`
//! `SELECT abalance FROM pgbench_accounts WHERE aid = $1`) while delegating
//! schema validation, RLS checks, partition/branch/transaction guards, `RowCache`
//! lookup, and index-honesty verification to [`EmbeddedDatabase::fast_select_spec`]
//! and [`EmbeddedDatabase::fast_select_rows`].

use crate::storage::implicit_smfi::{ImplicitSmfiManager, SmfiScanPlan};
use crate::storage::predicate_pushdown::{AnalyzedPredicate, PredicateOp};
use crate::{ColumnStorageMode, DataType, EmbeddedDatabase, Result, Schema, Tuple, Value};
use std::sync::Arc;

struct ParsedProjectedSelect<'a> {
    columns: Vec<&'a str>,
    table_name: &'a str,
    pk_col: &'a str,
    rhs: &'a str,
}

#[derive(Clone)]
struct FastSmfiEqLimitSpec {
    storage_id: u64,
    schema_gen: u64,
    sql: String,
    table_name: String,
    schema: Arc<Schema>,
    layout: crate::storage::LayoutStamp,
    filter_col_idx: usize,
    filter_col_name: String,
    filter_data_type: DataType,
    fetch_cols: Vec<usize>,
    out_indices: Vec<usize>,
    out_schema: Arc<Schema>,
    limit: Option<usize>,
    rhs: String,
}

#[derive(Clone)]
struct FastCompositePkSelectSpec {
    storage_id: u64,
    schema_gen: u64,
    table_name: String,
    proj_cols: Option<Vec<String>>,
    where_cols: Vec<String>,
    schema: Arc<Schema>,
    layout: crate::storage::LayoutStamp,
    pk_cols_in_index_order: Vec<(usize, DataType)>,
    where_to_pk_pos: Vec<usize>,
    out_indices: Option<Vec<usize>>,
    out_schema: Arc<Schema>,
}

thread_local! {
    static FAST_SMFI_EQ_LIMIT_CACHE: std::cell::RefCell<Vec<Arc<FastSmfiEqLimitSpec>>> =
        const { std::cell::RefCell::new(Vec::new()) };
    static FAST_COMPOSITE_PK_SELECT_CACHE: std::cell::RefCell<Vec<Arc<FastCompositePkSelectSpec>>> =
        const { std::cell::RefCell::new(Vec::new()) };
}

fn strip_optional_ident_quotes(raw: &str) -> Option<&str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(inner) = trimmed.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        if inner.is_empty() || inner.contains('"') {
            return None;
        }
        return Some(inner);
    }
    if trimmed.contains('"') {
        return None;
    }
    Some(trimmed)
}

fn parse_qualified_ident<'a>(raw: &'a str, expected_table: Option<&str>) -> Option<(Option<&'a str>, &'a str)> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains(char::is_whitespace) {
        return None;
    }
    if let Some(dot) = trimmed.find('.') {
        let qual_raw = trimmed.get(..dot)?;
        let col_raw = trimmed.get(dot + 1..)?;
        if col_raw.contains('.') {
            return None;
        }
        let qual = strip_optional_ident_quotes(qual_raw)?;
        let col = strip_optional_ident_quotes(col_raw)?;
        if let Some(tbl) = expected_table {
            if !qual.eq_ignore_ascii_case(tbl) {
                return None;
            }
        }
        Some((Some(qual), col))
    } else {
        let col = strip_optional_ident_quotes(trimmed)?;
        Some((None, col))
    }
}

fn has_disallowed_projection_chars(select_list: &str) -> bool {
    select_list.bytes().any(|b| {
        matches!(
            b,
            b'(' | b')' | b'*' | b'\'' | b'+' | b'-' | b'/' | b'%' | b':' | b'[' | b']' | b';'
        )
    })
}

fn where_has_disallowed_constructs(where_clause: &str) -> bool {
    EmbeddedDatabase::contains_sql_keyword(where_clause, b"AND")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"OR")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"JOIN")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"ORDER")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"GROUP")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"LIMIT")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"OFFSET")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"HAVING")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"FOR")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"INTO")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"UNION")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"INTERSECT")
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"EXCEPT")
        || where_clause.contains('(')
        || where_clause.contains(')')
}

impl EmbeddedDatabase {
    fn parse_select_where_header(sql: &str) -> Option<(Option<Vec<&str>>, &str, &str)> {
        let trimmed = sql.trim();
        let trimmed = trimmed.strip_suffix(';').unwrap_or(trimmed).trim();
        if trimmed.len() < 16 || !trimmed.as_bytes().get(..6)?.eq_ignore_ascii_case(b"SELECT") {
            return None;
        }
        let after_select = trimmed.get(6..)?;
        if !after_select.starts_with(char::is_whitespace) {
            return None;
        }
        let after_select = after_select.trim_start();
        let (columns, after_from) = if let Some(after_star) = after_select.strip_prefix('*') {
            let after_star = after_star.trim_start();
            if after_star.len() < 4 || !after_star.as_bytes().get(..4)?.eq_ignore_ascii_case(b"FROM") {
                return None;
            }
            (None, after_star.get(4..)?)
        } else {
            let from_pos = Self::find_sql_keyword(after_select, b"FROM")?;
            let select_list = after_select.get(..from_pos)?.trim();
            if select_list.is_empty() || has_disallowed_projection_chars(select_list) {
                return None;
            }
            if Self::contains_sql_keyword(select_list, b"DISTINCT") || Self::contains_sql_keyword(select_list, b"AS") {
                return None;
            }
            (Some(select_list), after_select.get(from_pos + 4..)?)
        };

        if !after_from.starts_with(char::is_whitespace) {
            return None;
        }
        let after_from = after_from.trim_start();
        let (raw_table, rest) = Self::fast_split_table_name(after_from)?;
        let table_name = strip_optional_ident_quotes(raw_table)?;
        if table_name.is_empty()
            || table_name.contains('.')
            || table_name.eq_ignore_ascii_case("pg_stat_activity")
            || table_name.get(..3).is_some_and(|p| p.eq_ignore_ascii_case("pg_"))
            || table_name
                .get(..18)
                .is_some_and(|p| p.eq_ignore_ascii_case("information_schema"))
        {
            return None;
        }

        let proj_cols = match columns {
            None => None,
            Some(select_list) => {
                let mut cols = Vec::new();
                for raw_item in select_list.split(',') {
                    let (_qual, col) = parse_qualified_ident(raw_item, Some(table_name))?;
                    if col.eq_ignore_ascii_case("distinct") {
                        return None;
                    }
                    cols.push(col);
                }
                if cols.is_empty() {
                    return None;
                }
                Some(cols)
            }
        };

        let rest_ws = rest.trim_start();
        if rest_ws.len() < 6 || !rest_ws.as_bytes().get(..5)?.eq_ignore_ascii_case(b"WHERE") {
            return None;
        }
        let after_where = rest_ws.get(5..)?;
        if !after_where.starts_with(char::is_whitespace) {
            return None;
        }
        Some((proj_cols, table_name, after_where.trim()))
    }

    fn parse_projected_select_header(sql: &str) -> Option<(Vec<&str>, &str, &str)> {
        let (cols_opt, table_name, where_clause) = Self::parse_select_where_header(sql)?;
        Some((cols_opt?, table_name, where_clause))
    }

    fn parse_simple_eq_predicate<'a>(table_name: &'a str, where_clause: &'a str) -> Option<(&'a str, &'a str)> {
        if where_clause.is_empty() || where_has_disallowed_constructs(where_clause) {
            return None;
        }
        let eq_pos = where_clause.find('=')?;
        let lhs = where_clause.get(..eq_pos)?;
        let rhs = where_clause.get(eq_pos + 1..)?.trim();
        if rhs.is_empty() || rhs.starts_with('=') || rhs.contains('=') || lhs.ends_with(['!', '<', '>']) {
            return None;
        }
        let (_qual, col) = parse_qualified_ident(lhs, Some(table_name))?;
        if col.is_empty() {
            return None;
        }
        Some((col, rhs))
    }

    fn parse_projected_pk_select(sql: &str) -> Option<ParsedProjectedSelect<'_>> {
        let (columns, table_name, where_clause) = Self::parse_projected_select_header(sql)?;
        let (pk_col, rhs) = Self::parse_simple_eq_predicate(table_name, where_clause)?;
        Some(ParsedProjectedSelect {
            columns,
            table_name,
            pk_col,
            rhs,
        })
    }

    fn parse_projected_eq_optional_limit_select(sql: &str) -> Option<(ParsedProjectedSelect<'_>, Option<usize>)> {
        let (columns, table_name, after_where) = Self::parse_projected_select_header(sql)?;
        if let Some(limit_pos) = Self::find_sql_keyword(after_where, b"LIMIT") {
            if !after_where
                .get(..limit_pos)?
                .chars()
                .last()
                .is_some_and(char::is_whitespace)
            {
                return None;
            }
            let after_limit = after_where.get(limit_pos + 5..)?;
            if !after_limit.starts_with(char::is_whitespace) {
                return None;
            }
            let limit = after_limit.trim().parse::<usize>().ok()?;
            if !(1..=64).contains(&limit) {
                return None;
            }
            let where_clause = after_where.get(..limit_pos)?.trim();
            let (col_name, rhs) = Self::parse_simple_eq_predicate(table_name, where_clause)?;
            return Some((
                ParsedProjectedSelect {
                    columns,
                    table_name,
                    pk_col: col_name,
                    rhs,
                },
                Some(limit),
            ));
        }
        let (col_name, rhs) = Self::parse_simple_eq_predicate(table_name, after_where)?;
        Some((
            ParsedProjectedSelect {
                columns,
                table_name,
                pk_col: col_name,
                rhs,
            },
            None,
        ))
    }

    fn execute_projected_smfi_eq_limit_select(
        &self,
        sql: &str,
        params: Option<&[Value]>,
    ) -> Option<Result<(Vec<Tuple>, Arc<Schema>)>> {
        if self.in_transaction()
            || self.storage.is_branch_active()
            || self.current_schema_is_set()
            || crate::sql::temp_tables::caller_holds_temp_tables()
        {
            return None;
        }

        let storage_id = self.storage.instance_id();
        let current_gen = self.storage.schema_generation();
        let cached_spec = FAST_SMFI_EQ_LIMIT_CACHE.with(|cache| {
            let guard = cache.borrow();
            guard
                .iter()
                .find(|s| s.storage_id == storage_id && s.schema_gen == current_gen && s.sql == sql)
                .cloned()
        });

        let spec = if let Some(spec) = cached_spec.filter(|s| s.layout.is_current()) {
            if self.storage.has_uncommitted_writes_for_table(&spec.table_name)
                || self.tenant_manager.should_apply_rls(&spec.table_name, "SELECT")
            {
                return None;
            }
            spec.layout.record();
            spec
        } else {
            let (parsed, limit) = Self::parse_projected_eq_optional_limit_select(sql)?;
            if self.shard_declines_fast_read(parsed.table_name)
                || self.partition_is_parent(parsed.table_name)
                || self.storage.has_uncommitted_writes_for_table(parsed.table_name)
                || self.tenant_manager.should_apply_rls(parsed.table_name, "SELECT")
                || !matches!(
                    self.storage.cached_table_kind(parsed.table_name),
                    Ok(crate::storage::TableKind::Table)
                )
            {
                return None;
            }

            let (schema_res, layout) = crate::storage::layout_epochs::collect_stamp(|| {
                self.storage.catalog().get_table_schema(parsed.table_name)
            });
            let schema = Arc::new(schema_res.ok()?);
            layout.record();

            let filter_col_idx = schema.get_column_index(parsed.pk_col)?;
            let filter_col = schema.columns.get(filter_col_idx)?;
            if filter_col.storage_mode != ColumnStorageMode::Default {
                return None;
            }
            if !matches!(
                filter_col.data_type,
                DataType::Int2
                    | DataType::Int4
                    | DataType::Int8
                    | DataType::Boolean
                    | DataType::Text
                    | DataType::Varchar(_)
            ) {
                return None;
            }
            let filter_col_name = filter_col.name.clone();
            if self
                .storage
                .art_indexes()
                .find_column_index(parsed.table_name, &filter_col_name)
                .is_some()
            {
                return None;
            }
            let filter_data_type = filter_col.data_type.clone();

            let mut out_indices = Vec::with_capacity(parsed.columns.len());
            let mut proj_columns = Vec::with_capacity(parsed.columns.len());
            for col_name in &parsed.columns {
                let idx = schema.get_column_index(col_name)?;
                let col = schema.columns.get(idx)?;
                if col.storage_mode != ColumnStorageMode::Default {
                    return None;
                }
                out_indices.push(idx);
                proj_columns.push(col.clone());
            }
            let mut fetch_cols = out_indices.clone();
            fetch_cols.sort_unstable();
            fetch_cols.dedup();
            if fetch_cols.is_empty() {
                return None;
            }

            let built = Arc::new(FastSmfiEqLimitSpec {
                storage_id,
                schema_gen: current_gen,
                sql: sql.to_string(),
                table_name: parsed.table_name.to_string(),
                schema,
                layout,
                filter_col_idx,
                filter_col_name,
                filter_data_type,
                fetch_cols,
                out_indices,
                out_schema: Arc::new(Schema::new(proj_columns)),
                limit,
                rhs: parsed.rhs.to_string(),
            });
            FAST_SMFI_EQ_LIMIT_CACHE.with(|cache| {
                let mut guard = cache.borrow_mut();
                if let Some(pos) = guard.iter().position(|s| s.storage_id == storage_id && s.sql == sql) {
                    if let Some(slot) = guard.get_mut(pos) {
                        *slot = Arc::clone(&built);
                    }
                } else {
                    if guard.len() >= 16 {
                        guard.remove(0);
                    }
                    guard.push(Arc::clone(&built));
                }
            });
            built
        };

        let probe_val = match params {
            Some(p) => match Self::fast_param_or_literal_value(&spec.rhs, p, &spec.filter_data_type)? {
                Ok(v) => v,
                Err(e) => return Some(Err(e)),
            },
            None => Self::fast_parse_pk_probe_value(&spec.rhs, &spec.filter_data_type)?,
        };
        if matches!(probe_val, Value::Null) {
            return None;
        }

        let pred = AnalyzedPredicate {
            column_name: spec.filter_col_name.clone(),
            column_index: spec.filter_col_idx,
            op: PredicateOp::Eq,
            value: probe_val.clone(),
            value2: None,
            value_list: Vec::new(),
            selectivity: 0.1,
            can_use_bloom: true,
            can_use_zone_map: true,
        };
        let planned = self.storage.implicit_smfi().try_plan_scan_limited(
            &self.storage,
            &spec.table_name,
            &spec.schema,
            std::slice::from_ref(&pred),
            spec.limit,
        );
        let (stamp, plan, all_exact) = match planned {
            Some(res) => res,
            None => {
                self.storage.implicit_smfi().observe_and_maybe_prepare_scan(
                    &self.storage,
                    &spec.table_name,
                    &spec.schema,
                    std::slice::from_ref(&pred),
                );
                self.storage.implicit_smfi().try_plan_scan_limited(
                    &self.storage,
                    &spec.table_name,
                    &spec.schema,
                    std::slice::from_ref(&pred),
                    spec.limit,
                )?
            }
        };
        if !all_exact {
            return None;
        }

        let out_schema = Arc::clone(&spec.out_schema);
        match plan {
            SmfiScanPlan::Empty => {
                if ImplicitSmfiManager::current_clean_stamp(&self.storage, &spec.table_name) != Some(stamp) {
                    return None;
                }
                Some(Ok((Vec::new(), out_schema)))
            }
            SmfiScanPlan::CandidateRowIds(cands) => {
                if cands.len() > 256 {
                    return None;
                }
                let fetched = match self.storage.get_rows_by_ids_projected_batch_with_const(
                    &spec.table_name,
                    &cands,
                    &spec.schema,
                    Some(&spec.fetch_cols),
                    None,
                    Some((spec.filter_col_idx, probe_val)),
                ) {
                    Ok(rows) => rows,
                    Err(e) => return Some(Err(e)),
                };
                if ImplicitSmfiManager::current_clean_stamp(&self.storage, &spec.table_name) != Some(stamp) {
                    return None;
                }
                let cap = spec.limit.map_or(fetched.len(), |lim| lim.min(fetched.len()));
                let mut projected = Vec::with_capacity(cap);
                for row_opt in fetched {
                    let Some(row) = row_opt else {
                        continue;
                    };
                    let mut vals = Vec::with_capacity(spec.out_indices.len());
                    for &idx in &spec.out_indices {
                        vals.push(row.values.get(idx)?.clone());
                    }
                    projected.push(Tuple {
                        values: vals,
                        row_id: row.row_id,
                        branch_id: row.branch_id,
                    });
                    if spec.limit.is_some_and(|lim| projected.len() >= lim) {
                        break;
                    }
                }
                Some(Ok((projected, out_schema)))
            }
        }
    }

    fn execute_projected_pk_select(
        &self,
        parsed: ParsedProjectedSelect<'_>,
        params: Option<&[Value]>,
    ) -> Option<Result<(Vec<Tuple>, Arc<Schema>)>> {
        if self.in_transaction() || self.storage.is_branch_active() || self.current_schema_is_set() {
            return None;
        }
        if crate::sql::temp_tables::caller_holds_temp_tables() {
            return None;
        }
        let spec = match self.fast_select_spec_for_point_read(parsed.table_name, parsed.pk_col)? {
            Ok(spec) => spec,
            Err(e) => return Some(Err(e)),
        };
        if !matches!(
            self.storage.cached_table_kind(parsed.table_name),
            Ok(crate::storage::TableKind::Table)
        ) {
            return None;
        }

        let pk_value = match params {
            Some(p) => match Self::fast_param_or_literal_value(parsed.rhs, p, &spec.pk_data_type)? {
                Ok(v) => v,
                Err(e) => return Some(Err(e)),
            },
            None => Self::fast_parse_pk_probe_value(parsed.rhs, &spec.pk_data_type)?,
        };

        let mut indices = Vec::with_capacity(parsed.columns.len());
        let mut proj_columns = Vec::with_capacity(parsed.columns.len());
        for col_name in &parsed.columns {
            let idx = spec.schema.get_column_index(col_name)?;
            let col = spec.schema.columns.get(idx)?.clone();
            indices.push(idx);
            proj_columns.push(col);
        }

        let full_rows = match self.fast_select_rows(&spec, &pk_value)? {
            Ok(rows) => rows,
            Err(e) => return Some(Err(e)),
        };

        let mut projected = Vec::with_capacity(full_rows.len());
        for row in full_rows {
            let mut vals = Vec::with_capacity(indices.len());
            for &idx in &indices {
                vals.push(row.values.get(idx)?.clone());
            }
            projected.push(Tuple {
                values: vals,
                row_id: row.row_id,
                branch_id: row.branch_id,
            });
        }

        Some(Ok((projected, Arc::new(Schema::new(proj_columns)))))
    }

    pub(crate) fn try_fast_composite_pk_select_with_schema(
        &self,
        sql: &str,
        params: Option<&[Value]>,
    ) -> Option<Result<(Vec<Tuple>, Arc<Schema>)>> {
        if self.in_transaction()
            || self.storage.is_branch_active()
            || self.has_effective_tenant_context()
            || self.current_schema_is_set()
            || crate::sql::temp_tables::caller_holds_temp_tables()
        {
            return None;
        }

        let (proj_cols_opt, table_name, where_clause) = Self::parse_select_where_header(sql)?;
        let where_preds = Self::split_where_and_equalities(where_clause, table_name)?;
        if !(2..=4).contains(&where_preds.len()) {
            return None;
        }

        let storage_id = self.storage.instance_id();
        let current_gen = self.storage.schema_generation();
        let cached_spec = FAST_COMPOSITE_PK_SELECT_CACHE.with(|cache| {
            let mut guard = cache.borrow_mut();
            let pos = guard.iter().position(|s| {
                s.storage_id == storage_id
                    && s.schema_gen == current_gen
                    && s.table_name == table_name
                    && s.where_cols.len() == where_preds.len()
                    && s.where_cols
                        .iter()
                        .zip(&where_preds)
                        .all(|(a, (b, _))| a.eq_ignore_ascii_case(b))
                    && match (&s.proj_cols, &proj_cols_opt) {
                        (None, None) => true,
                        (Some(a), Some(b)) => a.len() == b.len() && a.iter().zip(b).all(|(x, y)| x == y),
                        _ => false,
                    }
                    && s.layout.is_current()
            })?;
            if pos != 0 {
                guard.swap(0, pos);
            }
            guard.first().cloned()
        });

        let (spec, shard_info) = if let Some(spec) = cached_spec {
            if self.tenant_manager.should_apply_rls(&spec.table_name, "SELECT") {
                return None;
            }
            let shard_info = self.shard_fast_read_info(&spec.table_name)?;
            spec.layout.record();
            (spec, shard_info)
        } else {
            if self.tenant_manager.should_apply_rls(table_name, "SELECT")
                || self.partition_is_parent(table_name)
                || !matches!(
                    self.storage.cached_table_kind(table_name),
                    Ok(crate::storage::TableKind::Table)
                )
            {
                return None;
            }
            let shard_info = self.shard_fast_read_info(table_name)?;
            let pk_cols = self.storage.art_indexes().pk_index_columns(table_name)?;
            if !(2..=4).contains(&pk_cols.len()) || pk_cols.len() != where_preds.len() {
                return None;
            }

            let (schema_res, layout) =
                crate::storage::layout_epochs::collect_stamp(|| self.storage.catalog().get_table_schema(table_name));
            let schema = Arc::new(schema_res.ok()?);
            layout.record();

            if schema.columns.iter().filter(|c| c.primary_key).count() != pk_cols.len() {
                return None;
            }

            let mut pk_cols_in_index_order = Vec::with_capacity(pk_cols.len());
            for pk_name in &pk_cols {
                let idx = schema.get_column_index(pk_name)?;
                let col = schema.columns.get(idx)?;
                if !col.primary_key {
                    return None;
                }
                pk_cols_in_index_order.push((idx, col.data_type.clone()));
            }

            let mut where_to_pk_pos = Vec::with_capacity(where_preds.len());
            for (w_col, _) in &where_preds {
                let pos = pk_cols.iter().position(|c| c.eq_ignore_ascii_case(w_col))?;
                if where_to_pk_pos.contains(&pos) {
                    return None;
                }
                where_to_pk_pos.push(pos);
            }

            let (out_indices, out_schema) = match &proj_cols_opt {
                None => (None, Arc::clone(&schema)),
                Some(cols) => {
                    let mut indices = Vec::with_capacity(cols.len());
                    let mut proj_columns = Vec::with_capacity(cols.len());
                    for col_name in cols {
                        let idx = schema.get_column_index(col_name)?;
                        let col = schema.columns.get(idx)?;
                        indices.push(idx);
                        proj_columns.push(col.clone());
                    }
                    (Some(indices), Arc::new(Schema::new(proj_columns)))
                }
            };

            let built = Arc::new(FastCompositePkSelectSpec {
                storage_id,
                schema_gen: current_gen,
                table_name: table_name.to_string(),
                proj_cols: proj_cols_opt.map(|cols| cols.into_iter().map(str::to_string).collect()),
                where_cols: where_preds.iter().map(|(c, _)| (*c).to_string()).collect(),
                schema,
                layout,
                pk_cols_in_index_order,
                where_to_pk_pos,
                out_indices,
                out_schema,
            });
            FAST_COMPOSITE_PK_SELECT_CACHE.with(|cache| {
                let mut guard = cache.borrow_mut();
                if guard.len() >= 16 {
                    guard.pop();
                }
                guard.insert(0, Arc::clone(&built));
            });
            (built, shard_info)
        };

        let mut ordered_pk_values = vec![Value::Null; spec.pk_cols_in_index_order.len()];
        for ((_, rhs), &pk_pos) in where_preds.iter().zip(&spec.where_to_pk_pos) {
            let (_, ref data_type) = *spec.pk_cols_in_index_order.get(pk_pos)?;
            let parsed_val = match params {
                Some(p) => match Self::fast_param_or_literal_value(rhs, p, data_type)? {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                },
                None => Self::fast_parse_pk_probe_value(rhs, data_type)?,
            };
            if matches!(parsed_val, Value::Null) {
                return None;
            }
            if let Some(slot) = ordered_pk_values.get_mut(pk_pos) {
                *slot = parsed_val;
            }
        }

        if let crate::FastShardTarget::Sharded(info) = shard_info {
            let mut pk_pairs = Vec::with_capacity(spec.pk_cols_in_index_order.len());
            for ((col_idx, _), val) in spec.pk_cols_in_index_order.iter().zip(&ordered_pk_values) {
                pk_pairs.push((*col_idx, val));
            }
            let slot = match crate::shard::guard::slot_from_pk_pairs(&info, &pk_pairs)? {
                Ok(s) => s,
                Err(e) => return Some(Err(e)),
            };
            let view = self.storage.shard_state().map.load();
            if view.version == 0 || !view.confirmed || view.has_active_move_slots() {
                return None;
            }
            if let Err(e) = view.check_slot_served(Some(&info.root), slot) {
                return Some(Err(e));
            }
        }

        let row = match self.storage.get_row_by_composite_pk_with_schema(
            &spec.table_name,
            &ordered_pk_values,
            &spec.schema,
            self.config.storage.memory_only,
        ) {
            Ok(Some(row)) => row,
            Ok(None) => {
                return if self.fast_lookup_miss_is_authoritative(&spec.table_name) {
                    Some(Ok((Vec::new(), Arc::clone(&spec.out_schema))))
                } else {
                    None
                };
            }
            Err(e) => return Some(Err(e)),
        };

        for ((col_idx, _), probe_val) in spec.pk_cols_in_index_order.iter().zip(&ordered_pk_values) {
            let actual = row.values.get(*col_idx)?;
            if !Self::fast_value_matches_probed_pk(actual, probe_val) {
                return None;
            }
        }

        let result_row = if let Some(ref indices) = spec.out_indices {
            let mut vals = Vec::with_capacity(indices.len());
            for &idx in indices {
                vals.push(row.values.get(idx)?.clone());
            }
            Tuple {
                values: vals,
                row_id: row.row_id,
                branch_id: row.branch_id,
            }
        } else {
            row
        };
        Some(Ok((vec![result_row], Arc::clone(&spec.out_schema))))
    }

    pub(crate) fn try_fast_projected_select_with_schema(&self, sql: &str) -> Option<Result<(Vec<Tuple>, Arc<Schema>)>> {
        if let Some(res) = self.try_cached_pk_select_autocommit(sql, None) {
            return Some(res);
        }
        if let Some(parsed) = Self::parse_projected_pk_select(sql) {
            return self.execute_projected_pk_select(parsed, None);
        }
        if let Some(res) = self.try_fast_composite_pk_select_with_schema(sql, None) {
            return Some(res);
        }
        self.execute_projected_smfi_eq_limit_select(sql, None)
    }

    pub(crate) fn try_fast_projected_select_params(&self, sql: &str, params: &[Value]) -> Option<Result<Vec<Tuple>>> {
        if let Some(res) = self.try_cached_pk_select_autocommit(sql, Some(params)) {
            return Some(res.map(|(rows, _)| rows));
        }
        if let Some(parsed) = Self::parse_projected_pk_select(sql) {
            return self
                .execute_projected_pk_select(parsed, Some(params))
                .map(|res| res.map(|(rows, _)| rows));
        }
        if let Some(res) = self.try_fast_composite_pk_select_with_schema(sql, Some(params)) {
            return Some(res.map(|(rows, _)| rows));
        }
        self.execute_projected_smfi_eq_limit_select(sql, Some(params))
            .map(|res| res.map(|(rows, _)| rows))
    }
}
