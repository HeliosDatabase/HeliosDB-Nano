//! Projected primary-key point-lookup fast path (`SELECT col1 [, col2 ...] FROM t WHERE pk = <lit|$1>`).
//!
//! Bypasses sqlparser, planner construction, and `runtime_offload` for single-table
//! primary-key point reads that project a subset of columns (such as `pgbench`
//! `SELECT abalance FROM pgbench_accounts WHERE aid = $1`) while delegating
//! schema validation, RLS checks, partition/branch/transaction guards, `RowCache`
//! lookup, and index-honesty verification to [`EmbeddedDatabase::fast_select_spec`]
//! and [`EmbeddedDatabase::fast_select_rows`].

use crate::{EmbeddedDatabase, Result, Schema, Tuple, Value};
use std::sync::Arc;

struct ParsedProjectedSelect<'a> {
    columns: Vec<&'a str>,
    table_name: &'a str,
    pk_col: &'a str,
    rhs: &'a str,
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
    fn parse_projected_pk_select(sql: &str) -> Option<ParsedProjectedSelect<'_>> {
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
        if after_select.starts_with('*') {
            return None;
        }

        let from_pos = Self::find_sql_keyword(after_select, b"FROM")?;
        let select_list = after_select.get(..from_pos)?.trim();
        if select_list.is_empty() || has_disallowed_projection_chars(select_list) {
            return None;
        }
        if Self::contains_sql_keyword(select_list, b"DISTINCT") || Self::contains_sql_keyword(select_list, b"AS") {
            return None;
        }

        let after_from = after_select.get(from_pos + 4..)?;
        if !after_from.starts_with(char::is_whitespace) {
            return None;
        }
        let after_from = after_from.trim_start();
        let (table_name, rest) = Self::fast_split_table_name(after_from)?;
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

        let mut columns = Vec::new();
        for raw_item in select_list.split(',') {
            let (_qual, col) = parse_qualified_ident(raw_item, Some(table_name))?;
            if col.eq_ignore_ascii_case("distinct") {
                return None;
            }
            columns.push(col);
        }
        if columns.is_empty() {
            return None;
        }

        let rest_ws = rest.trim_start();
        if rest_ws.len() < 6 || !rest_ws.as_bytes().get(..5)?.eq_ignore_ascii_case(b"WHERE") {
            return None;
        }
        let after_where = rest_ws.get(5..)?;
        if !after_where.starts_with(char::is_whitespace) {
            return None;
        }
        let where_clause = after_where.trim();
        if where_clause.is_empty() || where_has_disallowed_constructs(where_clause) {
            return None;
        }

        let eq_pos = where_clause.find('=')?;
        let lhs = where_clause.get(..eq_pos)?;
        let rhs = where_clause.get(eq_pos + 1..)?.trim();
        if rhs.is_empty() || rhs.starts_with('=') || rhs.contains('=') || lhs.ends_with(['!', '<', '>']) {
            return None;
        }
        let (_qual, pk_col) = parse_qualified_ident(lhs, Some(table_name))?;
        if pk_col.is_empty() {
            return None;
        }

        Some(ParsedProjectedSelect {
            columns,
            table_name,
            pk_col,
            rhs,
        })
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
        match self.storage.mv_catalog().view_exists(parsed.table_name) {
            Ok(true) | Err(_) => return None,
            Ok(false) => {}
        }

        let spec = match self.fast_select_spec(parsed.table_name, parsed.pk_col)? {
            Ok(spec) => spec,
            Err(e) => return Some(Err(e)),
        };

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

    pub(crate) fn try_fast_projected_select_with_schema(&self, sql: &str) -> Option<Result<(Vec<Tuple>, Arc<Schema>)>> {
        if let Some(res) = self.try_cached_pk_select_autocommit(sql, None) {
            return Some(res);
        }
        let parsed = Self::parse_projected_pk_select(sql)?;
        self.execute_projected_pk_select(parsed, None)
    }

    pub(crate) fn try_fast_projected_select_params(&self, sql: &str, params: &[Value]) -> Option<Result<Vec<Tuple>>> {
        if let Some(res) = self.try_cached_pk_select_autocommit(sql, Some(params)) {
            return Some(res.map(|(rows, _)| rows));
        }
        let parsed = Self::parse_projected_pk_select(sql)?;
        self.execute_projected_pk_select(parsed, Some(params))
            .map(|res| res.map(|(rows, _)| rows))
    }
}
