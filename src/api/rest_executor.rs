//! REST API Query Executor
//!
//! Translates PostgREST-style query parameters into parameterized SQL queries
//! and executes them against the embedded database. Every name is looked up in
//! the relation the request addresses, and every user-supplied value is bound
//! via a `$N` placeholder — **no** string interpolation.

use std::sync::Arc;

use crate::api::caller::RowScope;
use crate::api::internal_tables::{is_hidden_table, no_such_table, view_reads_private_table};
use crate::sql::evaluator::{pg_type_name_of_datatype, Evaluator};
use crate::storage::dump::sql_text::{quote_ident, quote_table_name};
use crate::{Column, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

/// Executes REST API operations against the embedded database.
pub struct RestExecutor {
    db: Arc<EmbeddedDatabase>,
}

// ── names ────────────────────────────────────────────────────────────────────

/// Validate that a SQL identifier (table or column name) contains only safe characters.
fn validate_identifier(name: &str) -> Result<()> {
    if name.is_empty() {
        return Err(Error::sql_parse("Empty identifier"));
    }
    // Allow letters, digits, underscores; must start with letter or underscore.
    let valid = name.chars().enumerate().all(|(i, c)| {
        if i == 0 {
            c.is_ascii_alphabetic() || c == '_'
        } else {
            c.is_ascii_alphanumeric() || c == '_'
        }
    });
    if !valid {
        return Err(Error::sql_parse(format!(
            "Invalid identifier: '{name}'. Only ASCII letters, digits and underscores are allowed"
        )));
    }
    Ok(())
}

/// The table or view a request addresses.
struct Relation {
    /// The name as a statement spells it.
    sql_name: String,
    /// The name as a message shows it.
    name: String,
    /// The name as the catalog knows it.
    key: String,
    schema: Schema,
    is_view: bool,
}

impl Relation {
    /// Find the relation called `table`: the name as it was written first
    /// (`"Orders"`), then in lower case, as SQL reads a name without quotes.
    fn find(db: &EmbeddedDatabase, table: &str) -> Result<Self> {
        if is_hidden_table(table) || view_reads_private_table(db, table) {
            return Err(no_such_table(table));
        }
        validate_identifier(table)?;
        // Empty unless the embedding program set a `search_path` on the handle.
        let search_path = db.current_search_path();
        let lower = table.to_ascii_lowercase();
        for name in [table, lower.as_str()] {
            let in_schemas = search_path
                .iter()
                .filter(|schema| *schema != "public")
                .map(|schema| format!("{schema}.{name}"));
            for key in in_schemas.chain(std::iter::once(name.to_string())) {
                if is_hidden_table(&key) {
                    return Err(no_such_table(table));
                }
                match db.resolve_table_or_view_schema(&key) {
                    Ok((key, schema, is_view)) => {
                        if view_reads_private_table(db, &key) {
                            return Err(no_such_table(table));
                        }
                        return Ok(Self {
                            sql_name: quote_table_name(&key),
                            name: name.to_string(),
                            key,
                            schema,
                            is_view,
                        });
                    }
                    Err(Error::QueryExecution(message)) if message.ends_with("does not exist") => {}
                    Err(e) => return Err(e),
                }
            }
        }
        Err(no_such_table(table))
    }

    /// The column a request calls `name`: the exact name first (`"userId"`),
    /// then in lower case.
    fn find_column(&self, name: &str) -> Result<Option<&Column>> {
        validate_identifier(name)?;
        Ok(self
            .schema
            .get_column(name)
            .or_else(|| self.schema.get_column(&name.to_ascii_lowercase())))
    }

    /// The column a filter, `select` or `order` names.
    fn column(&self, name: &str) -> Result<&Column> {
        self.find_column(name)?
            .ok_or_else(|| Error::sql_state("42703", format!("column {}.{name} does not exist", self.name)))
    }

    /// The column the key of a request body names.
    fn target_column(&self, name: &str) -> Result<&Column> {
        self.find_column(name)?.ok_or_else(|| {
            Error::sql_state(
                "42703",
                format!("column \"{name}\" of relation \"{}\" does not exist", self.name),
            )
        })
    }

    /// The column with the owner of a row: `owner_id`, else `user_id`.
    fn owner_column(&self) -> Option<&Column> {
        ["owner_id", "user_id"]
            .iter()
            .find_map(|name| self.schema.get_column(name))
    }

    /// The columns of a `select` parameter, `None` for `*`.
    fn selected(&self, select: &str) -> Result<Option<Vec<&Column>>> {
        if select.trim() == "*" {
            return Ok(None);
        }
        select
            .split(',')
            .map(|name| self.column(name.trim()))
            .collect::<Result<_>>()
            .map(Some)
    }

    /// The ORDER BY list of an `order` parameter, empty when it names no column.
    fn order_by(&self, order: &str) -> Result<String> {
        let terms = parse_order(order)?
            .into_iter()
            .map(|(name, direction)| Ok(format!("{} {direction}", quote_ident(&self.column(name)?.name))))
            .collect::<Result<Vec<_>>>()?;
        Ok(terms.join(", "))
    }

    /// The WHERE clause that names the rows of a request: all of its filters
    /// and, for a caller limited to their own rows, the owner. Its values are
    /// appended to `params`.
    fn where_clause(
        &self,
        filters: &[(String, String)],
        scope: RowScope<'_>,
        params: &mut Vec<Value>,
    ) -> Result<String> {
        let mut conditions = Vec::with_capacity(filters.len().saturating_add(1));
        for (name, expr) in filters {
            let filter = parse_filter(self.column(name)?, expr, params.len().saturating_add(1))?;
            conditions.push(filter.sql_fragment);
            params.extend(filter.params);
        }
        match (scope, self.owner_column()) {
            (RowScope::All, _) | (_, None) => {}
            (RowScope::Nobody, Some(_)) => conditions.push(NO_ROW.to_string()),
            (RowScope::Owner(user), Some(column)) => {
                // An id that is no value of the column's type owns no row.
                conditions.push(match typed_value(user, &column.data_type) {
                    Ok(id) => {
                        params.push(id);
                        format!("{} = ${}", quote_ident(&column.name), params.len())
                    }
                    Err(_) => NO_ROW.to_string(),
                });
            }
        }
        if conditions.is_empty() {
            return Ok(String::new());
        }
        Ok(format!(" WHERE {}", conditions.join(" AND ")))
    }

    /// Check that the values a caller writes leave the row theirs. Returns the
    /// owner column and its value when a new row does not name an owner.
    ///
    /// # Errors
    ///
    /// 42501 for a row of another owner, and for any row of a caller who is
    /// nobody.
    fn check_owner(
        &self,
        values: &serde_json::Map<String, serde_json::Value>,
        scope: RowScope<'_>,
        is_new: bool,
    ) -> Result<Option<(&Column, Value)>> {
        let Some(column) = self.owner_column().filter(|_| scope != RowScope::All) else {
            return Ok(None);
        };
        let owner = match scope {
            RowScope::Owner(user) => typed_value(user, &column.data_type).ok(),
            RowScope::All | RowScope::Nobody => None,
        };
        let mut given = None;
        for (name, value) in values {
            if self.target_column(name)?.name == column.name {
                given = Some(value);
            }
        }
        match (given, owner) {
            (None, Some(owner)) => return Ok(is_new.then_some((column, owner))),
            (None, None) if !is_new => return Ok(None),
            (Some(given), Some(owner)) => {
                let text = given.as_str().map_or_else(|| given.to_string(), ToString::to_string);
                if !given.is_null() && typed_value(&text, &column.data_type).is_ok_and(|value| value == owner) {
                    return Ok(None);
                }
            }
            _ => {}
        }
        Err(Error::sql_state(
            "42501",
            format!("new row violates row-level security policy for table \"{}\"", self.name),
        ))
    }
}

// ── query parameters ─────────────────────────────────────────────────────────

/// The filter operators PostgREST defines, whether or not they are supported here.
const FILTER_OPERATORS: &[&str] = &[
    "eq",
    "neq",
    "gt",
    "gte",
    "lt",
    "lte",
    "like",
    "ilike",
    "match",
    "imatch",
    "in",
    "is",
    "isdistinct",
    "fts",
    "plfts",
    "phfts",
    "wfts",
    "cs",
    "cd",
    "ov",
    "sl",
    "sr",
    "nxr",
    "nxl",
    "adj",
];

/// Whether a parameter value has the form of a filter: `operator.value`, also
/// as `not.operator.value` or with a modifier (`eq(any).{1,2}`).
fn is_filter_expression(value: &str) -> bool {
    let value = value.strip_prefix("not.").unwrap_or(value);
    let Some((operator, _)) = value.split_once('.') else {
        return false;
    };
    let operator = operator.split_once('(').map_or(operator, |(name, _)| name);
    FILTER_OPERATORS.contains(&operator)
}

/// The parameters of a `/rest/v1/:table` request: the ones with a meaning of
/// their own, and the filters.
#[derive(Debug, Default)]
pub struct TableQuery {
    /// `select`: a comma-separated column list.
    pub select: Option<String>,
    /// `order`: `created_at.desc,name.asc`.
    pub order: Option<String>,
    /// `limit`: the maximum number of rows.
    pub limit: Option<usize>,
    /// `offset`: the number of rows to skip.
    pub offset: Option<usize>,
    /// Every other parameter as `(column, operator.value)`, a column that is
    /// given twice included: all of them have to hold.
    pub filters: Vec<(String, String)>,
}

impl TableQuery {
    /// Sort the decoded parameters of a request that reads rows.
    ///
    /// # Errors
    ///
    /// A reserved name with a filter for a value, and a reserved name this
    /// server gives no meaning to: without the parameter the request would
    /// reach rows it does not name.
    pub fn parse(params: Vec<(String, String)>) -> Result<Self> {
        let mut query = Self::default();
        for (name, value) in params {
            match name.as_str() {
                "select" | "order" | "limit" | "offset" | "apikey"
                    if is_filter_expression(&value)
                        // `order=eq.desc` is an order on a column called `eq`.
                        && !(name == "order" && parse_order(&value).is_ok()) =>
                {
                    return Err(Error::sql_parse(format!(
                        "'{name}' is a reserved query parameter: it cannot be used as a filter"
                    )));
                }
                // As in PostgREST: the first `select` counts, and the last of
                // the others.
                "select" => {
                    query.select.get_or_insert(value);
                }
                "order" => query.order = Some(value),
                "limit" => query.limit = parse_row_count(&name, &value)?,
                "offset" => query.offset = parse_row_count(&name, &value)?,
                "apikey" => {}
                "columns" | "on_conflict" | "and" | "or" | "not.and" | "not.or" => {
                    return Err(Error::sql_parse(format!(
                        "The reserved query parameter '{name}' is not supported on this request"
                    )));
                }
                _ => query.filters.push((name, value)),
            }
        }
        Ok(query)
    }

    /// Sort the decoded parameters of a request that changes rows.
    ///
    /// # Errors
    ///
    /// As [`Self::parse`], and `order`, `limit` and `offset`: the rows of a
    /// change are named by filters alone.
    pub fn parse_for_write(params: Vec<(String, String)>) -> Result<Self> {
        for (name, _) in &params {
            if matches!(name.as_str(), "order" | "limit" | "offset") {
                return Err(Error::sql_parse(format!(
                    "'{name}' is not supported on PATCH and DELETE: name the rows with filters"
                )));
            }
        }
        Self::parse(params)
    }
}

/// The value of `limit` or `offset`; an empty one sets none.
fn parse_row_count(name: &str, value: &str) -> Result<Option<usize>> {
    if value.is_empty() {
        return Ok(None);
    }
    value
        .parse()
        .map(Some)
        .map_err(|_| Error::sql_parse(format!("Invalid {name}: '{value}'. Expected a number of rows")))
}

/// Split an `order` parameter in PostgREST format into columns and directions.
///
/// Examples: `"created_at.desc"`, `"name.asc,id.desc"`, `"id"` (defaults to ASC).
fn parse_order(order: &str) -> Result<Vec<(&str, &'static str)>> {
    let mut terms = Vec::new();
    for term in order.split(',').map(str::trim).filter(|term| !term.is_empty()) {
        let (name, direction) = term.split_once('.').unwrap_or((term, "asc"));
        let direction = match direction.to_ascii_lowercase().as_str() {
            "asc" => "ASC",
            "desc" => "DESC",
            other => {
                return Err(Error::sql_parse(format!(
                    "Invalid order direction: '{other}'. Expected asc or desc"
                )))
            }
        };
        terms.push((name, direction));
    }
    Ok(terms)
}

// ── filters ──────────────────────────────────────────────────────────────────

/// A condition no row meets.
const NO_ROW: &str = "(1 = 0)";

/// Parsed representation of a single PostgREST filter.
#[derive(Debug)]
struct ParsedFilter {
    /// The SQL fragment that belongs in the WHERE clause.
    sql_fragment: String,
    /// Bound parameter values (may be empty for `IS NULL` / `IS NOT NULL`).
    params: Vec<Value>,
}

/// Read text as a value of `data_type`, by the rules of an SQL literal that is
/// compared with a column of that type.
fn typed_value(text: &str, data_type: &DataType) -> Result<Value> {
    let literal = match data_type {
        DataType::Text | DataType::Varchar(_) => return Ok(Value::String(text.to_string())),
        // Blanks at the end of a CHAR(n) do not count: the cast pads to n.
        DataType::Char(_) => text.trim_end_matches(' ').to_string(),
        // `2026-01-02T12:00:00` without a zone: the cast wants a space there.
        DataType::Timestamp | DataType::Timestamptz if text.trim().get(10..11) == Some("T") => {
            text.trim().replacen('T', " ", 1)
        }
        _ => text.to_string(),
    };
    Evaluator::new(Arc::new(Schema::new(Vec::new())))
        .cast_value(Value::String(literal), data_type)
        .map_err(|_| {
            Error::sql_state(
                "22P02",
                format!(
                    "invalid input syntax for type {}: \"{text}\"",
                    pg_type_name_of_datatype(data_type)
                ),
            )
        })
}

/// Read the list of an `in` filter: `(a,b,"c, d")`. An element in double quotes
/// may hold commas and parentheses, with a backslash before a quote or a
/// backslash; any other element is taken as it stands, spaces included. `()` is
/// the empty list.
fn parse_list(text: &str) -> Result<Vec<String>> {
    let malformed = || Error::sql_parse(format!("Invalid IN value: '{text}'. Expected format: (val1,val2,...)"));
    let mut rest = text
        .strip_prefix('(')
        .and_then(|list| list.strip_suffix(')'))
        .ok_or_else(malformed)?;
    let mut items = Vec::new();
    if rest.is_empty() {
        return Ok(items);
    }
    loop {
        let (item, tail) = quoted_item(rest).unwrap_or_else(|| {
            let end = rest.find([',', ')']).unwrap_or(rest.len());
            let (item, tail) = rest.split_at(end);
            (item.to_string(), tail)
        });
        items.push(item);
        match tail.strip_prefix(',') {
            Some(next) => rest = next,
            None if tail.is_empty() => return Ok(items),
            None => return Err(malformed()),
        }
    }
}

/// The element in double quotes a list starts with, and what follows it. `None`
/// when the list does not start with one: a lone quote is part of its element.
fn quoted_item(list: &str) -> Option<(String, &str)> {
    let body = list.strip_prefix('"')?;
    let mut item = String::new();
    let mut chars = body.char_indices();
    while let Some((at, c)) = chars.next() {
        match c {
            '\\' => item.push(chars.next()?.1),
            '"' => {
                let tail = body.get(at.saturating_add(1)..)?;
                return (tail.is_empty() || tail.starts_with(',')).then_some((item, tail));
            }
            _ => item.push(c),
        }
    }
    None
}

/// Parse a single PostgREST filter expression.
///
/// `column` is the column the query-string key names.
/// `expr` is the query-string value (e.g. `"gt.18"`).
/// `param_offset` is the next available `$N` index (1-based).
///
/// Returns a `ParsedFilter` with the SQL fragment and bound params.
fn parse_filter(column: &Column, expr: &str, param_offset: usize) -> Result<ParsedFilter> {
    let col = quote_ident(&column.name);

    // Detect negation prefix `not.`
    let (neg, rest) = match expr.strip_prefix("not.") {
        Some(rest) => ("NOT ", rest),
        None => ("", expr),
    };

    // Split on first '.' to get operator and value
    let (operator, text) = rest.split_once('.').ok_or_else(|| {
        Error::sql_parse(format!(
            "Invalid filter expression: '{expr}'. Expected format: operator.value"
        ))
    })?;

    let compare = |sql_operator: &str| {
        Ok(ParsedFilter {
            sql_fragment: format!("{neg}{col} {sql_operator} ${param_offset}"),
            params: vec![typed_value(text, &column.data_type)?],
        })
    };
    let matches_pattern = |keyword: &str, operator: &str| {
        if !matches!(
            column.data_type,
            DataType::Text | DataType::Varchar(_) | DataType::Char(_)
        ) {
            return Err(Error::sql_state(
                "42883",
                format!(
                    "operator does not exist: {} {operator} unknown",
                    pg_type_name_of_datatype(&column.data_type)
                ),
            ));
        }
        Ok(ParsedFilter {
            sql_fragment: format!("{neg}{col} {keyword} ${param_offset}"),
            // PostgREST uses `*` as a wildcard which maps to SQL `%`
            params: vec![Value::String(text.replace('*', "%"))],
        })
    };

    match operator {
        "eq" => compare("="),
        "neq" => compare("!="),
        "gt" => compare(">"),
        "gte" => compare(">="),
        "lt" => compare("<"),
        "lte" => compare("<="),
        "like" => matches_pattern("LIKE", "~~"),
        "ilike" => matches_pattern("ILIKE", "~~*"),
        "is" => {
            // IS NULL / IS NOT NULL / IS TRUE / IS FALSE — no bound parameter
            let keyword = text.to_ascii_uppercase();
            match keyword.as_str() {
                "TRUE" | "FALSE" if column.data_type != DataType::Boolean => {
                    return Err(Error::sql_state(
                        "42804",
                        format!(
                            "argument of IS {keyword} must be type boolean, not type {}",
                            pg_type_name_of_datatype(&column.data_type)
                        ),
                    ))
                }
                "NULL" | "TRUE" | "FALSE" => {}
                _ => {
                    return Err(Error::sql_parse(format!(
                        "Invalid IS value: '{text}'. Expected null, true, or false"
                    )))
                }
            }
            Ok(ParsedFilter {
                sql_fragment: format!("{neg}{col} IS {keyword}"),
                params: Vec::new(),
            })
        }
        "in" => {
            let params = parse_list(text)?
                .iter()
                .map(|item| typed_value(item, &column.data_type))
                .collect::<Result<Vec<_>>>()?;
            if params.is_empty() {
                return Ok(ParsedFilter {
                    sql_fragment: format!("{neg}{NO_ROW}"),
                    params,
                });
            }
            let placeholders = (param_offset..).take(params.len()).map(|n| format!("${n}"));
            let sql_fragment = if in_compares_like_equals(&column.data_type) {
                format!("{neg}{col} IN ({})", placeholders.collect::<Vec<_>>().join(", "))
            } else {
                let equals = placeholders.map(|placeholder| format!("{col} = {placeholder}"));
                format!("{neg}({})", equals.collect::<Vec<_>>().join(" OR "))
            };
            Ok(ParsedFilter { sql_fragment, params })
        }
        other => Err(Error::sql_parse(format!("Unsupported filter operator: '{other}'"))),
    }
}

/// Whether `IN` finds the values `=` finds. For the other types it compares the
/// stored text (NUMERIC `5.5` is not in `(5.50)`) or finds nothing (BYTEA).
fn in_compares_like_equals(data_type: &DataType) -> bool {
    matches!(
        data_type,
        DataType::Boolean
            | DataType::Int2
            | DataType::Int4
            | DataType::Int8
            | DataType::Float4
            | DataType::Float8
            | DataType::Text
            | DataType::Varchar(_)
            | DataType::Char(_)
            | DataType::Date
            | DataType::Time
            | DataType::Timestamp
            | DataType::Timestamptz
            | DataType::Uuid
    )
}

// ── RestExecutor ─────────────────────────────────────────────────────────────

impl RestExecutor {
    /// Create a new executor backed by the given database.
    pub fn new(db: Arc<EmbeddedDatabase>) -> Self {
        Self { db }
    }

    /// Run one statement of this request on MAIN, through a request-scoped
    /// backend — sprinter 6bc4a4040eb7 (B1). These routes are not under
    /// `/v1/branches/:name/…`, so they run on main; without an explicit scope
    /// they would run on the handle's own session, which an in-process caller's
    /// `switch_branch` can move.
    fn on_main<R>(&self, f: impl FnOnce(&EmbeddedDatabase) -> Result<R>) -> Result<R> {
        self.db.with_request_branch_scope("main", || f(self.db.as_ref()))
    }

    // ── SELECT ───────────────────────────────────────────────────────────

    /// Execute a SELECT query with PostgREST-style parameters.
    ///
    /// Returns `(rows, column_names)`.
    pub fn select(
        &self,
        table: &str,
        select_cols: &str,
        filters: &[(String, String)],
        order: Option<&str>,
        limit: Option<usize>,
        offset: Option<usize>,
    ) -> Result<(Vec<Tuple>, Vec<String>)> {
        self.select_with_rls_as_of(table, select_cols, filters, order, limit, offset, RowScope::All, None)
    }

    /// Execute a SELECT query with optional `AS OF` time-travel clause.
    pub fn select_as_of(
        &self,
        table: &str,
        select_cols: &str,
        filters: &[(String, String)],
        order: Option<&str>,
        limit: Option<usize>,
        offset: Option<usize>,
        as_of_clause: Option<&str>,
    ) -> Result<(Vec<Tuple>, Vec<String>)> {
        self.select_with_rls_as_of(
            table,
            select_cols,
            filters,
            order,
            limit,
            offset,
            RowScope::All,
            as_of_clause,
        )
    }

    /// Execute a SELECT query with implicit Row-Level Security filtering.
    ///
    /// When `scope` is not [`RowScope::All`] and the table has a column named
    /// `owner_id` or `user_id`, a `WHERE owner_id = $N` / `WHERE user_id = $N`
    /// predicate is added so that the caller can only see rows they own.
    ///
    /// This implements the common `auth.uid() = owner_id` RLS pattern used
    /// by Supabase for row-level security.
    #[allow(clippy::too_many_arguments)]
    pub fn select_with_rls(
        &self,
        table: &str,
        select_cols: &str,
        filters: &[(String, String)],
        order: Option<&str>,
        limit: Option<usize>,
        offset: Option<usize>,
        scope: RowScope<'_>,
    ) -> Result<(Vec<Tuple>, Vec<String>)> {
        self.select_with_rls_as_of(table, select_cols, filters, order, limit, offset, scope, None)
    }

    /// Execute a SELECT query with implicit Row-Level Security filtering and optional `AS OF`.
    #[allow(clippy::too_many_arguments)]
    pub fn select_with_rls_as_of(
        &self,
        table: &str,
        select_cols: &str,
        filters: &[(String, String)],
        order: Option<&str>,
        limit: Option<usize>,
        offset: Option<usize>,
        scope: RowScope<'_>,
        as_of_clause: Option<&str>,
    ) -> Result<(Vec<Tuple>, Vec<String>)> {
        self.on_main(|db| {
            let relation = Relation::find(db, table)?;
            let selected = relation.selected(select_cols)?;
            let list = selected.as_ref().map_or_else(
                || "*".to_string(),
                |columns| {
                    let names: Vec<_> = columns.iter().map(|column| quote_ident(&column.name)).collect();
                    names.join(", ")
                },
            );
            let mut params: Vec<Value> = Vec::new();
            let condition = relation.where_clause(filters, scope, &mut params)?;
            let mut sql = match as_of_clause {
                Some(clause) => format!("SELECT {list} FROM {} {clause}{condition}", relation.sql_name),
                None => format!("SELECT {list} FROM {}{condition}", relation.sql_name),
            };

            // ORDER BY
            if let Some(order) = order {
                let terms = relation.order_by(order)?;
                if !terms.is_empty() {
                    sql.push_str(" ORDER BY ");
                    sql.push_str(&terms);
                }
            }

            // LIMIT
            if let Some(lim) = limit {
                sql.push_str(&format!(" LIMIT {lim}"));
            }

            // OFFSET
            if let Some(off) = offset {
                sql.push_str(&format!(" OFFSET {off}"));
            }

            if params.is_empty() {
                return db.query_with_columns(&sql);
            }
            if relation.is_view {
                return db.query_params_with_columns(&sql, &params);
            }
            // `query_params` has the point lookups and the plan cache; the names
            // of a table's columns are known without asking.
            let columns = selected.unwrap_or_else(|| relation.schema.columns.iter().collect());
            let names = columns.into_iter().map(|column| column.name.clone()).collect();
            Ok((db.query_params(&sql, &params)?, names))
        })
    }

    // ── INSERT ───────────────────────────────────────────────────────────

    /// Insert one or more rows (provided as JSON objects) into `table`.
    ///
    /// Returns `(affected_rows, inserted_tuples, column_names)`; the tuples are
    /// not read back, so that list is empty.
    pub fn insert(&self, table: &str, rows: &[serde_json::Value]) -> Result<(u64, Vec<Tuple>, Vec<String>)> {
        self.insert_with_rls(table, rows, RowScope::All)
    }

    /// Insert rows that belong to the caller: the owner column of a row that
    /// leaves it out is filled in, and a row of another owner is refused before
    /// any row is written.
    pub fn insert_with_rls(
        &self,
        table: &str,
        rows: &[serde_json::Value],
        scope: RowScope<'_>,
    ) -> Result<(u64, Vec<Tuple>, Vec<String>)> {
        if rows.is_empty() {
            return Err(Error::sql_parse("No rows to insert"));
        }

        self.on_main(|db| {
            let relation = Relation::find(db, table)?;
            let mut owned = Vec::with_capacity(rows.len());
            for row in rows {
                let obj = row
                    .as_object()
                    .ok_or_else(|| Error::sql_parse("Each row must be a JSON object"))?;

                if obj.is_empty() {
                    return Err(Error::sql_parse("Row object must have at least one column"));
                }
                owned.push((obj, relation.check_owner(obj, scope, true)?));
            }

            // Rows that a policy checks are written by one statement: a refused
            // row leaves none of the others behind.
            let checked = crate::privileges::request::token_user().is_some()
                && db.tenant_manager.should_apply_rls(&relation.key, "INSERT");
            let mut total_affected: u64 = 0;
            for rows in owned.chunks(if checked { owned.len() } else { 1 }) {
                let mut columns: Vec<&str> = Vec::new();
                let mut values: Vec<Vec<(&str, Value)>> = Vec::with_capacity(rows.len());
                for (obj, owner) in rows {
                    let mut row = Vec::with_capacity(obj.len().saturating_add(1));
                    for (name, val) in *obj {
                        row.push((relation.target_column(name)?.name.as_str(), json_value_to_db_value(val)));
                    }
                    if let Some((column, value)) = owner {
                        row.push((column.name.as_str(), value.clone()));
                    }
                    for (name, _) in &row {
                        if rows.len() == 1 || !columns.contains(name) {
                            columns.push(*name);
                        }
                    }
                    values.push(row);
                }
                let mut params: Vec<Value> = Vec::new();
                let mut tuples = Vec::with_capacity(values.len());
                for row in &mut values {
                    let mut terms = Vec::with_capacity(columns.len());
                    for column in &columns {
                        match row.iter().position(|(name, _)| name == column) {
                            Some(at) => {
                                params.push(row.remove(at).1);
                                terms.push(format!("${}", params.len()));
                            }
                            None => terms.push("DEFAULT".to_string()),
                        }
                    }
                    if let Some((name, _)) = row.first() {
                        return Err(Error::sql_state(
                            "42701",
                            format!("column \"{name}\" specified more than once"),
                        ));
                    }
                    tuples.push(format!("({})", terms.join(", ")));
                }
                let names: Vec<_> = columns.iter().map(|name| quote_ident(name)).collect();
                let sql = format!(
                    "INSERT INTO {} ({}) VALUES {}",
                    relation.sql_name,
                    names.join(", "),
                    tuples.join(", "),
                );

                total_affected = total_affected.saturating_add(db.execute_params(&sql, &params)?);
            }
            let names = relation.schema.columns.iter().map(|column| column.name.clone());
            Ok((total_affected, Vec::new(), names.collect()))
        })
    }

    // ── UPDATE ───────────────────────────────────────────────────────────

    /// Update rows matching `filters` with the values from `set_values`.
    ///
    /// Returns the number of rows affected.
    ///
    /// # Errors
    ///
    /// Without a filter the update is refused (SQLSTATE 21000).
    pub fn update(&self, table: &str, set_values: &serde_json::Value, filters: &[(String, String)]) -> Result<u64> {
        self.update_with_rls(table, set_values, filters, RowScope::All)
    }

    /// Update rows with an implicit RLS ownership filter.
    pub fn update_with_rls(
        &self,
        table: &str,
        set_values: &serde_json::Value,
        filters: &[(String, String)],
        scope: RowScope<'_>,
    ) -> Result<u64> {
        let obj = set_values
            .as_object()
            .ok_or_else(|| Error::sql_parse("Update body must be a JSON object"))?;

        if obj.is_empty() {
            return Err(Error::sql_parse("Update body must have at least one column"));
        }

        self.on_main(|db| {
            let relation = Relation::find(db, table)?;
            let mut assignments = Vec::with_capacity(obj.len());
            let mut params: Vec<Value> = Vec::with_capacity(obj.len().saturating_add(filters.len()));
            for (name, val) in obj {
                params.push(json_value_to_db_value(val));
                let column = relation.target_column(name)?;
                assignments.push(format!("{} = ${}", quote_ident(&column.name), params.len()));
            }
            require_filter("UPDATE", filters)?;
            relation.check_owner(obj, scope, false)?;
            let condition = relation.where_clause(filters, scope, &mut params)?;
            let sql = format!("UPDATE {} SET {}{condition}", relation.sql_name, assignments.join(", "));
            db.execute_params(&sql, &params)
        })
    }

    // ── DELETE ───────────────────────────────────────────────────────────

    /// Delete rows matching `filters`.
    ///
    /// Returns the number of rows affected.
    ///
    /// # Errors
    ///
    /// Without a filter the delete is refused (SQLSTATE 21000).
    pub fn delete(&self, table: &str, filters: &[(String, String)]) -> Result<u64> {
        self.delete_with_rls(table, filters, RowScope::All)
    }

    /// Delete rows with an implicit RLS ownership filter.
    pub fn delete_with_rls(&self, table: &str, filters: &[(String, String)], scope: RowScope<'_>) -> Result<u64> {
        self.on_main(|db| {
            let relation = Relation::find(db, table)?;
            require_filter("DELETE", filters)?;
            let mut params: Vec<Value> = Vec::new();
            let condition = relation.where_clause(filters, scope, &mut params)?;
            let sql = format!("DELETE FROM {}{condition}", relation.sql_name);
            if params.is_empty() {
                db.execute(&sql)
            } else {
                db.execute_params(&sql, &params)
            }
        })
    }
}

/// Refuse a change that names no rows, with the error Supabase answers. The
/// owner a request is limited to is not a filter the caller gave.
fn require_filter(command: &str, filters: &[(String, String)]) -> Result<()> {
    if filters.is_empty() {
        return Err(Error::sql_state("21000", format!("{command} requires a WHERE clause")));
    }
    Ok(())
}

/// Convert a `serde_json::Value` to our internal `Value` type.
fn json_value_to_db_value(v: &serde_json::Value) -> Value {
    match v {
        serde_json::Value::Null => Value::Null,
        serde_json::Value::Bool(b) => Value::Boolean(*b),
        serde_json::Value::Number(n) => {
            if let Some(i) = n.as_i64() {
                if let Ok(i32_val) = i32::try_from(i) {
                    Value::Int4(i32_val)
                } else {
                    Value::Int8(i)
                }
            } else if let Some(f) = n.as_f64() {
                Value::Float8(f)
            } else {
                Value::String(n.to_string())
            }
        }
        serde_json::Value::String(s) => Value::String(s.clone()),
        // Arrays and objects are stored as JSON text
        other => Value::String(other.to_string()),
    }
}

// ── Tests ────────────────────────────────────────────────────────────────────

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::assert_is_empty,
    clippy::indexing_slicing
)]
mod tests {
    use super::*;

    // ── Filter parsing ───────────────────────────────────────────────────

    fn filter(name: &str, data_type: DataType, expr: &str, param_offset: usize) -> Result<ParsedFilter> {
        parse_filter(&Column::new(name, data_type), expr, param_offset)
    }

    fn text(value: &str) -> Value {
        Value::String(value.to_string())
    }

    #[test]
    fn test_parse_filter_eq() {
        let pf = filter("id", DataType::Int4, "eq.123", 1).unwrap();
        assert_eq!(pf.sql_fragment, r#""id" = $1"#);
        assert_eq!(pf.params, vec![Value::Int4(123)]);
    }

    #[test]
    fn test_parse_filter_neq() {
        let pf = filter("state", DataType::Text, "neq.deleted", 3).unwrap();
        assert_eq!(pf.sql_fragment, r#""state" != $3"#);
        assert_eq!(pf.params, vec![text("deleted")]);
    }

    #[test]
    fn test_parse_filter_comparisons() {
        for (expr, fragment) in [
            ("gt.18", r#""age" > $1"#),
            ("gte.18", r#""age" >= $1"#),
            ("lt.18", r#""age" < $1"#),
            ("lte.18", r#""age" <= $1"#),
        ] {
            let pf = filter("age", DataType::Int8, expr, 1).unwrap();
            assert_eq!(pf.sql_fragment, fragment);
            assert_eq!(pf.params, vec![Value::Int8(18)]);
        }
    }

    #[test]
    fn test_parse_filter_like() {
        let pf = filter("label", DataType::Text, "like.*test*", 1).unwrap();
        assert_eq!(pf.sql_fragment, r#""label" LIKE $1"#);
        assert_eq!(pf.params, vec![text("%test%")]);
    }

    #[test]
    fn test_parse_filter_ilike() {
        let pf = filter("email", DataType::Varchar(Some(80)), "ilike.*@example*", 1).unwrap();
        assert_eq!(pf.sql_fragment, r#""email" ILIKE $1"#);
        assert_eq!(pf.params, vec![text("%@example%")]);
    }

    #[test]
    fn test_parse_filter_like_needs_text() {
        let err = filter("id", DataType::Int4, "like.1*", 1).unwrap_err();
        assert_eq!(err.raised_sqlstate(), Some("42883"));
        assert_eq!(err.to_string(), "operator does not exist: integer ~~ unknown");
    }

    #[test]
    fn test_parse_filter_is() {
        for (expr, fragment) in [
            ("is.null", r#""active" IS NULL"#),
            ("is.true", r#""active" IS TRUE"#),
            ("is.false", r#""active" IS FALSE"#),
            ("not.is.null", r#"NOT "active" IS NULL"#),
        ] {
            let pf = filter("active", DataType::Boolean, expr, 1).unwrap();
            assert_eq!(pf.sql_fragment, fragment);
            assert!(pf.params.is_empty());
        }
        assert!(filter("age", DataType::Int4, "is.null", 1).is_ok());
        let err = filter("age", DataType::Int4, "not.is.true", 1).unwrap_err();
        assert_eq!(err.raised_sqlstate(), Some("42804"));
    }

    #[test]
    fn test_parse_filter_in() {
        let pf = filter("label", DataType::Text, "in.(active,pending,review)", 1).unwrap();
        assert_eq!(pf.sql_fragment, r#""label" IN ($1, $2, $3)"#);
        assert_eq!(pf.params, vec![text("active"), text("pending"), text("review")]);

        // `=` compares the value of a NUMERIC, `IN` its text.
        let pf = filter("price", DataType::Numeric, "not.in.(5.5,6)", 2).unwrap();
        assert_eq!(pf.sql_fragment, r#"NOT ("price" = $2 OR "price" = $3)"#);
        assert_eq!(pf.params.len(), 2);
    }

    #[test]
    fn test_parse_filter_negated() {
        let pf = filter("label", DataType::Text, "not.eq.admin", 1).unwrap();
        assert_eq!(pf.sql_fragment, r#"NOT "label" = $1"#);

        let pf = filter("id", DataType::Int4, "not.in.(1,2,3)", 1).unwrap();
        assert_eq!(pf.sql_fragment, r#"NOT "id" IN ($1, $2, $3)"#);
        assert_eq!(pf.params.len(), 3);
    }

    #[test]
    fn test_parse_filter_empty_list() {
        for data_type in [DataType::Int4, DataType::Numeric, DataType::Text] {
            let pf = filter("id", data_type, "in.()", 1).unwrap();
            assert_eq!(pf.sql_fragment, "(1 = 0)");
            assert!(pf.params.is_empty());
        }
    }

    #[test]
    fn test_parse_list() {
        let list = |items: &[&str]| items.iter().map(ToString::to_string).collect::<Vec<_>>();
        for (written, items) in [
            ("()", list(&[])),
            ("(a)", list(&["a"])),
            ("(a, b,)", list(&["a", " b", ""])),
            (r#"("a,b","c)d")"#, list(&["a,b", "c)d"])),
            (r#"("say \"hi\"","back\\slash")"#, list(&[r#"say "hi""#, r"back\slash"])),
            // Not an element in quotes, so the quotes belong to the text.
            (r#"("a"b,c")"#, list(&[r#""a"b"#, r#"c""#])),
        ] {
            assert_eq!(parse_list(written).unwrap(), items, "{written}");
        }
        for malformed in ["", "a,b", "(a,b", "a)", "(a)b)", r#"("a")b)"#] {
            assert!(parse_list(malformed).is_err(), "{malformed}");
        }
    }

    #[test]
    fn test_parse_filter_invalid_operator() {
        assert!(filter("x", DataType::Text, "foo.bar", 1).is_err());
        assert!(filter("x", DataType::Text, "nodot", 1).is_err());
    }

    #[test]
    fn test_typed_value() {
        for (written, data_type, value) in [
            ("0123", DataType::Text, text("0123")),
            ("true", DataType::Varchar(None), text("true")),
            ("ab", DataType::Char(5), text("ab   ")),
            ("ab       ", DataType::Char(5), text("ab   ")),
            ("0123", DataType::Int4, Value::Int4(123)),
            (" 7 ", DataType::Int2, Value::Int2(7)),
            ("t", DataType::Boolean, Value::Boolean(true)),
            ("1e3", DataType::Float8, Value::Float8(1000.0)),
        ] {
            assert_eq!(
                typed_value(written, &data_type).unwrap(),
                value,
                "{written} as {data_type}"
            );
        }
        for (written, data_type, message) in [
            ("1e3", DataType::Int4, "invalid input syntax for type integer: \"1e3\""),
            ("", DataType::Int8, "invalid input syntax for type bigint: \"\""),
            ("null", DataType::Date, "invalid input syntax for type date: \"null\""),
            ("x", DataType::Uuid, "invalid input syntax for type uuid: \"x\""),
            (
                "01:30:1e1",
                DataType::Interval,
                "invalid input syntax for type interval: \"01:30:1e1\"",
            ),
        ] {
            let err = typed_value(written, &data_type).unwrap_err();
            assert_eq!(err.raised_sqlstate(), Some("22P02"));
            assert_eq!(err.to_string(), message);
        }
    }

    /// The spellings of an instant that the clients of an HTTP API send.
    #[test]
    fn test_typed_value_reads_iso_timestamps() {
        let noon = typed_value("2026-01-02 12:00:00", &DataType::Timestamp).unwrap();
        for written in [
            "2026-01-02T12:00:00",
            "2026-01-02T12:00:00Z",
            "2026-01-02T12:00:00.000Z",
            "2026-01-02T12:00:00+00:00",
            "2026-01-02 12:00:00+00",
            "2026-01-02 12:00",
        ] {
            for data_type in [DataType::Timestamp, DataType::Timestamptz] {
                assert_eq!(
                    typed_value(written, &data_type).unwrap(),
                    noon,
                    "{written} as {data_type}"
                );
            }
        }
        assert!(typed_value("2026-01-02", &DataType::Timestamptz).is_ok());
        assert!(typed_value("2026-01-02T12:00:00Z", &DataType::Date).is_ok());
    }

    // ── Query parameters ─────────────────────────────────────────────────

    fn table_query(params: &[(&str, &str)]) -> Result<TableQuery> {
        TableQuery::parse(params.iter().map(|(k, v)| (k.to_string(), v.to_string())).collect())
    }

    #[test]
    fn test_table_query_sorts_the_parameters() {
        let query = table_query(&[
            ("id", "gte.1"),
            ("select", "id"),
            ("order", "id.asc"),
            ("id", "lt.5"),
            ("limit", ""),
            ("limit", "3"),
            ("select", "label"),
            ("offset", "1"),
            ("order", "eq.desc"),
            ("apikey", "eyJhbGciOi.JIUzI1NiJ9.x"),
        ])
        .unwrap();
        assert_eq!(query.select.as_deref(), Some("id"));
        assert_eq!(query.order.as_deref(), Some("eq.desc"));
        assert_eq!((query.limit, query.offset), (Some(3), Some(1)));
        assert_eq!(
            query.filters,
            vec![
                ("id".to_string(), "gte.1".to_string()),
                ("id".to_string(), "lt.5".to_string())
            ]
        );
    }

    #[test]
    fn test_table_query_refuses_filters_on_reserved_names() {
        for (name, value) in [
            ("select", "eq.3"),
            ("order", "not.in.(1,2)"),
            ("limit", "gt.3"),
            ("limit", "ten"),
            ("offset", "-1"),
            ("apikey", "eq(any).{a,b}"),
            ("columns", "a,b"),
            ("on_conflict", "id"),
            ("or", "(a.eq.1,b.eq.2)"),
            ("not.and", "(a.eq.1,b.eq.2)"),
        ] {
            assert!(table_query(&[(name, value)]).is_err(), "{name}={value}");
        }
        for name in ["order", "limit", "offset"] {
            let params = vec![
                ("id".to_string(), "eq.1".to_string()),
                (name.to_string(), String::new()),
            ];
            assert!(TableQuery::parse_for_write(params).is_err(), "{name}");
        }
    }

    // ── Names, order and select ──────────────────────────────────────────

    fn relation() -> Relation {
        let columns = [
            ("id", DataType::Int4),
            ("name", DataType::Text),
            ("created_at", DataType::Timestamp),
            ("order", DataType::Int4),
            ("userId", DataType::Int4),
        ];
        Relation {
            sql_name: "items".to_string(),
            name: "items".to_string(),
            key: "items".to_string(),
            schema: Schema::new(columns.map(|(name, data_type)| Column::new(name, data_type)).to_vec()),
            is_view: false,
        }
    }

    #[test]
    fn test_order_by() {
        for (order, clause) in [
            ("created_at", r#""created_at" ASC"#),
            ("created_at.desc", r#""created_at" DESC"#),
            ("created_at.asc, ID.desc", r#""created_at" ASC, "id" DESC"#),
            ("order.desc", r#""order" DESC"#),
            ("userId", r#""userId" ASC"#),
            (" ,", ""),
        ] {
            assert_eq!(relation().order_by(order).unwrap(), clause);
        }
        assert!(relation().order_by("id.sideways").is_err());
        let err = relation().order_by("nope.desc").unwrap_err();
        assert_eq!(err.raised_sqlstate(), Some("42703"));
        assert_eq!(err.to_string(), "column items.nope does not exist");
    }

    #[test]
    fn test_selected_columns() {
        let relation = relation();
        assert!(relation.selected(" * ").unwrap().is_none());
        let columns = relation.selected("ID, userId").unwrap().unwrap();
        let names: Vec<_> = columns.iter().map(|column| column.name.as_str()).collect();
        assert_eq!(names, ["id", "userId"]);
        assert!(relation.selected("id, 1nvalid").is_err());
        assert!(relation.selected("id,nope").is_err());
        assert!(relation.selected("").is_err());
    }

    // ── Identifier validation ────────────────────────────────────────────

    #[test]
    fn test_validate_identifier_ok() {
        assert!(validate_identifier("users").is_ok());
        assert!(validate_identifier("_private").is_ok());
        assert!(validate_identifier("col_123").is_ok());
    }

    #[test]
    fn test_validate_identifier_bad() {
        assert!(validate_identifier("").is_err());
        assert!(validate_identifier("123abc").is_err());
        assert!(validate_identifier("my-col").is_err());
        assert!(validate_identifier("table; DROP").is_err());
    }

    // ── JSON to DB value conversion ─────────────────────────────────────

    #[test]
    fn test_json_to_value_null() {
        assert_eq!(json_value_to_db_value(&serde_json::Value::Null), Value::Null);
    }

    #[test]
    fn test_json_to_value_bool() {
        let v = json_value_to_db_value(&serde_json::json!(true));
        assert_eq!(v, Value::Boolean(true));
    }

    #[test]
    fn test_json_to_value_int() {
        let v = json_value_to_db_value(&serde_json::json!(42));
        assert_eq!(v, Value::Int4(42));
    }

    #[test]
    fn test_json_to_value_big_int() {
        let big: i64 = 5_000_000_000;
        let v = json_value_to_db_value(&serde_json::json!(big));
        assert_eq!(v, Value::Int8(big));
    }

    #[test]
    fn test_json_to_value_float() {
        let v = json_value_to_db_value(&serde_json::json!(3.25));
        assert_eq!(v, Value::Float8(3.25));
    }

    #[test]
    fn test_json_to_value_string() {
        let v = json_value_to_db_value(&serde_json::json!("hello"));
        assert_eq!(v, Value::String("hello".to_string()));
    }

    // ── Integration: RestExecutor with in-memory DB ─────────────────────

    #[test]
    fn test_executor_select_empty_table() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE items (id INT, name TEXT)").unwrap();

        let exec = RestExecutor::new(db);
        let (rows, cols) = exec.select("items", "*", &[], None, None, None).unwrap();
        assert!(rows.is_empty());
        assert_eq!(cols.len(), 2);
    }

    #[test]
    fn test_executor_insert_and_select() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE users (id INT, name TEXT)").unwrap();

        let exec = RestExecutor::new(db);
        let rows = vec![serde_json::json!({"id": 1, "name": "Alice"})];
        let (affected, _, _) = exec.insert("users", &rows).unwrap();
        assert_eq!(affected, 1);

        let (result, cols) = exec.select("users", "*", &[], None, None, None).unwrap();
        assert_eq!(result.len(), 1);
        assert!(!cols.is_empty());
    }

    #[test]
    fn test_executor_select_with_eq_filter() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE t (id INT, val TEXT)").unwrap();
        db.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
        db.execute("INSERT INTO t VALUES (2, 'b')").unwrap();

        let exec = RestExecutor::new(db);
        let filters = vec![("val".to_string(), "eq.a".to_string())];
        let (rows, _) = exec.select("t", "*", &filters, None, None, None).unwrap();
        assert_eq!(rows.len(), 1);
    }

    #[test]
    fn test_executor_update() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE t (id INT, val TEXT)").unwrap();
        db.execute("INSERT INTO t VALUES (1, 'old')").unwrap();

        let exec = RestExecutor::new(db.clone());
        let set = serde_json::json!({"val": "new"});
        let filters = vec![("id".to_string(), "eq.1".to_string())];
        let affected = exec.update("t", &set, &filters).unwrap();
        assert_eq!(affected, 1);

        // Verify
        let tuples = db.query("SELECT val FROM t WHERE id = 1", &[]).unwrap();
        assert_eq!(tuples.len(), 1);
        assert_eq!(tuples[0].values[0], Value::String("new".to_string()));
    }

    #[test]
    fn test_executor_delete() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE t (id INT, val TEXT)").unwrap();
        db.execute("INSERT INTO t VALUES (1, 'a')").unwrap();
        db.execute("INSERT INTO t VALUES (2, 'b')").unwrap();

        let exec = RestExecutor::new(db.clone());
        let filters = vec![("id".to_string(), "eq.1".to_string())];
        let affected = exec.delete("t", &filters).unwrap();
        assert_eq!(affected, 1);

        let tuples = db.query("SELECT * FROM t", &[]).unwrap();
        assert_eq!(tuples.len(), 1);
    }

    #[test]
    fn test_executor_select_with_order_limit_offset() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE nums (id INT, val INT)").unwrap();
        db.execute("INSERT INTO nums VALUES (1, 10)").unwrap();
        db.execute("INSERT INTO nums VALUES (2, 20)").unwrap();
        db.execute("INSERT INTO nums VALUES (3, 30)").unwrap();

        let exec = RestExecutor::new(db);
        let (rows, _) = exec
            .select("nums", "*", &[], Some("id.desc"), Some(2), Some(0))
            .unwrap();
        assert_eq!(rows.len(), 2);
    }

    #[test]
    fn test_executor_insert_no_rows() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE t (id INT)").unwrap();

        let exec = RestExecutor::new(db);
        let result = exec.insert("t", &[]);
        assert!(result.is_err());
    }

    #[test]
    fn test_executor_invalid_table_name() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        let exec = RestExecutor::new(db);
        let result = exec.select("bad;table", "*", &[], None, None, None);
        assert!(result.is_err());
    }

    #[test]
    fn test_executor_refuses_qualified_private_view_as_42p01() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        db.execute("CREATE TABLE _auth_users (id INT, email TEXT)").unwrap();
        db.execute("CREATE SCHEMA app").unwrap();
        db.execute("CREATE VIEW app.secret_v AS SELECT * FROM _auth_users")
            .unwrap();
        let exec = RestExecutor::new(db);
        let err = exec.select("app.secret_v", "*", &[], None, None, None).unwrap_err();
        assert_eq!(err.raised_sqlstate(), Some("42P01"), "{err}");
    }
}
