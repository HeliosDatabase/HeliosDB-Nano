//! Client-side Pipe SQL (`|>`, `FROM` comes first) parser and standard-SQL desugarer.
//!
//! Keeps the database engine and wire protocols 100% standard SQL while giving
//! interactive CLI/REPL and script sessions immediate `FROM`-first ergonomics:
//!
//! ```text
//! FROM orders AS o
//! |> JOIN customers AS c ON o.customer_id = c.id
//! |> WHERE o.status = 'paid'
//! |> EXTEND o.price * o.qty AS line_total
//! |> WHERE line_total > 100
//! |> AGGREGATE COUNT(*) AS orders, SUM(line_total) AS revenue GROUP BY c.tier
//! |> ORDER BY revenue DESC
//! |> LIMIT 10;
//! ```
//!
//! Flat pipelines (`FROM t |> WHERE ... |> SELECT ... |> ORDER BY ... |> LIMIT ...`)
//! compile to a single flat `SELECT` so primary-key point lookups, ART index
//! scans, ordered top-k, and partition pruning engage directly. Stages that
//! consume aliases introduced by an earlier projection (`EXTEND` followed by
//! `WHERE`, or post-`AGGREGATE` filtering) automatically nest as a derived
//! table `SELECT ... FROM (...) AS _pipe_<n>`.

use std::borrow::Cow;

use crate::protocol::postgres::handler::pg_skip_leading_comments;

/// Column-resolver callback used by `SET`, `DROP`, and `RENAME` pipe stages
/// when the upstream projection is still `*` over a base relation.
pub type ColumnLookup<'a> = &'a dyn Fn(&str) -> Option<Vec<String>>;

/// Desugar `sql` when `pipe_mode` is active and `sql` is a Pipe SQL query
/// (starts with `FROM` after leading comments, or contains a top-level `|>`).
/// Standard SQL statements (`SELECT`, `INSERT`, `CREATE`, `BEGIN`, …) without
/// top-level `|>` return `Cow::Borrowed(sql)` untouched.
pub fn desugar_if_pipe<'a>(
    sql: &'a str,
    pipe_mode: bool,
    col_lookup: Option<ColumnLookup<'_>>,
) -> Result<Cow<'a, str>, String> {
    if !pipe_mode {
        return Ok(Cow::Borrowed(sql));
    }
    if !looks_like_pipe_query(sql) {
        return Ok(Cow::Borrowed(sql));
    }
    desugar_pipe_query(sql, col_lookup).map(Cow::Owned)
}

/// True when `sql` starts with a top-level `FROM` clause (or `WITH ... FROM`)
/// or contains at least one top-level `|>` operator outside quotes/comments/parens.
pub fn looks_like_pipe_query(sql: &str) -> bool {
    let body = pg_skip_leading_comments(sql).trim();
    if body.is_empty() {
        return false;
    }
    if starts_with_keyword(body, "FROM") || cte_leads_into_from(body) {
        return true;
    }
    has_top_level_pipe(body)
}

/// Desugar a Pipe SQL query unconditionally into standard PostgreSQL-dialect SQL.
pub fn desugar_pipe_query(sql: &str, col_lookup: Option<ColumnLookup<'_>>) -> Result<String, String> {
    let trimmed = pg_skip_leading_comments(sql).trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Err("pipe query is empty".to_string());
    }

    let (cte_prefix, main_body) = split_leading_with_clause(trimmed)?;
    let stages = split_pipe_stages(main_body)?;
    let Some(first_raw) = stages.first() else {
        return Err("pipe query has no source stage".to_string());
    };
    let first = first_raw.trim();
    if first.is_empty() {
        return Err("pipe query source stage before `|>` is empty".to_string());
    }

    let mut builder = init_builder_from_source(first, col_lookup)?;
    for (idx, raw_stage) in stages.iter().enumerate().skip(1) {
        let stage = raw_stage.trim();
        if stage.is_empty() {
            return Err(format!("pipe stage {} after `|>` is empty", idx));
        }
        apply_stage(&mut builder, stage, idx, col_lookup)?;
    }

    let rendered = builder.render();
    match cte_prefix {
        Some(with_clause) => Ok(format!("{with_clause} {rendered}")),
        None => Ok(rendered),
    }
}

#[derive(Debug, Clone)]
struct QueryBuilder {
    distinct: bool,
    /// `None` means `SELECT *`.
    projection: Option<Vec<String>>,
    /// Known output column names when determinable (for `SET` / `DROP` / `RENAME`).
    known_columns: Option<Vec<String>>,
    /// Whether `projection` introduced a non-inlineable projection (`SELECT`, `WINDOW`, `SET`, `DROP`, `RENAME`, `AGGREGATE`).
    has_custom_projection: bool,
    /// Scalar `(alias, parenthesized_expr)` bindings introduced by flat `EXTEND` stages.
    scalar_extends: Vec<(String, String)>,
    /// Source/join table aliases folded into a subquery wrap, stripped from outer `alias.col` refs.
    wrapped_aliases: Vec<String>,
    from_clause: String,
    joins: Vec<String>,
    wheres: Vec<String>,
    group_by: Option<String>,
    having: Vec<String>,
    order_by: Option<String>,
    limit: Option<String>,
    offset: Option<String>,
    has_aggregate: bool,
    wrap_counter: usize,
}

impl QueryBuilder {
    fn from_source(from_body: String, known_columns: Option<Vec<String>>) -> Self {
        Self {
            distinct: false,
            projection: None,
            known_columns,
            has_custom_projection: false,
            scalar_extends: Vec::new(),
            wrapped_aliases: Vec::new(),
            from_clause: from_body,
            joins: Vec::new(),
            wheres: Vec::new(),
            group_by: None,
            having: Vec::new(),
            order_by: None,
            limit: None,
            offset: None,
            has_aggregate: false,
            wrap_counter: 0,
        }
    }

    fn needs_wrap_for_where(&self) -> bool {
        self.distinct
            || self.has_custom_projection
            || self.has_aggregate
            || self.group_by.is_some()
            || self.limit.is_some()
            || self.offset.is_some()
    }

    fn needs_wrap_for_join(&self) -> bool {
        self.distinct
            || self.has_custom_projection
            || !self.scalar_extends.is_empty()
            || self.has_aggregate
            || self.group_by.is_some()
            || !self.wheres.is_empty()
            || self.order_by.is_some()
            || self.limit.is_some()
            || self.offset.is_some()
    }

    fn needs_wrap_for_projection(&self) -> bool {
        self.distinct
            || self.has_custom_projection
            || self.has_aggregate
            || self.group_by.is_some()
            || self.limit.is_some()
            || self.offset.is_some()
    }

    fn needs_wrap_for_aggregate(&self) -> bool {
        self.distinct
            || self.has_custom_projection
            || self.has_aggregate
            || self.group_by.is_some()
            || self.order_by.is_some()
            || self.limit.is_some()
            || self.offset.is_some()
    }

    fn wrap_into_subquery(&mut self, alias: Option<&str>) {
        let next_n = self.wrap_counter + 1;
        let sub_alias = match alias {
            Some(a) => a.to_string(),
            None => format!("_pipe_{next_n}"),
        };
        let mut newly_wrapped = self.wrapped_aliases.clone();
        if let Some(a) = extract_relation_alias(&self.from_clause) {
            if !newly_wrapped.iter().any(|x| x.eq_ignore_ascii_case(&a)) {
                newly_wrapped.push(a);
            }
        }
        for join in &self.joins {
            if let Some(a) = extract_join_alias(join) {
                if !newly_wrapped.iter().any(|x| x.eq_ignore_ascii_case(&a)) {
                    newly_wrapped.push(a);
                }
            }
        }
        let inner_sql = self.render();
        let carried_cols = self.known_columns.clone();
        *self = Self {
            distinct: false,
            projection: None,
            known_columns: carried_cols,
            has_custom_projection: false,
            scalar_extends: Vec::new(),
            wrapped_aliases: newly_wrapped,
            from_clause: format!("({inner_sql}) AS {sub_alias}"),
            joins: Vec::new(),
            wheres: Vec::new(),
            group_by: None,
            having: Vec::new(),
            order_by: None,
            limit: None,
            offset: None,
            has_aggregate: false,
            wrap_counter: next_n,
        };
    }

    fn render(&self) -> String {
        let mut out = String::from("SELECT ");
        if self.distinct {
            out.push_str("DISTINCT ");
        }
        match &self.projection {
            Some(items) if !items.is_empty() => out.push_str(&items.join(", ")),
            _ => out.push('*'),
        }
        out.push_str(" FROM ");
        out.push_str(&self.from_clause);
        for join in &self.joins {
            out.push(' ');
            out.push_str(join);
        }
        if !self.wheres.is_empty() {
            out.push_str(" WHERE ");
            if self.wheres.len() == 1 {
                if let Some(w) = self.wheres.first() {
                    out.push_str(w);
                }
            } else {
                let wrapped: Vec<String> = self.wheres.iter().map(|w| format!("({w})")).collect();
                out.push_str(&wrapped.join(" AND "));
            }
        }
        if let Some(group_by) = &self.group_by {
            out.push_str(" GROUP BY ");
            out.push_str(group_by);
        }
        if !self.having.is_empty() {
            out.push_str(" HAVING ");
            let wrapped: Vec<String> = self.having.iter().map(|h| format!("({h})")).collect();
            out.push_str(&wrapped.join(" AND "));
        }
        if let Some(order_by) = &self.order_by {
            out.push_str(" ORDER BY ");
            out.push_str(order_by);
        }
        if let Some(limit) = &self.limit {
            out.push_str(" LIMIT ");
            out.push_str(limit);
        }
        if let Some(offset) = &self.offset {
            out.push_str(" OFFSET ");
            out.push_str(offset);
        }
        out
    }
}

fn init_builder_from_source(first: &str, col_lookup: Option<ColumnLookup<'_>>) -> Result<QueryBuilder, String> {
    if let Some(rest) = strip_leading_keyword(first, "FROM") {
        let from_body = rest.trim();
        if from_body.is_empty() {
            return Err("expected table or subquery after `FROM`".to_string());
        }
        let base_cols = extract_primary_table_name(from_body).and_then(|t| col_lookup.and_then(|f| f(&t)));
        return Ok(QueryBuilder::from_source(from_body.to_string(), base_cols));
    }
    if let Some(rest) = strip_leading_keyword(first, "TABLE") {
        let table_body = rest.trim();
        if table_body.is_empty() {
            return Err("expected table name after `TABLE`".to_string());
        }
        let base_cols = extract_primary_table_name(table_body).and_then(|t| col_lookup.and_then(|f| f(&t)));
        return Ok(QueryBuilder::from_source(table_body.to_string(), base_cols));
    }
    if starts_with_keyword(first, "SELECT") || starts_with_keyword(first, "VALUES") {
        let mut b = QueryBuilder::from_source(format!("({first}) AS _pipe_0"), None);
        b.wrap_counter = 0;
        return Ok(b);
    }
    Err(format!(
        "pipe query must start with `FROM <source>`, `TABLE <name>`, or `SELECT ...`, got `{}`",
        first.split_whitespace().next().unwrap_or(first)
    ))
}

fn apply_stage(
    b: &mut QueryBuilder,
    raw_stage: &str,
    stage_idx: usize,
    col_lookup: Option<ColumnLookup<'_>>,
) -> Result<(), String> {
    let stage_cow = if b.wrapped_aliases.is_empty() {
        Cow::Borrowed(raw_stage)
    } else {
        Cow::Owned(strip_wrapped_table_qualifiers(raw_stage, &b.wrapped_aliases))
    };
    let stage = stage_cow.as_ref();

    if let Some(rest) = strip_leading_keyword(stage, "WHERE") {
        let pred = rest.trim();
        if pred.is_empty() {
            return Err(format!("stage {stage_idx}: `WHERE` requires a predicate"));
        }
        if b.needs_wrap_for_where() {
            b.wrap_into_subquery(None);
            let rewritten = strip_wrapped_table_qualifiers(pred, &b.wrapped_aliases);
            b.wheres.push(rewritten);
        } else {
            let expanded = substitute_standalone_idents(pred, &b.scalar_extends);
            b.wheres.push(expanded);
        }
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "SELECT") {
        let body = rest.trim();
        if body.is_empty() {
            return Err(format!("stage {stage_idx}: `SELECT` requires at least one expression"));
        }
        let (is_distinct, expr_body) = match strip_leading_keyword(body, "DISTINCT") {
            Some(after_distinct) => (true, after_distinct.trim()),
            None => (false, body),
        };
        if expr_body.is_empty() {
            return Err(format!(
                "stage {stage_idx}: `SELECT DISTINCT` requires at least one expression"
            ));
        }
        let effective_body = if b.needs_wrap_for_projection() {
            b.wrap_into_subquery(None);
            strip_wrapped_table_qualifiers(expr_body, &b.wrapped_aliases)
        } else {
            let sub = substitute_select_items(expr_body, &b.scalar_extends);
            b.scalar_extends.clear();
            sub
        };
        let items = split_top_level_commas(&effective_body);
        b.distinct |= is_distinct;
        b.known_columns = derive_output_column_names(&items, b.known_columns.as_deref());
        b.projection = Some(items);
        b.has_custom_projection = true;
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "EXTEND") {
        let body = rest.trim();
        if body.is_empty() {
            return Err(format!("stage {stage_idx}: `EXTEND` requires at least one expression"));
        }
        if b.needs_wrap_for_projection() {
            b.wrap_into_subquery(None);
        }
        let clean_body = if b.wrapped_aliases.is_empty() {
            body.to_string()
        } else {
            strip_wrapped_table_qualifiers(body, &b.wrapped_aliases)
        };
        let ext_items = split_top_level_commas(&clean_body);
        let all_scalar = ext_items.iter().all(|it| find_top_level_keyword(it, "OVER").is_none());

        let mut combined = b.projection.clone().unwrap_or_else(|| vec!["*".to_string()]);
        let mut new_scalars = Vec::new();
        for item in &ext_items {
            if all_scalar {
                if let Some((expr_part, alias_name, raw_alias)) = split_scalar_extend_item(item) {
                    let expanded_expr = substitute_standalone_idents(&expr_part, &b.scalar_extends);
                    combined.push(format!("{expanded_expr} AS {raw_alias}"));
                    new_scalars.push((alias_name, format!("({expanded_expr})")));
                    continue;
                }
            }
            let expanded_item = substitute_standalone_idents(item, &b.scalar_extends);
            combined.push(expanded_item);
        }
        if let Some(mut cols) = b.known_columns.clone() {
            for item in &ext_items {
                if let Some(alias) = output_name_of_select_item(item) {
                    cols.push(alias);
                }
            }
            b.known_columns = Some(cols);
        }
        b.projection = Some(combined);
        if all_scalar && new_scalars.len() == ext_items.len() {
            for (alias, expr) in new_scalars {
                b.scalar_extends.retain(|(a, _)| !a.eq_ignore_ascii_case(&alias));
                b.scalar_extends.push((alias, expr));
            }
        } else {
            b.scalar_extends.clear();
            b.has_custom_projection = true;
        }
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "WINDOW") {
        let body = rest.trim();
        if body.is_empty() {
            return Err(format!(
                "stage {stage_idx}: `WINDOW` requires at least one window expression"
            ));
        }
        if b.needs_wrap_for_projection() {
            b.wrap_into_subquery(None);
        }
        let expanded_body = substitute_select_items(body, &b.scalar_extends);
        let win_items = split_top_level_commas(&expanded_body);
        let mut combined = b.projection.clone().unwrap_or_else(|| vec!["*".to_string()]);
        combined.extend(win_items.iter().cloned());
        if let Some(mut cols) = b.known_columns.clone() {
            for item in &win_items {
                if let Some(alias) = output_name_of_select_item(item) {
                    cols.push(alias);
                }
            }
            b.known_columns = Some(cols);
        }
        b.projection = Some(combined);
        b.scalar_extends.clear();
        b.has_custom_projection = true;
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "SET") {
        let body = rest.trim();
        if body.is_empty() {
            return Err(format!("stage {stage_idx}: `SET` requires `column = expr` assignments"));
        }
        let cols = resolve_known_columns(b, col_lookup).ok_or_else(|| {
            format!(
                "stage {stage_idx}: `SET` requires known input columns; use `SELECT` or `EXTEND` when source columns are dynamic"
            )
        })?;
        if b.needs_wrap_for_projection() || !b.scalar_extends.is_empty() {
            b.wrap_into_subquery(None);
        }
        let assignments = split_top_level_commas(body);
        let mut updates: Vec<(String, String)> = Vec::with_capacity(assignments.len());
        for assign in &assignments {
            let Some((lhs, rhs)) = split_top_level_eq(assign) else {
                return Err(format!(
                    "stage {stage_idx}: invalid `SET` assignment `{assign}` (expected `col = expr`)"
                ));
            };
            let col_name = unquote_ident(lhs.trim());
            if !cols.iter().any(|c| c.eq_ignore_ascii_case(&col_name)) {
                return Err(format!(
                    "stage {stage_idx}: `SET` target column `{col_name}` is not in input columns ({})",
                    cols.join(", ")
                ));
            }
            updates.push((col_name, rhs.trim().to_string()));
        }
        let projected: Vec<String> = cols
            .iter()
            .map(|c| {
                if let Some((_, expr)) = updates.iter().rev().find(|(target, _)| target.eq_ignore_ascii_case(c)) {
                    format!("{expr} AS {}", quote_ident_if_needed(c))
                } else {
                    quote_ident_if_needed(c)
                }
            })
            .collect();
        b.projection = Some(projected);
        b.known_columns = Some(cols);
        b.has_custom_projection = true;
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "DROP") {
        let body = rest.trim();
        if body.is_empty() {
            return Err(format!("stage {stage_idx}: `DROP` requires column names"));
        }
        let cols = resolve_known_columns(b, col_lookup).ok_or_else(|| {
            format!("stage {stage_idx}: `DROP` requires known input columns; use `SELECT` to pick columns explicitly")
        })?;
        if b.needs_wrap_for_projection() || !b.scalar_extends.is_empty() {
            b.wrap_into_subquery(None);
        }
        let dropped: Vec<String> = split_top_level_commas(body)
            .into_iter()
            .map(|s| unquote_ident(s.trim()))
            .collect();
        let kept: Vec<String> = cols
            .into_iter()
            .filter(|c| !dropped.iter().any(|d| d.eq_ignore_ascii_case(c)))
            .collect();
        if kept.is_empty() {
            return Err(format!("stage {stage_idx}: `DROP` removed every column"));
        }
        b.projection = Some(kept.iter().map(|c| quote_ident_if_needed(c)).collect());
        b.known_columns = Some(kept);
        b.has_custom_projection = true;
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "RENAME") {
        let body = rest.trim();
        if body.is_empty() {
            return Err(format!("stage {stage_idx}: `RENAME` requires `old_col AS new_col`"));
        }
        let cols = resolve_known_columns(b, col_lookup).ok_or_else(|| {
            format!(
                "stage {stage_idx}: `RENAME` requires known input columns; use `SELECT` to alias columns explicitly"
            )
        })?;
        if b.needs_wrap_for_projection() || !b.scalar_extends.is_empty() {
            b.wrap_into_subquery(None);
        }
        let pairs = split_top_level_commas(body);
        let mut renames: Vec<(String, String)> = Vec::with_capacity(pairs.len());
        for pair in &pairs {
            let Some(as_pos) = find_top_level_keyword(pair, "AS") else {
                return Err(format!(
                    "stage {stage_idx}: invalid `RENAME` item `{pair}` (expected `old_col AS new_col`)"
                ));
            };
            let old_raw = pair.get(..as_pos).unwrap_or("").trim();
            let new_raw = pair.get(as_pos + 2..).unwrap_or("").trim();
            if old_raw.is_empty() || new_raw.is_empty() {
                return Err(format!("stage {stage_idx}: invalid `RENAME` item `{pair}`"));
            }
            let old_name = unquote_ident(old_raw);
            let new_name = unquote_ident(new_raw);
            if !cols.iter().any(|c| c.eq_ignore_ascii_case(&old_name)) {
                return Err(format!(
                    "stage {stage_idx}: `RENAME` source column `{old_name}` is not in input columns ({})",
                    cols.join(", ")
                ));
            }
            renames.push((old_name, new_name));
        }
        let mut new_known = Vec::with_capacity(cols.len());
        let projected: Vec<String> = cols
            .iter()
            .map(|c| {
                if let Some((_, new_name)) = renames.iter().find(|(old, _)| old.eq_ignore_ascii_case(c)) {
                    new_known.push(new_name.clone());
                    format!("{} AS {}", quote_ident_if_needed(c), quote_ident_if_needed(new_name))
                } else {
                    new_known.push(c.clone());
                    quote_ident_if_needed(c)
                }
            })
            .collect();
        b.projection = Some(projected);
        b.known_columns = Some(new_known);
        b.has_custom_projection = true;
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "DISTINCT") {
        if !rest.trim().is_empty() {
            return Err(format!(
                "stage {stage_idx}: unexpected tokens after `DISTINCT` (use `|> SELECT DISTINCT ...` or bare `|> DISTINCT`)"
            ));
        }
        if b.limit.is_some() || b.offset.is_some() {
            b.wrap_into_subquery(None);
        }
        b.distinct = true;
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "AGGREGATE") {
        let raw_body = rest.trim();
        if raw_body.is_empty() {
            return Err(format!("stage {stage_idx}: `AGGREGATE` requires aggregate expressions"));
        }
        let body_cow = if b.needs_wrap_for_aggregate() {
            b.wrap_into_subquery(None);
            Cow::Owned(strip_wrapped_table_qualifiers(raw_body, &b.wrapped_aliases))
        } else {
            Cow::Borrowed(raw_body)
        };
        let body = body_cow.as_ref();
        let (agg_part_raw, group_part_raw) = match find_top_level_keyword_phrase(body, &["GROUP", "BY"]) {
            Some((start, end)) => (
                body.get(..start).unwrap_or("").trim(),
                Some(body.get(end..).unwrap_or("").trim()),
            ),
            None => (body, None),
        };
        if agg_part_raw.is_empty() {
            return Err(format!(
                "stage {stage_idx}: `AGGREGATE` requires at least one aggregate expression before `GROUP BY`"
            ));
        }
        let agg_expanded = substitute_select_items(agg_part_raw, &b.scalar_extends);
        let agg_items = split_top_level_commas(&agg_expanded);
        let mut select_items = Vec::new();
        if let Some(group_exprs) = group_part_raw {
            if group_exprs.is_empty() {
                return Err(format!("stage {stage_idx}: `GROUP BY` requires grouping expressions"));
            }
            let group_expanded = substitute_select_items(group_exprs, &b.scalar_extends);
            let group_items = split_top_level_commas(&group_expanded);
            let group_by_clean: Vec<String> = group_items.iter().map(|g| strip_trailing_as_alias(g)).collect();
            select_items.extend(group_items);
            b.group_by = Some(group_by_clean.join(", "));
        }
        b.scalar_extends.clear();
        select_items.extend(agg_items);
        b.known_columns = derive_output_column_names(&select_items, None);
        b.projection = Some(select_items);
        b.has_custom_projection = true;
        b.has_aggregate = true;
        return Ok(());
    }

    if is_join_stage(stage) {
        if b.needs_wrap_for_join() {
            b.wrap_into_subquery(None);
        }
        b.joins.push(stage.to_string());
        b.known_columns = None;
        return Ok(());
    }

    if let Some((_, end)) = find_leading_keyword_phrase(stage, &["ORDER", "BY"]) {
        let order_body = stage.get(end..).unwrap_or("").trim();
        if order_body.is_empty() {
            return Err(format!("stage {stage_idx}: `ORDER BY` requires sort expressions"));
        }
        if b.limit.is_some() || b.offset.is_some() {
            b.wrap_into_subquery(None);
            b.order_by = Some(strip_wrapped_table_qualifiers(order_body, &b.wrapped_aliases));
        } else if !b.scalar_extends.is_empty() {
            b.order_by = Some(substitute_standalone_idents(order_body, &b.scalar_extends));
        } else {
            b.order_by = Some(order_body.to_string());
        }
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "LIMIT") {
        let body = rest.trim();
        if body.is_empty() {
            return Err(format!("stage {stage_idx}: `LIMIT` requires a row count"));
        }
        if b.limit.is_some() {
            b.wrap_into_subquery(None);
        }
        if let Some(off_pos) = find_top_level_keyword(body, "OFFSET") {
            let lim = body.get(..off_pos).unwrap_or("").trim();
            let off = body.get(off_pos + 6..).unwrap_or("").trim();
            if lim.is_empty() || off.is_empty() {
                return Err(format!("stage {stage_idx}: invalid `LIMIT ... OFFSET ...` clause"));
            }
            b.limit = Some(lim.to_string());
            b.offset = Some(off.to_string());
        } else {
            b.limit = Some(body.to_string());
        }
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "OFFSET") {
        let body = rest.trim();
        if body.is_empty() {
            return Err(format!("stage {stage_idx}: `OFFSET` requires a row count"));
        }
        if b.offset.is_some() {
            b.wrap_into_subquery(None);
        }
        b.offset = Some(body.to_string());
        return Ok(());
    }

    if let Some(rest) = strip_leading_keyword(stage, "AS") {
        let alias = rest.trim();
        if alias.is_empty() || alias.contains(char::is_whitespace) {
            return Err(format!("stage {stage_idx}: `AS` requires a single table alias"));
        }
        b.wrap_into_subquery(Some(alias));
        return Ok(());
    }

    for kw in ["UNION", "INTERSECT", "EXCEPT"] {
        if let Some(rest) = strip_leading_keyword(raw_stage, kw) {
            let after_op = rest.trim();
            let (op_sql, rhs_raw) = if let Some(after_all) = strip_leading_keyword(after_op, "ALL") {
                (format!("{kw} ALL"), after_all.trim())
            } else if let Some(after_dist) = strip_leading_keyword(after_op, "DISTINCT") {
                (format!("{kw} DISTINCT"), after_dist.trim())
            } else {
                (kw.to_string(), after_op)
            };
            if rhs_raw.is_empty() {
                return Err(format!("stage {stage_idx}: `{op_sql}` requires a right-hand query"));
            }
            let rhs_sql = desugar_set_rhs(rhs_raw, &op_sql, stage_idx, col_lookup)?;
            let lhs_sql = b.render();
            let next_n = b.wrap_counter + 1;
            let carried_cols = b.known_columns.clone();
            *b = QueryBuilder::from_source(
                format!("(({lhs_sql}) {op_sql} ({rhs_sql})) AS _pipe_{next_n}"),
                carried_cols,
            );
            b.wrap_counter = next_n;
            return Ok(());
        }
    }

    if let Some(rest) = strip_leading_keyword(stage, "SEARCH") {
        let body = rest.trim();
        // Vector kNN form: `SEARCH <vec_col> (<->|<=>|<#>) <query_vec> [AS <alias>] [LIMIT <k>]`
        for op in ["<->", "<=>", "<#>"] {
            if let Some(op_pos) = body.find(op) {
                let vec_col = body.get(..op_pos).unwrap_or("").trim();
                let rhs_all = body.get(op_pos + op.len()..).unwrap_or("").trim();
                let (rhs_no_lim, opt_lim) = match find_top_level_keyword(rhs_all, "LIMIT") {
                    Some(lim_pos) => (
                        rhs_all.get(..lim_pos).unwrap_or("").trim(),
                        Some(rhs_all.get(lim_pos + 5..).unwrap_or("").trim()),
                    ),
                    None => (rhs_all, None),
                };
                let (query_vec, dist_alias) = match find_top_level_keyword(rhs_no_lim, "AS") {
                    Some(as_pos) => (
                        rhs_no_lim.get(..as_pos).unwrap_or("").trim(),
                        Some(rhs_no_lim.get(as_pos + 2..).unwrap_or("").trim()),
                    ),
                    None => (rhs_no_lim, None),
                };
                if vec_col.is_empty() || query_vec.is_empty() {
                    return Err(format!(
                        "stage {stage_idx}: invalid vector `SEARCH` syntax (expected `SEARCH <col> {op} <vector> [AS <alias>] [LIMIT <k>]`)"
                    ));
                }
                let dist_expr = format!("{vec_col} {op} {query_vec}");
                if let Some(alias) = dist_alias {
                    if b.needs_wrap_for_projection() {
                        b.wrap_into_subquery(None);
                    }
                    b.projection = Some(vec!["*".to_string(), format!("{dist_expr} AS {alias}")]);
                    b.has_custom_projection = true;
                    if let Some(mut cols) = b.known_columns.clone() {
                        cols.push(unquote_ident(alias));
                        b.known_columns = Some(cols);
                    }
                }
                b.order_by = Some(dist_expr);
                if let Some(lim) = opt_lim {
                    if !lim.is_empty() {
                        b.limit = Some(lim.to_string());
                    }
                }
                return Ok(());
            }
        }

        let parts = split_top_level_commas(body);
        if parts.len() != 2 {
            return Err(format!(
                "stage {stage_idx}: `SEARCH` expects `SEARCH <column>, <query_text>` or `SEARCH <vec_col> <-> <vector> [AS <alias>] [LIMIT <k>]`"
            ));
        }
        let col = parts.first().map(String::as_str).unwrap_or("").trim();
        let query = parts.get(1).map(String::as_str).unwrap_or("").trim();
        if col.is_empty() || query.is_empty() {
            return Err(format!(
                "stage {stage_idx}: `SEARCH` expects `SEARCH <column>, <query_text>`"
            ));
        }
        if b.needs_wrap_for_where() {
            b.wrap_into_subquery(None);
        }
        b.wheres.push(format!("to_tsvector({col}) @@ plainto_tsquery({query})"));
        return Ok(());
    }

    let head = stage.split_whitespace().next().unwrap_or(stage);
    Err(format!(
        "stage {stage_idx}: unknown pipe operator `{head}` (supported: WHERE, SELECT, EXTEND, SET, DROP, RENAME, DISTINCT, AGGREGATE, JOIN, WINDOW, ORDER BY, LIMIT, OFFSET, AS, UNION, INTERSECT, EXCEPT, SEARCH)"
    ))
}

fn desugar_set_rhs(
    rhs_raw: &str,
    op_sql: &str,
    stage_idx: usize,
    col_lookup: Option<ColumnLookup<'_>>,
) -> Result<String, String> {
    let mut rhs = rhs_raw.trim();
    while has_matching_outer_parens(rhs)? {
        let inner = rhs.get(1..rhs.len().saturating_sub(1)).unwrap_or("").trim();
        if inner.is_empty() {
            return Err(format!(
                "stage {stage_idx}: `{op_sql}` requires a non-empty right-hand query"
            ));
        }
        rhs = inner;
    }

    if looks_like_pipe_query(rhs) {
        return desugar_pipe_query(rhs, col_lookup);
    }

    let body = pg_skip_leading_comments(rhs).trim();
    if starts_with_keyword(body, "TABLE") {
        return desugar_pipe_query(rhs, col_lookup);
    }
    if starts_with_keyword(body, "SELECT")
        || starts_with_keyword(body, "VALUES")
        || starts_with_keyword(body, "WITH")
        || body.starts_with('(')
    {
        return Ok(rhs.to_string());
    }

    desugar_pipe_query(rhs, col_lookup)
}

fn has_matching_outer_parens(sql: &str) -> Result<bool, String> {
    let bytes = sql.as_bytes();
    if bytes.len() < 2 || bytes.first() != Some(&b'(') || bytes.last() != Some(&b')') {
        return Ok(false);
    }
    let mut i = 0usize;
    let mut depth = 0usize;
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        match b {
            b'\'' => {
                i = skip_single_quoted(sql, i)?;
                continue;
            }
            b'"' => {
                i = skip_double_quoted(sql, i)?;
                continue;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i = skip_line_comment(sql, i);
                continue;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = skip_block_comment(sql, i)?;
                continue;
            }
            b'$' => {
                if let Some(next_i) = try_skip_dollar_quote(sql, i)? {
                    i = next_i;
                    continue;
                }
            }
            b'(' => depth += 1,
            b')' => {
                depth = depth.saturating_sub(1);
                if depth == 0 && i + 1 < bytes.len() {
                    return Ok(false);
                }
            }
            _ => {}
        }
        i += 1;
    }
    Ok(depth == 0)
}

fn resolve_known_columns(b: &QueryBuilder, col_lookup: Option<ColumnLookup<'_>>) -> Option<Vec<String>> {
    if let Some(cols) = &b.known_columns {
        return Some(cols.clone());
    }
    if b.joins.is_empty() {
        if let Some(table) = extract_primary_table_name(&b.from_clause) {
            if let Some(lookup) = col_lookup {
                return lookup(&table);
            }
        }
    }
    None
}

/// Extract the relation names and optional aliases introduced in a Pipe SQL or
/// standard SQL statement prefix, for immediate `FROM`-first autocomplete.
pub fn extract_relations_in_scope(sql_prefix: &str) -> Vec<(String, Option<String>)> {
    let mut out = Vec::new();
    let tokens = scan_word_tokens(sql_prefix);
    let mut i = 0usize;
    while i < tokens.len() {
        let Some(word) = tokens.get(i) else { break };
        if word.eq_ignore_ascii_case("FROM")
            || word.eq_ignore_ascii_case("JOIN")
            || word.eq_ignore_ascii_case("UPDATE")
            || (word.eq_ignore_ascii_case("INTO")
                && i > 0
                && tokens
                    .get(i.saturating_sub(1))
                    .is_some_and(|prev| prev.eq_ignore_ascii_case("INSERT") || prev.eq_ignore_ascii_case("MERGE")))
        {
            if let Some(rel) = tokens.get(i + 1) {
                if !rel.starts_with('(') && !is_clause_breaker(rel) {
                    let clean_rel = unquote_ident(rel);
                    let mut alias = None;
                    if let Some(next1) = tokens.get(i + 2) {
                        if next1.eq_ignore_ascii_case("AS") {
                            if let Some(a) = tokens.get(i + 3) {
                                if !is_clause_breaker(a) {
                                    alias = Some(unquote_ident(a));
                                    i += 2;
                                }
                            }
                        } else if !is_clause_breaker(next1) && !next1.starts_with('|') {
                            alias = Some(unquote_ident(next1));
                            i += 1;
                        }
                    }
                    if !out.iter().any(|(r, a)| r == &clean_rel && a == &alias) {
                        out.push((clean_rel, alias));
                    }
                }
            }
        }
        i += 1;
    }
    out
}

/// Split `sql` into top-level `|>` stages, respecting quotes, dollar quotes,
/// line/block comments, and parentheses.
pub fn split_pipe_stages(sql: &str) -> Result<Vec<String>, String> {
    let mut stages = Vec::new();
    let mut start = 0usize;
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    let mut paren_depth = 0usize;

    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        match b {
            b'\'' => {
                i = skip_single_quoted(sql, i)?;
                continue;
            }
            b'"' => {
                i = skip_double_quoted(sql, i)?;
                continue;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i = skip_line_comment(sql, i);
                continue;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = skip_block_comment(sql, i)?;
                continue;
            }
            b'$' => {
                if let Some(next_i) = try_skip_dollar_quote(sql, i)? {
                    i = next_i;
                    continue;
                }
            }
            b'(' => paren_depth += 1,
            b')' => paren_depth = paren_depth.saturating_sub(1),
            b'|' if paren_depth == 0 && bytes.get(i + 1) == Some(&b'>') => {
                stages.push(sql.get(start..i).unwrap_or("").to_string());
                i += 2;
                start = i;
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    stages.push(sql.get(start..).unwrap_or("").to_string());
    Ok(stages)
}

fn has_top_level_pipe(sql: &str) -> bool {
    split_pipe_stages(sql).is_ok_and(|stages| stages.len() > 1)
}

fn cte_leads_into_from(sql: &str) -> bool {
    if !starts_with_keyword(sql, "WITH") {
        return false;
    }
    match split_leading_with_clause(sql) {
        Ok((Some(_), rest)) => starts_with_keyword(rest.trim_start(), "FROM") || has_top_level_pipe(rest),
        _ => false,
    }
}

fn split_leading_with_clause(sql: &str) -> Result<(Option<String>, &str), String> {
    if !starts_with_keyword(sql, "WITH") {
        return Ok((None, sql));
    }
    let bytes = sql.as_bytes();
    let mut i = 4usize;
    let mut paren_depth = 0usize;
    let mut saw_cte_body = false;

    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        match b {
            b'\'' => {
                i = skip_single_quoted(sql, i)?;
                continue;
            }
            b'"' => {
                i = skip_double_quoted(sql, i)?;
                continue;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i = skip_line_comment(sql, i);
                continue;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = skip_block_comment(sql, i)?;
                continue;
            }
            b'$' => {
                if let Some(next_i) = try_skip_dollar_quote(sql, i)? {
                    i = next_i;
                    continue;
                }
            }
            b'(' => paren_depth += 1,
            b')' => {
                paren_depth = paren_depth.saturating_sub(1);
                if paren_depth == 0 {
                    saw_cte_body = true;
                    i += 1;
                    while let Some(c) = sql.get(i..).and_then(|s| s.chars().next()) {
                        if c.is_whitespace() {
                            i += c.len_utf8();
                        } else {
                            break;
                        }
                    }
                    if bytes.get(i) == Some(&b',') {
                        i += 1;
                        continue;
                    }
                    let with_part = sql.get(..i).unwrap_or("").trim().to_string();
                    let rest = sql.get(i..).unwrap_or("").trim();
                    return Ok((Some(with_part), rest));
                }
            }
            _ => {}
        }
        i += 1;
    }
    if saw_cte_body {
        Err("expected main query after `WITH` clause".to_string())
    } else {
        Err("unclosed `WITH` clause".to_string())
    }
}

fn split_top_level_commas(text: &str) -> Vec<String> {
    let mut items = Vec::new();
    let mut start = 0usize;
    let bytes = text.as_bytes();
    let mut i = 0usize;
    let mut paren_depth = 0usize;

    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        match b {
            b'\'' => {
                i = skip_single_quoted(text, i).unwrap_or(bytes.len());
                continue;
            }
            b'"' => {
                i = skip_double_quoted(text, i).unwrap_or(bytes.len());
                continue;
            }
            b'(' => paren_depth += 1,
            b')' => paren_depth = paren_depth.saturating_sub(1),
            b',' if paren_depth == 0 => {
                let piece = text.get(start..i).unwrap_or("").trim();
                if !piece.is_empty() {
                    items.push(piece.to_string());
                }
                start = i + 1;
            }
            _ => {}
        }
        i += 1;
    }
    let tail = text.get(start..).unwrap_or("").trim();
    if !tail.is_empty() {
        items.push(tail.to_string());
    }
    items
}

fn split_top_level_eq(text: &str) -> Option<(&str, &str)> {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        match b {
            b'\'' => {
                i = skip_single_quoted(text, i).unwrap_or(bytes.len());
                continue;
            }
            b'"' => {
                i = skip_double_quoted(text, i).unwrap_or(bytes.len());
                continue;
            }
            b'(' => paren_depth += 1,
            b')' => paren_depth = paren_depth.saturating_sub(1),
            b'=' if paren_depth == 0
                && bytes.get(i.saturating_sub(1)) != Some(&b'!')
                && bytes.get(i.saturating_sub(1)) != Some(&b'<')
                && bytes.get(i.saturating_sub(1)) != Some(&b'>')
                && bytes.get(i + 1) != Some(&b'=') =>
            {
                return Some((text.get(..i)?, text.get(i + 1..)?));
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn find_top_level_keyword(text: &str, keyword: &str) -> Option<usize> {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        match b {
            b'\'' => {
                i = skip_single_quoted(text, i).unwrap_or(bytes.len());
                continue;
            }
            b'"' => {
                i = skip_double_quoted(text, i).unwrap_or(bytes.len());
                continue;
            }
            b'(' => paren_depth += 1,
            b')' => paren_depth = paren_depth.saturating_sub(1),
            _ if paren_depth == 0 && is_ident_byte(b) => {
                let word_start = i;
                while i < bytes.len() && is_ident_byte(bytes.get(i).copied().unwrap_or(0)) {
                    i += 1;
                }
                if text.get(word_start..i).is_some_and(|w| w.eq_ignore_ascii_case(keyword)) {
                    return Some(word_start);
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    None
}

fn find_top_level_keyword_phrase(text: &str, words: &[&str]) -> Option<(usize, usize)> {
    let bytes = text.as_bytes();
    let mut i = 0usize;
    let mut paren_depth = 0usize;
    let mut top_words: Vec<(usize, usize, &str)> = Vec::new();
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        match b {
            b'\'' => {
                i = skip_single_quoted(text, i).unwrap_or(bytes.len());
                continue;
            }
            b'"' => {
                i = skip_double_quoted(text, i).unwrap_or(bytes.len());
                continue;
            }
            b'(' => paren_depth += 1,
            b')' => paren_depth = paren_depth.saturating_sub(1),
            _ if paren_depth == 0 && is_ident_byte(b) => {
                let start = i;
                while i < bytes.len() && is_ident_byte(bytes.get(i).copied().unwrap_or(0)) {
                    i += 1;
                }
                if let Some(slice) = text.get(start..i) {
                    top_words.push((start, i, slice));
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    if words.is_empty() || top_words.len() < words.len() {
        return None;
    }
    for win_idx in 0..=(top_words.len() - words.len()) {
        let window = top_words.get(win_idx..win_idx + words.len())?;
        let all_match = window
            .iter()
            .zip(words.iter())
            .all(|((_, _, actual), expected)| actual.eq_ignore_ascii_case(expected));
        if all_match {
            let start = window.first()?.0;
            let end = window.last()?.1;
            let between_ok = window.windows(2).all(|pair| {
                let prev_end = pair.first().map(|x| x.1).unwrap_or(0);
                let next_start = pair.get(1).map(|x| x.0).unwrap_or(0);
                text.get(prev_end..next_start)
                    .is_some_and(|gap| gap.chars().all(char::is_whitespace))
            });
            if between_ok {
                return Some((start, end));
            }
        }
    }
    None
}

fn find_leading_keyword_phrase(text: &str, words: &[&str]) -> Option<(usize, usize)> {
    let trimmed = text.trim_start();
    let offset = text.len() - trimmed.len();
    let (start, end) = find_top_level_keyword_phrase(trimmed, words)?;
    (start == 0).then_some((offset, offset + end))
}

fn is_join_stage(stage: &str) -> bool {
    let words: Vec<&str> = stage.split_whitespace().take(3).collect();
    match words.as_slice() {
        [w0, ..] if w0.eq_ignore_ascii_case("JOIN") => true,
        [w0, w1, ..]
            if (w0.eq_ignore_ascii_case("INNER")
                || w0.eq_ignore_ascii_case("LEFT")
                || w0.eq_ignore_ascii_case("RIGHT")
                || w0.eq_ignore_ascii_case("FULL")
                || w0.eq_ignore_ascii_case("CROSS"))
                && w1.eq_ignore_ascii_case("JOIN") =>
        {
            true
        }
        [w0, w1, w2, ..]
            if (w0.eq_ignore_ascii_case("LEFT")
                || w0.eq_ignore_ascii_case("RIGHT")
                || w0.eq_ignore_ascii_case("FULL"))
                && w1.eq_ignore_ascii_case("OUTER")
                && w2.eq_ignore_ascii_case("JOIN") =>
        {
            true
        }
        _ => false,
    }
}

fn starts_with_keyword(text: &str, kw: &str) -> bool {
    strip_leading_keyword(text, kw).is_some()
}

fn strip_leading_keyword<'a>(text: &'a str, kw: &str) -> Option<&'a str> {
    let trimmed = text.trim_start();
    let head = trimmed.get(..kw.len())?;
    if !head.eq_ignore_ascii_case(kw) {
        return None;
    }
    let after = trimmed.get(kw.len()..)?;
    if after.is_empty() {
        return Some(after);
    }
    let next_byte = after.as_bytes().first().copied()?;
    (!is_ident_byte(next_byte)).then_some(after)
}

fn extract_primary_table_name(from_body: &str) -> Option<String> {
    let trimmed = from_body.trim();
    if trimmed.is_empty() || trimmed.starts_with('(') {
        return None;
    }
    let tokens = scan_word_tokens(trimmed);
    let first = tokens.first()?;
    if is_clause_breaker(first) {
        return None;
    }
    // Confirm there is no comma-join or JOIN in `from_body`.
    if find_top_level_keyword(trimmed, "JOIN").is_some() || split_top_level_commas(trimmed).len() > 1 {
        return None;
    }
    Some(unquote_ident(first))
}

fn derive_output_column_names(items: &[String], input_cols: Option<&[String]>) -> Option<Vec<String>> {
    let mut out = Vec::new();
    for item in items {
        let trimmed = item.trim();
        if trimmed == "*" {
            let base = input_cols?;
            out.extend(base.iter().cloned());
        } else {
            let name = output_name_of_select_item(trimmed)?;
            out.push(name);
        }
    }
    Some(out)
}

fn output_name_of_select_item(item: &str) -> Option<String> {
    if let Some(as_pos) = find_top_level_keyword(item, "AS") {
        let alias = item.get(as_pos + 2..)?.trim();
        if !alias.is_empty() {
            return Some(unquote_ident(alias));
        }
    }
    // Bare `col` or `alias.col`
    let trimmed = item.trim();
    if trimmed
        .chars()
        .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | '"'))
    {
        let tail = trimmed.rsplit('.').next()?;
        let clean = unquote_ident(tail);
        if !clean.is_empty() {
            return Some(clean);
        }
    }
    None
}

fn strip_trailing_as_alias(item: &str) -> String {
    if let Some(as_pos) = find_top_level_keyword(item, "AS") {
        item.get(..as_pos).unwrap_or(item).trim().to_string()
    } else {
        item.trim().to_string()
    }
}

fn unquote_ident(ident: &str) -> String {
    let t = ident.trim();
    if let Some(inner) = t.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        inner.replace("\"\"", "\"")
    } else {
        t.to_string()
    }
}

fn quote_ident_if_needed(ident: &str) -> String {
    let simple = !ident.is_empty()
        && ident.chars().next().is_some_and(|c| c.is_ascii_lowercase() || c == '_')
        && ident
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if simple {
        ident.to_string()
    } else {
        format!("\"{}\"", ident.replace('"', "\"\""))
    }
}

fn is_ident_byte(b: u8) -> bool {
    b.is_ascii_alphanumeric() || b == b'_'
}

fn is_clause_breaker(word: &str) -> bool {
    matches!(
        word.to_ascii_uppercase().as_str(),
        "WHERE"
            | "SELECT"
            | "JOIN"
            | "INNER"
            | "LEFT"
            | "RIGHT"
            | "FULL"
            | "CROSS"
            | "ON"
            | "USING"
            | "GROUP"
            | "HAVING"
            | "ORDER"
            | "LIMIT"
            | "OFFSET"
            | "EXTEND"
            | "AGGREGATE"
            | "WINDOW"
            | "SET"
            | "DROP"
            | "RENAME"
            | "DISTINCT"
    )
}

fn scan_word_tokens(sql: &str) -> Vec<String> {
    let mut out = Vec::new();
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        if b.is_ascii_whitespace() || matches!(b, b',' | b';') {
            i += 1;
            continue;
        }
        if b == b'\'' {
            i = skip_single_quoted(sql, i).unwrap_or(bytes.len());
            continue;
        }
        if b == b'-' && bytes.get(i + 1) == Some(&b'-') {
            i = skip_line_comment(sql, i);
            continue;
        }
        if b == b'/' && bytes.get(i + 1) == Some(&b'*') {
            i = skip_block_comment(sql, i).unwrap_or(bytes.len());
            continue;
        }
        if b == b'"' {
            let start = i;
            i = skip_double_quoted(sql, i).unwrap_or(bytes.len());
            if let Some(tok) = sql.get(start..i) {
                out.push(tok.to_string());
            }
            continue;
        }
        if b == b'|' && bytes.get(i + 1) == Some(&b'>') {
            out.push("|>".to_string());
            i += 2;
            continue;
        }
        if b == b'(' || b == b')' {
            out.push((b as char).to_string());
            i += 1;
            continue;
        }
        if is_ident_byte(b) || b == b'.' {
            let start = i;
            while i < bytes.len() {
                let cur = bytes.get(i).copied().unwrap_or(0);
                if is_ident_byte(cur) || cur == b'.' {
                    i += 1;
                } else {
                    break;
                }
            }
            if let Some(tok) = sql.get(start..i) {
                out.push(tok.to_string());
            }
            continue;
        }
        i += 1;
    }
    out
}

fn skip_single_quoted(sql: &str, start: usize) -> Result<usize, String> {
    let bytes = sql.as_bytes();
    let mut i = start + 1;
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        if b == b'\\' {
            i = (i + 2).min(bytes.len());
            continue;
        }
        if b == b'\'' {
            if bytes.get(i + 1) == Some(&b'\'') {
                i += 2;
                continue;
            }
            return Ok(i + 1);
        }
        i += 1;
    }
    Err("unterminated single-quoted string literal in pipe query".to_string())
}

fn skip_double_quoted(sql: &str, start: usize) -> Result<usize, String> {
    let bytes = sql.as_bytes();
    let mut i = start + 1;
    while i < bytes.len() {
        if bytes.get(i) == Some(&b'"') {
            if bytes.get(i + 1) == Some(&b'"') {
                i += 2;
                continue;
            }
            return Ok(i + 1);
        }
        i += 1;
    }
    Err("unterminated double-quoted identifier in pipe query".to_string())
}

fn skip_line_comment(sql: &str, start: usize) -> usize {
    let bytes = sql.as_bytes();
    let mut i = start + 2;
    while i < bytes.len() && bytes.get(i) != Some(&b'\n') {
        i += 1;
    }
    (i + 1).min(bytes.len())
}

fn skip_block_comment(sql: &str, start: usize) -> Result<usize, String> {
    let bytes = sql.as_bytes();
    let mut i = start + 2;
    let mut depth = 1usize;
    while i < bytes.len() {
        if bytes.get(i) == Some(&b'/') && bytes.get(i + 1) == Some(&b'*') {
            depth += 1;
            i += 2;
            continue;
        }
        if bytes.get(i) == Some(&b'*') && bytes.get(i + 1) == Some(&b'/') {
            depth -= 1;
            i += 2;
            if depth == 0 {
                return Ok(i);
            }
            continue;
        }
        i += 1;
    }
    Err("unterminated block comment in pipe query".to_string())
}

fn try_skip_dollar_quote(sql: &str, start: usize) -> Result<Option<usize>, String> {
    let bytes = sql.as_bytes();
    let mut tag_end = start + 1;
    while tag_end < bytes.len() {
        let b = bytes.get(tag_end).copied().unwrap_or(0);
        if b == b'$' {
            let tag = sql.get(start..=tag_end).unwrap_or("$$");
            let after_open = tag_end + 1;
            let rest = sql.get(after_open..).unwrap_or("");
            if let Some(rel_close) = rest.find(tag) {
                return Ok(Some(after_open + rel_close + tag.len()));
            }
            return Err(format!("unterminated dollar-quoted literal `{tag}` in pipe query"));
        }
        if !(b.is_ascii_alphanumeric() || b == b'_') {
            return Ok(None);
        }
        tag_end += 1;
    }
    Ok(None)
}

fn split_scalar_extend_item(item: &str) -> Option<(String, String, String)> {
    let as_pos = find_top_level_keyword(item, "AS")?;
    let expr_part = item.get(..as_pos)?.trim();
    let raw_alias = item.get(as_pos + 2..)?.trim();
    if expr_part.is_empty() || raw_alias.is_empty() {
        return None;
    }
    let clean_alias = unquote_ident(raw_alias);
    if clean_alias.is_empty() {
        return None;
    }
    Some((expr_part.to_string(), clean_alias, raw_alias.to_string()))
}

fn substitute_select_items(expr_list: &str, bindings: &[(String, String)]) -> String {
    if bindings.is_empty() {
        return expr_list.to_string();
    }
    let items = split_top_level_commas(expr_list);
    let rewritten: Vec<String> = items
        .into_iter()
        .map(|item| {
            let trimmed = item.trim();
            if let Some(as_pos) = find_top_level_keyword(trimmed, "AS") {
                let lhs = trimmed.get(..as_pos).unwrap_or("").trim();
                let rhs = trimmed.get(as_pos + 2..).unwrap_or("").trim();
                let expanded_lhs = substitute_standalone_idents(lhs, bindings);
                format!("{expanded_lhs} AS {rhs}")
            } else {
                let unquoted = unquote_ident(trimmed);
                if let Some((alias, expr)) = bindings.iter().find(|(a, _)| a.eq_ignore_ascii_case(&unquoted)) {
                    if trimmed.eq_ignore_ascii_case(alias) || unquoted.eq_ignore_ascii_case(alias) {
                        return format!("{expr} AS {}", quote_ident_if_needed(alias));
                    }
                }
                substitute_standalone_idents(trimmed, bindings)
            }
        })
        .collect();
    rewritten.join(", ")
}

fn substitute_standalone_idents(sql: &str, bindings: &[(String, String)]) -> String {
    if bindings.is_empty() {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len() + 16);
    let mut last = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        match b {
            b'\'' => {
                i = skip_single_quoted(sql, i).unwrap_or(bytes.len());
                continue;
            }
            b'"' => {
                i = skip_double_quoted(sql, i).unwrap_or(bytes.len());
                continue;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i = skip_line_comment(sql, i);
                continue;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = skip_block_comment(sql, i).unwrap_or(bytes.len());
                continue;
            }
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                let tok_start = i;
                while let Some(&nb) = bytes.get(i) {
                    if is_ident_byte(nb) {
                        i += 1;
                    } else {
                        break;
                    }
                }
                let prev_dot = tok_start > 0 && bytes.get(tok_start - 1) == Some(&b'.');
                let next_dot = bytes.get(i) == Some(&b'.');
                let mut k = i;
                while bytes.get(k).is_some_and(u8::is_ascii_whitespace) {
                    k += 1;
                }
                let next_call = bytes.get(k) == Some(&b'(');
                if !prev_dot && !next_dot && !next_call {
                    let word = sql.get(tok_start..i).unwrap_or("");
                    if let Some((_, replacement)) = bindings.iter().find(|(a, _)| a.eq_ignore_ascii_case(word)) {
                        out.push_str(sql.get(last..tok_start).unwrap_or(""));
                        out.push_str(replacement);
                        last = i;
                    }
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    out.push_str(sql.get(last..).unwrap_or(""));
    out
}

fn strip_wrapped_table_qualifiers(sql: &str, aliases: &[String]) -> String {
    if aliases.is_empty() {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut last = 0usize;
    let mut i = 0usize;

    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        match b {
            b'\'' => {
                i = skip_single_quoted(sql, i).unwrap_or(bytes.len());
                continue;
            }
            b'"' => {
                i = skip_double_quoted(sql, i).unwrap_or(bytes.len());
                continue;
            }
            b'-' if bytes.get(i + 1) == Some(&b'-') => {
                i = skip_line_comment(sql, i);
                continue;
            }
            b'/' if bytes.get(i + 1) == Some(&b'*') => {
                i = skip_block_comment(sql, i).unwrap_or(bytes.len());
                continue;
            }
            _ if b.is_ascii_alphabetic() || b == b'_' => {
                let tok_start = i;
                while let Some(&nb) = bytes.get(i) {
                    if is_ident_byte(nb) {
                        i += 1;
                    } else {
                        break;
                    }
                }
                let prev_dot = tok_start > 0 && bytes.get(tok_start - 1) == Some(&b'.');
                if !prev_dot && bytes.get(i) == Some(&b'.') {
                    let word = sql.get(tok_start..i).unwrap_or("");
                    let after_dot = bytes.get(i + 1).copied().unwrap_or(0);
                    if (after_dot.is_ascii_alphabetic() || after_dot == b'_' || after_dot == b'"')
                        && aliases.iter().any(|a| a.eq_ignore_ascii_case(word))
                    {
                        out.push_str(sql.get(last..tok_start).unwrap_or(""));
                        last = i + 1;
                        i += 1;
                    }
                }
                continue;
            }
            _ => {}
        }
        i += 1;
    }
    out.push_str(sql.get(last..).unwrap_or(""));
    out
}

fn extract_relation_alias(from_clause: &str) -> Option<String> {
    let trimmed = from_clause.trim();
    if trimmed.is_empty() {
        return None;
    }
    if let Some(as_pos) = find_top_level_keyword(trimmed, "AS") {
        let after = trimmed.get(as_pos + 2..)?.trim();
        let tok = scan_word_tokens(after).into_iter().next()?;
        if !is_clause_breaker(&tok) {
            return Some(unquote_ident(&tok));
        }
    }
    if !trimmed.starts_with('(') {
        let tokens = scan_word_tokens(trimmed);
        if let [_, second, ..] = tokens.as_slice() {
            if !is_clause_breaker(second) {
                return Some(unquote_ident(second));
            }
        }
    }
    None
}

fn extract_join_alias(join_clause: &str) -> Option<String> {
    let join_pos = find_top_level_keyword(join_clause, "JOIN")?;
    let after_join = join_clause.get(join_pos + 4..)?.trim();
    let target_end = find_top_level_keyword(after_join, "ON")
        .or_else(|| find_top_level_keyword(after_join, "USING"))
        .unwrap_or(after_join.len());
    let rel_part = after_join.get(..target_end)?.trim();
    extract_relation_alias(rel_part)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn union_and_union_all_with_from_and_select() {
        assert_eq!(
            desugar_pipe_query("FROM a |> UNION FROM b", None),
            Ok("SELECT * FROM ((SELECT * FROM a) UNION (SELECT * FROM b)) AS _pipe_1".to_string())
        );
        assert_eq!(
            desugar_pipe_query("FROM a |> UNION ALL FROM b", None),
            Ok("SELECT * FROM ((SELECT * FROM a) UNION ALL (SELECT * FROM b)) AS _pipe_1".to_string())
        );
        assert_eq!(
            desugar_pipe_query("FROM a |> UNION DISTINCT FROM b", None),
            Ok("SELECT * FROM ((SELECT * FROM a) UNION DISTINCT (SELECT * FROM b)) AS _pipe_1".to_string())
        );
        assert_eq!(
            desugar_pipe_query("FROM a |> UNION SELECT x FROM b", None),
            Ok("SELECT * FROM ((SELECT * FROM a) UNION (SELECT x FROM b)) AS _pipe_1".to_string())
        );
        assert_eq!(
            desugar_pipe_query("FROM a |> UNION VALUES (1, 2)", None),
            Ok("SELECT * FROM ((SELECT * FROM a) UNION (VALUES (1, 2))) AS _pipe_1".to_string())
        );
    }

    #[test]
    fn intersect_and_except_with_nested_pipe_and_table() {
        assert_eq!(
            desugar_pipe_query("FROM a |> INTERSECT (FROM b |> WHERE x > 1)", None),
            Ok("SELECT * FROM ((SELECT * FROM a) INTERSECT (SELECT * FROM b WHERE x > 1)) AS _pipe_1".to_string())
        );
        assert_eq!(
            desugar_pipe_query("FROM a |> EXCEPT ALL TABLE b", None),
            Ok("SELECT * FROM ((SELECT * FROM a) EXCEPT ALL (SELECT * FROM b)) AS _pipe_1".to_string())
        );
        assert_eq!(
            desugar_pipe_query("FROM a |> EXCEPT (SELECT x FROM b |> WHERE x > 0)", None),
            Ok(
                "SELECT * FROM ((SELECT * FROM a) EXCEPT (SELECT * FROM (SELECT x FROM b) AS _pipe_0 WHERE x > 0)) AS _pipe_1"
                    .to_string()
            )
        );
        assert_eq!(
            desugar_pipe_query("FROM a |> INTERSECT (SELECT 1) UNION (SELECT 2)", None),
            Ok("SELECT * FROM ((SELECT * FROM a) INTERSECT ((SELECT 1) UNION (SELECT 2))) AS _pipe_1".to_string())
        );
    }

    #[test]
    fn set_operations_compose_with_downstream_stages_and_chained_sets() {
        assert_eq!(
            desugar_pipe_query(
                "FROM a |> UNION ALL FROM b |> WHERE x > 10 |> ORDER BY x DESC |> LIMIT 5",
                None
            ),
            Ok(
                "SELECT * FROM ((SELECT * FROM a) UNION ALL (SELECT * FROM b)) AS _pipe_1 WHERE x > 10 ORDER BY x DESC LIMIT 5"
                    .to_string()
            )
        );
        assert_eq!(
            desugar_pipe_query(
                "FROM a |> SELECT id |> UNION (FROM b |> SELECT id) |> AGGREGATE COUNT(*) AS cnt",
                None
            ),
            Ok("SELECT COUNT(*) AS cnt FROM ((SELECT id FROM a) UNION (SELECT id FROM b)) AS _pipe_1".to_string())
        );
        assert_eq!(
            desugar_pipe_query("FROM a |> UNION FROM b |> EXCEPT FROM c", None),
            Ok(
                "SELECT * FROM ((SELECT * FROM ((SELECT * FROM a) UNION (SELECT * FROM b)) AS _pipe_1) EXCEPT (SELECT * FROM c)) AS _pipe_2"
                    .to_string()
            )
        );
    }

    #[test]
    fn set_operations_reject_missing_or_empty_rhs() {
        assert!(desugar_pipe_query("FROM a |> UNION", None).is_err());
        assert!(desugar_pipe_query("FROM a |> INTERSECT ALL", None).is_err());
        assert!(desugar_pipe_query("FROM a |> EXCEPT ()", None).is_err());
    }
}
