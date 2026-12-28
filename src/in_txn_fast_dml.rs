//! In-transaction & cached projected Primary-Key fast paths (`READ COMMITTED`
//! Read-after-Write `SELECT`, in-transaction PK `UPDATE`, and bounded async
//! worker execution for multi-statement OLTP / `pgbench` TPC-B transactions).
//!
//! Incorporates three core OLTP mechanisms:
//! 1. **O(1) Single-Key Own-Write Overlay**: `READ COMMITTED` point reads and
//!    updates inside an explicit `BEGIN ... COMMIT` consult `txn.staged_row_state`
//!    *before* touching RocksDB, returning uncommitted own-writes straight from
//!    RAM in `O(1)` without scanning `write_set` or reading SSTs.
//! 2. **Projected Column-Subset Decode**: Single-row PK point reads (`SELECT abalance ...`)
//!    decode only `(pk_col_idx ∪ projected_indices)` on `RowCache` misses, avoiding
//!    heap allocation of wide unprojected payload columns (`filler CHAR(84)`).
//! 3. **Bounded Worker Execution**: Keeps O(1) PK `UPDATE`, PK `SELECT`, fast
//!    `INSERT`, and small non-fsync `COMMIT`s on the async worker under
//!    `WorkerWrite` instead of bouncing every statement across `spawn_blocking`.

use std::rc::Rc;
use std::sync::Arc;

use dashmap::DashMap;

use crate::{sql, storage, EmbeddedDatabase, Error, FastSelectSpec, Result, Schema, Tuple, Value};

const MAX_CACHED_ENGINES: usize = 64;
const MAX_CACHED_PROJ_SELECTS: usize = 512;

#[derive(Clone)]
struct CachedProjectedPkSelect {
    select: Arc<FastSelectSpec>,
    /// Output column indices in the exact order requested by `SELECT ...` (`None` = `SELECT *`).
    output_indices: Option<Vec<usize>>,
    /// Sorted, deduplicated union of `pk_col_idx` and `output_indices` for partial row decode.
    decode_columns: Option<Vec<usize>>,
    output_schema: Arc<Schema>,
    stamp: (u64, u64),
}

type EngineProjCache = DashMap<String, Arc<CachedProjectedPkSelect>>;

static PROJ_PK_SELECT_CACHE: std::sync::OnceLock<DashMap<u64, Arc<EngineProjCache>>> = std::sync::OnceLock::new();

struct TlsProjSelectSlot {
    engine_id: u64,
    stamp: (u64, u64),
    stmt_id: u64,
    rhs_range: (usize, usize),
    template_key: String,
    entry: Rc<CachedProjectedPkSelect>,
}

thread_local! {
    static LAST_PROJ_PK_SELECT: std::cell::RefCell<Vec<TlsProjSelectSlot>> = const { std::cell::RefCell::new(Vec::new()) };
}

fn proj_select_cache_for_engine(engine_id: u64) -> Arc<EngineProjCache> {
    let outer = PROJ_PK_SELECT_CACHE.get_or_init(DashMap::new);
    if let Some(existing) = outer.get(&engine_id) {
        return Arc::clone(existing.value());
    }
    if outer.len() >= MAX_CACHED_ENGINES {
        outer.clear();
    }
    Arc::clone(
        outer
            .entry(engine_id)
            .or_insert_with(|| Arc::new(DashMap::new()))
            .value(),
    )
}

fn strip_ident_quotes(raw: &str) -> Option<&str> {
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

fn parse_col_ident<'a>(raw: &'a str, expected_table: &str) -> Option<&'a str> {
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.contains(char::is_whitespace) {
        return None;
    }
    if let Some(dot) = trimmed.find('.') {
        let qual = strip_ident_quotes(trimmed.get(..dot)?)?;
        let col = strip_ident_quotes(trimmed.get(dot + 1..)?)?;
        if col.contains('.') || !qual.eq_ignore_ascii_case(expected_table) {
            return None;
        }
        Some(col)
    } else {
        strip_ident_quotes(trimmed)
    }
}

fn parse_pk_select_shape(sql: &str) -> Option<(Option<Vec<&str>>, &str, &str, &str)> {
    let trimmed = sql.trim();
    let trimmed = trimmed.strip_suffix(';').unwrap_or(trimmed).trim();
    if trimmed.len() < 14 || !trimmed.as_bytes().get(..6)?.eq_ignore_ascii_case(b"SELECT") {
        return None;
    }
    let after_select = trimmed.get(6..)?.strip_prefix(char::is_whitespace)?.trim_start();
    let from_pos = EmbeddedDatabase::find_sql_keyword(after_select, b"FROM")?;
    let select_list = after_select.get(..from_pos)?.trim();
    if select_list.is_empty()
        || EmbeddedDatabase::contains_sql_keyword(select_list, b"DISTINCT")
        || EmbeddedDatabase::contains_sql_keyword(select_list, b"AS")
    {
        return None;
    }

    let after_from = after_select
        .get(from_pos + 4..)?
        .strip_prefix(char::is_whitespace)?
        .trim_start();
    let after_from_trimmed = after_from.trim_start();
    let after_from_unqualified = if let Some(after_q) = after_from_trimmed.strip_prefix('"') {
        if let Some(dot_rest) = after_q
            .get(..8)
            .filter(|p| p.eq_ignore_ascii_case("public\"."))
            .and_then(|_| after_q.get(8..))
        {
            dot_rest.trim_start()
        } else {
            after_from_trimmed
        }
    } else if after_from_trimmed
        .as_bytes()
        .get(..7)
        .is_some_and(|p| p.eq_ignore_ascii_case(b"public."))
    {
        after_from_trimmed.get(7..)?.trim_start()
    } else {
        after_from_trimmed
    };
    let (raw_table_name, rest) = EmbeddedDatabase::fast_split_table_name(after_from_unqualified)?;
    let table_name = strip_ident_quotes(raw_table_name)?;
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

    let cols_opt = if select_list == "*" {
        None
    } else {
        if select_list.bytes().any(|b| {
            matches!(
                b,
                b'(' | b')' | b'*' | b'\'' | b'+' | b'-' | b'/' | b'%' | b':' | b'[' | b']' | b';'
            )
        }) {
            return None;
        }
        let mut cols = Vec::new();
        for item in select_list.split(',') {
            let c = parse_col_ident(item, table_name)?;
            if c.eq_ignore_ascii_case("distinct") {
                return None;
            }
            cols.push(c);
        }
        if cols.is_empty() {
            return None;
        }
        Some(cols)
    };

    let rest_ws = rest.trim_start();
    if rest_ws.len() < 6 || !rest_ws.as_bytes().get(..5)?.eq_ignore_ascii_case(b"WHERE") {
        return None;
    }
    let where_clause = rest_ws.get(5..)?.strip_prefix(char::is_whitespace)?.trim();
    if where_clause.is_empty()
        || where_clause.contains('(')
        || where_clause.contains(')')
        || EmbeddedDatabase::contains_sql_keyword(where_clause, b"AND")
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
    {
        return None;
    }

    let eq_pos = where_clause.find('=')?;
    let lhs = where_clause.get(..eq_pos)?;
    let rhs = where_clause.get(eq_pos + 1..)?.trim();
    if rhs.is_empty() || rhs.starts_with('=') || rhs.contains('=') || lhs.ends_with(['!', '<', '>']) {
        return None;
    }
    let pk_col = parse_col_ident(lhs, table_name)?;
    if pk_col.is_empty() {
        return None;
    }
    Some((cols_opt, table_name, pk_col, rhs))
}

impl EmbeddedDatabase {
    #[inline]
    fn split_pk_select_template_and_rhs(sql: &str) -> Option<(&str, &str)> {
        let trimmed = sql.trim();
        let trimmed = trimmed.strip_suffix(';').unwrap_or(trimmed).trim();
        let eq_pos = trimmed.rfind('=')?;
        let before_eq = trimmed.get(..eq_pos)?;
        if before_eq.ends_with(['!', '<', '>', '=']) {
            return None;
        }
        let template_key = trimmed.get(..=eq_pos)?;
        let rhs = trimmed.get(eq_pos + 1..)?.trim();
        if rhs.is_empty()
            || rhs.contains('(')
            || rhs.contains(')')
            || rhs.contains(';')
            || rhs.contains(char::is_whitespace)
        {
            return None;
        }
        Some((template_key, rhs))
    }

    fn resolve_cached_pk_select<'a>(
        &self,
        sql: &'a str,
        stmt_id: u64,
    ) -> Option<Result<(Rc<CachedProjectedPkSelect>, &'a str)>> {
        let engine_id = self.storage.instance_id();
        let current_stamp = (self.wire_plan_epoch(), self.storage.schema_generation());

        if stmt_id != 0 {
            if let Some((tls_hit, rhs_range)) = LAST_PROJ_PK_SELECT.with(|cell| {
                let mut entries = cell.borrow_mut();
                let pos = entries.iter().position(|s| {
                    s.stmt_id == stmt_id
                        && s.engine_id == engine_id
                        && s.stamp == current_stamp
                        && s.entry.select.layout.is_current()
                })?;
                if pos != 0 {
                    entries.swap(0, pos);
                }
                entries.first().map(|s| (Rc::clone(&s.entry), s.rhs_range))
            }) {
                if let Some(rhs) = sql.get(rhs_range.0..rhs_range.1) {
                    if self
                        .tenant_manager
                        .should_apply_rls(&tls_hit.select.table_name, "SELECT")
                        || self.shard_declines_fast_read(&tls_hit.select.table_name)
                    {
                        return None;
                    }
                    tls_hit.select.layout.record();
                    return Some(Ok((tls_hit, rhs)));
                }
            }
        }

        let (template_key, rhs) = Self::split_pk_select_template_and_rhs(sql)?;
        let rhs_off = (rhs.as_ptr() as usize).saturating_sub(sql.as_ptr() as usize);
        let rhs_range = (rhs_off, rhs_off.saturating_add(rhs.len()));

        if let Some(tls_hit) = LAST_PROJ_PK_SELECT.with(|cell| {
            let mut entries = cell.borrow_mut();
            let pos = entries.iter().position(|s| {
                s.engine_id == engine_id
                    && s.stamp == current_stamp
                    && s.template_key == template_key
                    && s.entry.select.layout.is_current()
            })?;
            if let Some(slot) = entries.get_mut(pos) {
                if stmt_id != 0 {
                    slot.stmt_id = stmt_id;
                    slot.rhs_range = rhs_range;
                }
            }
            if pos != 0 {
                entries.swap(0, pos);
            }
            entries.first().map(|s| Rc::clone(&s.entry))
        }) {
            if self
                .tenant_manager
                .should_apply_rls(&tls_hit.select.table_name, "SELECT")
                || self.shard_declines_fast_read(&tls_hit.select.table_name)
            {
                return None;
            }
            tls_hit.select.layout.record();
            return Some(Ok((tls_hit, rhs)));
        }

        let clone_private_entry = |src: &CachedProjectedPkSelect| -> Rc<CachedProjectedPkSelect> {
            let mut sel = (*src.select).clone();
            sel.schema = Arc::new((*sel.schema).clone());
            Rc::new(CachedProjectedPkSelect {
                select: Arc::new(sel),
                output_indices: src.output_indices.clone(),
                decode_columns: src.decode_columns.clone(),
                output_schema: Arc::new((*src.output_schema).clone()),
                stamp: src.stamp,
            })
        };

        let store_tls_entry = |private_entry: &Rc<CachedProjectedPkSelect>| {
            LAST_PROJ_PK_SELECT.with(|cell| {
                let mut entries = cell.borrow_mut();
                entries.retain(|s| {
                    !(s.engine_id == engine_id
                        && (s.template_key == template_key || (stmt_id != 0 && s.stmt_id == stmt_id)))
                });
                if entries.len() >= 4 {
                    entries.pop();
                }
                entries.insert(
                    0,
                    TlsProjSelectSlot {
                        engine_id,
                        stamp: current_stamp,
                        stmt_id,
                        rhs_range,
                        template_key: template_key.to_string(),
                        entry: Rc::clone(private_entry),
                    },
                );
            });
        };

        let cache = proj_select_cache_for_engine(engine_id);
        if let Some(hit) = cache.get(template_key) {
            if hit.stamp == current_stamp && hit.select.layout.is_current() {
                if self.tenant_manager.should_apply_rls(&hit.select.table_name, "SELECT")
                    || self.shard_declines_fast_read(&hit.select.table_name)
                {
                    return None;
                }
                hit.select.layout.record();
                let private_entry = clone_private_entry(hit.value());
                store_tls_entry(&private_entry);
                return Some(Ok((private_entry, rhs)));
            }
        }

        let (cols_opt, table_name, pk_col, parsed_rhs) = parse_pk_select_shape(sql)?;
        if parsed_rhs != rhs {
            return None;
        }
        let spec = match self.fast_select_spec(table_name, pk_col)? {
            Ok(s) => s,
            Err(e) => return Some(Err(e)),
        };
        if self.tenant_manager.should_apply_rls(&spec.table_name, "SELECT")
            || self.shard_declines_fast_read(&spec.table_name)
        {
            return None;
        }
        if !matches!(
            self.storage.cached_table_kind(table_name),
            Ok(storage::TableKind::Table)
        ) {
            return None;
        }

        let (output_indices, decode_columns, output_schema) = match cols_opt {
            None => (None, None, Arc::clone(&spec.schema)),
            Some(col_names) => {
                let mut out_idx = Vec::with_capacity(col_names.len());
                let mut proj_cols = Vec::with_capacity(col_names.len());
                for name in &col_names {
                    let idx = spec.schema.get_column_index(name)?;
                    let col = spec.schema.columns.get(idx)?.clone();
                    out_idx.push(idx);
                    proj_cols.push(col);
                }
                let mut dec = Vec::with_capacity(out_idx.len() + 1);
                dec.push(spec.pk_col_idx);
                dec.extend_from_slice(&out_idx);
                dec.sort_unstable();
                dec.dedup();
                let partial_dec = (dec.len() < spec.schema.columns.len()).then_some(dec);
                (Some(out_idx), partial_dec, Arc::new(Schema::new(proj_cols)))
            }
        };

        let entry = Arc::new(CachedProjectedPkSelect {
            select: spec,
            output_indices,
            decode_columns,
            output_schema,
            stamp: current_stamp,
        });
        if cache.len() >= MAX_CACHED_PROJ_SELECTS {
            cache.clear();
        }
        cache.insert(template_key.to_string(), Arc::clone(&entry));
        let private_entry = clone_private_entry(&entry);
        store_tls_entry(&private_entry);
        Some(Ok((private_entry, rhs)))
    }

    #[inline]
    fn project_pk_select_into(row: Tuple, output_indices: Option<&[usize]>, out_vals: &mut Vec<Value>) -> bool {
        let Some(indices) = output_indices else {
            *out_vals = row.values;
            return true;
        };
        out_vals.clear();
        out_vals.reserve(indices.len());
        for &idx in indices {
            let Some(v) = row.values.get(idx) else {
                out_vals.clear();
                return false;
            };
            out_vals.push(v.clone());
        }
        true
    }

    #[allow(clippy::too_many_arguments)]
    fn try_cached_pk_select_autocommit_inner(
        &self,
        sql: &str,
        params: Option<&[Value]>,
        stmt_id: u64,
        caller_has_temp_tables: bool,
        out_vals: &mut Vec<Value>,
        mut out_schema: Option<&mut Option<Arc<Schema>>>,
        mut out_row_id: Option<&mut Option<u64>>,
    ) -> Option<Result<bool>> {
        if self.in_transaction()
            || self.storage.is_branch_active()
            || self.storage.has_any_inherits()
            || self.storage.has_any_rules()
            || self.current_schema_is_set()
            || self.has_effective_tenant_context()
            || caller_has_temp_tables
        {
            return None;
        }
        let (cached, rhs) = match self.resolve_cached_pk_select(sql, stmt_id)? {
            Ok(c) => c,
            Err(e) => return Some(Err(e)),
        };
        let spec = &cached.select;
        let pk_value = match params {
            Some(p) => match Self::fast_param_or_literal_value(rhs, p, &spec.pk_data_type)? {
                Ok(v) => v,
                Err(e) => return Some(Err(e)),
            },
            None => Self::fast_parse_pk_probe_value(rhs, &spec.pk_data_type)?,
        };
        if matches!(pk_value, Value::Numeric(_) | Value::Null) {
            return None;
        }

        let Some(row_id) = self
            .storage
            .art_indexes()
            .pk_index_lookup_value(&spec.table_name, &pk_value)
        else {
            return if self.fast_lookup_miss_is_authoritative(&spec.table_name) {
                out_vals.clear();
                if let Some(s) = out_schema.as_deref_mut() {
                    *s = Some(Arc::clone(&cached.output_schema));
                }
                Some(Ok(false))
            } else {
                None
            };
        };

        if let Some(ref out_indices) = cached.output_indices {
            if self.storage.implicit_smfi().try_project_pk_row_into(
                &self.storage,
                &spec.table_name,
                &spec.schema,
                row_id,
                spec.pk_col_idx,
                &pk_value,
                out_indices,
                out_vals,
            ) {
                if let Some(s) = out_schema.as_deref_mut() {
                    *s = Some(Arc::clone(&cached.output_schema));
                }
                if let Some(rid) = out_row_id.as_deref_mut() {
                    *rid = Some(row_id);
                }
                return Some(Ok(true));
            }
            if self.fast_lookup_miss_is_authoritative(&spec.table_name) {
                if let Some(proj_res) = self.storage.row_locks().peek_escrow_committed_projected(
                    &spec.table_name,
                    row_id,
                    self.storage.schema_generation(),
                    spec.pk_col_idx,
                    out_indices,
                    out_vals,
                ) {
                    match proj_res {
                        Ok(pk_col_val) => {
                            if !Self::fast_value_matches_probed_pk(&pk_col_val, &pk_value) {
                                out_vals.clear();
                                return None;
                            }
                            if let Some(s) = out_schema.as_deref_mut() {
                                *s = Some(Arc::clone(&cached.output_schema));
                            }
                            if let Some(rid) = out_row_id.as_deref_mut() {
                                *rid = None;
                            }
                            return Some(Ok(true));
                        }
                        Err(e) => return Some(Err(e)),
                    }
                }
            }
        }

        let fetched = if self.config.storage.memory_only {
            self.storage.get_row_by_id(&spec.table_name, row_id, &spec.schema)
        } else {
            self.storage.get_row_by_id_projected(
                &spec.table_name,
                row_id,
                &spec.schema,
                None,
                cached.decode_columns.as_deref(),
            )
        };
        let row = match fetched {
            Ok(Some(r)) => r,
            Ok(None) => {
                return if self.fast_lookup_miss_is_authoritative(&spec.table_name) {
                    out_vals.clear();
                    if let Some(s) = out_schema.as_deref_mut() {
                        *s = Some(Arc::clone(&cached.output_schema));
                    }
                    Some(Ok(false))
                } else {
                    None
                };
            }
            Err(e) => return Some(Err(e)),
        };
        if !Self::fast_row_matches_probed_pk(&row, spec.pk_col_idx, &pk_value) {
            return None;
        }
        if let Some(ref out_indices) = cached.output_indices {
            self.storage.implicit_smfi().observe_projected_cache_miss(
                &self.storage,
                &spec.table_name,
                &spec.schema,
                Some(spec.pk_col_idx),
                out_indices,
            );
        }
        let fetched_rid = row.row_id;
        if !Self::project_pk_select_into(row, cached.output_indices.as_deref(), out_vals) {
            return None;
        }
        if let Some(s) = out_schema.as_deref_mut() {
            *s = Some(Arc::clone(&cached.output_schema));
        }
        if let Some(rid) = out_row_id.as_deref_mut() {
            *rid = fetched_rid;
        }
        Some(Ok(true))
    }

    /// Cached autocommit PK point-select writing directly into `out_vals` (zero `Vec<Tuple>` / `Arc<Schema>` clones).
    pub(crate) fn try_cached_pk_select_autocommit_into(
        &self,
        sql: &str,
        params: &[Value],
        stmt_id: u64,
        caller_has_temp_tables: bool,
        out_vals: &mut Vec<Value>,
    ) -> Option<Result<bool>> {
        self.try_cached_pk_select_autocommit_inner(
            sql,
            Some(params),
            stmt_id,
            caller_has_temp_tables,
            out_vals,
            None,
            None,
        )
    }

    /// Cached autocommit PK point-select with partial column decode (skips decoding
    /// unprojected wide columns like `filler CHAR(84)` on `RowCache` misses).
    pub(crate) fn try_cached_pk_select_autocommit(
        &self,
        sql: &str,
        params: Option<&[Value]>,
    ) -> Option<Result<(Vec<Tuple>, Arc<Schema>)>> {
        let mut out_vals = Vec::new();
        let mut schema_opt = None;
        let mut row_id_opt = None;
        let res = self.try_cached_pk_select_autocommit_inner(
            sql,
            params,
            0,
            crate::sql::temp_tables::caller_holds_temp_tables(),
            &mut out_vals,
            Some(&mut schema_opt),
            Some(&mut row_id_opt),
        )?;
        Some(res.and_then(|has_row| {
            let schema = schema_opt.ok_or_else(|| Error::storage("Missing cached PK select schema"))?;
            if has_row {
                Ok((
                    vec![Tuple {
                        values: out_vals,
                        row_id: row_id_opt,
                        branch_id: None,
                    }],
                    schema,
                ))
            } else {
                Ok((Vec::new(), schema))
            }
        }))
    }

    #[allow(clippy::too_many_arguments)]
    fn try_session_txn_fast_select_inner(
        &self,
        sql: &str,
        params: Option<&[Value]>,
        stmt_id: u64,
        txn: &storage::Transaction,
        caller_has_temp_tables: bool,
        out_vals: &mut Vec<Value>,
        mut out_schema: Option<&mut Option<Arc<Schema>>>,
        mut out_row_id: Option<&mut Option<u64>>,
    ) -> Option<Result<bool>> {
        if txn.validates_writes()
            || txn.serializable_txn().is_some()
            || txn.existing_ddl_journal().is_some_and(|j| !j.is_empty())
            || txn.is_on_branch()
            || self.storage.is_branch_active()
            || self.storage.has_any_inherits()
            || self.storage.has_any_rules()
            || self.has_effective_tenant_context()
            || self.current_schema_is_set()
            || caller_has_temp_tables
        {
            return None;
        }
        let (cached, rhs) = match self.resolve_cached_pk_select(sql, stmt_id)? {
            Ok(c) => c,
            Err(e) => return Some(Err(e)),
        };
        let spec = &cached.select;
        let pk_value = match params {
            Some(p) => match Self::fast_param_or_literal_value(rhs, p, &spec.pk_data_type)? {
                Ok(v) => v,
                Err(e) => return Some(Err(e)),
            },
            None => Self::fast_parse_pk_probe_value(rhs, &spec.pk_data_type)?,
        };
        if matches!(pk_value, Value::Numeric(_) | Value::Null) {
            return None;
        }

        let Some(row_id) = self
            .storage
            .art_indexes()
            .pk_index_lookup_value(&spec.table_name, &pk_value)
        else {
            if !self
                .storage
                .has_foreign_uncommitted_pk_removals_for_table(&spec.table_name, txn)
            {
                out_vals.clear();
                if let Some(s) = out_schema.as_deref_mut() {
                    *s = Some(Arc::clone(&cached.output_schema));
                }
                return Some(Ok(false));
            }
            return None;
        };
        if txn.is_row_masked_by_ddl(&spec.table_name, row_id) {
            return None;
        }

        // O(1) Read-after-Write overlay: check escrow deltas FIRST when untouched by write_set/insert_log
        // so single-row `UPDATE t SET c = c + $1; SELECT c FROM t` stays in RAM with zero RocksDB I/O.
        if txn.has_staged_deltas() && !txn.has_write_set_or_insert_for_row(&spec.table_name, row_id) {
            if let Some((delta_col_idx, is_int4, net_delta, _)) =
                txn.net_staged_delta_for_row_up_to(&spec.table_name, row_id, None)
            {
                let schema_gen = self.storage.schema_generation();
                if let Some(ref out_indices) = cached.output_indices {
                    if let Some(proj_res) = self.storage.row_locks().peek_escrow_cached_projected(
                        &spec.table_name,
                        row_id,
                        schema_gen,
                        spec.pk_col_idx,
                        delta_col_idx,
                        is_int4,
                        net_delta,
                        out_indices,
                        out_vals,
                    ) {
                        match proj_res {
                            Ok(pk_col_val) => {
                                if !Self::fast_value_matches_probed_pk(&pk_col_val, &pk_value) {
                                    out_vals.clear();
                                    return None;
                                }
                                if let Some(s) = out_schema.as_deref_mut() {
                                    *s = Some(Arc::clone(&cached.output_schema));
                                }
                                if let Some(rid) = out_row_id.as_deref_mut() {
                                    *rid = None;
                                }
                                return Some(Ok(true));
                            }
                            Err(e) => return Some(Err(e)),
                        }
                    }
                    out_vals.clear();
                    if self.storage.implicit_smfi().try_project_pk_row_into(
                        &self.storage,
                        &spec.table_name,
                        &spec.schema,
                        row_id,
                        spec.pk_col_idx,
                        &pk_value,
                        out_indices,
                        out_vals,
                    ) {
                        let mut mismatch = false;
                        for (slot, &col_idx) in out_vals.iter_mut().zip(out_indices.iter()) {
                            if col_idx == delta_col_idx {
                                match (&*slot, is_int4) {
                                    (Value::Int4(v), true) => {
                                        match storage::row_locks::apply_escrow_delta_checked(
                                            i64::from(*v),
                                            true,
                                            net_delta,
                                        ) {
                                            Ok(new_v) => {
                                                let Ok(i32_v) = i32::try_from(new_v) else {
                                                    mismatch = true;
                                                    break;
                                                };
                                                *slot = Value::Int4(i32_v);
                                            }
                                            Err(e) => return Some(Err(e)),
                                        }
                                    }
                                    (Value::Int8(v), false) => {
                                        match storage::row_locks::apply_escrow_delta_checked(*v, false, net_delta) {
                                            Ok(new_v) => *slot = Value::Int8(new_v),
                                            Err(e) => return Some(Err(e)),
                                        }
                                    }
                                    _ => {
                                        mismatch = true;
                                        break;
                                    }
                                }
                            }
                        }
                        if mismatch {
                            out_vals.clear();
                            return None;
                        }
                        if let Some(s) = out_schema.as_deref_mut() {
                            *s = Some(Arc::clone(&cached.output_schema));
                        }
                        if let Some(rid) = out_row_id.as_deref_mut() {
                            *rid = None;
                        }
                        return Some(Ok(true));
                    }
                }
                if let Some(mut row) =
                    self.storage
                        .row_locks()
                        .peek_escrow_cached_tuple(&spec.table_name, row_id, schema_gen)
                {
                    if let Err(e) =
                        storage::Transaction::apply_delta_to_tuple(&mut row, delta_col_idx, is_int4, net_delta)
                    {
                        return Some(Err(e));
                    }
                    if !Self::fast_row_matches_probed_pk(&row, spec.pk_col_idx, &pk_value) {
                        return None;
                    }
                    let rid_val = row.row_id;
                    if !Self::project_pk_select_into(row, cached.output_indices.as_deref(), out_vals) {
                        return None;
                    }
                    if let Some(s) = out_schema.as_deref_mut() {
                        *s = Some(Arc::clone(&cached.output_schema));
                    }
                    if let Some(rid) = out_row_id.as_deref_mut() {
                        *rid = rid_val;
                    }
                    return Some(Ok(true));
                }
                let mut row = match self.storage.get_row_by_id(&spec.table_name, row_id, &spec.schema) {
                    Ok(Some(r)) => r,
                    Ok(None) => {
                        out_vals.clear();
                        if let Some(s) = out_schema.as_deref_mut() {
                            *s = Some(Arc::clone(&cached.output_schema));
                        }
                        return Some(Ok(false));
                    }
                    Err(e) => return Some(Err(e)),
                };
                if let Err(e) = storage::Transaction::apply_delta_to_tuple(&mut row, delta_col_idx, is_int4, net_delta)
                {
                    return Some(Err(e));
                }
                if !Self::fast_row_matches_probed_pk(&row, spec.pk_col_idx, &pk_value) {
                    return None;
                }
                let rid_val = row.row_id;
                if !Self::project_pk_select_into(row, cached.output_indices.as_deref(), out_vals) {
                    return None;
                }
                if let Some(s) = out_schema.as_deref_mut() {
                    *s = Some(Arc::clone(&cached.output_schema));
                }
                if let Some(rid) = out_row_id.as_deref_mut() {
                    *rid = rid_val;
                }
                return Some(Ok(true));
            }
        }

        // Check `txn`'s own write-set & insert-log FIRST!
        match txn.staged_row_state(&spec.table_name, row_id) {
            Ok(Some(None)) => {
                out_vals.clear();
                if let Some(s) = out_schema.as_deref_mut() {
                    *s = Some(Arc::clone(&cached.output_schema));
                }
                return Some(Ok(false));
            }
            Ok(Some(Some(mut own_row))) => {
                let width = spec.schema.columns.len();
                if own_row.values.len() != width {
                    if let Err(e) = self.storage.shape_row(&spec.table_name, width, &mut own_row) {
                        return Some(Err(e));
                    }
                }
                if !Self::fast_row_matches_probed_pk(&own_row, spec.pk_col_idx, &pk_value) {
                    return None;
                }
                let rid_val = own_row.row_id;
                if !Self::project_pk_select_into(own_row, cached.output_indices.as_deref(), out_vals) {
                    return None;
                }
                if let Some(s) = out_schema.as_deref_mut() {
                    *s = Some(Arc::clone(&cached.output_schema));
                }
                if let Some(rid) = out_row_id.as_deref_mut() {
                    *rid = rid_val;
                }
                return Some(Ok(true));
            }
            Ok(None) => {}
            Err(e) => return Some(Err(e)),
        }

        if let Some(ref out_indices) = cached.output_indices {
            if self.storage.implicit_smfi().try_project_pk_row_into(
                &self.storage,
                &spec.table_name,
                &spec.schema,
                row_id,
                spec.pk_col_idx,
                &pk_value,
                out_indices,
                out_vals,
            ) {
                if let Some(s) = out_schema.as_deref_mut() {
                    *s = Some(Arc::clone(&cached.output_schema));
                }
                if let Some(rid) = out_row_id.as_deref_mut() {
                    *rid = Some(row_id);
                }
                return Some(Ok(true));
            }
            if self.fast_lookup_miss_is_authoritative(&spec.table_name) {
                if let Some(proj_res) = self.storage.row_locks().peek_escrow_committed_projected(
                    &spec.table_name,
                    row_id,
                    self.storage.schema_generation(),
                    spec.pk_col_idx,
                    out_indices,
                    out_vals,
                ) {
                    match proj_res {
                        Ok(pk_col_val) => {
                            if !Self::fast_value_matches_probed_pk(&pk_col_val, &pk_value) {
                                out_vals.clear();
                                return None;
                            }
                            if let Some(s) = out_schema.as_deref_mut() {
                                *s = Some(Arc::clone(&cached.output_schema));
                            }
                            if let Some(rid) = out_row_id.as_deref_mut() {
                                *rid = None;
                            }
                            return Some(Ok(true));
                        }
                        Err(e) => return Some(Err(e)),
                    }
                }
            }
        }

        // Untouched by `txn`: read committed storage directly (projected decode on cache miss).
        let fetched = self.storage.get_row_by_id_projected(
            &spec.table_name,
            row_id,
            &spec.schema,
            None,
            cached.decode_columns.as_deref(),
        );
        let row = match fetched {
            Ok(Some(r)) => r,
            Ok(None) => {
                if !self
                    .storage
                    .has_foreign_uncommitted_pk_removals_for_table(&spec.table_name, txn)
                {
                    out_vals.clear();
                    if let Some(s) = out_schema.as_deref_mut() {
                        *s = Some(Arc::clone(&cached.output_schema));
                    }
                    return Some(Ok(false));
                }
                return None;
            }
            Err(e) => return Some(Err(e)),
        };
        if !Self::fast_row_matches_probed_pk(&row, spec.pk_col_idx, &pk_value) {
            return None;
        }
        if let Some(ref out_indices) = cached.output_indices {
            self.storage.implicit_smfi().observe_projected_cache_miss(
                &self.storage,
                &spec.table_name,
                &spec.schema,
                Some(spec.pk_col_idx),
                out_indices,
            );
        }
        let rid_val = row.row_id;
        if !Self::project_pk_select_into(row, cached.output_indices.as_deref(), out_vals) {
            return None;
        }
        if let Some(s) = out_schema.as_deref_mut() {
            *s = Some(Arc::clone(&cached.output_schema));
        }
        if let Some(rid) = out_row_id.as_deref_mut() {
            *rid = rid_val;
        }
        Some(Ok(true))
    }

    /// Zero-allocation in-transaction `READ COMMITTED` PK point `SELECT` writing directly into `out_vals`.
    #[inline]
    pub(crate) fn try_session_txn_fast_select_into(
        &self,
        sql: &str,
        params: &[Value],
        stmt_id: u64,
        txn: &storage::Transaction,
        caller_has_temp_tables: bool,
        out_vals: &mut Vec<Value>,
    ) -> Option<Result<bool>> {
        self.try_session_txn_fast_select_inner(
            sql,
            Some(params),
            stmt_id,
            txn,
            caller_has_temp_tables,
            out_vals,
            None,
            None,
        )
    }

    /// Fast `READ COMMITTED` in-transaction PK point `SELECT` returning `(rows, schema)`,
    /// supporting both literal (`params = None`) and parameterized (`params = Some(...)`)
    /// forms with `O(1)` own-write overlay (`txn.staged_row_state` consulted *before* RocksDB).
    pub(crate) fn try_session_txn_fast_select_with_schema(
        &self,
        sql: &str,
        params: Option<&[Value]>,
        txn: &storage::Transaction,
    ) -> Option<Result<(Vec<Tuple>, Arc<Schema>)>> {
        let mut out_vals = Vec::new();
        let mut schema_opt = None;
        let mut row_id_opt = None;
        let res = self.try_session_txn_fast_select_inner(
            sql,
            params,
            0,
            txn,
            crate::sql::temp_tables::caller_holds_temp_tables(),
            &mut out_vals,
            Some(&mut schema_opt),
            Some(&mut row_id_opt),
        )?;
        Some(res.and_then(|has_row| {
            let schema = schema_opt.ok_or_else(|| Error::storage("Missing cached in-txn PK select schema"))?;
            if has_row {
                Ok((
                    vec![Tuple {
                        values: out_vals,
                        row_id: row_id_opt,
                        branch_id: None,
                    }],
                    schema,
                ))
            } else {
                Ok((Vec::new(), schema))
            }
        }))
    }

    /// Fast `READ COMMITTED` in-transaction PK point `SELECT` with parameters.
    #[inline]
    pub(crate) fn try_session_txn_fast_select_params(
        &self,
        sql: &str,
        params: &[Value],
        txn: &storage::Transaction,
    ) -> Option<Result<Vec<Tuple>>> {
        self.try_session_txn_fast_select_with_schema(sql, Some(params), txn)
            .map(|res| res.map(|(rows, _)| rows))
    }

    fn try_escrow_param_update(
        &self,
        spec: &crate::FastParamUpdateSpec,
        row_id: u64,
        pk_ref: &Value,
        params: &[Value],
        txn: &storage::Transaction,
    ) -> Option<Result<u64>> {
        let esc = spec.escrow_arith.as_ref()?;
        if (!esc.affected_manual_indexes.is_empty() && storage::ddl_journal::current_non_empty().is_some())
            || txn.records_dirty_history()
            || txn.has_write_set_or_insert_for_row(&spec.table_name, row_id)
            || self
                .storage
                .has_foreign_uncommitted_pk_removals_for_table(&spec.table_name, txn)
            || self.storage.should_track_tenant_cdc_for_table(&spec.table_name)
        {
            return None;
        }
        let row_locks = self.storage.row_locks();
        let delta_val = match Self::fast_eval_param_expr(&esc.delta_expr, params)? {
            Ok(v) => v,
            Err(e) => return Some(Err(e)),
        };
        if matches!(delta_val, Value::Null) {
            return None;
        }
        let raw_delta = match delta_val {
            Value::Int2(v) => i64::from(v),
            Value::Int4(v) => i64::from(v),
            Value::Int8(v) => v,
            _ => return None,
        };
        let delta = if esc.negate {
            raw_delta.checked_neg()?
        } else {
            raw_delta
        };
        let schema_gen = self.storage.schema_generation();
        let outcome = match row_locks.try_claim_escrow(
            txn.transaction_id(),
            &spec.table_name,
            row_id,
            esc.col_idx,
            esc.is_int4,
            delta,
            schema_gen,
            || {
                let Some((tup_opt, raw, maybe_val, val_off)) = self.storage.load_row_for_escrow_scalar(
                    &spec.table_name,
                    row_id,
                    &spec.schema,
                    Some((spec.pk_col_idx, pk_ref)),
                    esc.col_idx,
                    esc.is_int4,
                )?
                else {
                    return Ok(None);
                };
                Ok(Some((tup_opt, raw, maybe_val, val_off)))
            },
        ) {
            Ok(outcome) => outcome,
            Err(e) => return Some(Err(e)),
        };
        match outcome {
            storage::row_locks::EscrowClaimOutcome::Claimed { pos_added, neg_added } => {
                let delta_rec = storage::StagedEscrowDelta {
                    table_name: spec.table_name.clone(),
                    schema: Arc::clone(&spec.schema),
                    row_id,
                    col_idx: esc.col_idx,
                    is_int4: esc.is_int4,
                    delta,
                    pos_added,
                    neg_added,
                    schema_gen,
                    affected_manual_indexes: Arc::clone(&esc.affected_manual_indexes),
                };
                if let Err(e) = txn.stage_escrow_delta(delta_rec) {
                    row_locks.release_escrow_claim(
                        txn.transaction_id(),
                        storage::row_locks::RowKey::new(&spec.table_name, row_id),
                        pos_added,
                        neg_added,
                        true,
                    );
                    return Some(Err(e));
                }
                Some(Ok(1))
            }
            storage::row_locks::EscrowClaimOutcome::RowMissing => Some(Ok(0)),
            storage::row_locks::EscrowClaimOutcome::Fallback => None,
        }
    }

    /// Fast `READ COMMITTED` in-transaction PK `UPDATE` using a pre-cached spec (no `LogicalPlan`).
    pub(crate) fn try_session_txn_fast_update_params_cached(
        &self,
        sql: &str,
        params: &[Value],
        txn: &storage::Transaction,
    ) -> Option<Result<u64>> {
        if txn.validates_writes()
            || txn.serializable_txn().is_some()
            || txn.is_read_only_mode()
            || txn.existing_ddl_journal().is_some_and(|j| !j.is_empty())
            || txn.is_on_branch()
            || self.storage.is_branch_active()
            || self.storage.has_any_inherits()
            || self.storage.has_any_rules()
            || self.has_effective_tenant_context()
            || self.shared_sql_cache_bypassed()
        {
            return None;
        }
        let gen_before = self.storage.schema_generation();
        let spec = self.cached_fast_param_update_spec(sql)?;
        if self.tenant_manager.should_apply_rls(&spec.table_name, "UPDATE")
            || self.trigger_registry.has_triggers_for_table(&spec.table_name)
            || self.partition_is_parent(&spec.table_name)
            || self.shard_declines_fast_write(&spec.table_name)
        {
            return None;
        }
        let _bound_locks = txn.bind_table_locks();
        let Ok(_locks) = self.storage.lock_main_table_for_write(&spec.table_name) else {
            return None;
        };
        if self.storage.schema_generation() != gen_before {
            return None;
        }
        self.storage.refresh_snapshot_after_locks(txn);
        self.try_session_txn_fast_update_with_spec(&spec, params, txn)
    }

    /// Fast `READ COMMITTED` in-transaction PK `UPDATE` (`BEGIN; UPDATE ... WHERE pk = $1; ...`).
    /// Acquires `txn.lock_row` *before* reading the row so contended hot rows (`pgbench_branches`)
    /// read storage only once under the lock, and checks `txn.staged_row_state` first in `O(1)`.
    pub(crate) fn try_session_txn_fast_update_params(
        &self,
        sql: &str,
        plan: &sql::LogicalPlan,
        params: &[Value],
        txn: &storage::Transaction,
    ) -> Option<Result<u64>> {
        if txn.validates_writes()
            || txn.serializable_txn().is_some()
            || txn.is_read_only_mode()
            || txn.existing_ddl_journal().is_some_and(|j| !j.is_empty())
            || txn.is_on_branch()
            || self.storage.is_branch_active()
            || self.storage.has_any_inherits()
            || self.storage.has_any_rules()
            || self.has_effective_tenant_context()
        {
            return None;
        }
        let sql::LogicalPlan::Update {
            table_name,
            assignments,
            selection,
            returning,
            only,
        } = plan
        else {
            return None;
        };
        if *only || returning.is_some() || assignments.is_empty() {
            return None;
        }

        let _bound_locks = txn.bind_table_locks();
        let Ok(_locks) = self.storage.lock_main_table_for_write(table_name) else {
            return None;
        };
        self.storage.refresh_snapshot_after_locks(txn);

        let spec = match self.fast_param_update_spec(sql, table_name, assignments, selection, returning)? {
            Ok(s) => s,
            Err(e) => return Some(Err(e)),
        };

        self.try_session_txn_fast_update_with_spec(&spec, params, txn)
    }

    fn try_session_txn_fast_update_with_spec(
        &self,
        spec: &crate::FastParamUpdateSpec,
        params: &[Value],
        txn: &storage::Transaction,
    ) -> Option<Result<u64>> {
        let pk_value = match Self::fast_pk_value_from_expr_cow(&spec.pk_expr, &spec.pk_data_type, params) {
            Some(Ok(v)) => v,
            Some(Err(e)) => return Some(Err(e)),
            None => return None,
        };
        let pk_ref = pk_value.as_ref();
        if matches!(pk_ref, Value::Numeric(_) | Value::Null) {
            return None;
        }

        let Some(row_id) = self
            .storage
            .art_indexes()
            .pk_index_lookup_value(&spec.table_name, pk_ref)
        else {
            if !self
                .storage
                .has_foreign_uncommitted_pk_removals_for_table(&spec.table_name, txn)
            {
                return Some(Ok(0));
            }
            return None;
        };
        if row_id == 0 || txn.is_row_masked_by_ddl(&spec.table_name, row_id) {
            return None;
        }
        if let Some(res) = self.try_escrow_param_update(&spec, row_id, pk_ref, params, txn) {
            return Some(res);
        }
        if txn.has_savepoints() {
            return None;
        }
        if let Err(e) = txn.promote_escrow_for_row(&spec.table_name, row_id) {
            return Some(Err(e));
        }

        // Probe `txn`'s own write-set / insert-log before taking a row lock so
        // own deletes (`Ok(Some(None))`) and foreign uncommitted inserts
        // (`Ok(None)` with no committed `data:` key) return `UPDATE 0` immediately
        // without blocking on another session's uncommitted insert lock.
        let pre_lock_own = match txn.staged_row_state(&spec.table_name, row_id) {
            Ok(Some(None)) => return Some(Ok(0)),
            Ok(Some(Some(own))) => Some(own),
            Ok(None) => {
                if self
                    .storage
                    .has_foreign_uncommitted_pk_removals_for_table(&spec.table_name, txn)
                {
                    return None;
                }
                // Only probe `committed_data_key_exists` before locking when another transaction
                // actually holds the row lock on `row_id` (avoiding a duplicate RocksDB read on
                // uncontended rows while still never blocking on a locked foreign uncommitted insert).
                if self.storage.has_uncommitted_writes_for_table(&spec.table_name)
                    && self
                        .storage
                        .row_locks()
                        .is_row_locked_by_other(&spec.table_name, row_id, txn.transaction_id())
                {
                    match self.storage.committed_data_key_exists(&spec.table_name, row_id) {
                        Ok(false) => return Some(Ok(0)),
                        Ok(true) => {}
                        Err(e) => return Some(Err(e)),
                    }
                }
                None
            }
            Err(e) => return Some(Err(e)),
        };

        let newly_locked = match txn.lock_row_returning_newly_acquired(&spec.table_name, row_id) {
            Ok(b) => b,
            Err(e) => return Some(Err(e)),
        };

        // Under exclusive row lock: reuse `txn`'s staged image if present,
        // else read committed row + raw pre-image bytes in a single RocksDB get.
        let (existing_row, raw_pre_image) = match pre_lock_own {
            Some(mut own) => {
                let width = spec.schema.columns.len();
                if own.values.len() != width {
                    if let Err(e) = self.storage.shape_row(&spec.table_name, width, &mut own) {
                        return Some(Err(e));
                    }
                }
                (own, None)
            }
            None => match self
                .storage
                .get_row_by_id_for_write_with_raw(&spec.table_name, row_id, &spec.schema)
            {
                Ok(Some((r, raw))) => (r, Some(raw)),
                Ok(None) => {
                    if newly_locked {
                        txn.unlock_newly_acquired_row(&spec.table_name, row_id);
                    }
                    return Some(Ok(0));
                }
                Err(e) => return Some(Err(e)),
            },
        };

        if !Self::fast_row_matches_probed_pk(&existing_row, spec.pk_col_idx, pk_ref) {
            return None;
        }

        let mut evaluator: Option<sql::Evaluator> = None;
        let mut replacements = Vec::with_capacity(spec.assignments.len());
        for assignment in &spec.assignments {
            let mut value = if let Some(val_res) = Self::fast_eval_param_expr(&assignment.expr, params) {
                match val_res {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                }
            } else if let Some(val_res) = Self::fast_eval_self_arithmetic_expr(
                &assignment.expr,
                &assignment.col_name,
                assignment.col_idx,
                &existing_row,
                params,
            ) {
                match val_res {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                }
            } else {
                let ev = evaluator
                    .get_or_insert_with(|| sql::Evaluator::with_parameters(Arc::clone(&spec.schema), params.to_vec()));
                match ev.evaluate(&assignment.expr, &existing_row) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                }
            };
            if Self::insert_value_needs_cast(&value, &assignment.data_type) {
                value = match Self::fast_cast_value(value, &assignment.data_type) {
                    Ok(v) => v,
                    Err(e) => return Some(Err(e)),
                };
            }
            if !assignment.nullable && matches!(value, Value::Null) {
                return Some(Err(Error::constraint_violation(format!(
                    "Column '{}' cannot be null",
                    assignment.col_name
                ))));
            }
            if assignment.col_idx >= existing_row.values.len() {
                return None;
            }
            replacements.push((assignment.col_idx, value));
        }

        let needs_side_or_index = spec.assignments_affect_indexes
            || spec
                .schema
                .columns
                .iter()
                .any(|c| c.storage_mode != crate::ColumnStorageMode::Default)
            || self.vector_dml_gate(&spec.table_name);

        if let Some(raw_pre) = raw_pre_image {
            if (self.storage.time_travel_enabled() || self.storage.implicit_smfi().has_table(&spec.table_name))
                && self.storage.key_manager_ref().is_none()
            {
                let key = storage::StorageEngine::build_data_key(&spec.table_name, row_id);
                txn.record_pre_image_if_absent(key, raw_pre);
            }
        }

        if needs_side_or_index {
            let mut new_values = existing_row.values.clone();
            for (idx, val) in replacements {
                if let Some(slot) = new_values.get_mut(idx) {
                    *slot = val;
                }
            }
            let new_tuple = Tuple::new(new_values);
            Some(
                self.stage_upsert_update_with_lock_mode(
                    txn,
                    &spec.table_name,
                    &spec.schema,
                    row_id,
                    &existing_row,
                    &new_tuple,
                    true,
                )
                .map(|()| 1),
            )
        } else {
            let mut new_tuple = existing_row;
            new_tuple.row_id = None;
            new_tuple.branch_id = None;
            for (idx, val) in replacements {
                if let Some(slot) = new_tuple.values.get_mut(idx) {
                    *slot = val;
                }
            }
            let key = storage::StorageEngine::build_data_key(&spec.table_name, row_id);
            let serialized = match storage::row_format_v2::encode_row_for_storage(
                &new_tuple,
                self.storage.config().storage.row_format_v2,
            ) {
                Ok(b) => b,
                Err(e) => return Some(Err(e)),
            };
            Some(txn.put_row_locked_with_tuple(key, serialized, new_tuple).map(|()| 1))
        }
    }
}
