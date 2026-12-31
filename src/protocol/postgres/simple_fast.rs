//! Fast simple-query (`'Q'`) protocol paths for literal `pgbench -M simple`
//! and microbenchmark queries (`SELECT 1`, literal PK `SELECT`, literal PK
//! `UPDATE`, and literal transactional `INSERT`), bypassing `Box::pin`,
//! `sqlparser`, `SessionManager` locks, and negative `result_cache` churn.

use bytes::BufMut;
use tokio::io::AsyncWriteExt;

use crate::{Column, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

use super::handler::{PgConnectionHandler, WireStreamIo};
use super::messages::{BackendMessageType, TransactionStatus};

static SELECT_ONE_ROW_DESC: std::sync::OnceLock<Vec<u8>> = std::sync::OnceLock::new();

fn select_one_row_desc_bytes() -> &'static [u8] {
    SELECT_ONE_ROW_DESC
        .get_or_init(|| {
            let schema = Schema::new(vec![Column::new("1", DataType::Int4)]);
            let plan = super::codec::wire_plan(&schema, &[]);
            let mut buf = bytes::BytesMut::with_capacity(64);
            super::codec::encode_row_description_direct(&mut buf, &schema, &plan);
            buf.to_vec()
        })
        .as_slice()
}

#[inline]
fn ha_is_read_only() -> bool {
    #[cfg(feature = "ha-tier1")]
    {
        crate::replication::ha_state::ha_state().is_read_only()
    }
    #[cfg(not(feature = "ha-tier1"))]
    {
        false
    }
}

#[inline]
fn int_to_value(v: i64) -> Value {
    match i32::try_from(v) {
        Ok(i) => Value::Int4(i),
        Err(_) => Value::Int8(v),
    }
}

#[inline]
fn parse_signed_i64(s: &str) -> Option<i64> {
    let t = s.trim();
    let bytes = t.as_bytes();
    let (&first, rest) = bytes.split_first()?;
    let digits = if matches!(first, b'+' | b'-') { rest } else { bytes };
    if digits.is_empty() || !digits.iter().all(u8::is_ascii_digit) {
        return None;
    }
    t.parse::<i64>().ok()
}

/// Accept either a bare signed integer (`-42`) or one balanced parenthesized
/// signed integer literal (`(-42)`), matching `pgbench -M simple` deltas.
#[inline]
fn parse_parenthesized_signed_i64(s: &str) -> Option<i64> {
    let t = s.trim();
    if let Some(inner) = t.strip_prefix('(').and_then(|x| x.strip_suffix(')')) {
        if inner.contains('(') || inner.contains(')') {
            return None;
        }
        parse_signed_i64(inner)
    } else {
        parse_signed_i64(t)
    }
}

fn split_top_level_values_args(values_inner: &str) -> Option<Vec<&str>> {
    let mut args = Vec::with_capacity(6);
    let mut start = 0usize;
    let mut in_quote = false;
    let mut paren_depth = 0usize;
    let bytes = values_inner.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = *bytes.get(i)?;
        if in_quote {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_quote = false;
            }
        } else {
            match b {
                b'\'' => in_quote = true,
                b'(' => paren_depth = paren_depth.saturating_add(1),
                b')' => {
                    if paren_depth == 0 {
                        return None;
                    }
                    paren_depth -= 1;
                }
                b',' if paren_depth == 0 => {
                    args.push(values_inner.get(start..i)?);
                    start = i + 1;
                }
                _ => {}
            }
        }
        i += 1;
    }
    if in_quote || paren_depth != 0 {
        return None;
    }
    args.push(values_inner.get(start..)?);
    Some(args)
}

fn parse_single_quoted_literal(arg: &str) -> Option<String> {
    let inner = arg.strip_prefix('\'')?.strip_suffix('\'')?;
    if !inner.contains('\'') {
        return Some(inner.to_string());
    }
    let bytes = inner.as_bytes();
    let mut out = String::with_capacity(inner.len());
    let mut i = 0usize;
    let mut seg = 0usize;
    while i < bytes.len() {
        if bytes.get(i) == Some(&b'\'') {
            if bytes.get(i + 1) != Some(&b'\'') {
                return None;
            }
            out.push_str(inner.get(seg..i)?);
            out.push('\'');
            i += 2;
            seg = i;
            continue;
        }
        i += 1;
    }
    out.push_str(inner.get(seg..)?);
    Some(out)
}

#[inline]
fn is_valid_simple_ident_token(tok: &str) -> bool {
    let t = tok.trim();
    if t.is_empty() {
        return false;
    }
    let unquoted = if let Some(inner) = t.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        if inner.is_empty() || inner.contains('"') {
            return false;
        }
        inner
    } else {
        if t.contains('"') {
            return false;
        }
        t
    };
    let Some(&first) = unquoted.as_bytes().first() else {
        return false;
    };
    (first.is_ascii_alphabetic() || first == b'_') && unquoted.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_')
}

#[inline]
fn is_valid_ident_or_qual(tok: &str) -> bool {
    let t = tok.trim();
    if let Some((tbl, col)) = t.split_once('.') {
        is_valid_simple_ident_token(tbl) && is_valid_simple_ident_token(col)
    } else {
        is_valid_simple_ident_token(t)
    }
}

fn find_top_keyword_span(haystack: &str, kw_upper: &[u8]) -> Option<(usize, usize)> {
    let bytes = haystack.as_bytes();
    let klen = kw_upper.len();
    if bytes.len() < klen {
        return None;
    }
    for i in 0..=bytes.len().saturating_sub(klen) {
        let prev_ok = i == 0 || bytes.get(i - 1).is_some_and(u8::is_ascii_whitespace);
        let next_pos = i + klen;
        let next_ok = bytes
            .get(next_pos)
            .is_some_and(|b| b.is_ascii_whitespace() || *b == b'(');
        if prev_ok && next_ok && bytes.get(i..next_pos)?.eq_ignore_ascii_case(kw_upper) {
            return Some((i, next_pos));
        }
    }
    None
}

/// Reject syntax that fast simple-query paths never handle while permitting
/// single-quoted literals (e.g. `WHERE code = 'USD'` or `VALUES (..., 'xfer')`).
fn has_disallowed_simple_fast_syntax(sql: &str, allow_dollar: bool) -> bool {
    let bytes = sql.as_bytes();
    let mut in_quote = false;
    let mut i = 0usize;
    while let Some(&b) = bytes.get(i) {
        if b == b'\\' {
            return true;
        }
        if in_quote {
            if b == b'\'' {
                if bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_quote = false;
            }
            i += 1;
            continue;
        }
        match b {
            b'\'' => in_quote = true,
            b';' => return true,
            b'$' if !allow_dollar => return true,
            b'-' if bytes.get(i + 1) == Some(&b'-') => return true,
            b'/' if bytes.get(i + 1) == Some(&b'*') => return true,
            _ => {}
        }
        i += 1;
    }
    in_quote
}

/// Case-insensitive ASCII prefix strip preserving UTF-8 boundaries.
#[inline]
fn strip_icase_prefix<'a>(s: &'a str, prefix: &[u8]) -> Option<&'a str> {
    if s.as_bytes().get(..prefix.len())?.eq_ignore_ascii_case(prefix) {
        s.get(prefix.len()..)
    } else {
        None
    }
}

fn parse_update_pk_literals(sql: &str) -> Option<(String, [Value; 2])> {
    if sql.contains('\'') || sql.len() < 20 || !sql.as_bytes().get(..6)?.eq_ignore_ascii_case(b"UPDATE") {
        return None;
    }
    if !sql.as_bytes().get(6).is_some_and(u8::is_ascii_whitespace) {
        return None;
    }
    if EmbeddedDatabase::contains_sql_keyword(sql, b"RETURNING")
        || EmbeddedDatabase::contains_sql_keyword(sql, b"DEFAULT")
    {
        return None;
    }
    let after_update = sql.get(6..)?.trim_start();
    let table_end = after_update.find(char::is_whitespace)?;
    let table_tok = after_update.get(..table_end)?;
    if !is_valid_ident_or_qual(table_tok) {
        return None;
    }
    let after_table = after_update.get(table_end..)?.trim_start();
    let (set_start, set_end) = find_top_keyword_span(after_table, b"SET")?;
    if set_start != 0 || !after_table.as_bytes().get(set_end).is_some_and(u8::is_ascii_whitespace) {
        return None;
    }
    let after_set = after_table.get(set_end..)?.trim_start();
    let (where_start, where_end) = find_top_keyword_span(after_set, b"WHERE")?;
    if !after_set.as_bytes().get(where_end).is_some_and(u8::is_ascii_whitespace) {
        return None;
    }
    let set_body = after_set.get(..where_start)?.trim();
    if set_body.is_empty() || set_body.contains(',') {
        return None;
    }
    let (lhs_col, rhs_expr) = set_body.split_once('=')?;
    let lhs_col = lhs_col.trim();
    if !is_valid_simple_ident_token(lhs_col) {
        return None;
    }
    let rhs_expr = rhs_expr.trim();
    if rhs_expr.is_empty() || rhs_expr.contains('=') {
        return None;
    }

    let (rhs_template, val1) = if let Some(v) = parse_parenthesized_signed_i64(rhs_expr) {
        ("$1".to_string(), int_to_value(v))
    } else {
        let rhs_bytes = rhs_expr.as_bytes();
        let mut ident_end = 0usize;
        while ident_end < rhs_bytes.len() {
            let b = *rhs_bytes.get(ident_end)?;
            if b.is_ascii_alphanumeric() || b == b'_' || b == b'"' || b == b'.' {
                ident_end += 1;
            } else {
                break;
            }
        }
        let col_ref = rhs_expr.get(..ident_end)?;
        if !is_valid_ident_or_qual(col_ref) {
            return None;
        }
        let after_ref = rhs_expr.get(ident_end..)?.trim_start();
        let (&op_byte, op_rest) = after_ref.as_bytes().split_first()?;
        if op_byte != b'+' && op_byte != b'-' {
            return None;
        }
        let delta = parse_parenthesized_signed_i64(std::str::from_utf8(op_rest).ok()?)?;
        let op_char = if op_byte == b'+' { '+' } else { '-' };
        (format!("{col_ref} {op_char} $1"), int_to_value(delta))
    };

    let where_body = after_set.get(where_end..)?.trim();
    if where_body.is_empty() || where_body.contains('(') || where_body.contains(')') {
        return None;
    }
    let (pk_lhs, pk_rhs) = where_body.split_once('=')?;
    let pk_lhs_raw = pk_lhs.trim_end();
    if pk_lhs_raw.ends_with(['!', '<', '>', '=']) {
        return None;
    }
    let pk_lhs = pk_lhs_raw.trim();
    if !is_valid_ident_or_qual(pk_lhs) {
        return None;
    }
    let pk_val = parse_signed_i64(pk_rhs)?;

    let template = format!("UPDATE {table_tok} SET {lhs_col} = {rhs_template} WHERE {pk_lhs} = $2");
    Some((template, [val1, int_to_value(pk_val)]))
}

fn is_now_call(arg: &str) -> bool {
    let Some(rest) = arg.get(..3).filter(|p| p.eq_ignore_ascii_case("NOW")) else {
        return false;
    };
    let _ = rest;
    let tail = arg.get(3..).unwrap_or("").trim();
    tail.strip_prefix('(')
        .and_then(|s| s.strip_suffix(')'))
        .is_some_and(|inner| inner.trim().is_empty())
}

fn parse_insert_simple_literals(sql: &str) -> Option<(String, Vec<Value>)> {
    if sql.len() < 20 || !sql.as_bytes().get(..6)?.eq_ignore_ascii_case(b"INSERT") {
        return None;
    }
    if !sql.as_bytes().get(6).is_some_and(u8::is_ascii_whitespace) {
        return None;
    }
    let after_insert = sql.get(6..)?.trim_start();
    if !after_insert.as_bytes().get(..4)?.eq_ignore_ascii_case(b"INTO")
        || !after_insert.as_bytes().get(4).is_some_and(u8::is_ascii_whitespace)
    {
        return None;
    }
    let after_into = after_insert.get(4..)?.trim_start();
    let table_end = after_into.find(|c: char| c == '(' || c.is_whitespace())?;
    let table_tok = after_into.get(..table_end)?;
    if !is_valid_ident_or_qual(table_tok) {
        return None;
    }
    let rest = after_into.get(table_end..)?.trim_start();
    let (col_clause, after_cols) = if rest.starts_with('(') {
        let close = rest.find(')')?;
        let col_body = rest.get(1..close)?;
        if col_body.contains('\'') || col_body.split(',').any(|c| !is_valid_simple_ident_token(c)) {
            return None;
        }
        (Some(rest.get(..=close)?), rest.get(close + 1..)?.trim_start())
    } else {
        (None, rest)
    };
    let (val_start, val_end) = find_top_keyword_span(after_cols, b"VALUES")?;
    if val_start != 0 {
        return None;
    }
    let after_values = after_cols.get(val_end..)?.trim_start();
    let values_inner_all = after_values.strip_prefix('(')?;

    // Walk to matching closing ')' outside quotes; anything after it rejects ON CONFLICT / RETURNING / multi-row.
    let inner_bytes = values_inner_all.as_bytes();
    let mut in_quote = false;
    let mut paren_depth = 1usize;
    let mut i = 0usize;
    let mut close_idx = None;
    while i < inner_bytes.len() {
        let b = *inner_bytes.get(i)?;
        if in_quote {
            if b == b'\'' {
                if inner_bytes.get(i + 1) == Some(&b'\'') {
                    i += 2;
                    continue;
                }
                in_quote = false;
            }
        } else {
            match b {
                b'\'' => in_quote = true,
                b'(' => paren_depth += 1,
                b')' => {
                    paren_depth -= 1;
                    if paren_depth == 0 {
                        close_idx = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        i += 1;
    }
    let last_close = close_idx?;
    if !values_inner_all.get(last_close + 1..)?.trim().is_empty() {
        return None;
    }
    let values_inner = values_inner_all.get(..last_close)?.trim();
    if values_inner.is_empty() {
        return None;
    }

    let mut template = String::with_capacity(sql.len() + 8);
    template.push_str("INSERT INTO ");
    template.push_str(table_tok);
    if let Some(cols) = col_clause {
        template.push(' ');
        template.push_str(cols);
    }
    template.push_str(" VALUES (");

    let args = split_top_level_values_args(values_inner)?;
    let mut params = Vec::with_capacity(args.len());
    let mut itoa_buf = itoa::Buffer::new();
    for (idx, raw_arg) in args.into_iter().enumerate() {
        if idx > 0 {
            template.push_str(", ");
        }
        let arg = raw_arg.trim();
        if arg.is_empty() {
            return None;
        }
        if arg.starts_with('\'') {
            let text = parse_single_quoted_literal(arg)?;
            params.push(Value::String(text));
            template.push('$');
            template.push_str(itoa_buf.format(params.len()));
        } else if arg.eq_ignore_ascii_case("NULL") {
            params.push(Value::Null);
            template.push('$');
            template.push_str(itoa_buf.format(params.len()));
        } else if let Some(v) = parse_parenthesized_signed_i64(arg) {
            params.push(int_to_value(v));
            template.push('$');
            template.push_str(itoa_buf.format(params.len()));
        } else if arg.eq_ignore_ascii_case("CURRENT_TIMESTAMP") || is_now_call(arg) {
            if arg.contains('(') && !is_now_call(arg) {
                return None;
            }
            template.push_str(arg);
        } else {
            return None;
        }
    }
    if params.is_empty() {
        return None;
    }
    template.push(')');
    Some((template, params))
}

impl<S> PgConnectionHandler<S>
where
    S: WireStreamIo,
{
    fn can_run_simple_fast(&self) -> bool {
        self.authenticated
            && !self.awaiting_sync_after_error
            && self.terminating.is_none()
            && !self.suppress_ready_for_query
            && self.transaction_status != TransactionStatus::Failed
            && crate::audit::sink::active().is_none()
            && !crate::session::scoped::statement_notices_pending()
    }

    async fn send_simple_command_complete_and_ready_fast(&mut self, tag: &str) -> Result<()> {
        if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
            return self
                .send_error_for_query_with_sql(&Error::transaction(unconfirmed), false, None)
                .await;
        }
        if crate::session::scoped::statement_notices_pending() {
            self.send_command_complete(tag).await?;
            return self.send_ready_for_query().await;
        }
        let frame_len = 4usize.saturating_add(tag.len()).saturating_add(1);
        if let Ok(frame_len_i32) = i32::try_from(frame_len) {
            self.write_buf.clear();
            self.write_buf.put_u8(BackendMessageType::CommandComplete as u8);
            self.write_buf.put_i32(frame_len_i32);
            self.write_buf.extend_from_slice(tag.as_bytes());
            self.write_buf.put_u8(0);
            self.encode_pending_notifications_into_write_buf();
            self.encode_changed_shard_parameter_status();
            self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
            self.write_buf.put_i32(5);
            self.write_buf.put_u8(self.transaction_status as u8);
            return self.write_buf_and_flush().await;
        }
        self.send_command_complete(tag).await?;
        self.send_ready_for_query().await
    }

    async fn send_simple_select_result_fast(&mut self, schema: &Schema, rows: &[Tuple]) -> Result<()> {
        if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
            return self
                .send_error_for_query_with_sql(&Error::transaction(unconfirmed), false, None)
                .await;
        }
        if rows.len() <= 32
            && !crate::session::scoped::statement_notices_pending()
            && self.session_wire_format_if_nondefault().is_none()
        {
            const MAX_WIRE_ROW_BYTES: usize = (1usize << 30) - 1;
            let plan = super::codec::wire_plan(schema, &[]);
            self.write_buf.clear();
            super::codec::encode_row_description_direct(&mut self.write_buf, schema, &plan);
            for row in rows {
                if row.values.len() != plan.len() {
                    let refused = crate::storage::row_shape::refuse_mismatched_row(row.values.len(), plan.len());
                    self.stream
                        .write_all(&self.write_buf)
                        .await
                        .map_err(|e| Error::network(format!("Failed to send query rows: {e}")))?;
                    self.write_buf.clear();
                    return self.send_error_for_query_with_sql(&refused, false, None).await;
                }
                if super::handler::estimate_raw_tuple_bytes(row) > MAX_WIRE_ROW_BYTES {
                    self.stream
                        .write_all(&self.write_buf)
                        .await
                        .map_err(|e| Error::network(format!("Failed to send query rows: {e}")))?;
                    self.write_buf.clear();
                    let err = Error::sql_state(
                        "54000",
                        "row is too big: exceeds PostgreSQL wire row size limit (1 GiB)",
                    );
                    return self.send_error_for_query_with_sql(&err, false, None).await;
                }
                self.encode_data_row_direct(row, &plan);
            }
            let mut count_buf = itoa::Buffer::new();
            let count_str = count_buf.format(rows.len());
            let cmd_len = 4usize
                .saturating_add(7)
                .saturating_add(count_str.len())
                .saturating_add(1);
            if let Ok(cmd_len_i32) = i32::try_from(cmd_len) {
                self.write_buf.put_u8(BackendMessageType::CommandComplete as u8);
                self.write_buf.put_i32(cmd_len_i32);
                self.write_buf.extend_from_slice(b"SELECT ");
                self.write_buf.extend_from_slice(count_str.as_bytes());
                self.write_buf.put_u8(0);
                self.encode_pending_notifications_into_write_buf();
                self.encode_changed_shard_parameter_status();
                self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                self.write_buf.put_i32(5);
                self.write_buf.put_u8(self.transaction_status as u8);
                return self.write_buf_and_flush().await;
            }
        }
        self.send_query_result(schema, rows).await?;
        self.send_ready_for_query().await
    }

    fn execute_in_txn_dml_seeding_plan(
        &self,
        handles: &crate::WireSessionHandles,
        template_sql: &str,
        params: &[Value],
    ) -> Option<Result<u64>> {
        if let Some(res) =
            self.database
                .try_pgwire_in_txn_fast_dml(self.session_id, handles, template_sql, params, None)
        {
            return Some(res);
        }
        if self.database.shared_sql_cache_bypassed() {
            return None;
        }
        let Ok((pinned, _)) = self
            .database
            .wire_parameterized_plan_for_session(self.session_id, template_sql)
        else {
            return None;
        };
        self.database
            .try_pgwire_in_txn_fast_dml(self.session_id, handles, template_sql, params, Some(&pinned))
    }

    pub(super) async fn try_handle_simple_fast_query(&mut self, query: &str) -> Option<Result<()>> {
        if !self.can_run_simple_fast() {
            return None;
        }
        let handles = self.session_handles.as_ref()?.clone();
        let stripped = super::handler::pg_skip_leading_comments(query).trim();
        let trimmed = stripped.strip_suffix(';').unwrap_or(stripped).trim_end();
        let first_byte = trimmed.as_bytes().first().copied()?;
        let allow_dollar = matches!(first_byte, b'P' | b'p');
        if trimmed.is_empty() || has_disallowed_simple_fast_syntax(trimmed, allow_dollar) {
            return None;
        }
        match first_byte {
            b'S' | b's' => {
                let prefix = trimmed.as_bytes().get(..6)?;
                if !prefix.eq_ignore_ascii_case(b"SELECT")
                    || !trimmed.as_bytes().get(6).is_some_and(u8::is_ascii_whitespace)
                {
                    return None;
                }
                if super::catalog::PgCatalog::may_intercept(trimmed) {
                    return None;
                }
                let after_sel = trimmed.get(6..)?.trim();
                if after_sel == "1" && self.transaction_status == TransactionStatus::Idle && !self.implicit_transaction
                {
                    let allow =
                        self.database
                            .try_pgwire_autocommit_select_one_allowed(self.session_id, &handles, trimmed)?;
                    if let Err(e) = allow {
                        return Some(self.send_error_for_query_with_sql(&e, false, Some(query)).await);
                    }
                    if let Some(unconfirmed) = crate::storage::replication_wait::take_unconfirmed() {
                        return Some(
                            self.send_error_for_query_with_sql(&Error::transaction(unconfirmed), false, Some(query))
                                .await,
                        );
                    }
                    if self.session_wire_format_if_nondefault().is_none()
                        && !crate::session::scoped::statement_notices_pending()
                    {
                        self.write_buf.clear();
                        self.write_buf.extend_from_slice(select_one_row_desc_bytes());
                        self.write_buf
                            .extend_from_slice(b"D\x00\x00\x00\x0b\x00\x01\x00\x00\x00\x011");
                        self.write_buf.extend_from_slice(b"C\x00\x00\x00\x0dSELECT 1\0");
                        self.encode_pending_notifications_into_write_buf();
                        self.encode_changed_shard_parameter_status();
                        self.write_buf.put_u8(BackendMessageType::ReadyForQuery as u8);
                        self.write_buf.put_i32(5);
                        self.write_buf.put_u8(self.transaction_status as u8);
                        return Some(self.write_buf_and_flush().await);
                    }
                    let schema = Schema::new(vec![Column::new("1", DataType::Int4)]);
                    let rows = [Tuple::new(vec![Value::Int4(1)])];
                    return Some(self.send_simple_select_result_fast(&schema, &rows).await);
                }

                let res: Result<Option<(Vec<Tuple>, std::sync::Arc<Schema>)>> = if self.transaction_status
                    == TransactionStatus::InTransaction
                {
                    let sync_wait = crate::storage::replication_wait::sync_wait_active();
                    if sync_wait {
                        let (out, unconfirmed) =
                            crate::storage::replication_wait::report_scope_with_unconfirmed(async {
                                super::handler::run_guarded(|| {
                                    self.database
                                        .try_pgwire_in_txn_fast_select_literal_with_schema(
                                            self.session_id,
                                            &handles,
                                            trimmed,
                                        )
                                        .transpose()
                                })
                            })
                            .await;
                        if let Some(msg) = unconfirmed {
                            Err(Error::transaction(msg))
                        } else {
                            out
                        }
                    } else {
                        super::handler::run_guarded(|| {
                            self.database
                                .try_pgwire_in_txn_fast_select_literal_with_schema(self.session_id, &handles, trimmed)
                                .transpose()
                        })
                    }
                } else if self.transaction_status == TransactionStatus::Idle && !self.implicit_transaction {
                    let sync_wait = crate::storage::replication_wait::sync_wait_active();
                    if sync_wait {
                        let (out, unconfirmed) =
                            crate::storage::replication_wait::report_scope_with_unconfirmed(async {
                                super::handler::run_guarded(|| {
                                    self.database
                                        .try_pgwire_autocommit_fast_select_literal_with_schema(
                                            self.session_id,
                                            &handles,
                                            trimmed,
                                        )
                                        .transpose()
                                })
                            })
                            .await;
                        if let Some(msg) = unconfirmed {
                            Err(Error::transaction(msg))
                        } else {
                            out
                        }
                    } else {
                        super::handler::run_guarded(|| {
                            self.database
                                .try_pgwire_autocommit_fast_select_literal_with_schema(
                                    self.session_id,
                                    &handles,
                                    trimmed,
                                )
                                .transpose()
                        })
                    }
                } else {
                    return None;
                };
                match res {
                    Ok(Some((rows, schema))) => Some(self.send_simple_select_result_fast(&schema, &rows).await),
                    Ok(None) => None,
                    Err(e) => Some(self.send_error_for_query_with_sql(&e, false, Some(query)).await),
                }
            }
            b'U' | b'u' => {
                if self.session_is_read_only() || ha_is_read_only() {
                    return None;
                }
                let sync_wait = crate::storage::replication_wait::sync_wait_active();
                let exec_res: Result<Option<u64>> = if self.transaction_status == TransactionStatus::InTransaction {
                    let (template_sql, params) = parse_update_pk_literals(trimmed)?;
                    if sync_wait {
                        let (out, unconfirmed) =
                            crate::storage::replication_wait::report_scope_with_unconfirmed(async {
                                super::handler::run_guarded(|| {
                                    self.execute_in_txn_dml_seeding_plan(&handles, &template_sql, &params)
                                        .transpose()
                                })
                            })
                            .await;
                        if let Some(msg) = unconfirmed {
                            Err(Error::transaction(msg))
                        } else {
                            out
                        }
                    } else {
                        super::handler::run_guarded(|| {
                            self.execute_in_txn_dml_seeding_plan(&handles, &template_sql, &params)
                                .transpose()
                        })
                    }
                } else if self.transaction_status == TransactionStatus::Idle && !self.implicit_transaction {
                    let parsed_int_pk = parse_update_pk_literals(trimmed);
                    let policy = self.database.statement_retry_policy();
                    let session_in_txn = self.database.any_session_txns() && handles.2.read().is_some();
                    if session_in_txn {
                        return None;
                    }
                    let retriable = policy.is_enabled();
                    let run_fut = async {
                        let mut retries_done: u32 = 0;
                        loop {
                            let mut attempt = if let Some((ref template_sql, ref params)) = parsed_int_pk {
                                self.database
                                    .try_pgwire_autocommit_fast_dml_async(
                                        self.session_id,
                                        &handles,
                                        template_sql,
                                        params,
                                        None,
                                    )
                                    .await
                            } else {
                                None
                            };
                            if attempt.is_none() {
                                attempt = self
                                    .database
                                    .try_pgwire_autocommit_fast_literal_dml_async(
                                        self.session_id,
                                        &handles,
                                        trimmed,
                                        false,
                                    )
                                    .await;
                            }
                            if retriable {
                                if let Some(Err(ref e)) = attempt {
                                    if let Some(delay) = policy.retry_after(retries_done, e) {
                                        retries_done += 1;
                                        tokio::time::sleep(delay).await;
                                        continue;
                                    }
                                }
                            }
                            break attempt;
                        }
                    };
                    if sync_wait {
                        let (out, unconfirmed) =
                            crate::storage::replication_wait::report_scope_with_unconfirmed(run_fut).await;
                        if let Some(msg) = unconfirmed {
                            Err(Error::transaction(msg))
                        } else {
                            out.transpose()
                        }
                    } else {
                        run_fut.await.transpose()
                    }
                } else {
                    return None;
                };
                match exec_res {
                    Ok(Some(n)) => {
                        let mut count_buf = itoa::Buffer::new();
                        let tag = match n {
                            0 => "UPDATE 0".to_string(),
                            1 => "UPDATE 1".to_string(),
                            _ => format!("UPDATE {}", count_buf.format(n)),
                        };
                        Some(self.send_simple_command_complete_and_ready_fast(&tag).await)
                    }
                    Ok(None) => None,
                    Err(e) => Some(self.send_error_for_query_with_sql(&e, false, Some(query)).await),
                }
            }
            b'I' | b'i' => {
                if self.session_is_read_only() || ha_is_read_only() {
                    return None;
                }
                let sync_wait = crate::storage::replication_wait::sync_wait_active();
                let exec_res: Result<Option<u64>> = if self.transaction_status == TransactionStatus::InTransaction {
                    let (template_sql, params) = parse_insert_simple_literals(trimmed)?;
                    if sync_wait {
                        let (out, unconfirmed) =
                            crate::storage::replication_wait::report_scope_with_unconfirmed(async {
                                super::handler::run_guarded(|| {
                                    self.execute_in_txn_dml_seeding_plan(&handles, &template_sql, &params)
                                        .transpose()
                                })
                            })
                            .await;
                        if let Some(msg) = unconfirmed {
                            Err(Error::transaction(msg))
                        } else {
                            out
                        }
                    } else {
                        super::handler::run_guarded(|| {
                            self.execute_in_txn_dml_seeding_plan(&handles, &template_sql, &params)
                                .transpose()
                        })
                    }
                } else if self.transaction_status == TransactionStatus::Idle && !self.implicit_transaction {
                    let policy = self.database.statement_retry_policy();
                    let session_in_txn = self.database.any_session_txns() && handles.2.read().is_some();
                    if session_in_txn {
                        return None;
                    }
                    let retriable = policy.is_enabled();
                    let run_fut = async {
                        let mut retries_done: u32 = 0;
                        loop {
                            let attempt = self
                                .database
                                .try_pgwire_autocommit_fast_literal_dml_async(self.session_id, &handles, trimmed, true)
                                .await;
                            if retriable {
                                if let Some(Err(ref e)) = attempt {
                                    if let Some(delay) = policy.retry_after(retries_done, e) {
                                        retries_done += 1;
                                        tokio::time::sleep(delay).await;
                                        continue;
                                    }
                                }
                            }
                            break attempt;
                        }
                    };
                    if sync_wait {
                        let (out, unconfirmed) =
                            crate::storage::replication_wait::report_scope_with_unconfirmed(run_fut).await;
                        if let Some(msg) = unconfirmed {
                            Err(Error::transaction(msg))
                        } else {
                            out.transpose()
                        }
                    } else {
                        run_fut.await.transpose()
                    }
                } else {
                    return None;
                };
                match exec_res {
                    Ok(Some(n)) => {
                        let mut count_buf = itoa::Buffer::new();
                        let tag = match n {
                            0 => "INSERT 0 0".to_string(),
                            1 => "INSERT 0 1".to_string(),
                            _ => format!("INSERT 0 {}", count_buf.format(n)),
                        };
                        Some(self.send_simple_command_complete_and_ready_fast(&tag).await)
                    }
                    Ok(None) => None,
                    Err(e) => Some(self.send_error_for_query_with_sql(&e, false, Some(query)).await),
                }
            }
            b'P' | b'p' => {
                if self.transaction_status != TransactionStatus::Idle
                    || self.implicit_transaction
                    || crate::storage::replication_wait::sync_wait_active()
                    || strip_icase_prefix(trimmed, b"PREPARE ").is_none()
                {
                    return None;
                }
                match super::handler::run_guarded(|| {
                    self.database
                        .try_pgwire_autocommit_fast_sql_prepare(self.session_id, &handles, trimmed)
                        .transpose()
                }) {
                    Ok(Some(())) => Some(self.send_simple_command_complete_and_ready_fast("PREPARE").await),
                    Ok(None) => None,
                    Err(e) => Some(self.send_error_for_query_with_sql(&e, false, Some(query)).await),
                }
            }
            b'E' | b'e' => {
                if self.transaction_status != TransactionStatus::Idle
                    || self.implicit_transaction
                    || crate::storage::replication_wait::sync_wait_active()
                    || strip_icase_prefix(trimmed, b"EXECUTE ").is_none()
                {
                    return None;
                }
                match super::handler::run_guarded(|| {
                    self.database
                        .try_pgwire_autocommit_fast_sql_execute(self.session_id, &handles, trimmed)
                        .transpose()
                }) {
                    Ok(Some((rows, schema))) => Some(self.send_simple_select_result_fast(&schema, &rows).await),
                    Ok(None) => None,
                    Err(e) => Some(self.send_error_for_query_with_sql(&e, false, Some(query)).await),
                }
            }
            b'D' | b'd' => {
                if self.transaction_status != TransactionStatus::Idle
                    || self.implicit_transaction
                    || crate::storage::replication_wait::sync_wait_active()
                {
                    return None;
                }
                let after_dealloc = strip_icase_prefix(trimmed, b"DEALLOCATE ")?.trim_start();
                let target = strip_icase_prefix(after_dealloc, b"PREPARE ")
                    .map_or(after_dealloc, str::trim_start)
                    .trim();
                let bytes = target.as_bytes();
                let first = *bytes.first()?;
                if !(first.is_ascii_lowercase() || first == b'_')
                    || !bytes
                        .iter()
                        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_')
                    || target.eq_ignore_ascii_case("all")
                    || target.eq_ignore_ascii_case("prepare")
                {
                    return None;
                }
                match super::handler::run_guarded(|| {
                    self.database
                        .try_pgwire_autocommit_fast_sql_deallocate(self.session_id, &handles, trimmed, target)
                        .transpose()
                }) {
                    Ok(Some(removed_sql)) => {
                        let removed_wire = matches!(self.prepared_statements.remove_statement(target), Ok(true));
                        if removed_sql || removed_wire {
                            Some(self.send_simple_command_complete_and_ready_fast("DEALLOCATE").await)
                        } else {
                            let err = Error::prepared_statement_missing(target);
                            Some(self.send_error_for_query_with_sql(&err, false, Some(query)).await)
                        }
                    }
                    Ok(None) => None,
                    Err(e) => Some(self.send_error_for_query_with_sql(&e, false, Some(query)).await),
                }
            }
            _ => None,
        }
    }
}
