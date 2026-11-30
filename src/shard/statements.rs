//! Admin SQL statements for cluster/shard identity and 16,384-slot map management:
//! - `ALTER SYSTEM SET CLUSTER ID [=] '<uuid>'`
//! - `ALTER SYSTEM SET SHARD ID [=] '<id>'`
//! - `ALTER SYSTEM RESET SHARD ID`
//! - `ALTER SHARD MAP SET VERSION <v> ...`
//! - `ALTER SHARD MAP CONFIRM [VERSION <v>]`

use std::sync::Arc;

use uuid::Uuid;

use super::hash::SLOT_COUNT;
use super::identity::{now_unix_secs, validate_shard_id, write_identity_record, ClusterIdOrigin};
use super::map::{install_map, ShardMap, SlotRange, SlotState};
use crate::standby_posture::current_sequence;
use crate::storage::shard_catalog::any_sharded_table_has_rows;
use crate::{Column, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardStatement {
    SetClusterId(String),
    SetShardId(String),
    ResetShardId,
    SetMap(SetMapSpec),
    ConfirmMap(Option<u64>),
    ImportRange {
        first: u16,
        last: u16,
        addresses: Vec<String>,
    },
    ImportAbort {
        first: u16,
        last: u16,
        force: bool,
    },
    ImportFinalizeForce {
        first: u16,
        last: u16,
    },
    ExportFinalize(ExportFinalizeSpec),
    ExportAbort {
        first: u16,
        last: u16,
    },
    AlterMoveAbort {
        first: u16,
        last: u16,
    },
    DropRange {
        first: u16,
        last: u16,
        force: bool,
    },
    Rebalancer(RebalancerAction),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExportFinalizeSpec {
    pub first: u16,
    pub last: u16,
    pub target_shard: Option<String>,
    pub version: Option<u64>,
    pub timeout_ms: u64,
    pub max_lag: u64,
    pub verify: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum RebalancerAction {
    Enable,
    Disable,
    Step,
    Check,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SetMapSpec {
    pub version: u64,
    pub mode: SetMapMode,
    pub with_retained_rows: bool,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SetMapMode {
    /// `ALTER SHARD MAP SET VERSION v` — bumps version only, leaves slot states unchanged.
    VersionOnly,
    /// `OWNED (...)` / `OWNED ALL` / `OWNED ()` — full owned range set for this shard.
    OwnedRanges(Vec<(u16, u16)>),
    /// `ASSIGN SLOTS lo..=hi TO '<shard_id>'` — assigns `[lo..=hi]` to `shard_id` (owned if local, absent+hint if peer).
    AssignRange {
        first: u16,
        last: u16,
        target_shard: String,
    },
    /// `UNASSIGN SLOTS lo..=hi` — relinquishes `[lo..=hi]`.
    UnassignRange { first: u16, last: u16 },
}

/// Parse a shard admin statement (`None` if `sql` is not a shard admin statement).
pub fn parse_shard_statement(sql: &str) -> Option<Result<ShardStatement>> {
    let trimmed = strip_leading_comments(sql).trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return None;
    }

    if let Some(rest) = strip_kw_chain(trimmed, &["ALTER", "SYSTEM", "SET", "CLUSTER", "ID"]) {
        return Some(parse_quoted_or_eq_value(rest, "ALTER SYSTEM SET CLUSTER ID").map(ShardStatement::SetClusterId));
    }
    if let Some(rest) = strip_kw_chain(trimmed, &["ALTER", "SYSTEM", "SET", "SHARD", "ID"]) {
        return Some(parse_quoted_or_eq_value(rest, "ALTER SYSTEM SET SHARD ID").map(ShardStatement::SetShardId));
    }
    if let Some(rest) = strip_kw_chain(trimmed, &["ALTER", "SYSTEM", "RESET", "SHARD", "ID"]) {
        if !rest.trim().is_empty() {
            return Some(Err(Error::sql_parse(format!(
                "unexpected tokens after ALTER SYSTEM RESET SHARD ID: {}",
                rest.trim()
            ))));
        }
        return Some(Ok(ShardStatement::ResetShardId));
    }
    if let Some(rest) = strip_kw_chain(trimmed, &["ALTER", "SHARD", "MAP"]) {
        return Some(parse_alter_shard_map(rest));
    }
    if let Some(rest) = strip_kw_chain(trimmed, &["ALTER", "SHARD", "MOVE"]) {
        return Some(parse_alter_shard_move(rest));
    }
    if let Some(rest) = strip_kw_chain(trimmed, &["ALTER", "SHARD", "REBALANCER"])
        .or_else(|| strip_kw_chain(trimmed, &["HELIOS", "SHARD", "REBALANCE"]))
    {
        return Some(parse_rebalancer_statement(rest));
    }
    if let Some(rest) = strip_kw_chain(trimmed, &["IMPORT", "SHARD", "RANGE"]) {
        return Some(parse_import_shard_range(rest));
    }
    if let Some(rest) = strip_kw_chain(trimmed, &["EXPORT", "SHARD", "RANGE"]) {
        return Some(parse_export_shard_range(rest));
    }
    if let Some(rest) = strip_kw_chain(trimmed, &["DROP", "SHARD", "RANGE"]) {
        return Some(parse_drop_shard_range(rest));
    }
    None
}

/// True when `sql` is a shard admin statement that returns result rows (`EXPORT ... FINALIZE`,
/// `ALTER SHARD REBALANCER CHECK | STEP`).
pub fn is_row_returning_shard_sql(sql: &str) -> bool {
    matches!(
        parse_shard_statement(sql),
        Some(Ok(ShardStatement::ExportFinalize(_)
            | ShardStatement::Rebalancer(
                RebalancerAction::Check | RebalancerAction::Step
            )))
    )
}

fn parse_quoted_or_eq_value(rest: &str, stmt_name: &str) -> Result<String> {
    let mut s = rest.trim();
    if let Some(after_eq) = s.strip_prefix('=') {
        s = after_eq.trim();
    }
    let val = unquote_single(s)
        .ok_or_else(|| Error::sql_parse(format!("{stmt_name} expects a single-quoted string literal")))?;
    Ok(val)
}

fn parse_alter_shard_map(rest: &str) -> Result<ShardStatement> {
    let s = rest.trim();
    if let Some(after_confirm) = strip_kw_chain(s, &["CONFIRM"]) {
        let tail = after_confirm.trim();
        if tail.is_empty() {
            return Ok(ShardStatement::ConfirmMap(None));
        }
        let Some(v_str) = strip_kw_chain(tail, &["VERSION"]) else {
            return Err(Error::sql_parse(format!(
                "unexpected tokens in ALTER SHARD MAP CONFIRM: {tail}"
            )));
        };
        let v = v_str
            .trim()
            .parse::<u64>()
            .map_err(|_| Error::sql_parse(format!("invalid VERSION number: {}", v_str.trim())))?;
        return Ok(ShardStatement::ConfirmMap(Some(v)));
    }

    let Some(after_ver_kw) = strip_kw_chain(s, &["SET", "VERSION"]) else {
        return Err(Error::sql_parse(
            "expected SET VERSION <v> or CONFIRM after ALTER SHARD MAP",
        ));
    };
    let after_ver_kw = after_ver_kw.trim();
    let ver_end = after_ver_kw
        .find(|c: char| c.is_whitespace())
        .unwrap_or(after_ver_kw.len());
    let ver_token = after_ver_kw.get(..ver_end).unwrap_or("");
    let version = ver_token
        .parse::<u64>()
        .map_err(|_| Error::sql_state("22023", format!("invalid shard map version {ver_token:?}")))?;
    let mut tail = after_ver_kw.get(ver_end..).unwrap_or("").trim();

    let mut with_retained_rows = false;
    if let Some(before_ret) = strip_kw_suffix_chain(tail, &["WITH", "RETAINED", "ROWS"]) {
        with_retained_rows = true;
        tail = before_ret.trim();
    } else if let Some(before_conf) = strip_kw_suffix_chain(tail, &["CONFIRM"]) {
        with_retained_rows = true;
        tail = before_conf.trim();
    }

    if tail.is_empty() {
        return Ok(ShardStatement::SetMap(SetMapSpec {
            version,
            mode: SetMapMode::VersionOnly,
            with_retained_rows,
        }));
    }

    if let Some(after_owned) = strip_kw_chain(tail, &["OWNED"]) {
        let owned_body = after_owned.trim();
        if owned_body.eq_ignore_ascii_case("ALL") {
            return Ok(ShardStatement::SetMap(SetMapSpec {
                version,
                mode: SetMapMode::OwnedRanges(vec![(0, SLOT_COUNT - 1)]),
                with_retained_rows,
            }));
        }
        let Some(inner) = owned_body.strip_prefix('(').and_then(|b| b.strip_suffix(')')) else {
            return Err(Error::sql_parse(
                "expected ALL or (...) after ALTER SHARD MAP SET VERSION <v> OWNED",
            ));
        };
        let ranges = parse_owned_range_list(inner)?;
        return Ok(ShardStatement::SetMap(SetMapSpec {
            version,
            mode: SetMapMode::OwnedRanges(ranges),
            with_retained_rows,
        }));
    }

    if let Some(after_assign) = strip_kw_chain(tail, &["ASSIGN", "SLOTS"]) {
        let body = after_assign.trim();
        let to_pos =
            find_top_kw(body, "TO").ok_or_else(|| Error::sql_parse("expected TO '<shard_id>' in ASSIGN SLOTS"))?;
        let range_str = body.get(..to_pos).unwrap_or("").trim();
        let (first, last) = parse_single_slot_range(range_str)?;
        let target_raw = body.get(to_pos + 2..).unwrap_or("").trim();
        let target_shard = unquote_single(target_raw)
            .ok_or_else(|| Error::sql_parse("expected single-quoted '<shard_id>' after TO"))?;
        validate_shard_id(&target_shard)?;
        return Ok(ShardStatement::SetMap(SetMapSpec {
            version,
            mode: SetMapMode::AssignRange {
                first,
                last,
                target_shard,
            },
            with_retained_rows,
        }));
    }

    if let Some(after_unassign) =
        strip_kw_chain(tail, &["UNASSIGN", "SLOTS"]).or_else(|| strip_kw_chain(tail, &["UNASSIGN"]))
    {
        let (first, last) = parse_single_slot_range(after_unassign.trim())?;
        return Ok(ShardStatement::SetMap(SetMapSpec {
            version,
            mode: SetMapMode::UnassignRange { first, last },
            with_retained_rows,
        }));
    }

    Err(Error::sql_parse(format!("unrecognized ALTER SHARD MAP clause: {tail}")))
}

fn split_leading_slot_range(raw: &str) -> Result<((u16, u16), &str)> {
    let s = raw.trim();
    if let Some(after_open) = s.strip_prefix('(') {
        let Some((inside, after_close)) = after_open.split_once(')') else {
            return Err(Error::sql_parse("unclosed '(' in slot range"));
        };
        let range_str = format!("({inside})");
        let range = parse_single_slot_range(&range_str)?;
        return Ok((range, after_close.trim()));
    }
    let end = s.find(char::is_whitespace).unwrap_or(s.len());
    let token = s.get(..end).unwrap_or(s);
    let rest = s.get(end..).unwrap_or("").trim();
    let range = parse_single_slot_range(token)?;
    Ok((range, rest))
}

fn parse_import_shard_range(rest: &str) -> Result<ShardStatement> {
    let ((first, last), tail) = split_leading_slot_range(rest)?;
    if let Some(after_from) = strip_kw_chain(tail, &["FROM"]) {
        let raw_addrs = unquote_single(after_from.trim())
            .ok_or_else(|| Error::sql_parse("IMPORT SHARD RANGE ... FROM expects a single-quoted address list"))?;
        let addresses: Vec<String> = raw_addrs
            .split(',')
            .map(|a| a.trim().to_string())
            .filter(|a| !a.is_empty())
            .collect();
        if addresses.is_empty() {
            return Err(Error::sql_state(
                "22023",
                "IMPORT SHARD RANGE FROM requires at least one host:port endpoint",
            ));
        }
        return Ok(ShardStatement::ImportRange { first, last, addresses });
    }
    if let Some(after_abort) = strip_kw_chain(tail, &["ABORT"]) {
        let rem = after_abort.trim();
        if rem.is_empty() {
            return Ok(ShardStatement::ImportAbort {
                first,
                last,
                force: false,
            });
        }
        if rem.eq_ignore_ascii_case("FORCE") {
            return Ok(ShardStatement::ImportAbort {
                first,
                last,
                force: true,
            });
        }
        return Err(Error::sql_parse(format!(
            "unexpected tokens after IMPORT SHARD RANGE ABORT: {rem}"
        )));
    }
    if let Some(after_fin) = strip_kw_chain(tail, &["FINALIZE", "FORCE"]) {
        if !after_fin.trim().is_empty() {
            return Err(Error::sql_parse(format!(
                "unexpected tokens after IMPORT SHARD RANGE FINALIZE FORCE: {}",
                after_fin.trim()
            )));
        }
        return Ok(ShardStatement::ImportFinalizeForce { first, last });
    }
    Err(Error::sql_parse(format!(
        "expected FROM '<addr>', ABORT [FORCE], or FINALIZE FORCE after IMPORT SHARD RANGE: {tail}"
    )))
}

fn parse_leading_u64<'a>(raw: &'a str, ctx: &str) -> Result<(u64, &'a str)> {
    let s = raw.trim();
    let end = s.find(char::is_whitespace).unwrap_or(s.len());
    let tok = s.get(..end).unwrap_or("");
    let val = tok
        .parse::<u64>()
        .map_err(|_| Error::sql_state("22023", format!("invalid integer {tok:?} in {ctx}")))?;
    let rem = s.get(end..).unwrap_or("").trim();
    Ok((val, rem))
}

fn parse_export_shard_range(rest: &str) -> Result<ShardStatement> {
    let ((first, last), mut tail) = split_leading_slot_range(rest)?;
    if let Some(after_abort) = strip_kw_chain(tail, &["ABORT"]) {
        if !after_abort.trim().is_empty() {
            return Err(Error::sql_parse(format!(
                "unexpected tokens after EXPORT SHARD RANGE ABORT: {}",
                after_abort.trim()
            )));
        }
        return Ok(ShardStatement::ExportAbort { first, last });
    }

    let mut target_shard: Option<String> = None;
    if let Some(after_to) = strip_kw_chain(tail, &["TO"]) {
        let s = after_to.trim();
        let Some(after_quote) = s.strip_prefix('\'') else {
            return Err(Error::sql_parse(
                "EXPORT SHARD RANGE ... TO expects a single-quoted target shard_id",
            ));
        };
        let mut idx = 0usize;
        let bytes = after_quote.as_bytes();
        let mut closed_at = None;
        while idx < bytes.len() {
            if bytes.get(idx) == Some(&b'\'') {
                if bytes.get(idx + 1) == Some(&b'\'') {
                    idx += 2;
                    continue;
                }
                closed_at = Some(idx);
                break;
            }
            idx += 1;
        }
        let Some(end_q) = closed_at else {
            return Err(Error::sql_parse("unterminated string literal in TO clause"));
        };
        let shard_val = after_quote.get(..end_q).unwrap_or("").replace("''", "'");
        validate_shard_id(&shard_val)?;
        target_shard = Some(shard_val);
        tail = after_quote.get(end_q + 1..).unwrap_or("").trim();
    }

    let Some(mut opts) = strip_kw_chain(tail, &["FINALIZE"]) else {
        return Err(Error::sql_parse(format!(
            "expected FINALIZE or ABORT in EXPORT SHARD RANGE: {tail}"
        )));
    };
    let mut version: Option<u64> = None;
    let mut timeout_ms: u64 = 10_000;
    let mut max_lag: u64 = 10_000;
    let mut verify = false;

    loop {
        opts = opts.trim();
        if opts.is_empty() {
            break;
        }
        if let Some(after_ver) = strip_kw_chain(opts, &["VERSION"]) {
            let (v, rem) = parse_leading_u64(after_ver, "FINALIZE VERSION")?;
            if v == 0 {
                return Err(Error::sql_state("22023", "FINALIZE VERSION must be >= 1"));
            }
            version = Some(v);
            opts = rem;
            continue;
        }
        if let Some(after_to) = strip_kw_chain(opts, &["TIMEOUT"]) {
            let (ms, rem) = parse_leading_u64(after_to, "FINALIZE TIMEOUT")?;
            timeout_ms = ms.max(1);
            opts = rem;
            continue;
        }
        if let Some(after_lag) = strip_kw_chain(opts, &["MAX", "LAG"]) {
            let (lag, rem) = parse_leading_u64(after_lag, "FINALIZE MAX LAG")?;
            max_lag = lag;
            opts = rem;
            continue;
        }
        if let Some(after_v) = strip_kw_chain(opts, &["VERIFY"]) {
            verify = true;
            opts = after_v;
            continue;
        }
        return Err(Error::sql_parse(format!(
            "unrecognized EXPORT SHARD RANGE FINALIZE option: {opts}"
        )));
    }

    Ok(ShardStatement::ExportFinalize(ExportFinalizeSpec {
        first,
        last,
        target_shard,
        version,
        timeout_ms,
        max_lag,
        verify,
    }))
}

fn parse_alter_shard_move(rest: &str) -> Result<ShardStatement> {
    let ((first, last), tail) = split_leading_slot_range(rest)?;
    if let Some(after_abort) = strip_kw_chain(tail, &["ABORT"]) {
        if !after_abort.trim().is_empty() {
            return Err(Error::sql_parse(format!(
                "unexpected tokens after ALTER SHARD MOVE ABORT: {}",
                after_abort.trim()
            )));
        }
        return Ok(ShardStatement::AlterMoveAbort { first, last });
    }
    Err(Error::sql_parse(format!(
        "expected ABORT after ALTER SHARD MOVE (first, last): {tail}"
    )))
}

fn parse_drop_shard_range(rest: &str) -> Result<ShardStatement> {
    let ((first, last), tail) = split_leading_slot_range(rest)?;
    let rem = tail.trim();
    if rem.is_empty() {
        return Ok(ShardStatement::DropRange {
            first,
            last,
            force: false,
        });
    }
    if rem.eq_ignore_ascii_case("FORCE") {
        return Ok(ShardStatement::DropRange {
            first,
            last,
            force: true,
        });
    }
    Err(Error::sql_parse(format!(
        "unexpected tokens after DROP SHARD RANGE: {rem}"
    )))
}

fn parse_rebalancer_statement(rest: &str) -> Result<ShardStatement> {
    let kw = rest.trim();
    if kw.eq_ignore_ascii_case("ENABLE") {
        return Ok(ShardStatement::Rebalancer(RebalancerAction::Enable));
    }
    if kw.eq_ignore_ascii_case("DISABLE") {
        return Ok(ShardStatement::Rebalancer(RebalancerAction::Disable));
    }
    if kw.eq_ignore_ascii_case("STEP") {
        return Ok(ShardStatement::Rebalancer(RebalancerAction::Step));
    }
    if kw.eq_ignore_ascii_case("CHECK") {
        return Ok(ShardStatement::Rebalancer(RebalancerAction::Check));
    }
    Err(Error::sql_parse(format!(
        "expected ENABLE, DISABLE, STEP, or CHECK after ALTER SHARD REBALANCER, got {kw:?}"
    )))
}

/// Parse a single slot range written either as `(first, last)` or `first..=last`.
pub fn parse_single_slot_range(raw: &str) -> Result<(u16, u16)> {
    let s = raw.trim();
    let (a_str, b_str) = if let Some(inner) = s.strip_prefix('(').and_then(|x| x.strip_suffix(')')) {
        inner
            .split_once(',')
            .ok_or_else(|| Error::sql_state("22023", format!("expected (first, last) slot range, got {s:?}")))?
    } else if let Some(pair) = s.split_once("..=") {
        pair
    } else if let Some(pair) = s.split_once('-') {
        pair
    } else {
        return Err(Error::sql_state(
            "22023",
            format!("invalid slot range {s:?}; expected (first, last) or first..=last"),
        ));
    };
    let first = a_str
        .trim()
        .parse::<u32>()
        .map_err(|_| Error::sql_state("22023", format!("invalid slot number {:?}", a_str.trim())))?;
    let last = b_str
        .trim()
        .parse::<u32>()
        .map_err(|_| Error::sql_state("22023", format!("invalid slot number {:?}", b_str.trim())))?;
    if first > last || last >= u32::from(SLOT_COUNT) {
        return Err(Error::sql_state(
            "22023",
            format!("slot range ({first}, {last}) out of bounds; expected 0 <= first <= last <= 16383"),
        ));
    }
    Ok((first as u16, last as u16))
}

fn parse_owned_range_list(inner: &str) -> Result<Vec<(u16, u16)>> {
    let s = inner.trim();
    if s.is_empty() {
        return Ok(Vec::new());
    }
    // Split at commas at parenthesis depth 0 so `((0, 8191), (8192, 16383))` and `(0..=8191, 8192..=16383)` both work.
    let mut parts = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    for (idx, ch) in s.char_indices() {
        match ch {
            '(' => depth += 1,
            ')' => {
                if depth == 0 {
                    return Err(Error::sql_parse("unmatched ')' in OWNED range list"));
                }
                depth -= 1;
            }
            ',' if depth == 0 => {
                if let Some(piece) = s.get(start..idx) {
                    parts.push(piece);
                }
                start = idx + 1;
            }
            _ => {}
        }
    }
    if depth != 0 {
        return Err(Error::sql_parse("unclosed '(' in OWNED range list"));
    }
    if let Some(last_piece) = s.get(start..) {
        parts.push(last_piece);
    }

    let mut ranges = Vec::with_capacity(parts.len());
    for part in parts {
        ranges.push(parse_single_slot_range(part)?);
    }
    ranges.sort_by_key(|&(a, b)| (a, b));
    for w in ranges.windows(2) {
        if let [(a1, b1), (a2, b2)] = w {
            if a2 <= b1 {
                return Err(Error::sql_state(
                    "22023",
                    format!("overlapping or duplicate slot ranges ({a1}, {b1}) and ({a2}, {b2})"),
                ));
            }
        }
    }
    Ok(ranges)
}

impl EmbeddedDatabase {
    fn require_shard_admin(&self, action: &str) -> Result<()> {
        crate::admin::require_admin_for_statement(
            action,
            |role| matches!(self.storage.catalog().get_role(role), Ok(Some(record)) if record.rolsuper),
        )
    }

    fn require_writable_node_for_shard_admin(&self, action: &str) -> Result<()> {
        if self.storage.is_physical_standby() || !self.storage.write_gate().is_open() {
            return Err(Error::sql_state(
                "25006",
                format!("{action} cannot run on a standby or read-only node"),
            ));
        }
        if self.storage.write_gate().is_fenced() {
            return Err(Error::sql_state(
                "25006",
                format!("{action} cannot run on a fenced node"),
            ));
        }
        #[cfg(feature = "ha-tier1")]
        {
            if crate::replication::ha_state::ha_state().is_read_only() {
                return Err(Error::sql_state(
                    "25006",
                    format!("{action} cannot run on a read-only node"),
                ));
            }
        }
        Ok(())
    }

    /// Refuse shard administrative DDL/move statements inside a session transaction block (`25001`).
    pub(crate) fn refuse_shard_statement_in_session_transaction(sql: &str) -> Result<()> {
        if let Some(Ok(_)) = parse_shard_statement(sql) {
            return Err(Error::sql_state(
                "25001",
                "shard administrative statement cannot run inside a transaction block",
            ));
        }
        Ok(())
    }

    /// Actual bound `SocketAddr` of this database's `NSHRD001` move listener, when active.
    pub fn shard_move_listen_addr(&self) -> Option<std::net::SocketAddr> {
        self.storage.shard_state().bound_move_addr()
    }

    /// Update the peer primary endpoint list used by the automatic shard rebalancer.
    pub fn set_shard_peers(&self, peers: Vec<crate::config::ShardPeerConfig>) {
        *self.storage.shard_state().peers.write() = peers;
    }

    pub(crate) fn try_handle_shard_statement(&self, sql: &str) -> Result<Option<u64>> {
        let Some(parsed) = parse_shard_statement(sql) else {
            return Ok(None);
        };
        let stmt = parsed?;
        if self.global_txn_visible() {
            return Err(Error::sql_state(
                "25001",
                "shard administrative statement cannot run inside a transaction block",
            ));
        }
        let rows = self.execute_shard_statement(stmt)?;
        Ok(Some(rows.map_or(0, |(r, _)| r.len() as u64)))
    }

    pub(crate) fn try_handle_shard_query(&self, sql: &str) -> Result<Option<(Vec<Tuple>, Arc<Schema>)>> {
        let Some(parsed) = parse_shard_statement(sql) else {
            if let Some(count) = self.try_handle_shard_alter_table(sql)? {
                let _ = count;
                return Ok(Some((Vec::new(), Self::empty_result_schema())));
            }
            return Ok(None);
        };
        let stmt = parsed?;
        if self.global_txn_visible() {
            return Err(Error::sql_state(
                "25001",
                "shard administrative statement cannot run inside a transaction block",
            ));
        }
        let res = self.execute_shard_statement(stmt)?;
        Ok(Some(res.unwrap_or_else(|| (Vec::new(), Self::empty_result_schema()))))
    }

    fn execute_shard_statement(&self, stmt: ShardStatement) -> Result<Option<(Vec<Tuple>, Arc<Schema>)>> {
        match stmt {
            ShardStatement::SetClusterId(raw_uuid) => {
                self.require_shard_admin("ALTER SYSTEM SET CLUSTER ID")?;
                self.require_writable_node_for_shard_admin("ALTER SYSTEM SET CLUSTER ID")?;
                let parsed = Uuid::parse_str(raw_uuid.trim()).map_err(|_| {
                    Error::sql_state(
                        "22023",
                        format!("invalid cluster UUID {raw_uuid:?} in ALTER SYSTEM SET CLUSTER ID"),
                    )
                })?;
                if parsed.is_nil() {
                    return Err(Error::sql_state("22023", "cluster_id cannot be the nil UUID"));
                }
                let st = self.storage.shard_state();
                let current_ident = st.identity.read().clone();
                let map_view = st.map.load();
                if current_ident.cluster_id_origin != ClusterIdOrigin::Generated
                    || !current_ident.shard_id.is_empty()
                    || map_view.version > 0
                {
                    return Err(Error::sql_state(
                        "55000",
                        "cluster_id is immutable once initialized, joined, sharded, or assigned a shard map",
                    ));
                }
                let mut next = current_ident;
                next.cluster_id = parsed.to_string();
                next.cluster_id_origin = ClusterIdOrigin::Joined;
                write_identity_record(&self.storage, &next)?;
                Ok(None)
            }
            ShardStatement::SetShardId(shard_id) => {
                self.require_shard_admin("ALTER SYSTEM SET SHARD ID")?;
                self.require_writable_node_for_shard_admin("ALTER SYSTEM SET SHARD ID")?;
                validate_shard_id(&shard_id)?;
                let st = self.storage.shard_state();
                let current_ident = st.identity.read().clone();
                if !current_ident.shard_id.is_empty() {
                    return Err(Error::sql_state(
                        "55000",
                        format!(
                            "shard_id is already set to {:?}; run ALTER SYSTEM RESET SHARD ID first when empty",
                            current_ident.shard_id
                        ),
                    ));
                }
                let mut next = current_ident;
                next.shard_id = shard_id;
                next.shard_id_set_at = Some(now_unix_secs() as i64);
                write_identity_record(&self.storage, &next)?;
                self.invalidate_plan_cache();
                Ok(None)
            }
            ShardStatement::ResetShardId => {
                self.require_shard_admin("ALTER SYSTEM RESET SHARD ID")?;
                self.require_writable_node_for_shard_admin("ALTER SYSTEM RESET SHARD ID")?;
                let st = self.storage.shard_state();
                let map_view = st.map.load();
                if map_view.has_any_non_absent_slots() {
                    return Err(Error::sql_state(
                        "55000",
                        "cannot reset shard_id while the shard map still holds owned, in-transit, or retained slots",
                    ));
                }
                let mut next = st.identity.read().clone();
                next.shard_id.clear();
                next.shard_id_set_at = None;
                write_identity_record(&self.storage, &next)?;
                // Reset durable map if version was > 0 with all-absent slots so node returns to clean unsharded state.
                if map_view.version > 0 {
                    install_map(&self.storage, ShardMap::default())?;
                }
                self.invalidate_plan_cache();
                Ok(None)
            }
            ShardStatement::ConfirmMap(expected_v) => {
                self.require_shard_admin("ALTER SHARD MAP CONFIRM")?;
                self.require_writable_node_for_shard_admin("ALTER SHARD MAP CONFIRM")?;
                let st = self.storage.shard_state();
                if !st.is_sharded_node() {
                    return Err(Error::sql_state("55000", "set a shard id first"));
                }
                let view = st.map.load();
                if view.version == 0 {
                    return Err(Error::sql_state(
                        "55000",
                        "shard map has not been set yet (version is 0)",
                    ));
                }
                if let Some(v) = expected_v {
                    if v != view.version {
                        return Err(Error::Raised {
                            sqlstate: "55000".to_string(),
                            message: format!(
                                "ALTER SHARD MAP CONFIRM expected version {v}, but stored map has version {}",
                                view.version
                            ),
                            detail: Some(format!("shard_map_version={}", view.version)),
                            hint: None,
                        });
                    }
                }
                let mut updated = view.raw_map.clone();
                updated.confirmed = true;
                install_map(&self.storage, updated)?;
                self.invalidate_plan_cache();
                Ok(None)
            }
            ShardStatement::SetMap(spec) => {
                self.require_shard_admin("ALTER SHARD MAP")?;
                self.require_writable_node_for_shard_admin("ALTER SHARD MAP")?;
                self.apply_set_shard_map(spec)?;
                Ok(None)
            }
            ShardStatement::ImportRange { first, last, addresses } => {
                self.require_shard_admin("IMPORT SHARD RANGE")?;
                self.require_writable_node_for_shard_admin("IMPORT SHARD RANGE")?;
                super::moves::execute_import_range(&self.storage, first, last, addresses)?;
                self.invalidate_plan_cache();
                Ok(None)
            }
            ShardStatement::ImportAbort { first, last, force } => {
                self.require_shard_admin("IMPORT SHARD RANGE ABORT")?;
                self.require_writable_node_for_shard_admin("IMPORT SHARD RANGE ABORT")?;
                super::moves::execute_abort_move(
                    &self.storage,
                    first,
                    last,
                    Some(super::moves::MoveSide::Target),
                    force,
                )?;
                self.invalidate_plan_cache();
                Ok(None)
            }
            ShardStatement::ImportFinalizeForce { first, last } => {
                self.require_shard_admin("IMPORT SHARD RANGE FINALIZE FORCE")?;
                self.require_writable_node_for_shard_admin("IMPORT SHARD RANGE FINALIZE FORCE")?;
                super::moves::execute_import_finalize_force(&self.storage, first, last)?;
                self.invalidate_plan_cache();
                self.mark_sharded_mvs_stale();
                Ok(None)
            }
            ShardStatement::ExportFinalize(spec) => {
                self.require_shard_admin("EXPORT SHARD RANGE FINALIZE")?;
                self.require_writable_node_for_shard_admin("EXPORT SHARD RANGE FINALIZE")?;
                let sum = super::moves::execute_export_finalize(
                    &self.storage,
                    spec.first,
                    spec.last,
                    spec.target_shard.as_deref(),
                    spec.version,
                    spec.timeout_ms,
                    spec.max_lag,
                    spec.verify,
                )?;
                self.invalidate_plan_cache();
                self.mark_sharded_mvs_stale();
                let schema = Arc::new(Schema::new(vec![
                    Column::new("move_id", DataType::Text),
                    Column::new("first_slot", DataType::Int4),
                    Column::new("last_slot", DataType::Int4),
                    Column::new("handover_position", DataType::Text),
                    Column::new("shard_map_version", DataType::Int8),
                    Column::new("target_shard_id", DataType::Text),
                    Column::new("freeze_ms", DataType::Int8),
                    Column::new("no_server_ms", DataType::Int8),
                ]));
                let row = Tuple::new(vec![
                    Value::String(sum.move_id.to_string()),
                    Value::Int4(i32::from(sum.first_slot)),
                    Value::Int4(i32::from(sum.last_slot)),
                    Value::String(sum.handover_position),
                    Value::Int8(sum.shard_map_version as i64),
                    Value::String(sum.target_shard_id),
                    Value::Int8(sum.freeze_ms),
                    Value::Int8(sum.no_server_ms),
                ]);
                Ok(Some((vec![row], schema)))
            }
            ShardStatement::ExportAbort { first, last } => {
                self.require_shard_admin("EXPORT SHARD RANGE ABORT")?;
                self.require_writable_node_for_shard_admin("EXPORT SHARD RANGE ABORT")?;
                super::moves::execute_abort_move(
                    &self.storage,
                    first,
                    last,
                    Some(super::moves::MoveSide::Source),
                    false,
                )?;
                self.invalidate_plan_cache();
                Ok(None)
            }
            ShardStatement::AlterMoveAbort { first, last } => {
                self.require_shard_admin("ALTER SHARD MOVE ABORT")?;
                self.require_writable_node_for_shard_admin("ALTER SHARD MOVE ABORT")?;
                super::moves::execute_abort_move(&self.storage, first, last, None, false)?;
                self.invalidate_plan_cache();
                Ok(None)
            }
            ShardStatement::DropRange { first, last, force } => {
                self.require_shard_admin("DROP SHARD RANGE")?;
                self.require_writable_node_for_shard_admin("DROP SHARD RANGE")?;
                super::moves::execute_drop_shard_range(&self.storage, first, last, force)?;
                self.invalidate_plan_cache();
                Ok(None)
            }
            ShardStatement::Rebalancer(action) => {
                self.require_shard_admin("ALTER SHARD REBALANCER")?;
                if !matches!(action, RebalancerAction::Check) {
                    self.require_writable_node_for_shard_admin("ALTER SHARD REBALANCER")?;
                }
                super::execute_rebalancer_statement(self, action)
            }
        }
    }

    fn apply_set_shard_map(&self, spec: SetMapSpec) -> Result<()> {
        let st = self.storage.shard_state();
        let my_shard_id = st.identity.read().shard_id.clone();
        if my_shard_id.is_empty() {
            return Err(Error::sql_state(
                "55000",
                "set a shard id first before installing a shard map",
            ));
        }

        let current = st.map.load();
        if spec.version <= current.version {
            return Err(Error::Raised {
                sqlstate: "55000".to_string(),
                message: format!(
                    "new shard map version {} must be greater than current version {}",
                    spec.version, current.version
                ),
                detail: Some(format!("shard_map_version={}", current.version)),
                hint: None,
            });
        }

        if !matches!(spec.mode, SetMapMode::VersionOnly) && current.has_active_move_slots() {
            return Err(Error::sql_state(
                "55006",
                "ALTER SHARD MAP ownership changes are refused while a shard range move is active",
            ));
        }

        let now_pos = current_sequence(Some(&self.storage));
        let now_us = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .unwrap_or_default()
            .as_micros() as i64;
        let epoch = self.storage.replication_epoch();

        let next_map = match spec.mode {
            SetMapMode::VersionOnly => {
                let mut m = current.raw_map.clone();
                m.version = spec.version;
                m.confirmed = true;
                m.set_at = now_us;
                m.epoch_at_set = epoch;
                m
            }
            SetMapMode::OwnedRanges(owned_list) => build_transitioned_map(
                &self.storage,
                &current,
                spec.version,
                &owned_list,
                spec.with_retained_rows,
                &my_shard_id,
                now_pos,
                now_us,
                epoch,
            )?,
            SetMapMode::AssignRange {
                first,
                last,
                target_shard,
            } => {
                let mut owned_mask = vec![false; usize::from(SLOT_COUNT)];
                for s in 0..SLOT_COUNT {
                    if current.slot_state(s) == SlotState::Owned {
                        if let Some(cell) = owned_mask.get_mut(usize::from(s)) {
                            *cell = true;
                        }
                    }
                }
                let assign_local = target_shard == my_shard_id;
                for s in first..=last {
                    if let Some(cell) = owned_mask.get_mut(usize::from(s)) {
                        *cell = assign_local;
                    }
                }
                let owned_list = mask_to_ranges(&owned_mask);
                let mut m = build_transitioned_map(
                    &self.storage,
                    &current,
                    spec.version,
                    &owned_list,
                    spec.with_retained_rows,
                    &my_shard_id,
                    now_pos,
                    now_us,
                    epoch,
                )?;
                if !assign_local {
                    attach_peer_owner_hint(&mut m, first, last, &target_shard)?;
                }
                m
            }
            SetMapMode::UnassignRange { first, last } => {
                let mut owned_mask = vec![false; usize::from(SLOT_COUNT)];
                for s in 0..SLOT_COUNT {
                    if current.slot_state(s) == SlotState::Owned && !(first..=last).contains(&s) {
                        if let Some(cell) = owned_mask.get_mut(usize::from(s)) {
                            *cell = true;
                        }
                    }
                }
                let owned_list = mask_to_ranges(&owned_mask);
                build_transitioned_map(
                    &self.storage,
                    &current,
                    spec.version,
                    &owned_list,
                    spec.with_retained_rows,
                    &my_shard_id,
                    now_pos,
                    now_us,
                    epoch,
                )?
            }
        };

        install_map(&self.storage, next_map)?;
        self.invalidate_plan_cache();
        self.mark_sharded_mvs_stale();
        Ok(())
    }

    /// Mark materialized views that read sharded tables stale when the map changes.
    pub(crate) fn mark_sharded_mvs_stale(&self) {
        if let Ok(mv_names) = self.storage.mv_catalog().list_views() {
            for name in mv_names {
                if let Ok(mut meta) = self.storage.mv_catalog().get_view(&name) {
                    let touches_sharded = meta.base_tables.iter().any(|src| {
                        crate::storage::shard_catalog::shard_key_info(&self.storage, src)
                            .ok()
                            .flatten()
                            .is_some()
                    });
                    if touches_sharded {
                        meta.last_refresh = None;
                        let _ = self.storage.mv_catalog().update_view(&meta);
                    }
                }
            }
        }
    }
}

#[allow(clippy::too_many_arguments)]
fn build_transitioned_map(
    engine: &crate::storage::StorageEngine,
    current: &super::map::ShardMapView,
    version: u64,
    owned_list: &[(u16, u16)],
    with_retained_rows: bool,
    my_shard_id: &str,
    now_pos: u64,
    now_us: i64,
    epoch: u64,
) -> Result<ShardMap> {
    let mut want_owned = vec![false; usize::from(SLOT_COUNT)];
    for &(first, last) in owned_list {
        if let Some(slice) = want_owned.get_mut(usize::from(first)..=usize::from(last)) {
            slice.fill(true);
        }
    }

    let first_map_has_existing_rows = if current.version == 0 {
        any_sharded_table_has_rows(engine)?
    } else {
        false
    };

    let mut next_states = vec![SlotState::Absent; usize::from(SLOT_COUNT)];
    let mut refused_retained_start: Option<u16> = None;
    let mut refused_retained_end: u16 = 0;

    for s in 0..SLOT_COUNT {
        let old = current.slot_state(s);
        let want = want_owned.get(usize::from(s)).copied().unwrap_or(false);
        let next = match (old, want) {
            (SlotState::Owned, true) => SlotState::Owned,
            (SlotState::Absent, true) => SlotState::Owned,
            (SlotState::Retained, true) => {
                if with_retained_rows {
                    SlotState::Owned
                } else {
                    if refused_retained_start.is_none() {
                        refused_retained_start = Some(s);
                    }
                    refused_retained_end = s;
                    SlotState::Retained
                }
            }
            (SlotState::Owned, false) => SlotState::Retained,
            (SlotState::Retained, false) => SlotState::Retained,
            (SlotState::Absent, false) => {
                if current.version == 0 && first_map_has_existing_rows {
                    SlotState::Retained
                } else {
                    SlotState::Absent
                }
            }
            (other, _) => other,
        };
        if let Some(cell) = next_states.get_mut(usize::from(s)) {
            *cell = next;
        }
    }

    if let Some(start_slot) = refused_retained_start {
        return Err(Error::sql_state(
            "55000",
            format!(
                "slots {start_slot} to {refused_retained_end} hold rows kept from an earlier ownership; \
                 run DROP SHARD RANGE first or specify WITH RETAINED ROWS"
            ),
        ));
    }

    let new_arrival_scn = if current.version == 0 {
        0
    } else {
        engine.current_timestamp().saturating_add(1)
    };

    // Group contiguous slots preserving existing `since_position` / `since_time` / `arrived_at_scn` when already Owned/Retained.
    let mut ranges: Vec<SlotRange> = Vec::new();
    let mut i: usize = 0;
    while i < usize::from(SLOT_COUNT) {
        let st = next_states.get(i).copied().unwrap_or(SlotState::Absent);
        if st == SlotState::Absent {
            i += 1;
            continue;
        }
        let old_range = current.range_for_slot(i as u16);
        let kept_same = old_range.is_some_and(|r| r.state == st);
        let (since_pos, since_t, arr_scn) = match (old_range, kept_same) {
            (Some(r), true) => (r.since_position, r.since_time, r.arrived_at_scn),
            _ => (
                now_pos,
                now_us,
                if st == SlotState::Owned { new_arrival_scn } else { 0 },
            ),
        };
        let owner = (st == SlotState::Owned).then(|| my_shard_id.to_string());
        let start = i as u16;
        let mut end = start;
        i += 1;
        while i < usize::from(SLOT_COUNT) {
            let st2 = next_states.get(i).copied().unwrap_or(SlotState::Absent);
            if st2 != st {
                break;
            }
            let r2 = current.range_for_slot(i as u16);
            let same2 = r2.is_some_and(|r| r.state == st2);
            let (p2, t2, a2) = match (r2, same2) {
                (Some(r), true) => (r.since_position, r.since_time, r.arrived_at_scn),
                _ => (
                    now_pos,
                    now_us,
                    if st2 == SlotState::Owned { new_arrival_scn } else { 0 },
                ),
            };
            if p2 != since_pos || t2 != since_t || a2 != arr_scn {
                break;
            }
            end = i as u16;
            i += 1;
        }
        ranges.push(SlotRange {
            first: start,
            last: end,
            state: st,
            owner_shard_id: owner,
            since_position: since_pos,
            since_time: since_t,
            arrived_at_scn: arr_scn,
            move_id: None,
        });
    }

    let mut map = ShardMap {
        format: 1,
        slot_count: SLOT_COUNT,
        version,
        confirmed: true,
        ranges,
        set_at: now_us,
        set_by: crate::privileges::access::current_user_name(),
        epoch_at_set: epoch,
    };
    map.normalize_and_validate()?;
    Ok(map)
}

fn mask_to_ranges(mask: &[bool]) -> Vec<(u16, u16)> {
    let mut out = Vec::new();
    let mut i = 0usize;
    while i < mask.len() {
        if !mask.get(i).copied().unwrap_or(false) {
            i += 1;
            continue;
        }
        let start = i as u16;
        while i + 1 < mask.len() && mask.get(i + 1).copied().unwrap_or(false) {
            i += 1;
        }
        out.push((start, i as u16));
        i += 1;
    }
    out
}

fn attach_peer_owner_hint(map: &mut ShardMap, first: u16, last: u16, peer_shard: &str) -> Result<()> {
    // Split any range overlapping `[first..=last]` or insert Absent+owner_shard_id entries for gaps.
    let mut updated = Vec::new();
    let mut cursor = first;
    for r in map.ranges.drain(..) {
        if r.last < first || r.first > last {
            updated.push(r);
            continue;
        }
        if r.first < first {
            let mut left = r.clone();
            left.last = first - 1;
            updated.push(left);
        }
        let ov_first = r.first.max(first);
        let ov_last = r.last.min(last);
        if cursor < ov_first {
            updated.push(SlotRange {
                first: cursor,
                last: ov_first - 1,
                state: SlotState::Absent,
                owner_shard_id: Some(peer_shard.to_string()),
                since_position: 0,
                since_time: 0,
                arrived_at_scn: 0,
                move_id: None,
            });
        }
        let mut mid = r.clone();
        mid.first = ov_first;
        mid.last = ov_last;
        mid.owner_shard_id = Some(peer_shard.to_string());
        updated.push(mid);
        cursor = ov_last.saturating_add(1);
        if r.last > last {
            let mut right = r;
            right.first = last + 1;
            updated.push(right);
        }
    }
    if cursor <= last {
        updated.push(SlotRange {
            first: cursor,
            last,
            state: SlotState::Absent,
            owner_shard_id: Some(peer_shard.to_string()),
            since_position: 0,
            since_time: 0,
            arrived_at_scn: 0,
            move_id: None,
        });
    }
    map.ranges = updated;
    map.normalize_and_validate()
}

fn strip_leading_comments(sql: &str) -> &str {
    let bytes = sql.as_bytes();
    let mut i = 0usize;
    while let Some(&b) = bytes.get(i) {
        if b.is_ascii_whitespace() {
            i += 1;
            continue;
        }
        if bytes.get(i..i + 2) == Some(b"--") {
            while bytes.get(i).is_some_and(|&c| c != b'\n') {
                i += 1;
            }
            continue;
        }
        if bytes.get(i..i + 2) == Some(b"/*") {
            i += 2;
            let mut d = 1usize;
            while i < bytes.len() && d > 0 {
                if bytes.get(i..i + 2) == Some(b"/*") {
                    d += 1;
                    i += 2;
                } else if bytes.get(i..i + 2) == Some(b"*/") {
                    d -= 1;
                    i += 2;
                } else {
                    i += 1;
                }
            }
            continue;
        }
        break;
    }
    sql.get(i..).unwrap_or("")
}

pub(crate) fn strip_kw_chain<'a>(mut s: &'a str, kws: &[&str]) -> Option<&'a str> {
    for kw in kws {
        s = s.trim_start();
        let head = s.get(..kw.len())?;
        if !head.eq_ignore_ascii_case(kw) {
            return None;
        }
        let after = s.get(kw.len()..)?;
        if !after.is_empty() && !after.starts_with(|c: char| c.is_whitespace() || c == '(' || c == '=') {
            return None;
        }
        s = after;
    }
    Some(s)
}

pub(crate) fn strip_kw_suffix_chain<'a>(mut s: &'a str, kws: &[&str]) -> Option<&'a str> {
    for kw in kws.iter().rev() {
        s = s.trim_end();
        if s.len() < kw.len() {
            return None;
        }
        let split = s.len() - kw.len();
        let tail = s.get(split..)?;
        if !tail.eq_ignore_ascii_case(kw) {
            return None;
        }
        let before = s.get(..split)?;
        if !before.is_empty() && !before.ends_with(char::is_whitespace) {
            return None;
        }
        s = before;
    }
    Some(s)
}

pub(crate) fn unquote_single(raw: &str) -> Option<String> {
    let s = raw.trim();
    let inner = s.strip_prefix('\'')?.strip_suffix('\'')?;
    if inner.replace("''", "").contains('\'') {
        return None;
    }
    Some(inner.replace("''", "'"))
}

pub(crate) fn find_top_kw(s: &str, kw: &str) -> Option<usize> {
    let bytes = s.as_bytes();
    let n = bytes.len();
    let mut i = 0usize;
    let mut depth = 0usize;
    while let Some(&b) = bytes.get(i) {
        if b == b'\'' {
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c == b'\'' {
                    i += 1;
                    if bytes.get(i) == Some(&b'\'') {
                        i += 1;
                        continue;
                    }
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'(' {
            depth += 1;
            i += 1;
            continue;
        }
        if b == b')' {
            depth = depth.saturating_sub(1);
            i += 1;
            continue;
        }
        if depth == 0 && i + kw.len() <= n {
            let prev_ok = i == 0 || bytes.get(i - 1).is_some_and(|&p| p.is_ascii_whitespace() || p == b')');
            let next_ok = i + kw.len() == n || bytes.get(i + kw.len()).is_some_and(|&nx| nx.is_ascii_whitespace());
            if prev_ok && next_ok && s.get(i..i + kw.len()).is_some_and(|w| w.eq_ignore_ascii_case(kw)) {
                return Some(i);
            }
        }
        i += 1;
    }
    None
}
