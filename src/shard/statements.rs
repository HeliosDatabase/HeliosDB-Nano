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
use crate::{EmbeddedDatabase, Error, Result, Schema, Tuple};

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShardStatement {
    SetClusterId(String),
    SetShardId(String),
    ResetShardId,
    SetMap(SetMapSpec),
    ConfirmMap(Option<u64>),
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
    None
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

    /// Refuse `ALTER SYSTEM SET CLUSTER ID | SHARD ID` inside a session transaction block (`25001`).
    pub(crate) fn refuse_shard_statement_in_session_transaction(sql: &str) -> Result<()> {
        if let Some(Ok(
            ShardStatement::SetClusterId(_)
            | ShardStatement::SetShardId(_)
            | ShardStatement::ResetShardId
            | ShardStatement::SetMap(_)
            | ShardStatement::ConfirmMap(_),
        )) = parse_shard_statement(sql)
        {
            return Err(Error::sql_state(
                "25001",
                "shard administrative statement cannot run inside a transaction block",
            ));
        }
        Ok(())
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
        self.execute_shard_statement(stmt)?;
        Ok(Some(0))
    }

    pub(crate) fn try_handle_shard_query(&self, sql: &str) -> Result<Option<(Vec<Tuple>, Arc<Schema>)>> {
        if let Some(count) = self.try_handle_shard_statement(sql)? {
            let _ = count;
            return Ok(Some((Vec::new(), Self::empty_result_schema())));
        }
        if let Some(count) = self.try_handle_shard_alter_table(sql)? {
            let _ = count;
            return Ok(Some((Vec::new(), Self::empty_result_schema())));
        }
        Ok(None)
    }

    fn execute_shard_statement(&self, stmt: ShardStatement) -> Result<()> {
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
                Ok(())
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
                Ok(())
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
                Ok(())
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
                Ok(())
            }
            ShardStatement::SetMap(spec) => {
                self.require_shard_admin("ALTER SHARD MAP")?;
                self.require_writable_node_for_shard_admin("ALTER SHARD MAP")?;
                self.apply_set_shard_map(spec)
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
