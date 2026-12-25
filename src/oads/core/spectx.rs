#![forbid(unsafe_code)]
//! `OADS-001` SpecTX AST, `.dpr.json` manifest DTOs, and dual-syntax SQL parser.
//!
//! Accepts both the full `01-WAVE1-SPECTRX-MVP.md` grammar and concise `oads-core`
//! shorthand without pulling in an external parser crate.

use serde::{Deserialize, Serialize};

use super::branchgym::parse_duration_secs;
use super::canonical::to_jcs_string;
use super::error::OadsError;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum GuardSeverity {
    Block,
    Warn,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case")]
pub enum GuardKind {
    NoDdlDrop,
    NoTruncate,
    MaxRowsAffected { limit: u64, table: Option<String> },
    MaxDeleteRatio { max_ratio: f64, table: String },
    Check { table: String, expr_sql: String },
    AssertInvariant { name: Option<String>, query_sql: String },
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GuardSpec {
    pub name: String,
    #[serde(default)]
    pub target_table: Option<String>,
    pub kind: GuardKind,
    pub severity: GuardSeverity,
    #[serde(default = "default_guard_timeout_ms")]
    pub timeout_ms: u64,
    #[serde(default)]
    pub or_replace: bool,
}

fn default_guard_timeout_ms() -> u64 {
    5_000
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct GuardVerdict {
    pub guard_name: String,
    pub passed: bool,
    pub severity: GuardSeverity,
    pub observed: String,
    pub message: Option<String>,
    pub elapsed_us: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ProposalState {
    Open,
    Proved,
    Promoted,
    Aborted,
    Reverted,
    Expired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum SignMode {
    Ed25519,
    None,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct BeginProposalSpec {
    pub name: Option<String>,
    #[serde(default = "default_parent")]
    pub parent: String,
    #[serde(default = "default_ttl_secs")]
    pub ttl_secs: u64,
    #[serde(default)]
    pub author: Option<String>,
    #[serde(default)]
    pub reason: Option<String>,
    #[serde(default)]
    pub storage_mode: String,
    #[serde(default)]
    pub inline_guards: Vec<String>,
}

fn default_parent() -> String {
    "main".to_string()
}

fn default_ttl_secs() -> u64 {
    3_600
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct InverseRowFingerprint {
    pub table: String,
    pub pk_where_sql: String,
    pub expected_post_json: Option<String>,
    pub inverse_sql: String,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ProposalRecord {
    pub proposal_id: String,
    pub name: String,
    pub branch_name: String,
    pub parent_branch: String,
    pub storage_mode: String,
    pub state: ProposalState,
    pub base_scn: u64,
    pub proved_head_scn: Option<u64>,
    pub promoted_scn: Option<u64>,
    pub created_at_ms: u64,
    pub expires_at_ms: Option<u64>,
    pub author: String,
    pub reason: Option<String>,
    pub inline_guards: Vec<String>,
    pub has_truncate: bool,
    pub ddl_drop_count: u64,
    pub dpr_digest: Option<String>,
    #[serde(default)]
    pub proved_fingerprint: Option<String>,
    pub last_manifest: Option<DataPrManifest>,
    pub inverse_patch: Vec<InverseRowFingerprint>,
    pub forward_ddl: Vec<String>,
}

/// `.dpr.json` v0.1 canonical Data Pull Request manifest.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct DataPrManifest {
    pub spec_version: String,
    pub proposal_id: String,
    pub proposal_name: String,
    pub branch_name: String,
    pub parent_branch: String,
    pub base_scn: u64,
    pub head_scn: u64,
    pub author: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub reason: Option<String>,
    pub rows_inserted: u64,
    pub rows_updated: u64,
    pub rows_deleted: u64,
    pub schema_changes: u64,
    pub affected_tables: Vec<String>,
    pub pk_merkle_root: String,
    pub guard_verdicts: Vec<GuardVerdict>,
    pub all_block_guards_passed: bool,
    pub created_at_rfc3339: String,
    pub signature_alg: String,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub public_key_hex: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub signature_hex: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub manifest_sha256: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub digest: Option<String>,
}

impl DataPrManifest {
    /// Return canonical JCS payload bytes excluding signature and digest fields.
    pub fn canonical_unsigned_json(&self) -> Result<String, OadsError> {
        let mut val =
            serde_json::to_value(self).map_err(|e| OadsError::Internal(format!("manifest serialize failed: {e}")))?;
        if let Some(obj) = val.as_object_mut() {
            obj.remove("signature_hex");
            obj.remove("manifest_sha256");
            obj.remove("digest");
            obj.remove("public_key_hex");
        }
        to_jcs_string(&val)
    }
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RaceCandidateScore {
    pub proposal: String,
    pub passed: bool,
    pub score: Option<f64>,
    pub error: Option<String>,
    pub elapsed_us: u64,
}

#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct RaceResult {
    pub winner: Option<String>,
    pub promoted: bool,
    pub discarded: Vec<String>,
    pub candidates: Vec<RaceCandidateScore>,
}

#[derive(Debug, Clone, PartialEq)]
pub enum SpecTxStmt {
    BeginProposal(BeginProposalSpec),
    CreateGuard(GuardSpec),
    DropGuard {
        name: String,
        if_exists: bool,
    },
    ShowGuards,
    ShowProposals,
    DiffProposal {
        name: String,
    },
    ProveProposal {
        name: String,
        sign_mode: SignMode,
    },
    PromoteProposal {
        name: String,
        require_proof: bool,
        expected_sha256: Option<String>,
        with_rebase: bool,
        approval_token: Option<String>,
    },
    AbortProposal {
        name: String,
        if_exists: bool,
    },
    RevertProposal {
        name: String,
        approval_token: Option<String>,
    },
    RaceProposals {
        proposals: Vec<String>,
        score_expr: String,
        descending: bool,
        timeout_ms: u64,
        discard_losers: bool,
        promote_winner: bool,
    },
}

/// Fast prefix-gated parser for SpecTX statements. Returns `Ok(None)` immediately
/// for non-SpecTX SQL so hot OLTP paths pay only one byte comparison.
pub fn try_parse_spectx_sql(sql: &str) -> Result<Option<SpecTxStmt>, OadsError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    let Some(first_byte) = trimmed.as_bytes().first() else {
        return Ok(None);
    };
    let head = first_byte.to_ascii_uppercase();
    if !matches!(head, b'B' | b'C' | b'D' | b'S' | b'P' | b'A' | b'R') {
        return Ok(None);
    }

    let mut words = trimmed.split_ascii_whitespace();
    let Some(w0) = words.next() else {
        return Ok(None);
    };
    let Some(w1) = words.next() else {
        return Ok(None);
    };

    if w0.eq_ignore_ascii_case("BEGIN") && w1.eq_ignore_ascii_case("PROPOSAL") {
        let rest = strip_leading_words(trimmed, 2);
        return parse_begin_proposal(rest).map(Some);
    }
    if w0.eq_ignore_ascii_case("CREATE") {
        if w1.eq_ignore_ascii_case("GUARD") {
            let rest = strip_leading_words(trimmed, 2);
            return parse_create_guard(rest, false).map(Some);
        }
        if w1.eq_ignore_ascii_case("OR")
            && words.next().is_some_and(|w| w.eq_ignore_ascii_case("REPLACE"))
            && words.next().is_some_and(|w| w.eq_ignore_ascii_case("GUARD"))
        {
            let rest = strip_leading_words(trimmed, 4);
            return parse_create_guard(rest, true).map(Some);
        }
    }
    if w0.eq_ignore_ascii_case("DROP") && w1.eq_ignore_ascii_case("GUARD") {
        let rest = strip_leading_words(trimmed, 2);
        let (name, if_exists) = parse_drop_target(rest, "DROP GUARD")?;
        return Ok(Some(SpecTxStmt::DropGuard { name, if_exists }));
    }
    if w0.eq_ignore_ascii_case("DROP") && w1.eq_ignore_ascii_case("PROPOSAL") {
        let rest = strip_leading_words(trimmed, 2);
        let (name, if_exists) = parse_drop_target(rest, "DROP PROPOSAL")?;
        return Ok(Some(SpecTxStmt::AbortProposal { name, if_exists }));
    }
    if w0.eq_ignore_ascii_case("SHOW") && words.next().is_none() {
        if w1.eq_ignore_ascii_case("GUARDS") {
            return Ok(Some(SpecTxStmt::ShowGuards));
        }
        if w1.eq_ignore_ascii_case("PROPOSALS") {
            return Ok(Some(SpecTxStmt::ShowProposals));
        }
    }
    if w0.eq_ignore_ascii_case("DIFF") && w1.eq_ignore_ascii_case("PROPOSAL") {
        let name = single_name_arg(strip_leading_words(trimmed, 2), "DIFF PROPOSAL")?;
        return Ok(Some(SpecTxStmt::DiffProposal { name }));
    }
    if w0.eq_ignore_ascii_case("PROVE") && w1.eq_ignore_ascii_case("PROPOSAL") {
        let rest = strip_leading_words(trimmed, 2);
        return parse_prove_proposal(rest).map(Some);
    }
    if (w0.eq_ignore_ascii_case("PROMOTE") || w0.eq_ignore_ascii_case("COMMIT")) && w1.eq_ignore_ascii_case("PROPOSAL")
    {
        let rest = strip_leading_words(trimmed, 2);
        return parse_promote_proposal(rest).map(Some);
    }
    if (w0.eq_ignore_ascii_case("ABORT") || w0.eq_ignore_ascii_case("ROLLBACK")) && w1.eq_ignore_ascii_case("PROPOSAL")
    {
        let name = single_name_arg(strip_leading_words(trimmed, 2), "ABORT PROPOSAL")?;
        return Ok(Some(SpecTxStmt::AbortProposal { name, if_exists: false }));
    }
    if w0.eq_ignore_ascii_case("REVERT") && w1.eq_ignore_ascii_case("PROPOSAL") {
        let rest = strip_leading_words(trimmed, 2);
        return parse_revert_proposal(rest).map(Some);
    }
    if w0.eq_ignore_ascii_case("RACE")
        && (w1.eq_ignore_ascii_case("PROPOSALS")
            || (w1.bytes().all(|b| b.is_ascii_digit())
                && words.next().is_some_and(|w| w.eq_ignore_ascii_case("PROPOSALS"))))
    {
        let skip = if w1.eq_ignore_ascii_case("PROPOSALS") { 2 } else { 3 };
        let rest = strip_leading_words(trimmed, skip);
        return parse_race_proposals(rest).map(Some);
    }
    Ok(None)
}

fn parse_begin_proposal(rest: &str) -> Result<SpecTxStmt, OadsError> {
    let mut spec = BeginProposalSpec {
        name: None,
        parent: "main".to_string(),
        ttl_secs: 3_600,
        author: None,
        reason: None,
        storage_mode: "ephemeral".to_string(),
        inline_guards: Vec::new(),
    };
    let mut cursor = rest.trim();
    while !cursor.is_empty() {
        let (tok, after) = next_token(cursor);
        if tok.eq_ignore_ascii_case("FROM") {
            let (parent, next) = next_token(after);
            if parent.is_empty() {
                return Err(OadsError::InvalidSyntax("expected branch name after FROM".into()));
            }
            spec.parent = unquote_ident(parent);
            cursor = next;
        } else if tok.eq_ignore_ascii_case("TTL") {
            let (dur, next) = next_token_or_quoted(after)?;
            spec.ttl_secs = parse_duration_secs(&dur)?;
            cursor = next;
        } else if tok.eq_ignore_ascii_case("REASON") {
            let (val, next) = next_token_or_quoted(after)?;
            spec.reason = Some(val);
            cursor = next;
        } else if tok.eq_ignore_ascii_case("AGENT") || tok.eq_ignore_ascii_case("AUTHOR") {
            let (val, next) = next_token_or_quoted(after)?;
            spec.author = Some(val);
            cursor = next;
        } else if tok.eq_ignore_ascii_case("GUARD") {
            let (val, next) = next_token_or_quoted(after)?;
            spec.inline_guards.push(val);
            cursor = next;
        } else if tok.eq_ignore_ascii_case("WITH") {
            let (inner, next) = take_paren_group(after.trim_start())?;
            parse_begin_with_options(inner, &mut spec)?;
            cursor = next;
        } else if spec.name.is_none() {
            spec.name = Some(unquote_ident(tok));
            cursor = after;
        } else {
            return Err(OadsError::InvalidSyntax(format!(
                "unexpected token in BEGIN PROPOSAL: {tok}"
            )));
        }
    }
    Ok(SpecTxStmt::BeginProposal(spec))
}

fn parse_begin_with_options(inner: &str, spec: &mut BeginProposalSpec) -> Result<(), OadsError> {
    for part in split_top_level_commas(inner) {
        let p = part.trim();
        if p.is_empty() {
            continue;
        }
        let Some((k, v)) = p.split_once('=') else {
            return Err(OadsError::InvalidSyntax(format!(
                "expected key = value in WITH (...): {p}"
            )));
        };
        let key = k.trim().to_ascii_lowercase();
        let val = v.trim().trim_matches('\'').trim_matches('"').to_string();
        match key.as_str() {
            "ttl" => spec.ttl_secs = parse_duration_secs(&val)?,
            "author" | "agent" => spec.author = Some(val),
            "reason" => spec.reason = Some(val),
            "mode" | "storage_mode" => spec.storage_mode = val.to_ascii_lowercase(),
            "parent" | "from" => spec.parent = val,
            "guard" => spec.inline_guards.push(val),
            other => {
                return Err(OadsError::InvalidSyntax(format!(
                    "unknown BEGIN PROPOSAL option: {other}"
                )));
            }
        }
    }
    Ok(())
}

fn parse_create_guard(rest: &str, or_replace: bool) -> Result<SpecTxStmt, OadsError> {
    let (name_tok, mut cursor) = next_token(rest.trim());
    if name_tok.is_empty() {
        return Err(OadsError::InvalidSyntax("CREATE GUARD requires a guard name".into()));
    }
    let name = unquote_ident(name_tok);
    let mut target_table: Option<String> = None;
    let mut severity = GuardSeverity::Block;
    let mut timeout_ms = default_guard_timeout_ms();

    cursor = cursor.trim_start();
    if let Some(after_on) = strip_leading_kw(cursor, "ON") {
        let (tbl, next) = next_token(after_on);
        if tbl.is_empty() {
            return Err(OadsError::InvalidSyntax("expected target after ON".into()));
        }
        let clean = unquote_ident(tbl);
        if !clean.eq_ignore_ascii_case("ALL") && clean != "*" {
            target_table = Some(clean);
        }
        cursor = next.trim_start();
    }

    // Optional outer parentheses around the guard clause: `(NO_DDL_DROP)` or `(CHECK (...))`.
    let (clause_str, mut tail) = if cursor.starts_with('(') {
        take_paren_group(cursor)?
    } else {
        // Clause runs until trailing SEVERITY / ACTION / TIMEOUT keyword.
        split_guard_clause_and_tail(cursor)
    };
    let kind = parse_guard_kind(clause_str.trim(), target_table.as_deref())?;

    tail = tail.trim_start();
    while !tail.is_empty() {
        let (kw, after) = next_token(tail);
        if kw.eq_ignore_ascii_case("SEVERITY") || kw.eq_ignore_ascii_case("ACTION") {
            let (sev, next) = next_token(after);
            if sev.eq_ignore_ascii_case("BLOCK") || sev.eq_ignore_ascii_case("ERROR") {
                severity = GuardSeverity::Block;
            } else if sev.eq_ignore_ascii_case("WARN") || sev.eq_ignore_ascii_case("WARNING") {
                severity = GuardSeverity::Warn;
            } else {
                return Err(OadsError::InvalidSyntax(format!(
                    "expected BLOCK or WARN after {kw}, got {sev}"
                )));
            }
            tail = next.trim_start();
        } else if kw.eq_ignore_ascii_case("TIMEOUT") {
            let (dur, next) = next_token_or_quoted(after)?;
            timeout_ms = parse_timeout_ms(&dur)?;
            tail = next.trim_start();
        } else {
            return Err(OadsError::InvalidSyntax(format!(
                "unexpected token in CREATE GUARD: {kw}"
            )));
        }
    }

    Ok(SpecTxStmt::CreateGuard(GuardSpec {
        name,
        target_table,
        kind,
        severity,
        timeout_ms,
        or_replace,
    }))
}

/// Parse an inline guard string attached to `BEGIN PROPOSAL ... GUARD '...'` or `POST /v1/proposals`.
///
/// Accepts:
/// - Full `CREATE [OR REPLACE] GUARD <name> ...`
/// - `ON <table> <clause> [SEVERITY|ACTION BLOCK|WARN] [TIMEOUT <dur>]`
/// - `<clause> [SEVERITY|ACTION BLOCK|WARN] [TIMEOUT <dur>]`
pub fn parse_inline_guard(raw: &str, default_name: &str) -> Result<GuardSpec, OadsError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Err(OadsError::InvalidSyntax("inline guard cannot be empty".into()));
    }
    if let Some(after_create) = strip_leading_kw(trimmed, "CREATE") {
        let rest = strip_leading_kw(after_create.trim_start(), "OR")
            .and_then(|s| strip_leading_kw(s.trim_start(), "REPLACE"))
            .unwrap_or(after_create)
            .trim_start();
        if let Some(after_guard) = strip_leading_kw(rest, "GUARD") {
            if let SpecTxStmt::CreateGuard(spec) = parse_create_guard(after_guard, false)? {
                return Ok(spec);
            }
        }
        return Err(OadsError::InvalidSyntax(format!(
            "invalid inline CREATE GUARD syntax: {trimmed}"
        )));
    }
    let mut cursor = trimmed;
    let mut target_table: Option<String> = None;
    if let Some(after_on) = strip_leading_kw(cursor, "ON") {
        let (tbl, next) = next_token(after_on);
        if tbl.is_empty() {
            return Err(OadsError::InvalidSyntax("expected target after ON in inline guard".into()));
        }
        let clean = unquote_ident(tbl);
        if !clean.eq_ignore_ascii_case("ALL") && clean != "*" {
            target_table = Some(clean);
        }
        cursor = next.trim_start();
    }
    let (clause_str, mut tail) = if cursor.starts_with('(') {
        take_paren_group(cursor)?
    } else {
        split_guard_clause_and_tail(cursor)
    };
    let kind = parse_guard_kind(clause_str.trim(), target_table.as_deref())?;
    let mut severity = GuardSeverity::Block;
    let mut timeout_ms = default_guard_timeout_ms();
    tail = tail.trim_start();
    while !tail.is_empty() {
        let (kw, after) = next_token(tail);
        if kw.eq_ignore_ascii_case("SEVERITY") || kw.eq_ignore_ascii_case("ACTION") {
            let (sev, next) = next_token(after);
            if sev.eq_ignore_ascii_case("BLOCK") || sev.eq_ignore_ascii_case("ERROR") {
                severity = GuardSeverity::Block;
            } else if sev.eq_ignore_ascii_case("WARN") || sev.eq_ignore_ascii_case("WARNING") {
                severity = GuardSeverity::Warn;
            } else {
                return Err(OadsError::InvalidSyntax(format!(
                    "expected BLOCK or WARN after {kw}, got {sev}"
                )));
            }
            tail = next.trim_start();
        } else if kw.eq_ignore_ascii_case("TIMEOUT") {
            let (dur, next) = next_token_or_quoted(after)?;
            timeout_ms = parse_timeout_ms(&dur)?;
            tail = next.trim_start();
        } else {
            return Err(OadsError::InvalidSyntax(format!(
                "unexpected token in inline guard: {kw}"
            )));
        }
    }
    Ok(GuardSpec {
        name: default_name.to_string(),
        target_table,
        kind,
        severity,
        timeout_ms,
        or_replace: false,
    })
}

fn split_guard_clause_and_tail(s: &str) -> (&str, &str) {
    let mut depth = 0usize;
    let mut in_single = false;
    let bytes = s.as_bytes();
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        if b == b'\'' {
            in_single = !in_single;
            i = i.saturating_add(1);
            continue;
        }
        if !in_single {
            if b == b'(' {
                depth = depth.saturating_add(1);
            } else if b == b')' {
                depth = depth.saturating_sub(1);
            } else if depth == 0 && b.is_ascii_whitespace() {
                let rest = s.get(i..).unwrap_or("").trim_start();
                if starts_with_kw(rest, "SEVERITY") || starts_with_kw(rest, "ACTION") || starts_with_kw(rest, "TIMEOUT")
                {
                    let head = s.get(..i).unwrap_or("").trim_end();
                    return (head, rest);
                }
            }
        }
        i = i.saturating_add(1);
    }
    (s.trim(), "")
}

fn parse_guard_kind(clause: &str, target_table: Option<&str>) -> Result<GuardKind, OadsError> {
    if clause.eq_ignore_ascii_case("NO_DDL_DROP") {
        return Ok(GuardKind::NoDdlDrop);
    }
    if clause.eq_ignore_ascii_case("NO_TRUNCATE") {
        return Ok(GuardKind::NoTruncate);
    }
    if let Some(after) = strip_leading_kw(clause, "MAX_ROWS_AFFECTED") {
        let num = after
            .trim()
            .trim_start_matches("<=")
            .trim_start_matches('<')
            .trim_start_matches('=')
            .trim()
            .trim_matches(|c| c == '(' || c == ')');
        let limit = num
            .parse::<u64>()
            .map_err(|_| OadsError::InvalidSyntax(format!("invalid MAX_ROWS_AFFECTED: {clause}")))?;
        return Ok(GuardKind::MaxRowsAffected {
            limit,
            table: target_table.map(str::to_string),
        });
    }
    if let Some(after) = strip_leading_kw(clause, "MAX_DELETE_RATIO") {
        let num = after
            .trim()
            .trim_start_matches("<=")
            .trim_start_matches('<')
            .trim_start_matches('=')
            .trim()
            .trim_matches(|c| c == '(' || c == ')');
        let max_ratio = num
            .parse::<f64>()
            .map_err(|_| OadsError::InvalidSyntax(format!("invalid MAX_DELETE_RATIO: {clause}")))?;
        if !max_ratio.is_finite() || !(0.0..=1.0).contains(&max_ratio) {
            return Err(OadsError::InvalidSyntax(
                "MAX_DELETE_RATIO must be between 0.0 and 1.0".into(),
            ));
        }
        let table = target_table
            .ok_or_else(|| OadsError::InvalidSyntax("MAX_DELETE_RATIO requires ON <table>".into()))?
            .to_string();
        return Ok(GuardKind::MaxDeleteRatio { max_ratio, table });
    }
    if let Some(after) = strip_leading_kw(clause, "CHECK") {
        let (expr, _) = take_paren_group(after.trim_start())?;
        let table = target_table
            .ok_or_else(|| OadsError::InvalidSyntax("CHECK guard requires ON <table>".into()))?
            .to_string();
        return Ok(GuardKind::Check {
            table,
            expr_sql: expr.trim().to_string(),
        });
    }
    if let Some(after) = strip_leading_kw(clause, "ASSERT_INVARIANT") {
        let after = after.trim_start();
        let (inv_name, query_part) = if after.starts_with('(') {
            (None, after)
        } else {
            let (name_tok, rest) = next_token(after);
            let rest = strip_leading_kw(rest.trim_start(), "AS").unwrap_or(rest).trim_start();
            (Some(unquote_ident(name_tok)), rest)
        };
        let (query_sql, _) = take_paren_group(query_part)?;
        return Ok(GuardKind::AssertInvariant {
            name: inv_name,
            query_sql: query_sql.trim().to_string(),
        });
    }
    Err(OadsError::InvalidSyntax(format!("unrecognized guard clause: {clause}")))
}

fn parse_prove_proposal(rest: &str) -> Result<SpecTxStmt, OadsError> {
    let (name_tok, mut cursor) = next_token(rest.trim());
    if name_tok.is_empty() {
        return Err(OadsError::InvalidSyntax("PROVE PROPOSAL requires <name>".into()));
    }
    let mut sign_mode = SignMode::Ed25519;
    cursor = cursor.trim_start();
    if let Some(after_sign) = strip_leading_kw(cursor, "SIGN") {
        let after_with = strip_leading_kw(after_sign.trim_start(), "WITH").unwrap_or(after_sign);
        let (mode_tok, tail) = next_token(after_with.trim_start());
        if mode_tok.eq_ignore_ascii_case("ED25519") {
            sign_mode = SignMode::Ed25519;
        } else if mode_tok.eq_ignore_ascii_case("NONE") || mode_tok.eq_ignore_ascii_case("SHA256") {
            sign_mode = SignMode::None;
        } else {
            return Err(OadsError::InvalidSyntax(format!(
                "unsupported SIGN WITH mode: {mode_tok}"
            )));
        }
        if !tail.trim().is_empty() {
            return Err(OadsError::InvalidSyntax(format!(
                "unexpected trailing tokens in PROVE PROPOSAL: {tail}"
            )));
        }
    } else if !cursor.is_empty() {
        return Err(OadsError::InvalidSyntax(format!(
            "unexpected trailing tokens in PROVE PROPOSAL: {cursor}"
        )));
    }
    Ok(SpecTxStmt::ProveProposal {
        name: unquote_ident(name_tok),
        sign_mode,
    })
}

fn parse_promote_proposal(rest: &str) -> Result<SpecTxStmt, OadsError> {
    let (name_tok, mut cursor) = next_token(rest.trim());
    if name_tok.is_empty() {
        return Err(OadsError::InvalidSyntax("PROMOTE PROPOSAL requires <name>".into()));
    }
    let mut require_proof = false;
    let mut expected_sha256: Option<String> = None;
    let mut with_rebase = false;
    let mut approval_token: Option<String> = None;

    cursor = cursor.trim_start();
    while !cursor.is_empty() {
        let (tok, after) = next_token(cursor);
        if tok.eq_ignore_ascii_case("REQUIRE") {
            let after_proof = strip_leading_kw(after.trim_start(), "PROOF")
                .ok_or_else(|| OadsError::InvalidSyntax("expected PROOF after REQUIRE".into()))?;
            require_proof = true;
            let trimmed_after = after_proof.trim_start();
            if trimmed_after.starts_with('\'') {
                let (hash, next) = next_token_or_quoted(trimmed_after)?;
                expected_sha256 = Some(hash);
                cursor = next.trim_start();
            } else if !trimmed_after.is_empty()
                && !starts_with_kw(trimmed_after, "WITH")
                && !starts_with_kw(trimmed_after, "APPROVAL")
            {
                let (hash, next) = next_token(trimmed_after);
                expected_sha256 = Some(unquote_ident(hash));
                cursor = next.trim_start();
            } else {
                cursor = trimmed_after;
            }
        } else if tok.eq_ignore_ascii_case("WITH") {
            let (opt, next) = next_token(after.trim_start());
            if opt.eq_ignore_ascii_case("REBASE") {
                with_rebase = true;
                cursor = next.trim_start();
            } else if opt.eq_ignore_ascii_case("APPROVAL") {
                let (sig, tail) = next_token_or_quoted(next.trim_start())?;
                approval_token = Some(sig);
                cursor = tail.trim_start();
            } else {
                return Err(OadsError::InvalidSyntax(format!(
                    "unexpected token after WITH in PROMOTE PROPOSAL: {opt}"
                )));
            }
        } else if tok.eq_ignore_ascii_case("APPROVAL") {
            let (sig, next) = next_token_or_quoted(after.trim_start())?;
            approval_token = Some(sig);
            cursor = next.trim_start();
        } else {
            return Err(OadsError::InvalidSyntax(format!(
                "unexpected token in PROMOTE PROPOSAL: {tok}"
            )));
        }
    }
    Ok(SpecTxStmt::PromoteProposal {
        name: unquote_ident(name_tok),
        require_proof,
        expected_sha256,
        with_rebase,
        approval_token,
    })
}

fn parse_revert_proposal(rest: &str) -> Result<SpecTxStmt, OadsError> {
    let (name_tok, mut cursor) = next_token(rest.trim());
    if name_tok.is_empty() {
        return Err(OadsError::InvalidSyntax("REVERT PROPOSAL requires <name>".into()));
    }
    let mut approval_token: Option<String> = None;
    cursor = cursor.trim_start();
    if let Some(after_with) = strip_leading_kw(cursor, "WITH") {
        cursor = after_with.trim_start();
    }
    if let Some(after_app) = strip_leading_kw(cursor, "APPROVAL") {
        let (sig, next) = next_token_or_quoted(after_app.trim_start())?;
        approval_token = Some(sig);
        cursor = next.trim_start();
    }
    if !cursor.is_empty() {
        return Err(OadsError::InvalidSyntax(format!(
            "unexpected trailing tokens in REVERT PROPOSAL: {cursor}"
        )));
    }
    Ok(SpecTxStmt::RevertProposal {
        name: unquote_ident(name_tok),
        approval_token,
    })
}

fn parse_race_proposals(rest: &str) -> Result<SpecTxStmt, OadsError> {
    let cursor = rest.trim_start();
    let (names_inner, after_names) = take_paren_group(cursor)?;
    let proposals: Vec<String> = split_top_level_commas(names_inner)
        .into_iter()
        .map(|s| unquote_ident(s.trim()))
        .filter(|s| !s.is_empty())
        .collect();
    if proposals.is_empty() {
        return Err(OadsError::InvalidSyntax(
            "RACE PROPOSALS requires at least one proposal name".into(),
        ));
    }
    let after_score = strip_leading_kw(after_names.trim_start(), "SCORE")
        .ok_or_else(|| OadsError::InvalidSyntax("expected SCORE BY (...) in RACE PROPOSALS".into()))?;
    let after_by = strip_leading_kw(after_score.trim_start(), "BY")
        .ok_or_else(|| OadsError::InvalidSyntax("expected BY (...) after SCORE".into()))?;
    let (score_expr, mut tail) = take_paren_group(after_by.trim_start())?;
    let mut descending = true;
    let mut timeout_ms = 30_000u64;
    let mut discard_losers = false;
    let mut promote_winner = false;

    tail = tail.trim_start();
    while !tail.is_empty() {
        let (kw, after) = next_token(tail);
        if kw.eq_ignore_ascii_case("DESC") {
            descending = true;
            tail = after.trim_start();
        } else if kw.eq_ignore_ascii_case("ASC") {
            descending = false;
            tail = after.trim_start();
        } else if kw.eq_ignore_ascii_case("TIMEOUT") {
            let (dur, next) = next_token_or_quoted(after.trim_start())?;
            timeout_ms = parse_timeout_ms(&dur)?;
            tail = next.trim_start();
        } else if kw.eq_ignore_ascii_case("DISCARD") {
            let next = strip_leading_kw(after.trim_start(), "LOSERS")
                .ok_or_else(|| OadsError::InvalidSyntax("expected LOSERS after DISCARD".into()))?;
            discard_losers = true;
            tail = next.trim_start();
        } else if kw.eq_ignore_ascii_case("PROMOTE") {
            let next = strip_leading_kw(after.trim_start(), "WINNER")
                .ok_or_else(|| OadsError::InvalidSyntax("expected WINNER after PROMOTE".into()))?;
            promote_winner = true;
            tail = next.trim_start();
        } else {
            return Err(OadsError::InvalidSyntax(format!(
                "unexpected token in RACE PROPOSALS: {kw}"
            )));
        }
    }

    Ok(SpecTxStmt::RaceProposals {
        proposals,
        score_expr: score_expr.trim().to_string(),
        descending,
        timeout_ms,
        discard_losers,
        promote_winner,
    })
}

fn parse_drop_target(rest: &str, verb: &str) -> Result<(String, bool), OadsError> {
    let mut cursor = rest.trim();
    let mut if_exists = false;
    if let Some(after_if) = strip_leading_kw(cursor, "IF") {
        let after_exists = strip_leading_kw(after_if.trim_start(), "EXISTS")
            .ok_or_else(|| OadsError::InvalidSyntax(format!("{verb}: expected EXISTS after IF")))?;
        if_exists = true;
        cursor = after_exists.trim_start();
    }
    let name = single_name_arg(cursor, verb)?;
    Ok((name, if_exists))
}

fn single_name_arg(rest: &str, verb: &str) -> Result<String, OadsError> {
    let (tok, tail) = next_token(rest.trim());
    if tok.is_empty() {
        return Err(OadsError::InvalidSyntax(format!("{verb} requires a name")));
    }
    if !tail.trim().is_empty() {
        return Err(OadsError::InvalidSyntax(format!(
            "{verb}: unexpected trailing token '{tail}'"
        )));
    }
    Ok(unquote_ident(tok))
}

fn parse_timeout_ms(raw: &str) -> Result<u64, OadsError> {
    let clean = raw.trim().trim_matches('\'').to_ascii_lowercase();
    if let Some(num) = clean.strip_suffix("ms") {
        return num
            .trim()
            .parse::<u64>()
            .map_err(|_| OadsError::InvalidSyntax(format!("invalid timeout: {raw}")));
    }
    if let Some(num) = clean.strip_suffix('s') {
        let secs = num
            .trim()
            .parse::<u64>()
            .map_err(|_| OadsError::InvalidSyntax(format!("invalid timeout: {raw}")))?;
        return Ok(secs.saturating_mul(1_000));
    }
    clean
        .parse::<u64>()
        .map_err(|_| OadsError::InvalidSyntax(format!("invalid timeout: {raw}")))
}

fn strip_leading_words(s: &str, count: usize) -> &str {
    let mut cursor = s.trim_start();
    for _ in 0..count {
        let (_, rest) = next_token(cursor);
        cursor = rest.trim_start();
    }
    cursor
}

fn starts_with_kw(s: &str, kw: &str) -> bool {
    strip_leading_kw(s, kw).is_some()
}

fn strip_leading_kw<'a>(s: &'a str, kw: &str) -> Option<&'a str> {
    let trimmed = s.trim_start();
    let head = trimmed.get(..kw.len())?;
    if !head.eq_ignore_ascii_case(kw) {
        return None;
    }
    let rest = trimmed.get(kw.len()..).unwrap_or("");
    match rest.as_bytes().first() {
        None => Some(""),
        Some(&b) if b.is_ascii_whitespace() || b == b'(' || b == b';' => Some(rest),
        _ => None,
    }
}

fn next_token(s: &str) -> (&str, &str) {
    let trimmed = s.trim_start();
    if trimmed.is_empty() {
        return ("", "");
    }
    let bytes = trimmed.as_bytes();
    let mut i = 0usize;
    let mut in_double = false;
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        if b == b'"' {
            in_double = !in_double;
            i = i.saturating_add(1);
            continue;
        }
        if !in_double && b.is_ascii_whitespace() {
            break;
        }
        i = i.saturating_add(1);
    }
    let tok = trimmed.get(..i).unwrap_or("");
    let rest = trimmed.get(i..).unwrap_or("");
    (tok, rest)
}

fn next_token_or_quoted(s: &str) -> Result<(String, &str), OadsError> {
    let trimmed = s.trim_start();
    if let Some(after_open) = trimmed.strip_prefix('\'') {
        let bytes = after_open.as_bytes();
        let mut out = String::new();
        let mut i = 0usize;
        while i < bytes.len() {
            let b = bytes.get(i).copied().unwrap_or(0);
            if b == b'\'' {
                if bytes.get(i.saturating_add(1)) == Some(&b'\'') {
                    out.push('\'');
                    i = i.saturating_add(2);
                    continue;
                }
                let rest = after_open.get(i.saturating_add(1)..).unwrap_or("");
                return Ok((out, rest));
            }
            let ch = after_open
                .get(i..)
                .and_then(|sub| sub.chars().next())
                .ok_or_else(|| OadsError::InvalidSyntax("invalid UTF-8 in quoted string".into()))?;
            out.push(ch);
            i = i.saturating_add(ch.len_utf8());
        }
        return Err(OadsError::InvalidSyntax("unterminated single-quoted string".into()));
    }
    let (tok, rest) = next_token(trimmed);
    if tok.is_empty() {
        return Err(OadsError::InvalidSyntax("expected value token".into()));
    }
    Ok((unquote_ident(tok), rest))
}

fn take_paren_group(s: &str) -> Result<(&str, &str), OadsError> {
    let trimmed = s.trim_start();
    let Some(after_open) = trimmed.strip_prefix('(') else {
        return Err(OadsError::InvalidSyntax(format!("expected '(' at: {trimmed}")));
    };
    let bytes = after_open.as_bytes();
    let mut depth = 1usize;
    let mut in_single = false;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = bytes.get(i).copied().unwrap_or(0);
        if b == b'\'' {
            in_single = !in_single;
        } else if !in_single {
            if b == b'(' {
                depth = depth.saturating_add(1);
            } else if b == b')' {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    let inner = after_open.get(..i).unwrap_or("");
                    let rest = after_open.get(i.saturating_add(1)..).unwrap_or("");
                    return Ok((inner, rest));
                }
            }
        }
        i = i.saturating_add(1);
    }
    Err(OadsError::InvalidSyntax("unclosed '('".into()))
}

fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut in_single = false;
    let mut start = 0usize;
    let bytes = s.as_bytes();
    for (i, &b) in bytes.iter().enumerate() {
        if b == b'\'' {
            in_single = !in_single;
        } else if !in_single {
            if b == b'(' {
                depth = depth.saturating_add(1);
            } else if b == b')' {
                depth = depth.saturating_sub(1);
            } else if b == b',' && depth == 0 {
                out.push(s.get(start..i).unwrap_or(""));
                start = i.saturating_add(1);
            }
        }
    }
    out.push(s.get(start..).unwrap_or(""));
    out
}

fn unquote_ident(raw: &str) -> String {
    let t = raw.trim();
    if let Some(inner) = t.strip_prefix('"').and_then(|s| s.strip_suffix('"')) {
        inner.replace("\"\"", "\"")
    } else if let Some(inner) = t.strip_prefix('\'').and_then(|s| s.strip_suffix('\'')) {
        inner.replace("''", "'")
    } else {
        t.to_string()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn parses_full_and_shorthand_spectx_grammar() {
        let p = try_parse_spectx_sql(
            "BEGIN PROPOSAL fix_prices FROM main WITH (ttl = '10m', author = 'bot-1', reason = 'reprice')",
        )
        .ok()
        .flatten();
        assert!(
            matches!(p, Some(SpecTxStmt::BeginProposal(ref s)) if s.name.as_deref() == Some("fix_prices") && s.ttl_secs == 600)
        );

        let g1 = try_parse_spectx_sql(
            "CREATE OR REPLACE GUARD no_neg ON accounts CHECK (balance >= 0) SEVERITY BLOCK TIMEOUT 2000ms",
        )
        .ok()
        .flatten();
        assert!(
            matches!(g1, Some(SpecTxStmt::CreateGuard(ref g)) if g.or_replace && g.severity == GuardSeverity::Block && g.timeout_ms == 2000)
        );

        let g2 = try_parse_spectx_sql(
            "CREATE GUARD inv_sum (ASSERT_INVARIANT total_pos AS (SELECT sum(balance) >= 0 FROM accounts)) ACTION WARN",
        )
        .ok()
        .flatten();
        assert!(matches!(g2, Some(SpecTxStmt::CreateGuard(ref g)) if g.severity == GuardSeverity::Warn));

        let pr = try_parse_spectx_sql("PROVE PROPOSAL fix_prices SIGN WITH NONE")
            .ok()
            .flatten();
        assert_eq!(
            pr,
            Some(SpecTxStmt::ProveProposal {
                name: "fix_prices".into(),
                sign_mode: SignMode::None,
            })
        );

        let pm =
            try_parse_spectx_sql("PROMOTE PROPOSAL fix_prices REQUIRE PROOF 'deadbeef' WITH REBASE APPROVAL 'sig123'")
                .ok()
                .flatten();
        assert!(matches!(
            pm,
            Some(SpecTxStmt::PromoteProposal {
                require_proof: true,
                with_rebase: true,
                ..
            })
        ));

        let rc = try_parse_spectx_sql(
            "RACE 2 PROPOSALS (p1, p2) SCORE BY (SELECT count(*) FROM accounts) DESC TIMEOUT 5s DISCARD LOSERS PROMOTE WINNER",
        )
        .ok()
        .flatten();
        assert!(
            matches!(rc, Some(SpecTxStmt::RaceProposals { ref proposals, discard_losers: true, promote_winner: true, .. }) if proposals.len() == 2)
        );

        assert_eq!(try_parse_spectx_sql("SELECT 1").ok().flatten(), None);
        assert_eq!(try_parse_spectx_sql("BEGIN").ok().flatten(), None);
    }
}
