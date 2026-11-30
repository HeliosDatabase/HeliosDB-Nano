//! Canonical SQL parser for online HA and replication operations.
//!
//! Supported operator statements:
//! - `ALTER REPLICATION [CHECK] SET <key> = <val> [FORCE]`
//! - `ALTER REPLICATION [CHECK] SET ROLE PRIMARY | STANDALONE`
//! - `ALTER REPLICATION [CHECK] REMOVE STANDBY '<id>' [FORCE]`
//! - `ALTER REPLICATION [CHECK] REFUSE STANDBY '<id>'`
//! - `ALTER REPLICATION [CHECK] ADMIT STANDBY '<id>'`
//! - `ALTER REPLICATION [CHECK] SET PRIMARY '<host:port>'`
//! - `FENCE [CHECK]`
//! - `UNFENCE [CHECK] [FORCE]`
//! - `DEMOTE [CHECK] TO '<host:port>' [FORCE]`
//!
//! Plus live-node CLI queries (admin-only):
//! - `SHOW ARCHIVE LIST`
//! - `SHOW ARCHIVE VERIFY [DEEP]`
//! - `SHOW ARCHIVE GAPS [FROM <seq>]`
//! - `ALTER REPLICATION PRUNE ARCHIVE [DRY RUN] [RECOVERY WINDOW '<w>'] [MAX BYTES '<b>'] [DISK RESERVE '<r>']`
//! - `SHOW STANDBY VERIFY [AGAINST '<host:port>'] [LEAF BYTES <bytes>]`

/// Target role for `ALTER REPLICATION [CHECK] SET ROLE ...`.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum TargetRole {
    Primary,
    Standalone,
}

impl TargetRole {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Primary => "primary",
            Self::Standalone => "standalone",
        }
    }
}

/// Parsed online HA / replication statement.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum OnlineHaStatement {
    /// `ALTER REPLICATION [CHECK] SET <key> = <value> [FORCE]` (`value = None` for `DEFAULT`).
    SetSetting {
        check: bool,
        key: String,
        value: Option<String>,
        force: bool,
    },
    /// `ALTER REPLICATION [CHECK] SET ROLE PRIMARY | STANDALONE`
    SetRole { check: bool, role: TargetRole },
    /// `ALTER REPLICATION [CHECK] REMOVE STANDBY '<id>' [FORCE]`
    RemoveStandby { check: bool, target: String, force: bool },
    /// `ALTER REPLICATION [CHECK] REFUSE STANDBY '<id>'`
    RefuseStandby { check: bool, node_id: String },
    /// `ALTER REPLICATION [CHECK] ADMIT STANDBY '<id>'`
    AdmitStandby { check: bool, node_id: String },
    /// `ALTER REPLICATION [CHECK] SET PRIMARY '<host:port>'`
    SetPrimary { check: bool, primary_host: String },
    /// `FENCE [CHECK]`
    Fence { check: bool },
    /// `UNFENCE [CHECK] [FORCE]`
    Unfence { check: bool, force: bool },
    /// `DEMOTE [CHECK] TO '<host:port>' [FORCE]`
    Demote {
        check: bool,
        primary_host: String,
        force: bool,
    },
    /// `SHOW ARCHIVE LIST`
    ShowArchiveList,
    /// `SHOW ARCHIVE VERIFY [DEEP]`
    ShowArchiveVerify { deep: bool },
    /// `SHOW ARCHIVE GAPS [FROM <seq>]`
    ShowArchiveGaps { from: Option<u64> },
    /// `ALTER REPLICATION PRUNE ARCHIVE ...`
    PruneArchive {
        dry_run: bool,
        recovery_window: Option<String>,
        max_bytes: Option<String>,
        disk_reserve: Option<String>,
    },
    /// `SHOW STANDBY VERIFY [AGAINST '<host:port>'] [LEAF BYTES <bytes>]`
    ShowStandbyVerify {
        against: Option<String>,
        leaf_bytes: Option<u32>,
    },
}

impl OnlineHaStatement {
    /// Canonical action label for privilege checks, audit logs, and error messages.
    pub fn action_name(&self) -> &'static str {
        match self {
            Self::SetSetting { .. } => "ALTER REPLICATION SET",
            Self::SetRole { .. } => "ALTER REPLICATION SET ROLE",
            Self::RemoveStandby { .. } => "ALTER REPLICATION REMOVE STANDBY",
            Self::RefuseStandby { .. } => "ALTER REPLICATION REFUSE STANDBY",
            Self::AdmitStandby { .. } => "ALTER REPLICATION ADMIT STANDBY",
            Self::SetPrimary { .. } => "ALTER REPLICATION SET PRIMARY",
            Self::Fence { .. } => "FENCE",
            Self::Unfence { .. } => "UNFENCE",
            Self::Demote { .. } => "DEMOTE",
            Self::ShowArchiveList => "SHOW ARCHIVE LIST",
            Self::ShowArchiveVerify { .. } => "SHOW ARCHIVE VERIFY",
            Self::ShowArchiveGaps { .. } => "SHOW ARCHIVE GAPS",
            Self::PruneArchive { .. } => "ALTER REPLICATION PRUNE ARCHIVE",
            Self::ShowStandbyVerify { .. } => "SHOW STANDBY VERIFY",
        }
    }

    /// Whether this statement is a dry-run `CHECK` or read-only inspection.
    pub fn is_read_only_inspection(&self) -> bool {
        match self {
            Self::SetSetting { check, .. }
            | Self::SetRole { check, .. }
            | Self::RemoveStandby { check, .. }
            | Self::RefuseStandby { check, .. }
            | Self::AdmitStandby { check, .. }
            | Self::SetPrimary { check, .. }
            | Self::Fence { check }
            | Self::Unfence { check, .. }
            | Self::Demote { check, .. } => *check,
            Self::ShowArchiveList
            | Self::ShowArchiveVerify { .. }
            | Self::ShowArchiveGaps { .. }
            | Self::ShowStandbyVerify { .. } => true,
            Self::PruneArchive { dry_run, .. } => *dry_run,
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Token {
    Word(String),
    SingleQuoted(String),
    Eq,
}

impl Token {
    fn is_kw(&self, kw: &str) -> bool {
        matches!(self, Self::Word(w) if w.eq_ignore_ascii_case(kw))
    }

    fn as_text(&self) -> Option<&str> {
        match self {
            Self::Word(s) | Self::SingleQuoted(s) => Some(s.as_str()),
            Self::Eq => None,
        }
    }
}

/// Strip leading SQL line (`--`) and block (`/* ... */`) comments and whitespace.
fn skip_leading_comments(mut s: &str) -> &str {
    loop {
        s = s.trim_start();
        if let Some(rest) = s.strip_prefix("--") {
            match rest.find('\n') {
                Some(idx) => s = rest.get(idx + 1..).unwrap_or(""),
                None => return "",
            }
        } else if let Some(rest) = s.strip_prefix("/*") {
            match rest.find("*/") {
                Some(idx) => s = rest.get(idx + 2..).unwrap_or(""),
                None => return "",
            }
        } else {
            return s;
        }
    }
}

fn tokenize(input: &str) -> Result<Vec<Token>, String> {
    let mut tokens = Vec::new();
    let mut rest = input.trim();
    while !rest.is_empty() {
        rest = skip_leading_comments(rest);
        if rest.is_empty() {
            break;
        }
        if let Some(after_semi) = rest.strip_prefix(';') {
            let tail = skip_leading_comments(after_semi).trim();
            if !tail.is_empty() {
                return Err("cannot combine multiple statements with an HA control statement".to_string());
            }
            break;
        }
        if let Some(after_eq) = rest.strip_prefix('=') {
            tokens.push(Token::Eq);
            rest = after_eq;
            continue;
        }
        if let Some(after_quote) = rest.strip_prefix('\'') {
            let mut val = String::new();
            let mut chars = after_quote.char_indices();
            let mut closed = false;
            let mut consumed = 0;
            while let Some((idx, ch)) = chars.next() {
                if ch == '\'' {
                    if let Some((_, '\'')) = chars.clone().next() {
                        let _ = chars.next();
                        val.push('\'');
                    } else {
                        closed = true;
                        consumed = idx + 1;
                        break;
                    }
                } else {
                    val.push(ch);
                }
            }
            if !closed {
                return Err("unterminated quoted string literal".to_string());
            }
            tokens.push(Token::SingleQuoted(val));
            rest = after_quote.get(consumed..).unwrap_or("");
            continue;
        }
        if let Some(after_dquote) = rest.strip_prefix('"') {
            let Some(end) = after_dquote.find('"') else {
                return Err("unterminated double-quoted identifier".to_string());
            };
            let ident = after_dquote.get(..end).unwrap_or("").to_string();
            tokens.push(Token::Word(ident));
            rest = after_dquote.get(end + 1..).unwrap_or("");
            continue;
        }
        let end = rest
            .find(|c: char| c.is_whitespace() || c == '=' || c == ';' || c == '\'')
            .unwrap_or(rest.len());
        let word = rest.get(..end).unwrap_or("");
        if word.is_empty() {
            return Err("unexpected token in HA statement".to_string());
        }
        tokens.push(Token::Word(word.to_string()));
        rest = rest.get(end..).unwrap_or("");
    }
    Ok(tokens)
}

/// Parse `sql` if it begins with one of the online HA / replication prefixes.
/// Returns `None` if `sql` is an unrelated SQL statement.
pub fn parse(sql: &str) -> Option<Result<OnlineHaStatement, String>> {
    let trimmed = skip_leading_comments(sql).trim();
    if trimmed.is_empty() {
        return None;
    }
    let first_end = trimmed
        .find(|c: char| c.is_whitespace() || c == ';')
        .unwrap_or(trimmed.len());
    let first = trimmed.get(..first_end).unwrap_or("");

    if first.eq_ignore_ascii_case("FENCE") {
        return Some(parse_fence(trimmed));
    }
    if first.eq_ignore_ascii_case("UNFENCE") {
        return Some(parse_unfence(trimmed));
    }
    if first.eq_ignore_ascii_case("DEMOTE") {
        return Some(parse_demote(trimmed));
    }
    if first.eq_ignore_ascii_case("ALTER") {
        let after_first = skip_leading_comments(trimmed.get(first_end..).unwrap_or(""));
        let second_end = after_first
            .find(|c: char| c.is_whitespace() || c == ';')
            .unwrap_or(after_first.len());
        let second = after_first.get(..second_end).unwrap_or("");
        if second.eq_ignore_ascii_case("REPLICATION") {
            return Some(parse_alter_replication(trimmed));
        }
        return None;
    }
    if first.eq_ignore_ascii_case("SHOW") {
        let after_first = skip_leading_comments(trimmed.get(first_end..).unwrap_or(""));
        let second_end = after_first
            .find(|c: char| c.is_whitespace() || c == ';')
            .unwrap_or(after_first.len());
        let second = after_first.get(..second_end).unwrap_or("");
        if second.eq_ignore_ascii_case("ARCHIVE") {
            return Some(parse_show_archive(trimmed));
        }
        if second.eq_ignore_ascii_case("STANDBY") {
            let after_second = skip_leading_comments(after_first.get(second_end..).unwrap_or(""));
            let third_end = after_second
                .find(|c: char| c.is_whitespace() || c == ';')
                .unwrap_or(after_second.len());
            let third = after_second.get(..third_end).unwrap_or("");
            if third.eq_ignore_ascii_case("VERIFY") {
                return Some(parse_show_standby_verify(trimmed));
            }
        }
    }
    None
}

fn parse_fence(sql: &str) -> Result<OnlineHaStatement, String> {
    let tokens = tokenize(sql)?;
    match tokens.get(1..) {
        Some([]) => Ok(OnlineHaStatement::Fence { check: false }),
        Some([t]) if t.is_kw("CHECK") => Ok(OnlineHaStatement::Fence { check: true }),
        _ => Err("syntax error in FENCE: expected `FENCE [CHECK]`".to_string()),
    }
}

fn parse_unfence(sql: &str) -> Result<OnlineHaStatement, String> {
    let tokens = tokenize(sql)?;
    let mut check = false;
    let mut force = false;
    for tok in tokens.get(1..).unwrap_or(&[]) {
        if tok.is_kw("CHECK") && !check && !force {
            check = true;
        } else if tok.is_kw("FORCE") && !force {
            force = true;
        } else {
            return Err("syntax error in UNFENCE: expected `UNFENCE [CHECK] [FORCE]`".to_string());
        }
    }
    Ok(OnlineHaStatement::Unfence { check, force })
}

fn parse_demote(sql: &str) -> Result<OnlineHaStatement, String> {
    let tokens = tokenize(sql)?;
    let mut idx = 1usize;
    let mut check = false;
    if tokens.get(idx).is_some_and(|t| t.is_kw("CHECK")) {
        check = true;
        idx += 1;
    }
    if !tokens.get(idx).is_some_and(|t| t.is_kw("TO")) {
        return Err("syntax error in DEMOTE: expected `DEMOTE [CHECK] TO '<host:port>' [FORCE]`".to_string());
    }
    idx += 1;
    let Some(host) = tokens
        .get(idx)
        .and_then(Token::as_text)
        .map(str::trim)
        .filter(|s| !s.is_empty())
    else {
        return Err("syntax error in DEMOTE: missing target '<host:port>'".to_string());
    };
    let primary_host = host.to_string();
    idx += 1;
    let mut force = false;
    if tokens.get(idx).is_some_and(|t| t.is_kw("FORCE")) {
        force = true;
        idx += 1;
    }
    if idx != tokens.len() {
        return Err("syntax error in DEMOTE: expected `DEMOTE [CHECK] TO '<host:port>' [FORCE]`".to_string());
    }
    Ok(OnlineHaStatement::Demote {
        check,
        primary_host,
        force,
    })
}

fn parse_alter_replication(sql: &str) -> Result<OnlineHaStatement, String> {
    let tokens = tokenize(sql)?;
    let mut idx = 2usize; // after ALTER REPLICATION
    if tokens.get(idx).is_some_and(|t| t.is_kw("PRUNE")) {
        return parse_prune_archive(&tokens, idx + 1);
    }
    let mut check = false;
    if tokens.get(idx).is_some_and(|t| t.is_kw("CHECK")) {
        check = true;
        idx += 1;
    }
    let Some(verb) = tokens.get(idx) else {
        return Err(
            "syntax error in ALTER REPLICATION: expected SET, REMOVE STANDBY, REFUSE STANDBY, or ADMIT STANDBY"
                .to_string(),
        );
    };
    if verb.is_kw("SET") {
        idx += 1;
        if tokens.get(idx).is_some_and(|t| t.is_kw("ROLE")) {
            idx += 1;
            let role = match tokens.get(idx) {
                Some(t) if t.is_kw("PRIMARY") => TargetRole::Primary,
                Some(t) if t.is_kw("STANDALONE") => TargetRole::Standalone,
                _ => {
                    return Err(
                        "syntax error in ALTER REPLICATION SET ROLE: expected PRIMARY or STANDALONE".to_string(),
                    )
                }
            };
            idx += 1;
            if idx != tokens.len() {
                return Err("syntax error in ALTER REPLICATION SET ROLE: unexpected trailing tokens".to_string());
            }
            return Ok(OnlineHaStatement::SetRole { check, role });
        }
        if tokens.get(idx).is_some_and(|t| t.is_kw("PRIMARY")) && !matches!(tokens.get(idx + 1), Some(Token::Eq)) {
            idx += 1;
            if tokens.get(idx).is_some_and(|t| t.is_kw("TO")) {
                idx += 1;
            }
            let Some(host) = tokens
                .get(idx)
                .and_then(Token::as_text)
                .map(str::trim)
                .filter(|s| !s.is_empty())
            else {
                return Err("syntax error in ALTER REPLICATION SET PRIMARY: expected '<host:port>'".to_string());
            };
            idx += 1;
            if idx != tokens.len() {
                return Err("syntax error in ALTER REPLICATION SET PRIMARY: unexpected trailing tokens".to_string());
            }
            return Ok(OnlineHaStatement::SetPrimary {
                check,
                primary_host: host.to_string(),
            });
        }
        let Some(key) = tokens
            .get(idx)
            .and_then(Token::as_text)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err("syntax error in ALTER REPLICATION SET: expected parameter name, ROLE, or PRIMARY".to_string());
        };
        let key = key.to_ascii_lowercase();
        idx += 1;
        match tokens.get(idx) {
            Some(Token::Eq) => idx += 1,
            Some(t) if t.is_kw("TO") => idx += 1,
            _ => return Err("syntax error in ALTER REPLICATION SET: expected `=` after parameter name".to_string()),
        }
        let Some(val_tok) = tokens.get(idx) else {
            return Err("syntax error in ALTER REPLICATION SET: missing parameter value".to_string());
        };
        let value = match val_tok {
            Token::Word(w) if w.eq_ignore_ascii_case("DEFAULT") => None,
            Token::Word(w) => Some(w.clone()),
            Token::SingleQuoted(s) => Some(s.clone()),
            Token::Eq => return Err("syntax error in ALTER REPLICATION SET: unexpected `=`".to_string()),
        };
        idx += 1;
        let mut force = false;
        if tokens.get(idx).is_some_and(|t| t.is_kw("FORCE")) {
            force = true;
            idx += 1;
        }
        if idx != tokens.len() {
            return Err(
                "syntax error in ALTER REPLICATION SET: expected `ALTER REPLICATION [CHECK] SET <key> = <val> [FORCE]`"
                    .to_string(),
            );
        }
        return Ok(OnlineHaStatement::SetSetting {
            check,
            key,
            value,
            force,
        });
    }
    if verb.is_kw("RESET") {
        idx += 1;
        let Some(key) = tokens
            .get(idx)
            .and_then(Token::as_text)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err("syntax error in ALTER REPLICATION RESET: missing parameter name".to_string());
        };
        let key = key.to_ascii_lowercase();
        idx += 1;
        let mut force = false;
        if tokens.get(idx).is_some_and(|t| t.is_kw("FORCE")) {
            force = true;
            idx += 1;
        }
        if idx != tokens.len() {
            return Err("syntax error in ALTER REPLICATION RESET: unexpected trailing tokens".to_string());
        }
        return Ok(OnlineHaStatement::SetSetting {
            check,
            key,
            value: None,
            force,
        });
    }
    if verb.is_kw("REMOVE") {
        idx += 1;
        if !tokens.get(idx).is_some_and(|t| t.is_kw("STANDBY")) {
            return Err("syntax error in ALTER REPLICATION REMOVE: expected `STANDBY '<id>'`".to_string());
        }
        idx += 1;
        let Some(target) = tokens
            .get(idx)
            .and_then(Token::as_text)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err("syntax error in ALTER REPLICATION REMOVE STANDBY: missing standby id or alias".to_string());
        };
        let target = target.to_string();
        idx += 1;
        let mut force = false;
        if tokens.get(idx).is_some_and(|t| t.is_kw("FORCE")) {
            force = true;
            idx += 1;
        }
        if idx != tokens.len() {
            return Err(
                "syntax error in ALTER REPLICATION REMOVE STANDBY: expected `ALTER REPLICATION [CHECK] REMOVE STANDBY '<id>' [FORCE]`"
                    .to_string(),
            );
        }
        return Ok(OnlineHaStatement::RemoveStandby { check, target, force });
    }
    if verb.is_kw("REFUSE") {
        idx += 1;
        if !tokens.get(idx).is_some_and(|t| t.is_kw("STANDBY")) {
            return Err("syntax error in ALTER REPLICATION REFUSE: expected `STANDBY '<id>'`".to_string());
        }
        idx += 1;
        let Some(node_id) = tokens
            .get(idx)
            .and_then(Token::as_text)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err("syntax error in ALTER REPLICATION REFUSE STANDBY: missing standby node id".to_string());
        };
        idx += 1;
        if idx != tokens.len() {
            return Err("syntax error in ALTER REPLICATION REFUSE STANDBY: unexpected trailing tokens".to_string());
        }
        return Ok(OnlineHaStatement::RefuseStandby {
            check,
            node_id: node_id.to_string(),
        });
    }
    if verb.is_kw("ADMIT") {
        idx += 1;
        if !tokens.get(idx).is_some_and(|t| t.is_kw("STANDBY")) {
            return Err("syntax error in ALTER REPLICATION ADMIT: expected `STANDBY '<id>'`".to_string());
        }
        idx += 1;
        let Some(node_id) = tokens
            .get(idx)
            .and_then(Token::as_text)
            .map(str::trim)
            .filter(|s| !s.is_empty())
        else {
            return Err("syntax error in ALTER REPLICATION ADMIT STANDBY: missing standby node id".to_string());
        };
        idx += 1;
        if idx != tokens.len() {
            return Err("syntax error in ALTER REPLICATION ADMIT STANDBY: unexpected trailing tokens".to_string());
        }
        return Ok(OnlineHaStatement::AdmitStandby {
            check,
            node_id: node_id.to_string(),
        });
    }
    Err(
        "syntax error in ALTER REPLICATION: expected SET, SET ROLE, SET PRIMARY, REMOVE STANDBY, REFUSE STANDBY, or ADMIT STANDBY"
            .to_string(),
    )
}

fn parse_show_archive(sql: &str) -> Result<OnlineHaStatement, String> {
    let tokens = tokenize(sql)?;
    match tokens.get(2) {
        Some(t) if t.is_kw("LIST") && tokens.len() == 3 => Ok(OnlineHaStatement::ShowArchiveList),
        Some(t) if t.is_kw("VERIFY") => match tokens.get(3..) {
            Some([]) => Ok(OnlineHaStatement::ShowArchiveVerify { deep: false }),
            Some([d]) if d.is_kw("DEEP") => Ok(OnlineHaStatement::ShowArchiveVerify { deep: true }),
            _ => Err("syntax error in SHOW ARCHIVE VERIFY: expected `SHOW ARCHIVE VERIFY [DEEP]`".to_string()),
        },
        Some(t) if t.is_kw("GAPS") => match tokens.get(3..) {
            Some([]) => Ok(OnlineHaStatement::ShowArchiveGaps { from: None }),
            Some([f, n]) if f.is_kw("FROM") => {
                let seq = n
                    .as_text()
                    .and_then(|s| s.parse::<u64>().ok())
                    .ok_or_else(|| "syntax error in SHOW ARCHIVE GAPS: FROM requires a sequence integer".to_string())?;
                Ok(OnlineHaStatement::ShowArchiveGaps { from: Some(seq) })
            }
            _ => Err("syntax error in SHOW ARCHIVE GAPS: expected `SHOW ARCHIVE GAPS [FROM <seq>]`".to_string()),
        },
        _ => Err("syntax error in SHOW ARCHIVE: expected LIST, VERIFY, or GAPS".to_string()),
    }
}

fn parse_prune_archive(tokens: &[Token], mut idx: usize) -> Result<OnlineHaStatement, String> {
    if !tokens.get(idx).is_some_and(|t| t.is_kw("ARCHIVE")) {
        return Err("syntax error in ALTER REPLICATION PRUNE: expected `ARCHIVE`".to_string());
    }
    idx += 1;
    let mut dry_run = false;
    let mut recovery_window = None;
    let mut max_bytes = None;
    let mut disk_reserve = None;
    while idx < tokens.len() {
        if tokens.get(idx).is_some_and(|t| t.is_kw("DRY")) && tokens.get(idx + 1).is_some_and(|t| t.is_kw("RUN")) {
            dry_run = true;
            idx += 2;
        } else if tokens.get(idx).is_some_and(|t| t.is_kw("RECOVERY"))
            && tokens.get(idx + 1).is_some_and(|t| t.is_kw("WINDOW"))
        {
            let val = tokens
                .get(idx + 2)
                .and_then(Token::as_text)
                .ok_or_else(|| "missing value after RECOVERY WINDOW".to_string())?;
            recovery_window = Some(val.to_string());
            idx += 3;
        } else if tokens.get(idx).is_some_and(|t| t.is_kw("MAX"))
            && tokens.get(idx + 1).is_some_and(|t| t.is_kw("BYTES"))
        {
            let val = tokens
                .get(idx + 2)
                .and_then(Token::as_text)
                .ok_or_else(|| "missing value after MAX BYTES".to_string())?;
            max_bytes = Some(val.to_string());
            idx += 3;
        } else if tokens.get(idx).is_some_and(|t| t.is_kw("DISK"))
            && tokens.get(idx + 1).is_some_and(|t| t.is_kw("RESERVE"))
        {
            let val = tokens
                .get(idx + 2)
                .and_then(Token::as_text)
                .ok_or_else(|| "missing value after DISK RESERVE".to_string())?;
            disk_reserve = Some(val.to_string());
            idx += 3;
        } else {
            return Err("syntax error in ALTER REPLICATION PRUNE ARCHIVE".to_string());
        }
    }
    Ok(OnlineHaStatement::PruneArchive {
        dry_run,
        recovery_window,
        max_bytes,
        disk_reserve,
    })
}

fn parse_show_standby_verify(sql: &str) -> Result<OnlineHaStatement, String> {
    let tokens = tokenize(sql)?;
    let mut idx = 3usize; // after SHOW STANDBY VERIFY
    let mut against = None;
    let mut leaf_bytes = None;
    while idx < tokens.len() {
        if tokens.get(idx).is_some_and(|t| t.is_kw("AGAINST")) {
            let host = tokens
                .get(idx + 1)
                .and_then(Token::as_text)
                .map(str::trim)
                .filter(|s| !s.is_empty())
                .ok_or_else(|| "syntax error in SHOW STANDBY VERIFY: missing host after AGAINST".to_string())?;
            against = Some(host.to_string());
            idx += 2;
        } else if tokens.get(idx).is_some_and(|t| t.is_kw("LEAF"))
            && tokens.get(idx + 1).is_some_and(|t| t.is_kw("BYTES"))
        {
            let n = tokens
                .get(idx + 2)
                .and_then(Token::as_text)
                .and_then(|s| s.parse::<u32>().ok())
                .ok_or_else(|| "syntax error in SHOW STANDBY VERIFY: LEAF BYTES requires u32".to_string())?;
            leaf_bytes = Some(n);
            idx += 3;
        } else {
            return Err("syntax error in SHOW STANDBY VERIFY".to_string());
        }
    }
    Ok(OnlineHaStatement::ShowStandbyVerify { against, leaf_bytes })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn parses_all_canonical_forms() {
        assert_eq!(
            parse("ALTER REPLICATION SET sync_mode = 'sync'").unwrap().unwrap(),
            OnlineHaStatement::SetSetting {
                check: false,
                key: "sync_mode".to_string(),
                value: Some("sync".to_string()),
                force: false,
            }
        );
        assert_eq!(
            parse("/* comment */ ALTER REPLICATION CHECK SET replication.min_acks = 2 FORCE;")
                .unwrap()
                .unwrap(),
            OnlineHaStatement::SetSetting {
                check: true,
                key: "replication.min_acks".to_string(),
                value: Some("2".to_string()),
                force: true,
            }
        );
        assert_eq!(
            parse("ALTER REPLICATION SET ROLE PRIMARY").unwrap().unwrap(),
            OnlineHaStatement::SetRole {
                check: false,
                role: TargetRole::Primary,
            }
        );
        assert_eq!(
            parse("ALTER REPLICATION CHECK SET ROLE STANDALONE").unwrap().unwrap(),
            OnlineHaStatement::SetRole {
                check: true,
                role: TargetRole::Standalone,
            }
        );
        assert_eq!(
            parse("ALTER REPLICATION REMOVE STANDBY 'node-1' FORCE")
                .unwrap()
                .unwrap(),
            OnlineHaStatement::RemoveStandby {
                check: false,
                target: "node-1".to_string(),
                force: true,
            }
        );
        assert_eq!(
            parse("ALTER REPLICATION CHECK REFUSE STANDBY 'abc-123'")
                .unwrap()
                .unwrap(),
            OnlineHaStatement::RefuseStandby {
                check: true,
                node_id: "abc-123".to_string(),
            }
        );
        assert_eq!(
            parse("ALTER REPLICATION ADMIT STANDBY 'abc-123'").unwrap().unwrap(),
            OnlineHaStatement::AdmitStandby {
                check: false,
                node_id: "abc-123".to_string(),
            }
        );
        assert_eq!(
            parse("ALTER REPLICATION CHECK SET PRIMARY '127.0.0.1:5433'")
                .unwrap()
                .unwrap(),
            OnlineHaStatement::SetPrimary {
                check: true,
                primary_host: "127.0.0.1:5433".to_string(),
            }
        );
        assert_eq!(
            parse("FENCE").unwrap().unwrap(),
            OnlineHaStatement::Fence { check: false }
        );
        assert_eq!(
            parse("FENCE CHECK;").unwrap().unwrap(),
            OnlineHaStatement::Fence { check: true }
        );
        assert_eq!(
            parse("UNFENCE CHECK FORCE").unwrap().unwrap(),
            OnlineHaStatement::Unfence {
                check: true,
                force: true,
            }
        );
        assert_eq!(
            parse("DEMOTE TO '127.0.0.1:5433' FORCE").unwrap().unwrap(),
            OnlineHaStatement::Demote {
                check: false,
                primary_host: "127.0.0.1:5433".to_string(),
                force: true,
            }
        );
        assert!(parse("SELECT 1").is_none());
        assert!(parse("ALTER SYSTEM SET storage.statement_timeout_ms = 100").is_none());
        assert!(parse("ALTER TABLE items ADD COLUMN x INT").is_none());
        assert!(parse("SHOW ALL").is_none());
    }
}
