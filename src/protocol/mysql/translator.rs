//! MySQL-to-PostgreSQL SQL translator
//!
//! Rewrites MySQL-specific syntax to PostgreSQL-compatible SQL before parsing.
//! This enables WordPress and other MySQL applications to work with HeliosDB Nano.

use regex::Regex;
use std::collections::HashMap;
use std::sync::OnceLock;

/// Initialize a static regex pattern.
///
/// All patterns are compile-time string literals; invalid patterns cause
/// immediate startup failure (fail-fast), posing zero runtime risk.
///
/// The one non-standard escape is `\i`, which expands to [`IDENT_SLOT`]: an
/// identifier-name slot that also accepts a masking placeholder (HDB-007).
/// `\i` is not a valid `regex` escape, so it can never collide with a real
/// pattern.
#[allow(clippy::expect_used)]
fn init_regex(pattern: &str) -> Regex {
    Regex::new(&pattern.replace(r"\i", IDENT_SLOT)).expect("static regex pattern must be valid")
}

/// Translate MySQL SQL to PostgreSQL-compatible SQL.
///
/// Every pass below is a `Regex::replace_all` over the
/// whole statement, so on its own it would happily rewrite MySQL keywords that
/// appear *inside* string literals, quoted identifiers or comments — HDB-007:
/// `INSERT INTO t VALUES ('TINYINT(1)')` used to store `BOOLEAN`, and
/// `'WHERE 1=1 AND x'` used to lose its tautology.  Those regions are therefore
/// masked with an opaque placeholder before the regex passes run and restored
/// verbatim afterwards (see `mask_protected_regions`).
pub fn translate(sql: &str) -> String {
    // Decode hex/binary literals (`X'...'`, `0x...`, `_binary'...'`) and any
    // `\0`/`\Z` binary escapes if `translate` is called directly without
    // passing through `decode_wire_sql_bytes` first (idempotent when already decoded).
    let wire_decoded = decode_wire_sql_bytes(sql.as_bytes());

    // Backslash escapes MUST be processed first — before masking and backtick
    // translation — so we can distinguish backslash-escaped quotes inside string
    // literals from identifier delimiters.  Afterwards every literal is `'…'`
    // with `''` doubling and no backslash-escaped quote.
    let normalized = translate_backslash_escapes(&wire_decoded);

    // Hide string literals, quoted identifiers and comments from the regex
    // passes; `regions` keeps their exact bytes for the final restore.
    // Backtick-quoted identifiers are RESOLVED here rather than masked
    // verbatim (sprinter ecc77a75df2b): the region a placeholder stands for is
    // already the PostgreSQL spelling of that name, so no later pass — and
    // nothing at all after `unmask_protected_regions` — has to touch a
    // backtick.  There is therefore no "strip the delimiters" step left.
    let (masked, regions) = mask_protected_regions(&normalized);

    // Apply transformations in order, on the masked text.
    //
    // CAST targets are mapped in every statement; this must run before the
    // DDL-only type pass, whose UNSIGNED strip would otherwise turn
    // `CAST(x AS UNSIGNED)` into `CAST(x AS)`.
    let mut result = translate_cast_targets(&masked);
    // Column-type names, AUTO_INCREMENT, ENGINE= and CHARSET are DDL syntax. In a
    // query the same words are function names (`YEAR(d)`), columns (`engine`,
    // `charset`) or `information_schema` column names (`AUTO_INCREMENT`).
    if is_ddl_statement(&result) {
        result = translate_types(&result);
        result = translate_auto_increment(&result);
        result = translate_charset_engine(&result);
    }
    result = translate_collation(&result);
    result = translate_on_duplicate_key(&result);
    result = translate_replace_into(&result);
    result = translate_insert_ignore(&result);
    result = translate_limit_offset(&result);
    result = translate_functions(&result);
    result = translate_key_indexes(&result);
    result = translate_alter_table_keys(&result);
    result = translate_misc(&result);
    result = translate_integer_div(&result, &regions);
    result = separate_non_comment_double_dashes(&result);

    unmask_protected_regions(&result, &regions)
}

/// Byte length of a MySQL comment starting at `raw[i]`, if any (`/* ... */`,
/// `# ...`, or `-- ` / `--<ctrl>` / `--<EOF>` when not preceded by `-`).
pub(crate) fn comment_byte_len(raw: &[u8], i: usize) -> Option<usize> {
    let rest = raw.get(i..)?;
    if rest.starts_with(b"/*") {
        let tail = rest.get(2..)?;
        let end = tail
            .windows(2)
            .position(|w| w == b"*/")
            .map_or(rest.len(), |pos| 2 + pos + 2);
        return Some(end);
    }
    let prev = i.checked_sub(1).and_then(|p| raw.get(p).copied());
    let is_hash = rest.first() == Some(&b'#')
        && prev != Some(b'<')
        && !matches!(rest.get(1), Some(b'>' | b'-'));
    let is_dash = rest.starts_with(b"--")
        && prev != Some(b'-')
        && rest
            .get(2)
            .is_none_or(|b| b.is_ascii_whitespace() || b.is_ascii_control());
    if is_hash || is_dash {
        let end = rest.iter().position(|&b| b == b'\n').unwrap_or(rest.len());
        return Some(end);
    }
    None
}

/// Pre-UTF-8 byte-level SQL scanner for `COM_QUERY` and `COM_STMT_PREPARE`.
///
/// Preserves arbitrary raw binary bytes inside `'...'`, `_binary'...'`,
/// `X'...'` / `x'...'`, `0x<hex>`, and `\0` / `\Z` backslash escapes by
/// rewriting binary/non-UTF-8/NUL literals to `decode('<hex>', 'hex')`, while
/// keeping valid UTF-8 SQL literals and identifiers byte-identical.
pub(crate) fn decode_wire_sql_bytes(raw: &[u8]) -> String {
    fn is_ident_boundary(b: Option<u8>) -> bool {
        b.is_none_or(|c| !(c.is_ascii_alphanumeric() || matches!(c, b'_' | b'$' | b'\'' | b'"' | b'`')))
    }

    fn scan_single_quoted(raw: &[u8], start: usize) -> (usize, Vec<u8>, bool, bool) {
        let mut i = start + 1;
        let mut out = Vec::new();
        let mut has_ctrl_escape = false;
        while let Some(&b) = raw.get(i) {
            if b == b'\\' {
                match raw.get(i + 1).copied() {
                    Some(b'"') => {
                        out.push(b'"');
                        i += 2;
                    }
                    Some(b'\\') => {
                        out.push(b'\\');
                        i += 2;
                    }
                    Some(b'n') => {
                        out.push(b'\n');
                        i += 2;
                    }
                    Some(b'r') => {
                        out.push(b'\r');
                        i += 2;
                    }
                    Some(b't') => {
                        out.push(b'\t');
                        i += 2;
                    }
                    Some(b'0') => {
                        out.push(0x00);
                        has_ctrl_escape = true;
                        i += 2;
                    }
                    Some(b'b') => {
                        out.push(0x08);
                        has_ctrl_escape = true;
                        i += 2;
                    }
                    Some(b'Z') => {
                        out.push(0x1A);
                        has_ctrl_escape = true;
                        i += 2;
                    }
                    Some(b'\'') => {
                        out.push(b'\'');
                        i += 2;
                    }
                    _ => {
                        out.push(b'\\');
                        i += 1;
                    }
                }
                continue;
            }
            if b == b'\'' {
                if raw.get(i + 1) == Some(&b'\'') {
                    out.push(b'\'');
                    i += 2;
                    continue;
                }
                return (i + 1, out, true, has_ctrl_escape);
            }
            out.push(b);
            i += 1;
        }
        (raw.len(), out, false, has_ctrl_escape)
    }

    fn scan_quoted_ident(raw: &[u8], start: usize, quote: u8) -> usize {
        let mut i = start + 1;
        while let Some(&b) = raw.get(i) {
            if b == quote {
                if raw.get(i + 1) == Some(&quote) {
                    i += 2;
                    continue;
                }
                return i + 1;
            }
            i += 1;
        }
        raw.len()
    }

    let mut out = String::with_capacity(raw.len());
    let mut i = 0usize;
    while let Some(&b) = raw.get(i) {
        if let Some(clen) = comment_byte_len(raw, i) {
            let slice = raw.get(i..i + clen).unwrap_or(&[]);
            out.push_str(&String::from_utf8_lossy(slice));
            i += clen;
            continue;
        }
        if b == b'`' {
            let end = scan_quoted_ident(raw, i, b'`');
            let slice = raw.get(i..end).unwrap_or(&[]);
            out.push_str(&String::from_utf8_lossy(slice));
            i = end;
            continue;
        }
        if b == b'"' {
            // Scan double-quoted region respecting backslash escapes when in
            // MySQL string context or doubled quotes otherwise.
            let in_str_ctx = looks_like_mysql_string_context(&out);
            if in_str_ctx {
                let mut j = i + 1;
                let mut unescaped = Vec::new();
                let mut closed = false;
                let mut has_ctrl_escape = false;
                while let Some(&ch) = raw.get(j) {
                    if ch == b'\\' {
                        match raw.get(j + 1).copied() {
                            Some(b'"') => {
                                unescaped.push(b'"');
                                j += 2;
                            }
                            Some(b'\\') => {
                                unescaped.push(b'\\');
                                j += 2;
                            }
                            Some(b'n') => {
                                unescaped.push(b'\n');
                                j += 2;
                            }
                            Some(b'r') => {
                                unescaped.push(b'\r');
                                j += 2;
                            }
                            Some(b't') => {
                                unescaped.push(b'\t');
                                j += 2;
                            }
                            Some(b'0') => {
                                unescaped.push(0x00);
                                has_ctrl_escape = true;
                                j += 2;
                            }
                            Some(b'b') => {
                                unescaped.push(0x08);
                                has_ctrl_escape = true;
                                j += 2;
                            }
                            Some(b'Z') => {
                                unescaped.push(0x1A);
                                has_ctrl_escape = true;
                                j += 2;
                            }
                            Some(b'\'') => {
                                unescaped.push(b'\'');
                                j += 2;
                            }
                            _ => {
                                unescaped.push(b'\\');
                                j += 1;
                            }
                        }
                        continue;
                    }
                    if ch == b'"' {
                        if raw.get(j + 1) == Some(&b'"') {
                            unescaped.push(b'"');
                            j += 2;
                            continue;
                        }
                        closed = true;
                        j += 1;
                        break;
                    }
                    unescaped.push(ch);
                    j += 1;
                }
                let raw_slice = raw.get(i..j).unwrap_or(&[]);
                if closed
                    && (has_ctrl_escape
                        || unescaped.contains(&0x00)
                        || std::str::from_utf8(&unescaped).is_err()
                        || std::str::from_utf8(raw_slice).is_err())
                {
                    out.push_str("decode('");
                    out.push_str(&hex::encode(&unescaped));
                    out.push_str("', 'hex')");
                } else {
                    out.push_str(&String::from_utf8_lossy(raw_slice));
                }
                i = j;
            } else {
                let end = scan_quoted_ident(raw, i, b'"');
                let slice = raw.get(i..end).unwrap_or(&[]);
                out.push_str(&String::from_utf8_lossy(slice));
                i = end;
            }
            continue;
        }
        // `_binary'...'` or `_binary X'...'`
        if b == b'_'
            && is_ident_boundary(i.checked_sub(1).and_then(|p| raw.get(p).copied()))
            && raw
                .get(i..i + 7)
                .is_some_and(|w| w.eq_ignore_ascii_case(b"_binary"))
            && raw
                .get(i + 7)
                .is_some_and(|next| next.is_ascii_whitespace() || *next == b'\'' || *next == b'x' || *next == b'X')
        {
            let mut k = i + 7;
            while raw.get(k).is_some_and(u8::is_ascii_whitespace) {
                k += 1;
            }
            if raw.get(k) == Some(&b'\'') {
                let (end, bytes, closed, _) = scan_single_quoted(raw, k);
                if closed {
                    out.push_str("decode('");
                    out.push_str(&hex::encode(&bytes));
                    out.push_str("', 'hex')");
                    i = end;
                    continue;
                }
            } else if matches!(raw.get(k), Some(b'x' | b'X')) && raw.get(k + 1) == Some(&b'\'') {
                let mut h_end = k + 2;
                while raw.get(h_end).is_some_and(u8::is_ascii_hexdigit) {
                    h_end += 1;
                }
                if raw.get(h_end) == Some(&b'\'') && (h_end - (k + 2)) % 2 == 0 {
                    let hex_slice = raw.get(k + 2..h_end).unwrap_or(&[]);
                    out.push_str("decode('");
                    out.push_str(&String::from_utf8_lossy(hex_slice).to_ascii_lowercase());
                    out.push_str("', 'hex')");
                    i = h_end + 1;
                    continue;
                }
            }
        }
        // `X'...'` or `x'...'`
        if matches!(b, b'x' | b'X')
            && raw.get(i + 1) == Some(&b'\'')
            && is_ident_boundary(i.checked_sub(1).and_then(|p| raw.get(p).copied()))
        {
            let mut h_end = i + 2;
            while raw.get(h_end).is_some_and(u8::is_ascii_hexdigit) {
                h_end += 1;
            }
            if raw.get(h_end) == Some(&b'\'') && (h_end - (i + 2)) % 2 == 0 {
                let hex_slice = raw.get(i + 2..h_end).unwrap_or(&[]);
                out.push_str("decode('");
                out.push_str(&String::from_utf8_lossy(hex_slice).to_ascii_lowercase());
                out.push_str("', 'hex')");
                i = h_end + 1;
                continue;
            }
        }
        // `0x<hex>`
        if b == b'0'
            && matches!(raw.get(i + 1), Some(b'x' | b'X'))
            && i.checked_sub(1)
                .and_then(|p| raw.get(p).copied())
                .is_none_or(|c| !(c.is_ascii_alphanumeric() || matches!(c, b'_' | b'$' | b'.')))
        {
            let mut h_end = i + 2;
            while raw.get(h_end).is_some_and(u8::is_ascii_hexdigit) {
                h_end += 1;
            }
            if h_end > i + 2
                && raw
                    .get(h_end)
                    .is_none_or(|c| !(c.is_ascii_alphanumeric() || *c == b'_'))
            {
                let hex_slice = raw.get(i + 2..h_end).unwrap_or(&[]);
                let hex_str = String::from_utf8_lossy(hex_slice).to_ascii_lowercase();
                out.push_str("decode('");
                if hex_str.len() % 2 != 0 {
                    out.push('0');
                }
                out.push_str(&hex_str);
                out.push_str("', 'hex')");
                i = h_end;
                continue;
            }
        }
        // Single-quoted literal `'...'`
        if b == b'\'' {
            let (end, unescaped, closed, has_ctrl_escape) = scan_single_quoted(raw, i);
            let raw_slice = raw.get(i..end).unwrap_or(&[]);
            if closed
                && (has_ctrl_escape
                    || unescaped.contains(&0x00)
                    || std::str::from_utf8(&unescaped).is_err()
                    || std::str::from_utf8(raw_slice).is_err())
            {
                out.push_str("decode('");
                out.push_str(&hex::encode(&unescaped));
                out.push_str("', 'hex')");
            } else {
                out.push_str(&String::from_utf8_lossy(raw_slice));
            }
            i = end;
            continue;
        }
        if b.is_ascii() {
            out.push(char::from(b));
            i += 1;
        } else {
            // Decode next valid UTF-8 sequence or emit replacement for stray non-ASCII outside quotes.
            let tail = raw.get(i..).unwrap_or(&[]);
            match std::str::from_utf8(tail) {
                Ok(valid) => {
                    out.push_str(valid);
                    break;
                }
                Err(e) => {
                    let valid_len = e.valid_up_to();
                    if valid_len > 0 {
                        if let Some(valid) = tail.get(..valid_len).and_then(|s| std::str::from_utf8(s).ok()) {
                            out.push_str(valid);
                        }
                        i += valid_len;
                    } else {
                        let bad_len = e.error_len().unwrap_or(1);
                        out.push('\u{FFFD}');
                        i += bad_len;
                    }
                }
            }
        }
    }
    out
}

// ---------------------------------------------------------------------------
// 0. Backslash escape normalization inside single-quoted string literals
// ---------------------------------------------------------------------------

/// Strip MySQL-style backslash escapes inside single-quoted strings.
///
/// MySQL's `mysqli_real_escape_string()` sends `\"` for double-quotes and
/// `\\` for literal backslashes.  Standard MySQL strips the backslash on
/// storage.  Without this step, HeliosDB stores the literal `\"`, which
/// corrupts PHP serialized data (WordPress options, session tokens, etc.).
///
/// Handled sequences (inside single-quoted strings only):
///   `\"` → `"`    (escaped double-quote)
///   `\\` → `\`    (escaped backslash)
///   `\n` → newline
///   `\r` → carriage return
///   `\t` → tab
///   `\0` → NUL  (stripped — Postgres can't store NUL in text)
///   `\'` left unchanged (already handled by the SQL parser as `''`)
///
/// Comments (`--`, `#`, `/* … */`, `/*! … */`), backtick-quoted identifiers
/// and double-quoted identifiers are copied through byte-for-byte: an
/// apostrophe inside one of them is part of that region, and must not open a
/// phantom string literal that then "closes" on the next *real* quote — which
/// used to escape-process the following literal's bytes
/// (`` `it's_col` = 'a = "b" c' `` came back as `'a = 'b' c'`).  What counts as
/// a comment is [`comment_len`], and what counts as a quoted region is
/// [`scan_quoted_region`] — the same rules `mask_protected_regions` applies one
/// step later, so the two passes can never disagree about where a region ends.
fn translate_backslash_escapes(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    // The character immediately before `cursor` (`None` at the start), which is
    // what `comment_len` needs to tell `<#>` from the start of a `#` comment.
    let mut prev: Option<char> = None;

    while cursor < sql.len() {
        let rest = &sql[cursor..];
        let ch = first_char(rest);

        // Bytes consumed by this step; every arm consumes at least one.
        let consumed = if let Some(comment) = comment_len(rest, prev) {
            // Comment (executable ones included): copied through untouched.
            out.push_str(&rest[..comment]);
            comment
        } else if ch == '`' {
            // Backtick-quoted identifier: copied through untouched; it is
            // resolved to PostgreSQL identifier text by `mask_protected_regions`.
            let (_, ident_len, _) = scan_quoted_region(rest, '`', true);
            out.push_str(&rest[..ident_len]);
            ident_len
        } else if ch == '\'' {
            // Enter single-quoted string literal
            out.push('\'');
            ch.len_utf8() + process_string_interior(&mut out, &rest[1..], '\'')
        } else if ch == '"' && looks_like_mysql_string_context(&out) {
            // MySQL double-quoted string literal (not an identifier).
            // Convert to single-quoted for PostgreSQL compatibility.
            // Context check: after VALUES(, SET =, etc. — not after FROM/TABLE/INTO
            out.push('\'');
            ch.len_utf8() + process_string_interior(&mut out, &rest[1..], '"')
        } else if ch == '"' {
            // sprinter 948023755a35 (carrier 1): a double-quoted IDENTIFIER is
            // a region too, and is just as opaque to this pass as a literal.
            // This arm used to push the bare `"` and keep scanning the
            // interior, so an apostrophe in the NAME opened a phantom literal
            // that then "closed" on the next real literal's opening quote —
            // from there every quote was paired one position off, and the
            // bytes of whatever the mis-paired region covered were
            // escape-processed (`'q\\r'` came back with its `\\` uncollapsed)
            // or re-quoted.  `""` is an escaped quote inside the name, the
            // same rule `mask_protected_regions` applies one step later.
            let (_, ident_len, _) = scan_quoted_region(rest, '"', true);
            out.push_str(&rest[..ident_len]);
            ident_len
        } else {
            out.push(ch);
            ch.len_utf8()
        };

        prev = rest[..consumed].chars().next_back();
        cursor += consumed;
    }

    out
}

/// Process the interior of a string literal (single or double-quoted).
///
/// `rest` starts immediately *after* the opening delimiter.  Handles backslash
/// escapes, writes the PostgreSQL spelling of the content (and of the closing
/// quote) to `out`, and returns the number of bytes of `rest` consumed —
/// including the closing delimiter when there is one, or all of `rest` for an
/// unterminated literal.
fn process_string_interior(out: &mut String, rest: &str, quote_char: char) -> usize {
    let mut cursor = 0usize;

    while cursor < rest.len() {
        let ch = first_char(&rest[cursor..]);
        let ch_len = ch.len_utf8();
        let after = &rest[cursor + ch_len..];

        if ch == '\\' {
            // `(replacement, extra bytes consumed after the backslash)`; every
            // recognised escape character is one ASCII byte.
            let (replacement, extra): (&str, usize) = match after.chars().next() {
                Some('"') => ("\"", 1),
                Some('\\') => ("\\", 1),
                Some('n') => ("\n", 1),
                Some('r') => ("\r", 1),
                Some('t') => ("\t", 1),
                Some('0') => ("", 1),    // strip NUL
                Some('\'') => ("''", 1), // \' → '' for PG
                _ => ("\\", 0),          // not an escape (or end of input)
            };
            out.push_str(replacement);
            cursor += ch_len + extra;
            continue;
        }

        if ch == quote_char {
            // Check for doubled escape ('' or "")
            if after.starts_with(quote_char) {
                if quote_char == '\'' {
                    out.push_str("''");
                } else {
                    // "" inside double-quoted string → single " in output
                    out.push('"');
                }
                cursor += ch_len * 2;
                continue;
            }
            // End of string — always close with single quote (PG style)
            out.push('\'');
            return cursor + ch_len;
        }

        if ch == '\'' && quote_char == '"' {
            // Single quote inside a double-quoted string → escape for PG
            out.push_str("''");
            cursor += ch_len;
            continue;
        }

        out.push(ch);
        cursor += ch_len;
    }

    cursor
}

/// Heuristic: does the current output context suggest a string value (not an identifier)?
/// Returns true after: VALUES (, SET x =, DEFAULT ', etc.
/// Returns false after: FROM, TABLE, INTO, JOIN (where " would be an identifier quote).
fn looks_like_mysql_string_context(out: &str) -> bool {
    // sprinter 57416d9c follow-up: `CREATE TABLE t ("Id" INT, ...)` was
    // misread as a string context — `(` and `,` are ALSO how a VALUES/IN
    // list starts a string, and the check below has no other way to tell
    // them apart. Inside a CREATE TABLE's column/constraint list, `"` is
    // always a quoted identifier, never a MySQL string literal, regardless
    // of what immediately precedes it.
    //
    // sprinter 948023755a35 kept this guard rather than folding it away. The
    // "every `"…"` is an opaque region" rule it added governs how far the
    // escape pass SCANS; this function governs which of the two things the
    // region IS. They are independent: without the guard, `"Id"` is still
    // consumed in one piece — as a string literal `'Id'`, which is exactly the
    // `SQL parse error: Expected: column name …, found: 'Id'` 57416d9c fixed.
    // Dropping the string branch altogether is not an option either: MySQL's
    // default sql_mode has no ANSI_QUOTES, so in value position `"…"` really
    // is a string literal and PHP applications send it that way.
    if in_create_table_column_list(out) {
        return false;
    }

    let trimmed = out.trim_end();
    // After these, double-quoted value is a string literal
    trimmed.ends_with('(')
        || trimmed.ends_with(',')
        || trimmed.ends_with('=')
        || trimmed.to_uppercase().ends_with("VALUES")
        || trimmed.to_uppercase().ends_with("SET")
        || trimmed.to_uppercase().ends_with("DEFAULT")
        || trimmed.to_uppercase().ends_with("LIKE")
        || trimmed.to_uppercase().ends_with("WHERE")
        || trimmed.to_uppercase().ends_with("AND")
        || trimmed.to_uppercase().ends_with("OR")
}

/// Are we currently inside a `CREATE [TEMPORARY] TABLE name (...)` statement's
/// top-level column/constraint list?
///
/// Tracks paren depth from the first `(` that opens the list. A `DEFAULT
/// '(literal)'` inside an already-processed (and already single-quoted)
/// string can throw the count off by whatever parens it happens to contain,
/// but that does not matter here: the only thing this gates is whether a
/// following `"` is a string delimiter, and nothing in a CREATE TABLE
/// statement needs that treatment inside the list either way.
fn in_create_table_column_list(out: &str) -> bool {
    static PREAMBLE_RE: OnceLock<Regex> = OnceLock::new();
    let re = PREAMBLE_RE.get_or_init(|| {
        Regex::new(r#"(?is)^\s*CREATE\s+(TEMPORARY\s+)?TABLE\s+(IF\s+NOT\s+EXISTS\s+)?[^\s(]+\s*\("#)
            .unwrap_or_else(|_| Regex::new("^$").expect("static regex"))
    });
    let Some(m) = re.find(out) else {
        return false;
    };
    let mut depth = 1i32;
    for ch in out[m.end()..].chars() {
        match ch {
            '(' => depth += 1,
            ')' => depth -= 1,
            _ => {}
        }
    }
    depth >= 1
}

// ---------------------------------------------------------------------------
// 0b. Protected-region masking (HDB-007)
// ---------------------------------------------------------------------------

/// Opening sentinel of a masked-region placeholder.
const PLACEHOLDER_OPEN: char = '\u{E000}';
/// Closing sentinel of a masked-region placeholder.
const PLACEHOLDER_CLOSE: char = '\u{E001}';
/// Code point of placeholder digit `0`; decimal digit `d` is `BASE + d`.
const PLACEHOLDER_DIGIT_BASE: u32 = 0xE010;
/// One past the last placeholder digit code point.
const PLACEHOLDER_DIGIT_END: u32 = PLACEHOLDER_DIGIT_BASE + 10;

/// Character class for a slot that holds an identifier *name*.
///
/// A backtick-quoted identifier is masked (so `` `TINYINT` `` is not rewritten
/// to `SMALLINT`), which leaves a placeholder where `\w+` used to match the
/// bare name.  The few patterns that must still recognise such a name — the
/// `KEY` / `UNIQUE KEY` / `ADD KEY` index names, the multi-table `DELETE`
/// table and alias names, and `VALUES(col)` inside `ON DUPLICATE KEY UPDATE` —
/// use this class instead of `\w`, so `` KEY `post_name` (`post_name`(191)) ``
/// is still stripped after masking.  Nothing else opts in: every other pattern
/// keeps plain `\w`/`\b`, which private-use code points never match.
const IDENT_SLOT: &str = r"[\w\x{E000}-\x{E01F}]";

/// Is `ch` one of the private-use code points the placeholder encoding owns?
fn is_placeholder_char(ch: char) -> bool {
    let cp = u32::from(ch);
    ch == PLACEHOLDER_OPEN || ch == PLACEHOLDER_CLOSE || (PLACEHOLDER_DIGIT_BASE..PLACEHOLDER_DIGIT_END).contains(&cp)
}

/// First character of `rest`.
///
/// Every caller holds `!rest.is_empty()` from its own loop guard, so the
/// fallback is unreachable; and were it reached, `\0` is copied through
/// exactly like any other character.
fn first_char(rest: &str) -> char {
    rest.chars().next().unwrap_or('\0')
}

/// Length of the comment that starts at the beginning of `rest`, if any.
///
/// `--` and `#` run to the end of the line (the newline is not part of the
/// comment); `/* … */` runs through the closing `*/` (or to the end of input,
/// for an unterminated comment).  A `--` is a comment marker only when
/// whitespace, a control character or the end of the statement follows it:
/// `5--1` is `5 - -1` in MySQL.  A `#` is a comment marker only when it is
/// not the `#` of `<#>`, `#>`, `#>>` or `#-` — PostgreSQL operators (vector
/// negative inner product and the JSON path operators) that Nano also accepts
/// over the MySQL wire; `prev` is the character before `rest`, if any.
///
/// This is the single definition of "comment" shared by
/// `translate_backslash_escapes` (which copies comments through untouched) and
/// `mask_protected_regions` (which hides them from the regex passes), so the
/// two can never disagree about where a comment starts or ends.
pub(crate) fn comment_len(rest: &str, prev: Option<char>) -> Option<usize> {
    if let Some(tail) = rest.strip_prefix("/*") {
        return Some(tail.find("*/").map_or(rest.len(), |end| 2 + end + 2));
    }

    let line_comment = match rest.strip_prefix('#') {
        Some(tail) => prev != Some('<') && !matches!(tail.chars().next(), Some('>' | '-')),
        None => prev != Some('-') && rest.strip_prefix("--").is_some_and(starts_dash_comment),
    };

    line_comment.then(|| rest.find('\n').unwrap_or(rest.len()))
}

/// Does the text after a `--` make that `--` the start of a comment?
fn starts_dash_comment(after: &str) -> bool {
    after
        .chars()
        .next()
        .is_none_or(|c| c.is_ascii_whitespace() || c.is_ascii_control())
}

/// Skip the leading `/* … */`, `-- …` and `# …` comments of a statement so its
/// first keyword can be classified. MySQL block comments do not nest; the
/// comment boundaries are exactly the ones [`comment_len`] recognises.
pub fn skip_leading_comments(sql: &str) -> &str {
    let mut rest = sql.trim_start();
    while let Some(len) = comment_len(rest, None) {
        rest = rest.get(len..).unwrap_or("").trim_start();
    }
    rest
}

/// Append the placeholder for region `index` to `out`.
///
/// Encoding: `U+E000`, the decimal index with digit `d` written as
/// `U+E010 + d`, then `U+E001`.  Every code point lives in the Unicode
/// private-use area, which the `regex` crate treats as neither `\w`, `\d` nor
/// `\s` (and which is therefore not `\b`-relevant either).  No translation
/// pattern below can match into, across, or on the digits of a placeholder,
/// while patterns that key off the *surrounding* quote — `GROUP_CONCAT(… SEPARATOR
/// '([^']*)')`, `\bBINARY\s+(')` — still see that quote.
fn push_placeholder(out: &mut String, index: usize) {
    out.push(PLACEHOLDER_OPEN);
    for digit in index.to_string().chars() {
        // `to_string` only ever yields ASCII digits, so the fallback is dead.
        let value = digit.to_digit(10).unwrap_or(0);
        if let Some(encoded) = char::from_u32(PLACEHOLDER_DIGIT_BASE + value) {
            out.push(encoded);
        }
    }
    out.push(PLACEHOLDER_CLOSE);
}

/// Store `content` as the next protected region and write its placeholder,
/// wrapped in `open`/`close` when the region keeps its delimiters.
///
/// Regions are interned: a second occurrence of the same bytes reuses the
/// first occurrence's index, so two spellings of one backtick-quoted alias
/// (`` `t` `` in `AS `t`` and in `ON `t`.term_id`) stay textually equal on the
/// masked text — `translate_multi_table_delete` compares them with
/// `eq_ignore_ascii_case` and `table1 != table2`.
fn push_masked_region(
    out: &mut String,
    regions: &mut Vec<String>,
    interned: &mut HashMap<String, usize>,
    open: Option<char>,
    close: Option<char>,
    content: &str,
) {
    let index = match interned.get(content) {
        Some(index) => *index,
        None => {
            let index = regions.len();
            regions.push(content.to_string());
            interned.insert(content.to_string(), index);
            index
        }
    };
    if let Some(delim) = open {
        out.push(delim);
    }
    push_placeholder(out, index);
    if let Some(delim) = close {
        out.push(delim);
    }
}

/// Scan the quoted region that starts at the beginning of `rest`.
///
/// `rest` must start with `quote`.  Returns the interior (delimiters
/// excluded), the byte length of the whole region and whether a closing
/// delimiter was found.  With `doubling`, a doubled delimiter (`''` / `""`)
/// belongs to the interior instead of closing the region — note that a
/// backslash is *not* an escape here: `translate_backslash_escapes` has
/// already turned `\'` into `''` and `\\` into `\`, so a literal may
/// legitimately end with a backslash (`'a\'`).  All three delimiters double:
/// `''`, `""` and (sprinter ecc77a75df2b) ``` `` ```, which is how MySQL
/// spells a backtick inside a backtick-quoted name.  Reading ``` `a``b` ``` as
/// two adjacent regions instead of one used to concatenate the halves into the
/// single bare name `ab`.
fn scan_quoted_region(rest: &str, quote: char, doubling: bool) -> (&str, usize, bool) {
    let quote_len = quote.len_utf8();
    let mut cursor = quote_len;

    while cursor < rest.len() {
        let ch = first_char(&rest[cursor..]);
        if ch == quote {
            if doubling && rest[cursor + quote_len..].starts_with(quote) {
                cursor += quote_len * 2;
                continue;
            }
            return (&rest[quote_len..cursor], cursor + quote_len, true);
        }
        cursor += ch.len_utf8();
    }

    // Unterminated region: mask through the end of the input, keeping the opener.
    (&rest[quote_len..], rest.len(), false)
}

/// A length-preserving, ASCII upper-cased view of `sql` that holds only its
/// code: the contents of `'...'` / `"..."` / `` `...` `` regions and of
/// comments are replaced by spaces (one space per byte, delimiters kept), so a
/// byte offset found in the view is the same offset in `sql`.  The handler
/// uses it to decide whether a statement MENTIONS a construct (`VERSION()`,
/// `@@x`, `information_schema`) in its code or only in a literal or comment.
pub(crate) fn code_view(sql: &str) -> String {
    let mut out = String::with_capacity(sql.len());
    let mut cursor = 0usize;
    let mut prev: Option<char> = None;
    let blank = |out: &mut String, text: &str| out.extend(std::iter::repeat_n(' ', text.len()));

    while cursor < sql.len() {
        let rest = &sql[cursor..];
        let ch = first_char(rest);
        let consumed = if let Some(len) = comment_len(rest, prev) {
            blank(&mut out, &rest[..len]);
            len
        } else if ch == '\'' || ch == '"' || ch == '`' {
            let (interior, len, closed) = scan_quoted_region(rest, ch, true);
            out.push(ch);
            blank(&mut out, interior);
            if closed {
                out.push(ch);
            }
            len
        } else {
            out.push(ch.to_ascii_uppercase());
            ch.len_utf8()
        };
        prev = rest[..consumed].chars().next_back();
        cursor += consumed;
    }
    out
}

/// Replace every region whose bytes must survive translation untouched with an
/// opaque placeholder, returning the masked SQL and the region contents.
///
/// Grammar (one left-to-right scan, so the first opener wins: a comment marker
/// inside a literal is literal text, a quote inside a comment is comment text):
///
/// | region | opens | closes |
/// |---|---|---|
/// | string literal | `'` | `'` not followed by `'` |
/// | quoted identifier | `"` | `"` not followed by `"` |
/// | backtick identifier | `` ` `` | `` ` `` not followed by `` ` `` |
/// | line comment | `--` before whitespace, or `#` | end of line |
/// | block comment | `/*` | `*/` |
///
/// Comments are exactly what [`comment_len`] says they are — in particular a
/// `#` that belongs to the `<#>`, `#>`, `#>>` or `#-` operators is *not* a
/// comment marker, so `emb <#> '[1,2,3]' LIMIT 0, 10` keeps its LIMIT.
///
/// `/*! … */` executable comments are the one exception: they are STRIPPED
/// here rather than masked.  They used to be copied through unmasked so
/// `translate_misc` could strip them with a regex, which left the one piece of
/// text in the masked statement that could still contain a quote or a backtick
/// — sprinter 948023755a35 (carrier 2): the apostrophe in `` SELECT /*! it's */
/// `c` FROM t `` put the backtick pass into literal-skipping mode for the rest
/// of the statement, and `c` kept its backticks.  Stripping them here is the
/// same whole-comment removal (body included, version prefix or not) with
/// nothing left over to desynchronise.
///
/// Quoted string literals and double-quoted identifiers keep their delimiters
/// (patterns such as `\bBINARY\s+(')` still need to see them); comments are
/// replaced by a bare placeholder and restored in full; a backtick identifier
/// is replaced by a bare placeholder whose region is the already-resolved
/// PostgreSQL spelling of the name (see [`render_backtick_identifier`]).
///
/// An unterminated literal / identifier / comment is masked through the end of
/// the input (the opening delimiter is kept — except for a backtick
/// identifier, which has no delimiters to keep); nothing panics.  A stray
/// placeholder code point in the client's SQL is masked as a one-character
/// region of its own, so the masked text only ever contains placeholders this
/// function emitted — every byte of the input is either copied through, masked,
/// resolved, or (for an executable comment) dropped.
fn mask_protected_regions(sql: &str) -> (String, Vec<String>) {
    let mut out = String::with_capacity(sql.len());
    let mut regions: Vec<String> = Vec::new();
    let mut interned: HashMap<String, usize> = HashMap::new();
    let mut cursor = 0usize;
    // The character immediately before `cursor` (`None` at the start), which is
    // what `comment_len` needs to tell `<#>` from the start of a `#` comment.
    let mut prev: Option<char> = None;

    while cursor < sql.len() {
        let rest = &sql[cursor..];
        let ch = first_char(rest);

        // Bytes consumed by this step; every arm consumes at least one.
        let consumed = if rest.starts_with("/*!") {
            // `/*! … */` — executable comment: stripped whole, body included,
            // whether or not it carries a version prefix (`/*!50100 … */`).
            // That is byte-for-byte what `EXEC_COMMENT_RE` used to do in
            // `translate_misc`; sprinter 948023755a35 only moves it here, so
            // that no text visible to the regex passes can contain a quote or
            // a backtick.  An UNTERMINATED `/*!` runs to the end of the input:
            // the regex could not match one at all and leaked its text to the
            // parser, which is broken SQL either way.
            rest[3..].find("*/").map_or(rest.len(), |end| 3 + end + 2)
        } else if let Some(len) = comment_len(rest, prev) {
            // `/* … */` block comment, or a `-- …` / `# …` line comment.
            push_masked_region(&mut out, &mut regions, &mut interned, None, None, &rest[..len]);
            len
        } else if ch == '`' {
            // Backtick identifier: sprinter ecc77a75df2b.  The name is
            // RESOLVED to PostgreSQL identifier text here and the placeholder
            // carries no delimiters, so the statement that reaches the parser
            // never contains a backtick and no later pass has to strip one.
            // Masking the raw bytes and dropping the delimiters afterwards —
            // what the pipeline used to do — spliced the name in as CODE:
            // ``VALUES(`a) ; DROP TABLE x --`)`` became
            // `EXCLUDED.a) ; DROP TABLE x --`, and `execute_dml` splits the
            // translated text on `;`.  An unterminated region is resolved the
            // same way (there is no opening delimiter to keep), because
            // keeping it and stripping it later was that same splice route.
            let (interior, len, _closed) = scan_quoted_region(rest, '`', true);
            let rendered = render_backtick_identifier(interior);
            push_masked_region(&mut out, &mut regions, &mut interned, None, None, &rendered);
            len
        } else if ch == '\'' || ch == '"' {
            // String literal / double-quoted identifier.
            let (interior, len, closed) = scan_quoted_region(rest, ch, true);
            let close = if closed { Some(ch) } else { None };
            push_masked_region(&mut out, &mut regions, &mut interned, Some(ch), close, interior);
            len
        } else if is_placeholder_char(ch) {
            // A stray placeholder code point from the client.
            let len = ch.len_utf8();
            push_masked_region(&mut out, &mut regions, &mut interned, None, None, &rest[..len]);
            len
        } else {
            out.push(ch);
            ch.len_utf8()
        };

        prev = rest[..consumed].chars().next_back();
        cursor += consumed;
    }

    (out, regions)
}

/// Restore the regions `mask_protected_regions` hid.
///
/// A placeholder may appear more than once (a pattern copied a capture, as the
/// multi-table `DELETE` rewrite does) or not at all (`ENUM('a','b')` collapses
/// to `TEXT`); both are fine.  Anything that is not a well-formed placeholder
/// for a known region is copied through verbatim, and restored text is never
/// re-scanned, so a region whose contents themselves contain placeholder code
/// points comes back byte-for-byte.
fn unmask_protected_regions(masked: &str, regions: &[String]) -> String {
    let mut out = String::with_capacity(masked.len());
    let mut cursor = 0usize;

    while cursor < masked.len() {
        let rest = &masked[cursor..];
        let ch = first_char(rest);
        if ch != PLACEHOLDER_OPEN {
            out.push(ch);
            cursor += ch.len_utf8();
            continue;
        }

        let mut scan = ch.len_utf8();
        let mut index: u32 = 0;
        let mut digits = 0usize;
        let mut decoded = false;

        while scan < rest.len() {
            let next = first_char(&rest[scan..]);
            let cp = u32::from(next);
            if (PLACEHOLDER_DIGIT_BASE..PLACEHOLDER_DIGIT_END).contains(&cp) {
                let digit = cp - PLACEHOLDER_DIGIT_BASE;
                let Some(widened) = index.checked_mul(10).and_then(|scaled| scaled.checked_add(digit)) else {
                    break;
                };
                index = widened;
                digits += 1;
                scan += next.len_utf8();
            } else if next == PLACEHOLDER_CLOSE {
                scan += next.len_utf8();
                decoded = digits > 0;
                break;
            } else {
                break;
            }
        }

        let region = if decoded {
            usize::try_from(index).ok().and_then(|i| regions.get(i))
        } else {
            None
        };

        if let Some(text) = region {
            out.push_str(text);
            cursor += scan;
            continue;
        }

        // Not a placeholder we emitted — copy the sentinel and carry on.
        out.push(ch);
        cursor += ch.len_utf8();
    }

    out
}

// ---------------------------------------------------------------------------
// 1. Backtick-quoted identifiers → PostgreSQL identifier text
// ---------------------------------------------------------------------------

/// Render the interior of a backtick-quoted MySQL identifier as PostgreSQL
/// SQL text (sprinter ecc77a75df2b).
///
/// This pipeline used to simply DROP every backtick, on the reasoning that
/// WordPress identifiers are simple names and that `"Foo"` is case-SENSITIVE
/// to the PostgreSQL parser while bare `Foo` folds to `foo` — so quoting broke
/// name resolution.  That reasoning holds only for names that *are* simple:
/// for anything else, dropping the delimiters spliced the client's text into
/// the statement as CODE.  ``VALUES(`a) ; DROP TABLE x --`)`` came back as
/// `EXCLUDED.a) ; DROP TABLE x --`, and the MySQL DML path then splits the
/// translated statement on `;`.  Real MySQL reads those same bytes as one
/// (non-existent) column name and drops nothing, so the injection route was
/// introduced here, not by the calling application.
///
/// So both halves of the remediation apply, chosen per name:
///
/// * A name the PostgreSQL tokenizer reads as exactly one identifier token
///   ([`is_plain_identifier`]) is emitted BARE and byte-for-byte — the old
///   behaviour, and the reason every WordPress statement and every existing
///   MySQL-wire test still resolves: the parser folds it to lower case exactly
///   as it did before.
/// * Anything else is emitted as a double-quoted identifier with `""`
///   doubling, which cannot be closed from inside and therefore cannot reach
///   executable position.  The statement then fails closed at name resolution
///   ("column not found") instead of running the payload.
///
/// MySQL escapes a backtick inside such a name by doubling it; `interior`
/// still carries that spelling, so it is collapsed here.
fn render_backtick_identifier(interior: &str) -> String {
    let name = if interior.contains('`') {
        interior.replace("``", "`")
    } else {
        interior.to_string()
    };

    if is_plain_identifier(&name) {
        name
    } else {
        format!("\"{}\"", name.replace('"', "\"\""))
    }
}

/// Does `name` tokenize as exactly one bare identifier?
///
/// This is `PostgreSqlDialect::is_identifier_start` / `is_identifier_part`
/// spelled out — the dialect the SQL parser runs for BOTH wires.  Matching it
/// exactly is what makes the bare branch above provably equivalent to the old
/// backtick-stripping for every name it accepts: the token boundaries, and so
/// the parse, are identical.  A name that is empty, starts with a digit, or
/// carries a space, quote, parenthesis, semicolon or comment introducer is not
/// one token and must be quoted instead.
fn is_plain_identifier(name: &str) -> bool {
    let mut chars = name.chars();
    match chars.next() {
        Some(first) if first.is_alphabetic() || first == '_' => {}
        _ => return false,
    }
    chars.all(|ch| ch.is_alphabetic() || ch.is_ascii_digit() || ch == '$' || ch == '_')
}

// ---------------------------------------------------------------------------
// 2. MySQL type names → PostgreSQL equivalents
// ---------------------------------------------------------------------------

fn translate_types(sql: &str) -> String {
    let mut s = sql.to_string();

    // TINYINT(1) → BOOLEAN  (must come before generic TINYINT)
    static TINYINT1_RE: OnceLock<Regex> = OnceLock::new();
    let re = TINYINT1_RE.get_or_init(|| init_regex(r"(?i)\bTINYINT\s*\(\s*1\s*\)"));
    s = re.replace_all(&s, "BOOLEAN").to_string();

    // TINYINT → SMALLINT  (any remaining TINYINT without (1))
    static TINYINT_RE: OnceLock<Regex> = OnceLock::new();
    let re = TINYINT_RE.get_or_init(|| init_regex(r"(?i)\bTINYINT\b"));
    s = re.replace_all(&s, "SMALLINT").to_string();

    // MEDIUMINT → INTEGER
    static MEDIUMINT_RE: OnceLock<Regex> = OnceLock::new();
    let re = MEDIUMINT_RE.get_or_init(|| init_regex(r"(?i)\bMEDIUMINT\b"));
    s = re.replace_all(&s, "INTEGER").to_string();

    // *TEXT variants → TEXT
    static LONGTEXT_RE: OnceLock<Regex> = OnceLock::new();
    let re = LONGTEXT_RE.get_or_init(|| init_regex(r"(?i)\bLONGTEXT\b"));
    s = re.replace_all(&s, "TEXT").to_string();

    static MEDIUMTEXT_RE: OnceLock<Regex> = OnceLock::new();
    let re = MEDIUMTEXT_RE.get_or_init(|| init_regex(r"(?i)\bMEDIUMTEXT\b"));
    s = re.replace_all(&s, "TEXT").to_string();

    static TINYTEXT_RE: OnceLock<Regex> = OnceLock::new();
    let re = TINYTEXT_RE.get_or_init(|| init_regex(r"(?i)\bTINYTEXT\b"));
    s = re.replace_all(&s, "TEXT").to_string();

    // *BLOB variants → BYTEA
    static LONGBLOB_RE: OnceLock<Regex> = OnceLock::new();
    let re = LONGBLOB_RE.get_or_init(|| init_regex(r"(?i)\bLONGBLOB\b"));
    s = re.replace_all(&s, "BYTEA").to_string();

    static MEDIUMBLOB_RE: OnceLock<Regex> = OnceLock::new();
    let re = MEDIUMBLOB_RE.get_or_init(|| init_regex(r"(?i)\bMEDIUMBLOB\b"));
    s = re.replace_all(&s, "BYTEA").to_string();

    static TINYBLOB_RE: OnceLock<Regex> = OnceLock::new();
    let re = TINYBLOB_RE.get_or_init(|| init_regex(r"(?i)\bTINYBLOB\b"));
    s = re.replace_all(&s, "BYTEA").to_string();

    // DATETIME → TIMESTAMP
    static DATETIME_RE: OnceLock<Regex> = OnceLock::new();
    let re = DATETIME_RE.get_or_init(|| init_regex(r"(?i)\bDATETIME\b"));
    s = re.replace_all(&s, "TIMESTAMP").to_string();

    // YEAR → SMALLINT
    static YEAR_RE: OnceLock<Regex> = OnceLock::new();
    let re = YEAR_RE.get_or_init(|| init_regex(r"(?i)\bYEAR\b"));
    s = re.replace_all(&s, "SMALLINT").to_string();

    // Strip display width from INT/BIGINT/INTEGER/SMALLINT: INT(11) → INT
    static INT_WIDTH_RE: OnceLock<Regex> = OnceLock::new();
    let re = INT_WIDTH_RE.get_or_init(|| init_regex(r"(?i)\b(INT|BIGINT|INTEGER|SMALLINT)\s*\(\s*\d+\s*\)"));
    s = re.replace_all(&s, "$1").to_string();

    // INT UNSIGNED → BIGINT  (promote to avoid overflow)
    // Must come before generic UNSIGNED strip to ensure promotion.
    static INT_UNSIGNED_RE: OnceLock<Regex> = OnceLock::new();
    let re = INT_UNSIGNED_RE.get_or_init(|| init_regex(r"(?i)\bINT\s+UNSIGNED\b"));
    s = re.replace_all(&s, "BIGINT").to_string();

    // Strip remaining UNSIGNED (e.g. BIGINT UNSIGNED → BIGINT)
    static UNSIGNED_RE: OnceLock<Regex> = OnceLock::new();
    let re = UNSIGNED_RE.get_or_init(|| init_regex(r"(?i)\s+UNSIGNED\b"));
    s = re.replace_all(&s, "").to_string();

    // DOUBLE → DOUBLE PRECISION  (but not if already DOUBLE PRECISION)
    // The regex crate does not support look-ahead, so we replace all DOUBLE
    // then fix the accidental "DOUBLE PRECISION PRECISION" → "DOUBLE PRECISION".
    static DOUBLE_RE: OnceLock<Regex> = OnceLock::new();
    let re = DOUBLE_RE.get_or_init(|| init_regex(r"(?i)\bDOUBLE\b"));
    s = re.replace_all(&s, "DOUBLE PRECISION").to_string();

    static DOUBLE_FIX_RE: OnceLock<Regex> = OnceLock::new();
    let re = DOUBLE_FIX_RE.get_or_init(|| init_regex(r"(?i)\bDOUBLE\s+PRECISION\s+PRECISION\b"));
    s = re.replace_all(&s, "DOUBLE PRECISION").to_string();

    // FLOAT(N) → REAL
    static FLOAT_RE: OnceLock<Regex> = OnceLock::new();
    let re = FLOAT_RE.get_or_init(|| init_regex(r"(?i)\bFLOAT\s*\(\s*\d+\s*\)"));
    s = re.replace_all(&s, "REAL").to_string();

    // ENUM('a','b',...) → TEXT  (simplest viable mapping)
    static ENUM_RE: OnceLock<Regex> = OnceLock::new();
    let re = ENUM_RE.get_or_init(|| init_regex(r"(?i)\bENUM\s*\([^)]+\)"));
    s = re.replace_all(&s, "TEXT").to_string();

    s
}

// ---------------------------------------------------------------------------
// 3. AUTO_INCREMENT → SERIAL / BIGSERIAL
// ---------------------------------------------------------------------------

fn translate_auto_increment(sql: &str) -> String {
    // BIGINT ... AUTO_INCREMENT  →  BIGSERIAL  (remove AUTO_INCREMENT, swap type)
    static BIGINT_AI_RE: OnceLock<Regex> = OnceLock::new();
    let re = BIGINT_AI_RE.get_or_init(|| init_regex(r"(?i)\bBIGINT\b([^,)]*?)\s+AUTO_INCREMENT\b"));
    let mut s = re.replace_all(sql, "BIGSERIAL$1").to_string();

    // INT/INTEGER ... AUTO_INCREMENT  →  SERIAL
    static INT_AI_RE: OnceLock<Regex> = OnceLock::new();
    let re = INT_AI_RE.get_or_init(|| init_regex(r"(?i)\b(?:INT|INTEGER)\b([^,)]*?)\s+AUTO_INCREMENT\b"));
    s = re.replace_all(&s, "SERIAL$1").to_string();

    // SMALLINT (and TINYINT, which is one by now) ... AUTO_INCREMENT  →  SMALLSERIAL
    static SMALLINT_AI_RE: OnceLock<Regex> = OnceLock::new();
    let re = SMALLINT_AI_RE.get_or_init(|| init_regex(r"(?i)\bSMALLINT\b([^,)]*?)\s+AUTO_INCREMENT\b"));
    s = re.replace_all(&s, "SMALLSERIAL$1").to_string();

    // Catch any remaining standalone AUTO_INCREMENT (safety net)
    static LEFTOVER_AI_RE: OnceLock<Regex> = OnceLock::new();
    let re = LEFTOVER_AI_RE.get_or_init(|| init_regex(r"(?i)\s*AUTO_INCREMENT\b"));
    s = re.replace_all(&s, "").to_string();

    s
}

// ---------------------------------------------------------------------------
// 4. CHARACTER SET / COLLATE / ENGINE / CHARSET  → strip
// ---------------------------------------------------------------------------

fn translate_charset_engine(sql: &str) -> String {
    let mut s = sql.to_string();

    // DEFAULT CHARACTER SET <name> (must be matched BEFORE bare CHARACTER SET)
    static DEFAULT_CHARSET_LONG_RE: OnceLock<Regex> = OnceLock::new();
    let re = DEFAULT_CHARSET_LONG_RE.get_or_init(|| init_regex(r"(?i)\s*DEFAULT\s+CHARACTER\s+SET\s*=?\s*\w+"));
    s = re.replace_all(&s, "").to_string();

    // DEFAULT CHARSET=<name>
    static DEFAULT_CHARSET_RE: OnceLock<Regex> = OnceLock::new();
    let re = DEFAULT_CHARSET_RE.get_or_init(|| init_regex(r"(?i)\s*DEFAULT\s+CHARSET\s*=?\s*\w+"));
    s = re.replace_all(&s, "").to_string();

    // CHARACTER SET <name> (bare, without DEFAULT prefix)
    static CHARSET_LONG_RE: OnceLock<Regex> = OnceLock::new();
    let re = CHARSET_LONG_RE.get_or_init(|| init_regex(r"(?i)\s*CHARACTER\s+SET\s*=?\s*\w+"));
    s = re.replace_all(&s, "").to_string();

    // CHARSET <name> (short form)
    static CHARSET_SHORT_RE: OnceLock<Regex> = OnceLock::new();
    let re = CHARSET_SHORT_RE.get_or_init(|| init_regex(r"(?i)\s*CHARSET\s*=?\s*\w+"));
    s = re.replace_all(&s, "").to_string();

    // ENGINE=InnoDB / ENGINE=MyISAM / etc.
    static ENGINE_RE: OnceLock<Regex> = OnceLock::new();
    let re = ENGINE_RE.get_or_init(|| init_regex(r"(?i)\s*ENGINE\s*=\s*\w+"));
    s = re.replace_all(&s, "").to_string();

    s
}

/// `COLLATE <name>` is stripped from every statement (`ORDER BY x COLLATE
/// utf8mb4_bin` is a query). Binary collations on `LIKE` (`LIKE ... COLLATE ..._bin`)
/// are preserved as `LIKE BINARY ...` so `translate_misc` keeps case sensitivity.
fn translate_collation(sql: &str) -> String {
    static LIKE_BIN_COLLATE_RE: OnceLock<Regex> = OnceLock::new();
    let like_bin_re = LIKE_BIN_COLLATE_RE.get_or_init(|| {
        init_regex(r"(?i)\bLIKE\s+([^\s,;()]+)\s+COLLATE\s*=?\s*\w+_bin\b")
    });
    let s = like_bin_re.replace_all(sql, "LIKE BINARY $1");

    static COLLATE_RE: OnceLock<Regex> = OnceLock::new();
    let re = COLLATE_RE.get_or_init(|| init_regex(r"(?i)\s*COLLATE\s*=?\s*\w+"));
    re.replace_all(&s, "").to_string()
}

/// Is the first keyword of the masked statement `CREATE` or `ALTER`?
/// Leading whitespace and comment placeholders are skipped.
fn is_ddl_statement(masked: &str) -> bool {
    let rest = masked.trim_start_matches(|c: char| c.is_whitespace() || is_placeholder_char(c));
    let word: String = rest.chars().take_while(char::is_ascii_alphabetic).collect();
    word.eq_ignore_ascii_case("CREATE") || word.eq_ignore_ascii_case("ALTER")
}

/// Is the first keyword of the masked statement `SHOW`?
fn is_show_statement(masked: &str) -> bool {
    let rest = masked.trim_start_matches(|c: char| c.is_whitespace() || is_placeholder_char(c));
    let word: String = rest.chars().take_while(char::is_ascii_alphabetic).collect();
    word.eq_ignore_ascii_case("SHOW")
}

/// Map MySQL `CAST` targets the engine has no type for: `AS SIGNED|UNSIGNED
/// [INTEGER]` -> `BIGINT`, `AS DATETIME[(n)]` -> `TIMESTAMP`, `AS CHAR[(n)]` ->
/// `TEXT`. Only the type at the end of a `CAST(... AS <type>)` call is touched,
/// at the nesting level of that call.
fn translate_cast_targets(sql: &str) -> String {
    static CAST_OPEN_RE: OnceLock<Regex> = OnceLock::new();
    static TARGET_RE: OnceLock<Regex> = OnceLock::new();
    let open = CAST_OPEN_RE.get_or_init(|| init_regex(r"(?i)\bCAST\s*\("));
    let target = TARGET_RE.get_or_init(|| {
        init_regex(r"(?is)^(.*\S)\s+AS\s+(?:(SIGNED|UNSIGNED)(?:\s+INTEGER)?|(DATETIME)(?:\s*\(\s*\d+\s*\))?|(CHAR)(?:\s*\(\s*\d+\s*\))?)\s*$")
    });

    let mut out = String::with_capacity(sql.len());
    let mut rest = sql;
    while let Some(m) = open.find(rest) {
        out.push_str(&rest[..m.end()]);
        let tail = &rest[m.end()..];
        // Find the matching close paren (literals are masked, so parens in
        // them cannot unbalance the scan).
        let mut depth = 1usize;
        let mut close = None;
        for (i, ch) in tail.char_indices() {
            match ch {
                '(' => depth += 1,
                ')' => {
                    depth -= 1;
                    if depth == 0 {
                        close = Some(i);
                        break;
                    }
                }
                _ => {}
            }
        }
        let Some(close) = close else {
            out.push_str(tail);
            return out;
        };
        let body = &tail[..close];
        match target.captures(body) {
            Some(caps) => {
                let expr = translate_cast_targets(&caps[1]);
                let new_type = if caps.get(2).is_some() {
                    "BIGINT"
                } else if caps.get(3).is_some() {
                    "TIMESTAMP"
                } else {
                    "TEXT"
                };
                out.push_str(&format!("{expr} AS {new_type}"));
            }
            None => out.push_str(&translate_cast_targets(body)),
        }
        out.push(')');
        rest = &tail[close + 1..];
    }
    out.push_str(rest);
    out
}

// ---------------------------------------------------------------------------
// 5. ON DUPLICATE KEY UPDATE → ON CONFLICT DO UPDATE SET
// ---------------------------------------------------------------------------

fn translate_on_duplicate_key(sql: &str) -> String {
    static ODK_RE: OnceLock<Regex> = OnceLock::new();
    let re = ODK_RE.get_or_init(|| init_regex(r"(?i)\s+ON\s+DUPLICATE\s+KEY\s+UPDATE\s+(.+)$"));

    // Translate ON DUPLICATE KEY UPDATE to ON CONFLICT DO UPDATE SET.
    // The planner now supports ON CONFLICT natively, so we convert
    // MySQL syntax to PostgreSQL syntax and let the engine handle it.
    if let Some(caps) = re.captures(sql) {
        let prefix = &sql[..caps.get(0).map_or(0, |m| m.start())];
        let set_clause = caps.get(1).map_or("", |m| m.as_str());
        // Translate VALUES(col) references to EXCLUDED.col
        let pg_set = translate_values_refs(set_clause);
        format!("{prefix} ON CONFLICT DO UPDATE SET {pg_set}")
    } else {
        sql.to_string()
    }
}

/// Replace `VALUES(column_name)` references with `EXCLUDED.column_name`.
fn translate_values_refs(clause: &str) -> String {
    static VALUES_REF_RE: OnceLock<Regex> = OnceLock::new();
    // `\i` (not `\w`): the column may have arrived backtick-quoted and is then a
    // masked placeholder by the time this pass runs.
    let re = VALUES_REF_RE.get_or_init(|| init_regex(r"(?i)\bVALUES\s*\(\s*(\i+)\s*\)"));
    re.replace_all(clause, "EXCLUDED.$1").to_string()
}

// ---------------------------------------------------------------------------
// 6. REPLACE INTO → INSERT OR REPLACE INTO  (the parser reads the conflict clause)
// ---------------------------------------------------------------------------

fn translate_replace_into(sql: &str) -> String {
    // Anchored at the statement head: `REPLACE(a, b, c)` and the word inside
    // an expression are not the statement. Supports optional `LOW_PRIORITY`/`DELAYED`,
    // optional `INTO`, and `SET col = expr, ...` assignment form.
    static REPLACE_HEAD_RE: OnceLock<Regex> = OnceLock::new();
    let re = REPLACE_HEAD_RE.get_or_init(|| {
        init_regex(
            r"(?is)^([\s\x{E000}-\x{E01F}]*)REPLACE\s+(?:(?:LOW_PRIORITY|DELAYED)\s+)?(?:INTO\s+)?((?:(?:\i+)\s*\.\s*)?\i+)\s*(.*)$",
        )
    });
    let Some(caps) = re.captures(sql) else {
        return sql.to_string();
    };
    let prefix = caps.get(1).map_or("", |m| m.as_str());
    let table = caps.get(2).map_or("", |m| m.as_str());
    let rest = caps.get(3).map_or("", |m| m.as_str());
    if table.eq_ignore_ascii_case("INTO") || rest.trim_start().starts_with(',') {
        return sql.to_string();
    }

    static SET_BODY_RE: OnceLock<Regex> = OnceLock::new();
    let set_re = SET_BODY_RE.get_or_init(|| init_regex(r"(?is)^SET\s+(.+)$"));
    if let Some(set_caps) = set_re.captures(rest.trim_start()) {
        let body = set_caps.get(1).map_or("", |m| m.as_str()).trim().trim_end_matches(';').trim();
        let mut cols = Vec::new();
        let mut vals = Vec::new();
        let mut ok = true;
        for part in split_top_level_commas(body) {
            let part = part.trim();
            if let Some((col, expr)) = part.split_once('=') {
                let col = col.trim();
                let expr = expr.trim();
                if col.is_empty() || expr.is_empty() {
                    ok = false;
                    break;
                }
                cols.push(col);
                vals.push(expr);
            } else {
                ok = false;
                break;
            }
        }
        if ok && !cols.is_empty() {
            return format!(
                "{prefix}INSERT OR REPLACE INTO {table} ({}) VALUES ({})",
                cols.join(", "),
                vals.join(", ")
            );
        }
    }

    if rest.is_empty() {
        format!("{prefix}INSERT OR REPLACE INTO {table}")
    } else {
        format!("{prefix}INSERT OR REPLACE INTO {table} {rest}")
    }
}

// ---------------------------------------------------------------------------
// 7. INSERT IGNORE → INSERT ... ON CONFLICT DO NOTHING
// ---------------------------------------------------------------------------

fn translate_insert_ignore(sql: &str) -> String {
    static IGNORE_RE: OnceLock<Regex> = OnceLock::new();
    let re = IGNORE_RE.get_or_init(|| init_regex(r"(?i)\bINSERT\s+IGNORE\s+INTO\b"));

    if re.is_match(sql) {
        let without_ignore = re.replace_all(sql, "INSERT INTO").to_string();
        format!("{without_ignore} ON CONFLICT DO NOTHING")
    } else {
        sql.to_string()
    }
}

// ---------------------------------------------------------------------------
// 8. LIMIT offset, count → LIMIT count OFFSET offset
// ---------------------------------------------------------------------------

fn translate_limit_offset(sql: &str) -> String {
    static LIMIT_RE: OnceLock<Regex> = OnceLock::new();
    let re = LIMIT_RE.get_or_init(|| init_regex(r"(?i)\bLIMIT\s+(\d+)\s*,\s*(\d+)"));
    re.replace_all(sql, "LIMIT $2 OFFSET $1").to_string()
}

// ---------------------------------------------------------------------------
// 9. MySQL functions → PostgreSQL equivalents
// ---------------------------------------------------------------------------

fn translate_functions(sql: &str) -> String {
    let mut s = sql.to_string();

    // GROUP_CONCAT(col SEPARATOR 'sep') → STRING_AGG(col, 'sep')
    static GC_SEP_RE: OnceLock<Regex> = OnceLock::new();
    let re = GC_SEP_RE.get_or_init(|| init_regex(r"(?i)\bGROUP_CONCAT\s*\((.+?)\s+SEPARATOR\s+'([^']*)'\)"));
    s = re.replace_all(&s, "STRING_AGG($1, '$2')").to_string();

    // GROUP_CONCAT(col) → STRING_AGG(col, ',')
    static GC_RE: OnceLock<Regex> = OnceLock::new();
    let re = GC_RE.get_or_init(|| init_regex(r"(?i)\bGROUP_CONCAT\s*\(([^)]+)\)"));
    s = re.replace_all(&s, "STRING_AGG($1, ',')").to_string();

    // IFNULL(a, b) → COALESCE(a, b)
    static IFNULL_RE: OnceLock<Regex> = OnceLock::new();
    let re = IFNULL_RE.get_or_init(|| init_regex(r"(?i)\bIFNULL\s*\("));
    s = re.replace_all(&s, "COALESCE(").to_string();

    // IF(cond, true, false) → CASE WHEN cond THEN true ELSE false END
    // We use a simple approach: match IF( then find the balanced parens.
    s = translate_if_function(&s);

    // LOCATE(substr, str) → POSITION(substr IN str)
    static LOCATE_RE: OnceLock<Regex> = OnceLock::new();
    let re = LOCATE_RE.get_or_init(|| init_regex(r"(?i)\bLOCATE\s*\(\s*([^,]+?)\s*,\s*([^)]+?)\s*\)"));
    s = re.replace_all(&s, "POSITION($1 IN $2)").to_string();

    // INSTR(str, substr) → POSITION(substr IN str)  (note: args swapped)
    static INSTR_RE: OnceLock<Regex> = OnceLock::new();
    let re = INSTR_RE.get_or_init(|| init_regex(r"(?i)\bINSTR\s*\(\s*([^,]+?)\s*,\s*([^)]+?)\s*\)"));
    s = re.replace_all(&s, "POSITION($2 IN $1)").to_string();

    s
}

/// Translate `IF(cond, true_val, false_val)` into
/// `CASE WHEN cond THEN true_val ELSE false_val END`.
///
/// Uses manual paren-balancing so nested calls are handled correctly.
fn translate_if_function(sql: &str) -> String {
    // Case-insensitive search for `IF(`
    static IF_PREFIX_RE: OnceLock<Regex> = OnceLock::new();
    let re = IF_PREFIX_RE.get_or_init(|| init_regex(r"(?i)\bIF\s*\("));

    let mut result = String::with_capacity(sql.len());
    let mut remaining = sql;

    while let Some(m) = re.find(remaining) {
        result.push_str(&remaining[..m.start()]);
        let after_open = &remaining[m.end()..]; // everything after the opening paren

        if let Some((args, rest)) = extract_balanced_args(after_open) {
            let parts = split_top_level_commas(&args);
            if parts.len() == 3 {
                result.push_str("CASE WHEN ");
                result.push_str(parts[0].trim());
                result.push_str(" THEN ");
                result.push_str(parts[1].trim());
                result.push_str(" ELSE ");
                result.push_str(parts[2].trim());
                result.push_str(" END");
                remaining = rest;
            } else {
                // Not a 3-arg IF — pass through unchanged.
                result.push_str(m.as_str());
                remaining = after_open;
            }
        } else {
            // Unbalanced parens — pass through unchanged.
            result.push_str(m.as_str());
            remaining = after_open;
        }
    }

    result.push_str(remaining);
    result
}

/// Given a string that starts right after an opening `(`, find the matching
/// closing `)`.  Returns `(inner_content, rest_after_close)` or `None`.
fn extract_balanced_args(s: &str) -> Option<(&str, &str)> {
    let mut depth: u32 = 1;
    let mut in_single_quote = false;

    for (i, ch) in s.char_indices() {
        if in_single_quote {
            if ch == '\'' {
                in_single_quote = false;
            }
            continue;
        }
        match ch {
            '\'' => in_single_quote = true,
            '(' => depth += 1,
            ')' => {
                depth -= 1;
                if depth == 0 {
                    return Some((&s[..i], &s[i + 1..]));
                }
            }
            _ => {}
        }
    }
    None
}

/// Split a string by commas, but only at the top paren-level.
fn split_top_level_commas(s: &str) -> Vec<&str> {
    let mut parts = Vec::new();
    let mut depth: u32 = 0;
    let mut in_single_quote = false;
    let mut start = 0;

    for (i, ch) in s.char_indices() {
        if in_single_quote {
            if ch == '\'' {
                in_single_quote = false;
            }
            continue;
        }
        match ch {
            '\'' => in_single_quote = true,
            '(' => depth += 1,
            ')' => {
                if depth > 0 {
                    depth -= 1;
                }
            }
            ',' if depth == 0 => {
                parts.push(&s[start..i]);
                start = i + 1;
            }
            _ => {}
        }
    }
    parts.push(&s[start..]);
    parts
}

// ---------------------------------------------------------------------------
// 10. Multi-table DELETE is NOT rewritten here
// ---------------------------------------------------------------------------
//
// `DELETE a, b FROM a JOIN b ... WHERE ...` and `DELETE FROM a, b USING ...`
// reach the handler as one statement (backtick names already resolved). The
// handler decides the rows of every named table once, before deleting any
// (`MySqlHandler::try_multi_table_delete`). The previous rewrite emitted one
// DELETE per table, so the second ran after the first had removed the join
// partners it depended on.

// ---------------------------------------------------------------------------
// 11. KEY / UNIQUE KEY prefix indexes → strip or convert in CREATE TABLE
// ---------------------------------------------------------------------------

/// Translate MySQL KEY and UNIQUE KEY index definitions in CREATE TABLE.
///
/// WordPress DDL includes:
///   `KEY option_name (option_name(191))`         — prefix index with length
///   `UNIQUE KEY email (email)`                    — named unique constraint
///   `KEY idx_name (col1, col2)`                   — composite index
///
/// Plain KEY (non-unique indexes) are stripped — HeliosDB uses ART indexes.
/// UNIQUE KEY is converted to a table-level UNIQUE constraint so that the
/// planner can enforce uniqueness and `SHOW INDEX` can report them:
///   `UNIQUE KEY option_name (option_name(191))` → `UNIQUE(option_name)`
fn translate_key_indexes(sql: &str) -> String {
    // Only apply to CREATE TABLE statements
    static CREATE_RE: OnceLock<Regex> = OnceLock::new();
    let re = CREATE_RE.get_or_init(|| init_regex(r"(?i)^\s*CREATE\s+TABLE\b"));
    if !re.is_match(sql) {
        return sql.to_string();
    }

    // Step 1: Convert UNIQUE KEY to UNIQUE(...) constraint.
    // Captures: the comma prefix, the column list (with optional prefix lengths).
    // Group 1 = column parenthesised list (may contain nested parens for prefix lengths).
    static UNIQUE_KEY_RE: OnceLock<Regex> = OnceLock::new();
    // The index name uses `\i` (not `\w`): WordPress spells it
    // ``UNIQUE KEY `option_name` (...)``, which masking turns into a placeholder.
    let re = UNIQUE_KEY_RE.get_or_init(|| init_regex(r"(?im),\s*UNIQUE\s+KEY\s+\i+\s*\(((?:[^()]*\([^)]*\))*[^)]*)\)"));

    let mut s = re
        .replace_all(sql, |caps: &regex::Captures<'_>| {
            let col_list = &caps[1];
            // Strip prefix lengths: col_name(191) → col_name
            let clean_cols = strip_prefix_lengths(col_list);
            format!(", UNIQUE({})", clean_cols)
        })
        .to_string();

    // Step 2: Remove plain (non-unique) KEY definitions.
    static KEY_LINE_RE: OnceLock<Regex> = OnceLock::new();
    let re = KEY_LINE_RE.get_or_init(|| init_regex(r"(?im),\s*KEY\s+\i+\s*\((?:[^()]*\([^)]*\))*[^)]*\)"));

    s = re.replace_all(&s, "").to_string();

    // Clean up trailing commas before closing paren: `, )` → `)`
    static TRAILING_COMMA_RE: OnceLock<Regex> = OnceLock::new();
    let re = TRAILING_COMMA_RE.get_or_init(|| init_regex(r",\s*\)"));
    s = re.replace_all(&s, ")").to_string();

    s
}

/// Strip MySQL prefix-index lengths from a column list.
///
/// `option_name(191)` → `option_name`
/// `col1(100), col2` → `col1, col2`
fn strip_prefix_lengths(col_list: &str) -> String {
    static PREFIX_LEN_RE: OnceLock<Regex> = OnceLock::new();
    let re = PREFIX_LEN_RE.get_or_init(|| init_regex(r"\(\d+\)"));
    re.replace_all(col_list, "").to_string()
}

// ---------------------------------------------------------------------------
// 12. ALTER TABLE ADD KEY/INDEX / UNIQUE / PRIMARY KEY clause-level translation
// ---------------------------------------------------------------------------

/// Clean MySQL key parts inside `(...)`: strip prefix lengths `col(191)` and
/// sort direction suffixes `ASC` / `DESC`.
fn clean_mysql_key_parts(col_list: &str) -> String {
    static DIR_RE: OnceLock<Regex> = OnceLock::new();
    let dir_re = DIR_RE.get_or_init(|| init_regex(r"(?i)\s+(?:ASC|DESC)\s*$"));
    split_top_level_commas(col_list)
        .into_iter()
        .map(|part| {
            let no_dir = dir_re.replace(part.trim(), "");
            let no_prefix = strip_prefix_lengths(no_dir.trim());
            no_prefix.trim().to_string()
        })
        .collect::<Vec<_>>()
        .join(", ")
}

/// Clause-level translation of MySQL `ALTER TABLE` key/index operations:
/// - Preserves sibling clauses (`ADD COLUMN`, `DROP COLUMN`, `ADD CONSTRAINT`, etc.).
/// - Rewrites `ADD PRIMARY KEY (cols)` stripping prefix lengths/`ASC`/`DESC`/`USING`.
/// - Rewrites `ADD UNIQUE [KEY|INDEX] [name] (cols)` -> `ADD CONSTRAINT name UNIQUE (clean)`
///   or `ADD UNIQUE (clean)` (or `CREATE UNIQUE INDEX IF NOT EXISTS` when `IF NOT EXISTS`).
/// - Rewrites `ADD [FULLTEXT|SPATIAL] KEY|INDEX [IF NOT EXISTS] [name] (cols)` into a
///   trailing `CREATE INDEX ... [USING gin|gist]` statement.
fn translate_alter_table_keys(sql: &str) -> String {
    static ALTER_HEAD_RE: OnceLock<Regex> = OnceLock::new();
    let head_re = ALTER_HEAD_RE.get_or_init(|| {
        init_regex(
            r"(?is)^([\s\x{E000}-\x{E01F}]*ALTER\s+TABLE\s+(?:IF\s+EXISTS\s+)?((?:(?:\i+)\s*\.\s*)?\i+))\s+(.+)$",
        )
    });
    let Some(caps) = head_re.captures(sql) else {
        return sql.to_string();
    };
    let alter_prefix = caps.get(1).map_or("", |m| m.as_str()).trim();
    let table_ref = caps.get(2).map_or("", |m| m.as_str()).trim();
    let ops_body = caps.get(3).map_or("", |m| m.as_str()).trim();

    static ADD_PK_RE: OnceLock<Regex> = OnceLock::new();
    let add_pk_re = ADD_PK_RE.get_or_init(|| {
        init_regex(r"(?is)^ADD\s+(?:CONSTRAINT\s+(\i+)\s+)?PRIMARY\s+KEY\s*(?:USING\s+(?:BTREE|HASH)\s*)?\(")
    });
    static ADD_UNIQUE_RE: OnceLock<Regex> = OnceLock::new();
    let add_unique_re = ADD_UNIQUE_RE.get_or_init(|| {
        init_regex(r"(?is)^ADD\s+(?:CONSTRAINT\s+(\i+)\s+)?UNIQUE(?:\s+(?:KEY|INDEX))?(?:\s+(IF\s+NOT\s+EXISTS))?([^()]*)\(")
    });
    static ADD_INDEX_RE: OnceLock<Regex> = OnceLock::new();
    let add_index_re = ADD_INDEX_RE.get_or_init(|| {
        init_regex(r"(?is)^ADD\s+(?:(FULLTEXT|SPATIAL)(?:\s+(?:KEY|INDEX))?|(?:KEY|INDEX))(?:\s+(IF\s+NOT\s+EXISTS))?([^()]*)\(")
    });

    fn parse_idx_header_tail(tail: &str) -> Option<(Option<&str>, Option<String>)> {
        let mut words = tail.split_whitespace();
        let mut name: Option<&str> = None;
        let mut method: Option<String> = None;
        if let Some(first) = words.next() {
            if first.eq_ignore_ascii_case("USING") {
                method = Some(words.next()?.to_ascii_lowercase());
            } else {
                name = Some(first);
                if let Some(next) = words.next() {
                    if next.eq_ignore_ascii_case("USING") {
                        method = Some(words.next()?.to_ascii_lowercase());
                    } else {
                        return None;
                    }
                }
            }
        }
        if words.next().is_some() {
            return None;
        }
        Some((name, method))
    }

    let mut alter_clauses: Vec<String> = Vec::new();
    let mut trailing_creates: Vec<String> = Vec::new();

    for raw_op in split_top_level_commas(ops_body) {
        let op = raw_op.trim();
        if op.is_empty() {
            continue;
        }
        if let Some(m) = add_pk_re.captures(op) {
            if let Some(full) = m.get(0) {
                if let Some((inner, _)) = extract_balanced_args(op.get(full.end()..).unwrap_or("")) {
                    let clean_cols = clean_mysql_key_parts(inner);
                    if let Some(cname) = m.get(1) {
                        alter_clauses.push(format!("ADD CONSTRAINT {} PRIMARY KEY ({})", cname.as_str(), clean_cols));
                    } else {
                        alter_clauses.push(format!("ADD PRIMARY KEY ({})", clean_cols));
                    }
                    continue;
                }
            }
        } else if let Some(m) = add_unique_re.captures(op) {
            if let Some(full) = m.get(0) {
                let tail = m.get(3).map_or("", |c| c.as_str());
                if let Some((idx_name, _)) = parse_idx_header_tail(tail) {
                    if let Some((inner, _)) = extract_balanced_args(op.get(full.end()..).unwrap_or("")) {
                        let clean_cols = clean_mysql_key_parts(inner);
                        let if_not_exists = m.get(2).is_some();
                        let name = idx_name.or_else(|| m.get(1).map(|c| c.as_str()));
                        if if_not_exists {
                            let idx = name.map_or_else(String::new, |n| format!("{n} "));
                            trailing_creates.push(format!(
                                "CREATE UNIQUE INDEX IF NOT EXISTS {idx}ON {table_ref} ({clean_cols})"
                            ));
                        } else if let Some(n) = name {
                            alter_clauses.push(format!("ADD CONSTRAINT {n} UNIQUE ({clean_cols})"));
                        } else {
                            alter_clauses.push(format!("ADD UNIQUE ({clean_cols})"));
                        }
                        continue;
                    }
                }
            }
        } else if let Some(m) = add_index_re.captures(op) {
            if let Some(full) = m.get(0) {
                let tail = m.get(3).map_or("", |c| c.as_str());
                if let Some((idx_name, parsed_method)) = parse_idx_header_tail(tail) {
                    if let Some((inner, _)) = extract_balanced_args(op.get(full.end()..).unwrap_or("")) {
                        let clean_cols = clean_mysql_key_parts(inner);
                        let kind = m.get(1).map(|c| c.as_str().to_ascii_uppercase());
                        let if_not_exists = if m.get(2).is_some() { "IF NOT EXISTS " } else { "" };
                        let idx_name_str = idx_name.map_or_else(String::new, |n| format!("{n} "));
                        let using_clause = match kind.as_deref() {
                            Some("FULLTEXT") => " USING gin".to_string(),
                            Some("SPATIAL") => " USING gist".to_string(),
                            _ => parsed_method
                                .map(|meth| format!(" USING {meth}"))
                                .unwrap_or_default(),
                        };
                        trailing_creates.push(format!(
                            "CREATE INDEX {if_not_exists}{idx_name_str}ON {table_ref}{using_clause} ({clean_cols})"
                        ));
                        continue;
                    }
                }
            }
        }
        alter_clauses.push(op.to_string());
    }

    let mut out = Vec::new();
    if !alter_clauses.is_empty() {
        out.push(format!("{alter_prefix} {}", alter_clauses.join(", ")));
    }
    out.extend(trailing_creates);
    out.join("; ")
}

// ---------------------------------------------------------------------------
// 13. Miscellaneous MySQL syntax
// ---------------------------------------------------------------------------

fn translate_misc(sql: &str) -> String {
    let mut s = sql.to_string();

    // `/*! … */` executable comments / optimizer hints are stripped by
    // `mask_protected_regions` (sprinter 948023755a35), not here: a regex that
    // runs at this point can only see them because they were left UNMASKED,
    // and an apostrophe or backtick in one then desynchronised the passes that
    // skip literals.  Nothing reaches this pass with a `/*!` in it any more —
    // one inside a string literal or a comment is masked, and one outside is
    // already gone — so the pattern is not kept as a "safety net" that could
    // only ever mislead a reader about where the stripping happens.

    // STRAIGHT_JOIN → JOIN
    static STRAIGHT_JOIN_RE: OnceLock<Regex> = OnceLock::new();
    let re = STRAIGHT_JOIN_RE.get_or_init(|| init_regex(r"(?i)\bSTRAIGHT_JOIN\b"));
    s = re.replace_all(&s, "JOIN").to_string();

    // Strip SQL_CALC_FOUND_ROWS (and trailing whitespace to avoid double-space)
    static CALC_FOUND_RE: OnceLock<Regex> = OnceLock::new();
    let re = CALC_FOUND_RE.get_or_init(|| init_regex(r"(?i)\bSQL_CALC_FOUND_ROWS\s*"));
    s = re.replace_all(&s, "").to_string();

    // Strip HIGH_PRIORITY / LOW_PRIORITY / DELAYED
    static PRIORITY_RE: OnceLock<Regex> = OnceLock::new();
    let re = PRIORITY_RE.get_or_init(|| init_regex(r"(?i)\b(?:HIGH_PRIORITY|LOW_PRIORITY|DELAYED)\b"));
    s = re.replace_all(&s, "").to_string();

    // MySQL LIKE is case-insensitive under default utf8mb4_general_ci /
    // utf8mb4_unicode_520_ci collations unless marked BINARY. Must run BEFORE
    // `BINARY_RE` strips `BINARY '`! Skip SHOW and DDL statements.
    if !is_show_statement(&s) && !is_ddl_statement(&s) {
        static LIKE_BINARY_RE: OnceLock<Regex> = OnceLock::new();
        let like_bin_re = LIKE_BINARY_RE.get_or_init(|| init_regex(r"(?i)\bLIKE\s+BINARY\b"));
        let has_like_bin = like_bin_re.is_match(&s);
        if has_like_bin {
            s = like_bin_re.replace_all(&s, "__HDB_LIKE_CS__").to_string();
        }
        static LIKE_RE: OnceLock<Regex> = OnceLock::new();
        let like_re = LIKE_RE.get_or_init(|| init_regex(r"(?i)\bLIKE\b"));
        s = like_re.replace_all(&s, "ILIKE").to_string();
        if has_like_bin {
            s = s.replace("__HDB_LIKE_CS__", "LIKE");
        }
    }

    // Strip BINARY keyword before string comparisons
    static BINARY_RE: OnceLock<Regex> = OnceLock::new();
    let re = BINARY_RE.get_or_init(|| init_regex(r"(?i)\bBINARY\s+(')"));
    s = re.replace_all(&s, "$1").to_string();

    // Convert DATE_SUB(NOW(), INTERVAL N UNIT) → DATE_SUB(NOW(), 'N UNIT')
    // and DATE_ADD(NOW(), INTERVAL N UNIT) → DATE_ADD(NOW(), 'N UNIT')
    // sqlparser chokes on INTERVAL keyword inside function args; wrap as string
    static DATE_INTERVAL_RE: OnceLock<Regex> = OnceLock::new();
    let re = DATE_INTERVAL_RE
        .get_or_init(|| init_regex(r"(?i)\b(DATE_(?:ADD|SUB))\s*\(\s*([^,]+)\s*,\s*INTERVAL\s+(\d+)\s+(\w+)\s*\)"));
    s = re.replace_all(&s, "$1($2, '$3 $4')").to_string();

    // Strip WHERE 1=1 tautology (WordPress adds to every query for chaining AND clauses)
    // "WHERE 1=1 AND ..." → "WHERE ..."
    static WHERE_1_1_AND_RE: OnceLock<Regex> = OnceLock::new();
    let re = WHERE_1_1_AND_RE.get_or_init(|| init_regex(r"(?i)\bWHERE\s+1\s*=\s*1\s+AND\b"));
    s = re.replace_all(&s, "WHERE").to_string();
    // Standalone "WHERE 1=1" at end of query → strip entirely
    static WHERE_1_1_RE: OnceLock<Regex> = OnceLock::new();
    let re = WHERE_1_1_RE.get_or_init(|| init_regex(r"(?i)\bWHERE\s+1\s*=\s*1\s*$"));
    s = re.replace_all(&s, "").to_string();

    s
}

/// Rewrite remaining unquoted, non-comment `--` (e.g. `5--1`) into `- -` so
/// the downstream PostgreSQL parser does not treat it as a line comment.
fn separate_non_comment_double_dashes(masked: &str) -> String {
    if !masked.contains("--") {
        return masked.to_string();
    }
    let mut out = String::with_capacity(masked.len() + 8);
    let mut i = 0usize;
    while let Some(rest) = masked.get(i..) {
        if rest.is_empty() {
            break;
        }
        if rest.starts_with("--") {
            let count = rest.bytes().take_while(|&b| b == b'-').count();
            if count % 2 == 1 {
                out.push('-');
            } else {
                out.push_str("- -");
            }
            i += count;
        } else if let Some(ch) = rest.chars().next() {
            out.push(ch);
            i += ch.len_utf8();
        } else {
            break;
        }
    }
    out
}

/// Rewrite MySQL infix integer division `a DIV b` into `__mysql_int_div(a, b)`
/// on masked SQL. Leaves non-operator occurrences (`SELECT div`, `AS div`, `t.div`,
/// `div(a, b)`) untouched.
fn translate_integer_div(masked: &str, regions: &[String]) -> String {
    if !masked.as_bytes().windows(3).any(|w| w.eq_ignore_ascii_case(b"div")) {
        return masked.to_string();
    }

    #[derive(Clone, Debug, PartialEq, Eq)]
    enum TokKind {
        Word(String),
        Number,
        Quoted,
        IdentPlaceholder,
        Param,
        Comment,
        LParen,
        RParen,
        LBracket,
        RBracket,
        Comma,
        Dot,
        DoubleColon,
        MulOp,
        PlusMinus,
        OtherOp,
        Semi,
    }

    #[derive(Clone, Debug)]
    struct Tok {
        start: usize,
        end: usize,
        kind: TokKind,
    }

    fn is_non_value_keyword(w: &str) -> bool {
        matches!(
            w.to_ascii_uppercase().as_str(),
            "SELECT"
                | "DISTINCT"
                | "ALL"
                | "FROM"
                | "WHERE"
                | "JOIN"
                | "INNER"
                | "LEFT"
                | "RIGHT"
                | "FULL"
                | "CROSS"
                | "ON"
                | "USING"
                | "AS"
                | "AND"
                | "OR"
                | "XOR"
                | "NOT"
                | "IN"
                | "IS"
                | "LIKE"
                | "ILIKE"
                | "SIMILAR"
                | "BETWEEN"
                | "EXISTS"
                | "DIV"
                | "MOD"
                | "CASE"
                | "WHEN"
                | "THEN"
                | "ELSE"
                | "SET"
                | "INTO"
                | "VALUES"
                | "GROUP"
                | "BY"
                | "HAVING"
                | "ORDER"
                | "LIMIT"
                | "OFFSET"
                | "UNION"
                | "INTERSECT"
                | "EXCEPT"
                | "RETURNING"
                | "INTERVAL"
                | "BINARY"
                | "CAST"
        )
    }

    fn is_value_end(tok: &Tok) -> bool {
        match &tok.kind {
            TokKind::Number
            | TokKind::Quoted
            | TokKind::IdentPlaceholder
            | TokKind::Param
            | TokKind::RParen
            | TokKind::RBracket => true,
            TokKind::Word(w) => !is_non_value_keyword(w),
            _ => false,
        }
    }

    fn tokenize_masked(s: &str, regions: &[String]) -> Vec<Tok> {
        let mut toks = Vec::new();
        let mut i = 0usize;
        while let Some(rest) = s.get(i..) {
            if rest.is_empty() {
                break;
            }
            let ch = first_char(rest);
            if ch.is_whitespace() {
                i += ch.len_utf8();
                continue;
            }
            if ch == PLACEHOLDER_OPEN {
                let mut scan = ch.len_utf8();
                let mut idx: u32 = 0;
                let mut digits = 0usize;
                let mut closed = false;
                while let Some(sub) = rest.get(scan..) {
                    if sub.is_empty() {
                        break;
                    }
                    let next = first_char(sub);
                    let cp = u32::from(next);
                    if (PLACEHOLDER_DIGIT_BASE..PLACEHOLDER_DIGIT_END).contains(&cp) {
                        idx = idx.saturating_mul(10).saturating_add(cp - PLACEHOLDER_DIGIT_BASE);
                        digits += 1;
                        scan += next.len_utf8();
                    } else if next == PLACEHOLDER_CLOSE {
                        scan += next.len_utf8();
                        closed = digits > 0;
                        break;
                    } else {
                        break;
                    }
                }
                let is_comment = closed
                    && usize::try_from(idx)
                        .ok()
                        .and_then(|u| regions.get(u))
                        .is_some_and(|r| r.starts_with("/*") || r.starts_with("--") || r.starts_with('#'));
                toks.push(Tok {
                    start: i,
                    end: i + scan,
                    kind: if is_comment {
                        TokKind::Comment
                    } else {
                        TokKind::IdentPlaceholder
                    },
                });
                i += scan;
                continue;
            }
            if (ch == '\'' || ch == '"') && rest.get(1..).is_some_and(|t| t.starts_with(PLACEHOLDER_OPEN)) {
                let (_, len, _) = scan_quoted_region(rest, ch, true);
                toks.push(Tok {
                    start: i,
                    end: i + len,
                    kind: TokKind::Quoted,
                });
                i += len;
                continue;
            }
            if ch.is_ascii_digit() {
                let mut len = 1usize;
                let mut seen_dot = false;
                while let Some(&b) = rest.as_bytes().get(len) {
                    if b.is_ascii_digit() {
                        len += 1;
                    } else if b == b'.' && !seen_dot {
                        seen_dot = true;
                        len += 1;
                    } else if matches!(b, b'e' | b'E') {
                        len += 1;
                        if matches!(rest.as_bytes().get(len), Some(b'+' | b'-')) {
                            len += 1;
                        }
                    } else {
                        break;
                    }
                }
                toks.push(Tok {
                    start: i,
                    end: i + len,
                    kind: TokKind::Number,
                });
                i += len;
                continue;
            }
            if ch == '$' && rest.as_bytes().get(1).is_some_and(u8::is_ascii_digit) {
                let mut len = 2usize;
                while rest.as_bytes().get(len).is_some_and(u8::is_ascii_digit) {
                    len += 1;
                }
                toks.push(Tok {
                    start: i,
                    end: i + len,
                    kind: TokKind::Param,
                });
                i += len;
                continue;
            }
            if ch.is_alphabetic() || ch == '_' || ch == '$' {
                let mut len = ch.len_utf8();
                while let Some(sub) = rest.get(len..) {
                    if sub.is_empty() {
                        break;
                    }
                    let c = first_char(sub);
                    if c.is_alphanumeric() || c == '_' || c == '$' {
                        len += c.len_utf8();
                    } else {
                        break;
                    }
                }
                let word = rest.get(..len).unwrap_or("").to_string();
                toks.push(Tok {
                    start: i,
                    end: i + len,
                    kind: TokKind::Word(word),
                });
                i += len;
                continue;
            }
            let (kind, len) = match ch {
                '(' => (TokKind::LParen, 1),
                ')' => (TokKind::RParen, 1),
                '[' => (TokKind::LBracket, 1),
                ']' => (TokKind::RBracket, 1),
                ',' => (TokKind::Comma, 1),
                ';' => (TokKind::Semi, 1),
                '.' => (TokKind::Dot, 1),
                ':' if rest.starts_with("::") => (TokKind::DoubleColon, 2),
                '*' | '/' | '%' => (TokKind::MulOp, 1),
                '+' | '-' => (TokKind::PlusMinus, 1),
                '?' => (TokKind::Param, 1),
                _ => (TokKind::OtherOp, ch.len_utf8()),
            };
            toks.push(Tok {
                start: i,
                end: i + len,
                kind,
            });
            i += len;
        }
        toks
    }

    let mut cur = masked.to_string();
    for _ in 0..64 {
        let raw_toks = tokenize_masked(&cur, regions);
        let toks: Vec<Tok> = raw_toks
            .into_iter()
            .filter(|t| t.kind != TokKind::Comment)
            .collect();
        let Some(div_idx) = toks.iter().enumerate().find_map(|(idx, tok)| {
            let TokKind::Word(w) = &tok.kind else {
                return None;
            };
            if !w.eq_ignore_ascii_case("DIV") {
                return None;
            }
            let prev = idx.checked_sub(1).and_then(|p| toks.get(p))?;
            if is_value_end(prev) && toks.get(idx + 1).is_some() {
                Some(idx)
            } else {
                None
            }
        }) else {
            break;
        };

        // Find LHS start (multiplicative operand) going backwards from div_idx.
        let mut lhs_tok_idx = div_idx;
        let mut depth = 0usize;
        let mut case_depth = 0usize;
        let mut j = div_idx;
        while j > 0 {
            j -= 1;
            let Some(tok) = toks.get(j) else {
                break;
            };
            match &tok.kind {
                TokKind::RParen | TokKind::RBracket => {
                    depth += 1;
                    lhs_tok_idx = j;
                }
                TokKind::LParen | TokKind::LBracket => {
                    if depth > 0 {
                        depth -= 1;
                        lhs_tok_idx = j;
                    } else {
                        break;
                    }
                }
                _ if depth > 0 => {
                    lhs_tok_idx = j;
                }
                TokKind::Word(w) if w.eq_ignore_ascii_case("END") => {
                    case_depth += 1;
                    lhs_tok_idx = j;
                }
                TokKind::Word(w) if w.eq_ignore_ascii_case("CASE") => {
                    if case_depth > 0 {
                        case_depth -= 1;
                        lhs_tok_idx = j;
                    } else {
                        break;
                    }
                }
                _ if case_depth > 0 => {
                    lhs_tok_idx = j;
                }
                TokKind::Number
                | TokKind::Quoted
                | TokKind::IdentPlaceholder
                | TokKind::Param
                | TokKind::Dot
                | TokKind::DoubleColon
                | TokKind::MulOp => {
                    lhs_tok_idx = j;
                }
                TokKind::PlusMinus => {
                    let prev_tok = j.checked_sub(1).and_then(|p| toks.get(p));
                    let is_unary = prev_tok.is_none_or(|pt| !is_value_end(pt));
                    if is_unary {
                        lhs_tok_idx = j;
                    } else {
                        break;
                    }
                }
                TokKind::Word(w) if w.eq_ignore_ascii_case("CAST") || !is_non_value_keyword(w) => {
                    lhs_tok_idx = j;
                }
                TokKind::OtherOp if cur.get(tok.start..tok.end) == Some("~") => {
                    let prev_tok = j.checked_sub(1).and_then(|p| toks.get(p));
                    if prev_tok.is_none_or(|pt| !is_value_end(pt)) {
                        lhs_tok_idx = j;
                    } else {
                        break;
                    }
                }
                _ => break,
            }
        }

        // Find RHS end (one primary/postfix expression with optional unary +/-/~) forwards from div_idx + 1.
        let mut k = div_idx + 1;
        while let Some(tok) = toks.get(k) {
            if matches!(tok.kind, TokKind::PlusMinus)
                || (tok.kind == TokKind::OtherOp && cur.get(tok.start..tok.end) == Some("~"))
            {
                k += 1;
            } else {
                break;
            }
        }
        let mut rhs_end_tok: usize;
        if let Some(first) = toks.get(k) {
            match &first.kind {
                TokKind::LParen => {
                    let mut d = 1usize;
                    k += 1;
                    while let Some(t) = toks.get(k) {
                        if t.kind == TokKind::LParen {
                            d += 1;
                        } else if t.kind == TokKind::RParen {
                            d -= 1;
                            if d == 0 {
                                k += 1;
                                break;
                            }
                        }
                        k += 1;
                    }
                    rhs_end_tok = k;
                }
                TokKind::Word(w) if w.eq_ignore_ascii_case("CASE") => {
                    let mut cd = 1usize;
                    k += 1;
                    while let Some(t) = toks.get(k) {
                        if let TokKind::Word(kw) = &t.kind {
                            if kw.eq_ignore_ascii_case("CASE") {
                                cd += 1;
                            } else if kw.eq_ignore_ascii_case("END") {
                                cd -= 1;
                                if cd == 0 {
                                    k += 1;
                                    break;
                                }
                            }
                        }
                        k += 1;
                    }
                    rhs_end_tok = k;
                }
                TokKind::Number
                | TokKind::Quoted
                | TokKind::IdentPlaceholder
                | TokKind::Param
                | TokKind::Word(_) => {
                    k += 1;
                    rhs_end_tok = k;
                }
                _ => break,
            }
            // Consume postfix chains: `.ident`, `::type`, `(...)`, `[...]`
            while let Some(t) = toks.get(rhs_end_tok) {
                match t.kind {
                    TokKind::Dot | TokKind::DoubleColon => {
                        if toks.get(rhs_end_tok + 1).is_some() {
                            rhs_end_tok += 2;
                        } else {
                            break;
                        }
                    }
                    TokKind::LParen => {
                        let mut d = 1usize;
                        let mut p = rhs_end_tok + 1;
                        while let Some(inner) = toks.get(p) {
                            if inner.kind == TokKind::LParen {
                                d += 1;
                            } else if inner.kind == TokKind::RParen {
                                d -= 1;
                                if d == 0 {
                                    p += 1;
                                    break;
                                }
                            }
                            p += 1;
                        }
                        rhs_end_tok = p;
                    }
                    TokKind::LBracket => {
                        let mut d = 1usize;
                        let mut p = rhs_end_tok + 1;
                        while let Some(inner) = toks.get(p) {
                            if inner.kind == TokKind::LBracket {
                                d += 1;
                            } else if inner.kind == TokKind::RBracket {
                                d -= 1;
                                if d == 0 {
                                    p += 1;
                                    break;
                                }
                            }
                            p += 1;
                        }
                        rhs_end_tok = p;
                    }
                    _ => break,
                }
            }
        } else {
            break;
        }

        let (Some(lhs_first), Some(lhs_last), Some(rhs_first), Some(rhs_last)) = (
            toks.get(lhs_tok_idx),
            div_idx.checked_sub(1).and_then(|p| toks.get(p)),
            toks.get(div_idx + 1),
            rhs_end_tok.checked_sub(1).and_then(|p| toks.get(p)),
        ) else {
            break;
        };
        if lhs_first.start > lhs_last.end || rhs_first.start > rhs_last.end {
            break;
        }
        let lhs_str = cur.get(lhs_first.start..lhs_last.end).unwrap_or("").trim();
        let rhs_str = cur.get(rhs_first.start..rhs_last.end).unwrap_or("").trim();
        let before = cur.get(..lhs_first.start).unwrap_or("");
        let after = cur.get(rhs_last.end..).unwrap_or("");
        cur = format!("{before}__mysql_int_div({lhs_str}, {rhs_str}){after}");
    }
    cur
}

// =========================================================================
// Tests
// =========================================================================

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
mod tests {
    use super::*;

    #[test]
    fn code_view_blanks_literals_and_comments_and_keeps_length() {
        let sql = "SELECT 'VERSION()', \"x\" /* LAST_INSERT_ID() */ , version() -- FOUND_ROWS()";
        let v = code_view(sql);
        assert_eq!(v.len(), sql.len());
        assert!(v.contains("VERSION()"), "code call kept: {v}");
        assert_eq!(v.matches("VERSION").count(), 1, "{v}");
        assert!(!v.contains("LAST_INSERT_ID") && !v.contains("FOUND_ROWS"), "{v}");
    }

    #[test]
    fn code_view_preserves_byte_offsets_for_multibyte_text() {
        let sql = "SELECT 'caf\u{e9} \u{4e2d}', \u{e9}t\u{e9}, version()";
        let v = code_view(sql);
        assert_eq!(v.len(), sql.len());
        let at = v.find("VERSION()").unwrap();
        assert_eq!(&sql[at..at + 9], "version()");
    }

    // ---- v02.3: type-name rewrites are DDL-only; CAST targets are mapped ----

    #[test]
    fn year_and_month_calls_are_left_alone() {
        let sql = "SELECT YEAR(d) AS y, MONTH(d) FROM t GROUP BY YEAR(d), MONTH(d)";
        assert_eq!(translate(sql), sql);
    }

    #[test]
    fn unquoted_year_column_in_a_query_is_left_alone() {
        let sql = "SELECT year, datetime FROM t WHERE year > 2000 AND tinyint = 1";
        assert_eq!(translate(sql), sql);
    }

    #[test]
    fn create_table_types_still_translate() {
        let r = translate("CREATE TABLE t (y YEAR, d DATETIME, n INT UNSIGNED AUTO_INCREMENT) ENGINE=InnoDB");
        assert!(r.contains("SMALLINT") && r.contains("TIMESTAMP"), "{r}");
        assert!(r.contains("SERIAL") && !r.contains("AUTO_INCREMENT"), "{r}");
        assert!(!r.contains("ENGINE") && !r.contains("UNSIGNED"), "{r}");
        // a leading comment does not hide the statement kind
        let r = translate("/* c */ CREATE TABLE t (d DATETIME) ENGINE=InnoDB");
        assert!(r.contains("TIMESTAMP") && !r.contains("ENGINE"), "{r}");
    }

    #[test]
    fn alter_table_add_column_still_translates() {
        let r = translate("ALTER TABLE t ADD COLUMN d DATETIME, ADD COLUMN y YEAR");
        assert!(r.contains("TIMESTAMP") && r.contains("SMALLINT"), "{r}");
    }

    #[test]
    fn cast_signed_and_unsigned_map_to_bigint() {
        assert_eq!(
            translate("SELECT CAST(meta_value AS SIGNED) FROM t"),
            "SELECT CAST(meta_value AS BIGINT) FROM t"
        );
        assert_eq!(translate("SELECT CAST(x AS UNSIGNED)"), "SELECT CAST(x AS BIGINT)");
        assert_eq!(
            translate("SELECT CAST(x AS signed integer)"),
            "SELECT CAST(x AS BIGINT)"
        );
        assert_eq!(
            translate("SELECT CAST(CAST(a AS CHAR) AS UNSIGNED) + CAST(b AS SIGNED)"),
            "SELECT CAST(CAST(a AS TEXT) AS BIGINT) + CAST(b AS BIGINT)"
        );
    }

    #[test]
    fn cast_datetime_and_char_map() {
        assert_eq!(translate("SELECT CAST(x AS DATETIME)"), "SELECT CAST(x AS TIMESTAMP)");
        assert_eq!(
            translate("SELECT CAST(x AS DATETIME(6))"),
            "SELECT CAST(x AS TIMESTAMP)"
        );
        assert_eq!(translate("SELECT CAST(x AS CHAR(20))"), "SELECT CAST(x AS TEXT)");
        // other targets and non-CAST uses of the words are untouched
        assert_eq!(
            translate("SELECT CAST(x AS DECIMAL(10,2))"),
            "SELECT CAST(x AS DECIMAL(10,2))"
        );
        assert_eq!(translate("SELECT a AS signed FROM t"), "SELECT a AS signed FROM t");
    }

    #[test]
    fn where_engine_equals_is_left_alone() {
        let sql = "SELECT * FROM t WHERE engine = 5 AND charset = 'x'";
        assert_eq!(translate(sql), sql);
    }

    #[test]
    fn select_auto_increment_from_information_schema_is_left_alone() {
        let sql = "SELECT AUTO_INCREMENT FROM information_schema.tables WHERE table_name = 't'";
        assert_eq!(translate(sql), sql);
    }

    #[test]
    fn collate_is_stripped_from_queries() {
        assert_eq!(
            translate("SELECT a FROM t ORDER BY a COLLATE utf8mb4_bin"),
            "SELECT a FROM t ORDER BY a"
        );
    }

    #[test]
    fn test_auto_increment() {
        let sql = "CREATE TABLE wp_posts (ID bigint(20) NOT NULL AUTO_INCREMENT, PRIMARY KEY (ID))";
        let result = translate(sql);
        assert!(result.contains("BIGSERIAL"), "Should convert to BIGSERIAL: {result}");
        assert!(
            !result.contains("AUTO_INCREMENT"),
            "Should remove AUTO_INCREMENT: {result}"
        );
    }

    #[test]
    fn test_on_duplicate_key() {
        let sql = "INSERT INTO wp_options (option_name, option_value) VALUES ('siteurl', 'http://example.com') ON DUPLICATE KEY UPDATE option_value = VALUES(option_value)";
        let result = translate(sql);
        // The translator converts ON DUPLICATE KEY UPDATE to ON CONFLICT DO UPDATE SET
        // with VALUES(col) references replaced by EXCLUDED.col
        assert!(
            !result.contains("ON DUPLICATE KEY"),
            "Should strip ON DUPLICATE KEY UPDATE: {result}"
        );
        assert!(
            result.contains("ON CONFLICT DO UPDATE SET"),
            "Should produce ON CONFLICT DO UPDATE SET: {result}"
        );
        assert!(
            result.contains("EXCLUDED.option_value"),
            "Should translate VALUES(col) to EXCLUDED.col: {result}"
        );
    }

    #[test]
    fn test_mysql_types() {
        let sql = "CREATE TABLE t (a LONGTEXT, b MEDIUMTEXT, c TINYINT(1), d BIGINT(20) UNSIGNED, e DATETIME)";
        let result = translate(sql);
        assert!(result.contains("TEXT"), "LONGTEXT -> TEXT");
        assert!(result.contains("BOOLEAN"), "TINYINT(1) -> BOOLEAN");
        assert!(result.contains("TIMESTAMP"), "DATETIME -> TIMESTAMP");
        assert!(!result.contains("UNSIGNED"), "UNSIGNED should be stripped");
    }

    #[test]
    fn test_charset_stripped() {
        let sql = "CREATE TABLE t (id INT) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci";
        let result = translate(sql);
        assert!(!result.contains("ENGINE"), "ENGINE should be stripped");
        assert!(!result.contains("CHARSET"), "CHARSET should be stripped");
        assert!(!result.contains("COLLATE"), "COLLATE should be stripped");
    }

    #[test]
    fn test_backtick_stripped() {
        let sql = "SELECT `id`, `name` FROM `wp_posts` WHERE `status` = 'publish'";
        let result = translate(sql);
        assert!(!result.contains('`'), "Backticks should be stripped");
        assert!(result.contains("id"), "Identifier should remain");
        assert!(result.contains("wp_posts"), "Table name should remain");
        // String 'publish' should NOT be affected
        assert!(result.contains("'publish'"), "String literals should be preserved");
    }

    #[test]
    fn test_insert_ignore() {
        let sql = "INSERT IGNORE INTO t (id, name) VALUES (1, 'test')";
        let result = translate(sql);
        assert!(
            result.contains("ON CONFLICT DO NOTHING"),
            "INSERT IGNORE -> ON CONFLICT DO NOTHING"
        );
        assert!(!result.contains("IGNORE"), "IGNORE should be removed");
    }

    #[test]
    fn test_limit_offset_mysql() {
        let sql = "SELECT * FROM t LIMIT 10, 20";
        let result = translate(sql);
        assert!(
            result.contains("LIMIT 20 OFFSET 10"),
            "Should swap LIMIT args: {result}"
        );
    }

    #[test]
    fn test_limit_single_arg_unchanged() {
        let sql = "SELECT * FROM t LIMIT 10";
        let result = translate(sql);
        assert!(result.contains("LIMIT 10"), "Single LIMIT should be unchanged");
    }

    #[test]
    fn test_replace_into() {
        let sql = "REPLACE INTO t (id, name) VALUES (1, 'foo')";
        let result = translate(sql);
        assert_eq!(result, "INSERT OR REPLACE INTO t (id, name) VALUES (1, 'foo')");
        // only the statement head, never the word inside a literal or a call
        let r = translate("INSERT INTO t VALUES ('REPLACE INTO x')");
        assert_eq!(r, "INSERT INTO t VALUES ('REPLACE INTO x')");
        assert_eq!(
            translate("SELECT REPLACE(a, 'b', 'c') FROM t"),
            "SELECT REPLACE(a, 'b', 'c') FROM t"
        );
        assert!(translate("REPLACE LOW_PRIORITY INTO t VALUES (1)").starts_with("INSERT OR REPLACE INTO t"));
    }

    #[test]
    fn test_group_concat() {
        let sql = "SELECT GROUP_CONCAT(name) FROM t";
        let result = translate(sql);
        assert!(
            result.contains("STRING_AGG(name, ',')"),
            "GROUP_CONCAT -> STRING_AGG: {result}"
        );
    }

    #[test]
    fn test_group_concat_separator() {
        let sql = "SELECT GROUP_CONCAT(name SEPARATOR ';') FROM t";
        let result = translate(sql);
        assert!(
            result.contains("STRING_AGG(name, ';')"),
            "GROUP_CONCAT with SEPARATOR: {result}"
        );
    }

    #[test]
    fn test_ifnull() {
        let sql = "SELECT IFNULL(name, 'unknown') FROM t";
        let result = translate(sql);
        assert!(
            result.contains("COALESCE(name, 'unknown')"),
            "IFNULL -> COALESCE: {result}"
        );
    }

    #[test]
    fn test_if_function() {
        let sql = "SELECT IF(a > 0, 'pos', 'neg') FROM t";
        let result = translate(sql);
        assert!(
            result.contains("CASE WHEN a > 0 THEN 'pos' ELSE 'neg' END"),
            "IF -> CASE WHEN: {result}"
        );
    }

    #[test]
    fn test_locate() {
        let sql = "SELECT LOCATE('bar', col1) FROM t";
        let result = translate(sql);
        assert!(
            result.contains("POSITION('bar' IN col1)"),
            "LOCATE -> POSITION: {result}"
        );
    }

    #[test]
    fn test_instr() {
        let sql = "SELECT INSTR(col1, 'bar') FROM t";
        let result = translate(sql);
        assert!(
            result.contains("POSITION('bar' IN col1)"),
            "INSTR -> POSITION: {result}"
        );
    }

    #[test]
    fn test_straight_join() {
        let sql = "SELECT * FROM t1 STRAIGHT_JOIN t2 ON t1.id = t2.id";
        let result = translate(sql);
        assert!(
            result.contains("JOIN") && !result.contains("STRAIGHT_JOIN"),
            "STRAIGHT_JOIN -> JOIN: {result}"
        );
    }

    #[test]
    fn test_sql_calc_found_rows() {
        let sql = "SELECT SQL_CALC_FOUND_ROWS * FROM t LIMIT 10";
        let result = translate(sql);
        assert!(
            !result.contains("SQL_CALC_FOUND_ROWS"),
            "SQL_CALC_FOUND_ROWS should be stripped: {result}"
        );
    }

    #[test]
    fn test_int_unsigned_promotion() {
        let sql = "CREATE TABLE t (id INT UNSIGNED)";
        let result = translate(sql);
        assert!(result.contains("BIGINT"), "INT UNSIGNED -> BIGINT: {result}");
        assert!(!result.contains("UNSIGNED"), "UNSIGNED should be stripped: {result}");
    }

    #[test]
    fn test_double_to_double_precision() {
        let sql = "CREATE TABLE t (val DOUBLE)";
        let result = translate(sql);
        assert!(
            result.contains("DOUBLE PRECISION"),
            "DOUBLE -> DOUBLE PRECISION: {result}"
        );
    }

    #[test]
    fn test_float_precision_stripped() {
        let sql = "CREATE TABLE t (val FLOAT(10))";
        let result = translate(sql);
        assert!(result.contains("REAL"), "FLOAT(N) -> REAL: {result}");
    }

    #[test]
    fn test_enum_to_text() {
        let sql = "CREATE TABLE t (status ENUM('active','inactive'))";
        let result = translate(sql);
        assert!(result.contains("TEXT"), "ENUM -> TEXT: {result}");
        assert!(!result.contains("ENUM"), "ENUM should be removed: {result}");
    }

    #[test]
    fn test_serial_auto_increment() {
        let sql = "CREATE TABLE t (id INT NOT NULL AUTO_INCREMENT)";
        let result = translate(sql);
        assert!(result.contains("SERIAL"), "INT AUTO_INCREMENT -> SERIAL: {result}");
        assert!(
            !result.contains("AUTO_INCREMENT"),
            "AUTO_INCREMENT should be removed: {result}"
        );
    }

    #[test]
    fn test_year_to_smallint() {
        let sql = "CREATE TABLE t (yr YEAR)";
        let result = translate(sql);
        assert!(result.contains("SMALLINT"), "YEAR -> SMALLINT: {result}");
    }

    #[test]
    fn test_executable_comments_stripped() {
        let sql = "SELECT /*!40001 SQL_NO_CACHE */ * FROM t";
        let result = translate(sql);
        assert!(
            !result.contains("/*!"),
            "Executable comments should be stripped: {result}"
        );
    }

    #[test]
    fn test_high_priority_stripped() {
        let sql = "SELECT HIGH_PRIORITY * FROM t";
        let result = translate(sql);
        assert!(
            !result.contains("HIGH_PRIORITY"),
            "HIGH_PRIORITY should be stripped: {result}"
        );
    }

    #[test]
    fn test_complex_wordpress_create() {
        let sql = "CREATE TABLE `wp_options` (
  `option_id` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `option_name` varchar(191) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT '',
  `option_value` longtext COLLATE utf8mb4_unicode_ci NOT NULL,
  `autoload` varchar(20) COLLATE utf8mb4_unicode_ci NOT NULL DEFAULT 'yes',
  PRIMARY KEY (`option_id`),
  UNIQUE KEY `option_name` (`option_name`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci";
        let result = translate(sql);
        // Backticks → double quotes
        assert!(!result.contains('`'), "Backticks should be replaced");
        // Types translated
        assert!(
            result.contains("BIGSERIAL"),
            "BIGINT UNSIGNED AUTO_INCREMENT -> BIGSERIAL: {result}"
        );
        assert!(result.contains("TEXT"), "LONGTEXT -> TEXT");
        // Engine/charset stripped
        assert!(!result.contains("ENGINE"), "ENGINE stripped");
        assert!(!result.contains("CHARSET"), "CHARSET stripped");
        assert!(!result.contains("COLLATE"), "COLLATE stripped");
        // UNIQUE KEY should be converted to UNIQUE constraint
        assert!(
            result.contains("UNIQUE(option_name)"),
            "UNIQUE KEY should become UNIQUE(option_name): {result}"
        );
    }

    #[test]
    fn test_case_insensitive_types() {
        let sql = "CREATE TABLE t (a longtext, b datetime, c tinyint(1))";
        let result = translate(sql);
        assert!(result.contains("TEXT"), "lowercase LONGTEXT -> TEXT");
        assert!(result.contains("TIMESTAMP"), "lowercase DATETIME -> TIMESTAMP");
        assert!(result.contains("BOOLEAN"), "lowercase TINYINT(1) -> BOOLEAN");
    }

    #[test]
    fn test_backtick_preserves_string_contents() {
        let sql = "SELECT `col` FROM t WHERE val = 'it`s a test'";
        let result = translate(sql);
        assert!(result.contains("col"), "Backtick identifier stripped: {result}");
        // Identifier backticks are stripped; the one inside the string literal
        // is preserved (it lives inside single quotes, not an identifier).
        assert!(
            result.contains("'it`s a test'"),
            "Backtick inside string literal preserved: {result}"
        );
        // Verify the identifier `col` lost its backticks (SELECT col, not SELECT `col`)
        assert!(
            !result.contains("`col`"),
            "Identifier backticks should be stripped: {result}"
        );
    }

    #[test]
    fn test_limit_offset_no_false_positive() {
        // LIMIT with sub-select should not confuse the regex
        let sql = "SELECT * FROM t LIMIT 5";
        let result = translate(sql);
        assert_eq!(
            result.contains("OFFSET"),
            false,
            "Single LIMIT must not gain OFFSET: {result}"
        );
    }

    #[test]
    fn test_mediumint() {
        let sql = "CREATE TABLE t (id MEDIUMINT)";
        let result = translate(sql);
        assert!(result.contains("INTEGER"), "MEDIUMINT -> INTEGER: {result}");
    }

    #[test]
    fn test_blob_types() {
        let sql = "CREATE TABLE t (a LONGBLOB, b MEDIUMBLOB, c TINYBLOB)";
        let result = translate(sql);
        let count = result.matches("BYTEA").count();
        assert_eq!(count, 3, "All BLOB variants -> BYTEA: {result}");
    }

    #[test]
    fn test_multi_table_delete_is_one_statement() {
        // The handler decides the rows of every named table once; the
        // translator no longer splits the statement in two.
        let sql = "DELETE t, tt FROM wp_terms AS t INNER JOIN wp_term_taxonomy AS tt ON t.term_id = tt.term_id WHERE tt.taxonomy = 'nav_menu'";
        assert_eq!(translate(sql), sql);
        let sql = "DELETE a, b FROM wp_terms a JOIN wp_term_taxonomy b ON a.term_id = b.term_id WHERE b.count = 0";
        assert_eq!(translate(sql), sql);
    }

    #[test]
    fn test_key_index_stripped() {
        let sql = "CREATE TABLE wp_options (
  option_id BIGSERIAL NOT NULL,
  option_name varchar(191) NOT NULL DEFAULT '',
  PRIMARY KEY (option_id),
  KEY option_name (option_name(191))
)";
        let result = translate(sql);
        assert!(
            !result.contains("KEY option_name"),
            "KEY index should be stripped: {result}"
        );
        assert!(
            result.contains("PRIMARY KEY"),
            "PRIMARY KEY should be preserved: {result}"
        );
    }

    #[test]
    fn test_unique_key_converted() {
        let sql = "CREATE TABLE wp_users (
  ID BIGSERIAL NOT NULL,
  user_email varchar(100),
  PRIMARY KEY (ID),
  UNIQUE KEY user_email (user_email),
  KEY user_login (user_login)
)";
        let result = translate(sql);
        assert!(
            !result.contains("UNIQUE KEY"),
            "UNIQUE KEY syntax should be removed: {result}"
        );
        assert!(
            result.contains("UNIQUE(user_email)"),
            "UNIQUE KEY should be converted to UNIQUE constraint: {result}"
        );
        assert!(
            !result.contains("KEY user_login"),
            "Plain KEY should be stripped: {result}"
        );
        assert!(
            result.contains("PRIMARY KEY"),
            "PRIMARY KEY should be preserved: {result}"
        );
    }

    #[test]
    fn test_key_index_no_false_positive() {
        // Non-CREATE TABLE statements should not be affected
        let sql = "SELECT * FROM t WHERE KEY = 'value'";
        let result = translate(sql);
        assert_eq!(result, sql, "Non-CREATE should be unchanged: {result}");
    }

    #[test]
    fn test_wordpress_full_create_with_keys() {
        let sql = "CREATE TABLE `wp_posts` (
  `ID` bigint(20) UNSIGNED NOT NULL AUTO_INCREMENT,
  `post_title` text COLLATE utf8mb4_unicode_ci NOT NULL,
  PRIMARY KEY (`ID`),
  KEY `post_name` (`post_name`(191)),
  KEY `type_status_date` (`post_type`,`post_status`,`post_date`,`ID`)
) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4 COLLATE=utf8mb4_unicode_ci";
        let result = translate(sql);
        assert!(
            !result.contains("KEY post_name"),
            "KEY indexes should be stripped: {result}"
        );
        assert!(
            !result.contains("KEY type_status_date"),
            "Composite KEY indexes should be stripped: {result}"
        );
        assert!(
            result.contains("PRIMARY KEY"),
            "PRIMARY KEY should be preserved: {result}"
        );
        assert!(
            result.contains("BIGSERIAL"),
            "AUTO_INCREMENT should become BIGSERIAL: {result}"
        );
    }

    // ---------------------------------------------------------------------
    // HDB-007: string literals, quoted identifiers and comments must not be
    // rewritten by the MySQL→PostgreSQL passes.
    // ---------------------------------------------------------------------

    /// `INSERT INTO t VALUES ('<payload>')` with the payload escaped the way a
    /// MySQL client escapes it (`'` → `''`).
    fn insert_literal(payload: &str) -> String {
        format!("INSERT INTO t VALUES ('{}')", payload.replace('\'', "''"))
    }

    #[test]
    fn test_hdb007_literal_payloads_survive_verbatim() {
        // Every one of these was rewritten inside the literal before HDB-007:
        // 'TINYINT(1)' → 'BOOLEAN', 'WHERE 1=1 AND x' → 'WHERE x', …
        let payloads = [
            "TINYINT(1)",
            "SELECT * LIMIT 5, 10",
            "a AUTO_INCREMENT b",
            "IFNULL(a,b)",
            "WHERE 1=1 AND x",
            "ON DUPLICATE KEY UPDATE x",
            "DATE_SUB(NOW(), INTERVAL 1 DAY)",
            "GROUP_CONCAT(x SEPARATOR ',')",
            "ENGINE=InnoDB DEFAULT CHARSET=utf8",
            "/*! hint */",
            "-- not a comment",
            "it's",
            "IF(a,b,c)",
            "STRAIGHT_JOIN",
            "BINARY 'x'",
        ];

        for payload in payloads {
            let sql = insert_literal(payload);
            let result = translate(&sql);
            assert_eq!(result, sql, "payload must survive byte-identical: {payload}");
        }
    }

    #[test]
    fn test_hdb007_escaped_quote_literal_then_on_duplicate_key() {
        let sql = "INSERT INTO t VALUES ('it''s TINYINT(1)') ON DUPLICATE KEY UPDATE v = VALUES(v)";
        let result = translate(sql);
        assert!(
            result.contains("'it''s TINYINT(1)'"),
            "literal with a doubled quote must be intact: {result}"
        );
        assert!(
            !result.contains("BOOLEAN"),
            "TINYINT(1) inside the literal must not be translated: {result}"
        );
        assert!(
            result.contains("ON CONFLICT DO UPDATE SET v = EXCLUDED.v"),
            "MySQL syntax outside the literal must still translate: {result}"
        );
    }

    #[test]
    fn test_hdb007_mysql_backslash_escapes_still_normalized() {
        // Unchanged behaviour, now asserted: \' becomes '' and \\ becomes \.
        let sql = r"INSERT INTO t VALUES ('it\'s a \\ path')";
        assert_eq!(translate(sql), r"INSERT INTO t VALUES ('it''s a \ path')");
    }

    #[test]
    fn test_hdb007_literal_ending_in_backslash_then_backtick_identifier() {
        // After escape normalisation the literal is 'a\' — a literal that ends
        // with a backslash. The masker must still close it there, so the
        // backtick-quoted identifier that follows stays an identifier.
        let sql = r"SELECT 'a\\' AS x, `TINYINT` FROM t";
        let result = translate(sql);
        assert_eq!(result, r"SELECT 'a\' AS x, TINYINT FROM t", "got: {result}");
        assert!(
            !result.contains("SMALLINT"),
            "a quoted identifier must not be type-translated: {result}"
        );
        assert!(!result.contains('`'), "backticks must be stripped: {result}");
    }

    #[test]
    fn test_hdb007_double_quoted_identifier_not_rewritten() {
        let sql = "SELECT \"LIMIT\", \"tinyint\" FROM t LIMIT 5, 10";
        let result = translate(sql);
        assert!(
            result.contains("\"LIMIT\""),
            "double-quoted identifier must be intact: {result}"
        );
        // `"tinyint"` follows a comma, so the pre-existing MySQL double-quote
        // heuristic in translate_backslash_escapes re-quotes it as 'tinyint';
        // either way its contents must not be rewritten to SMALLINT.
        assert!(result.contains("tinyint"), "quoted name must survive: {result}");
        assert!(
            !result.to_uppercase().contains("SMALLINT"),
            "quoted name must not be type-translated: {result}"
        );
        assert!(
            result.ends_with("LIMIT 10 OFFSET 5"),
            "the LIMIT outside the quotes must still translate: {result}"
        );
    }

    #[test]
    fn test_hdb007_comments_are_not_translated() {
        for sql in [
            "SELECT 1 -- TINYINT(1) LIMIT 5, 10",
            "SELECT 1 # AUTO_INCREMENT",
            "SELECT 1 /* AUTO_INCREMENT */ , 2",
        ] {
            assert_eq!(translate(sql), sql, "comment text must survive: {sql}");
        }

        // Executable comments keep their existing behaviour: stripped whole.
        let result = translate("SELECT /*! STRAIGHT_JOIN */ 1");
        assert!(!result.contains("/*!"), "executable comment must be stripped: {result}");
        assert!(
            !result.contains("STRAIGHT_JOIN"),
            "executable comment body must be stripped: {result}"
        );
    }

    #[test]
    fn test_hdb007_group_concat_separator_literal_preserved() {
        let sql = "SELECT GROUP_CONCAT(name SEPARATOR ' AUTO_INCREMENT ') FROM t";
        let result = translate(sql);
        assert!(
            result.contains("STRING_AGG(name, ' AUTO_INCREMENT ')"),
            "separator literal must not be rewritten: {result}"
        );
    }

    #[test]
    fn test_hdb007_if_function_with_comma_inside_literal() {
        let sql = "SELECT IF(a, 'x,y', 'z') FROM t";
        let result = translate(sql);
        assert!(
            result.contains("CASE WHEN a THEN 'x,y' ELSE 'z' END"),
            "comma inside a literal must not split the IF arguments: {result}"
        );
    }

    #[test]
    fn test_hdb007_unterminated_literal_does_not_panic() {
        let result = translate("SELECT 'abc");
        assert!(result.starts_with("SELECT '"), "unterminated literal: {result}");
        assert!(result.contains("abc"), "unterminated literal body: {result}");
    }

    #[test]
    fn test_hdb007_literal_containing_placeholder_code_points() {
        // A client may send the private-use code points the masker uses.
        let sql = "INSERT INTO t VALUES ('\u{E000}\u{E010}\u{E001} and \u{E001}\u{E011} plain')";
        assert_eq!(translate(sql), sql, "placeholder code points must round-trip");
    }

    #[test]
    fn test_hdb007_stray_placeholder_outside_literal_is_copied_through() {
        let sql = "SELECT 'x', col\u{E000}\u{E010}\u{E001} FROM t";
        assert_eq!(
            translate(sql),
            sql,
            "a forged placeholder must never be substituted with a region"
        );
    }

    #[test]
    fn test_hdb007_wordpress_option_value_preserved() {
        let sql = r#"INSERT INTO `wp_options` (`option_name`, `option_value`, `autoload`) VALUES ('_transient_timeout_x', 'a:2:{s:10:"LIMIT 0, 1";s:8:"DATETIME";}', 'yes') ON DUPLICATE KEY UPDATE `option_value` = VALUES(`option_value`)"#;
        let result = translate(sql);
        assert!(
            result.contains(r#"'a:2:{s:10:"LIMIT 0, 1";s:8:"DATETIME";}'"#),
            "serialized option_value must be byte-identical: {result}"
        );
        assert!(!result.contains('`'), "backticks must be stripped: {result}");
        assert!(
            result.contains("ON CONFLICT DO UPDATE SET option_value = EXCLUDED.option_value"),
            "the upsert clause must still translate through masked identifiers: {result}"
        );
    }

    #[test]
    fn test_hdb007_syntax_outside_literals_still_translates() {
        let sql = "CREATE TABLE t (id INT AUTO_INCREMENT PRIMARY KEY, flag TINYINT(1), \
                   note TEXT DEFAULT 'TINYINT(1) LIMIT 5, 10')";
        let result = translate(sql);
        assert!(result.contains("id SERIAL PRIMARY KEY"), "AUTO_INCREMENT: {result}");
        assert!(result.contains("flag BOOLEAN"), "TINYINT(1) column: {result}");
        assert!(
            result.contains("'TINYINT(1) LIMIT 5, 10'"),
            "the DEFAULT literal must be untouched: {result}"
        );
    }

    #[test]
    fn test_hdb007_hash_operators_are_not_comments() {
        // `<#>` (vector negative inner product) and the JSON path operators
        // `#>`, `#>>` and `#-` all contain a `#` that is NOT a comment marker:
        // masking it as one swallowed the rest of the statement, so the trailing
        // `LIMIT offset, count` stopped being rewritten.
        fn check_operator(sql: &str, operator: &str, limit: &str) {
            let result = translate(sql);
            assert!(result.contains(operator), "operator must survive: {sql} -> {result}");
            assert!(result.contains(limit), "LIMIT must translate: {sql} -> {result}");
        }

        let vector = "SELECT id FROM docs ORDER BY emb <#> '[1,2,3]' LIMIT 0, 10";
        let json_get = "SELECT j #> '{a}' FROM t LIMIT 5, 10";
        let json_text = "SELECT j #>> '{a}' FROM t LIMIT 5, 10";
        let json_delete = "SELECT j #- '{a}' FROM t LIMIT 5, 10";

        check_operator(vector, "<#> '[1,2,3]'", "LIMIT 10 OFFSET 0");
        check_operator(json_get, "#> '{a}'", "LIMIT 10 OFFSET 5");
        check_operator(json_text, "#>> '{a}'", "LIMIT 10 OFFSET 5");
        check_operator(json_delete, "#- '{a}'", "LIMIT 10 OFFSET 5");
    }

    #[test]
    fn test_hdb007_hash_comment_still_masked() {
        // A real `#` line comment is still a comment: nothing inside it is
        // translated, and the statement comes back byte-for-byte.
        let sql = "SELECT 1 # TINYINT(1) LIMIT 5, 10";
        assert_eq!(translate(sql), sql, "`#` comment text must survive verbatim");
    }

    #[test]
    fn double_dash_needs_whitespace_to_start_a_comment() {
        // Two minus signs: written apart, so the parser does not read a comment.
        assert_eq!(translate("SELECT 5--1"), "SELECT 5- -1");
        assert_eq!(
            translate("UPDATE acct SET credit=5--1 WHERE id=1"),
            "UPDATE acct SET credit=5- -1 WHERE id=1"
        );
        assert_eq!(translate("SELECT 5---1"), "SELECT 5-1");
        // Whitespace, a control character or the end make it a comment.
        for sql in [
            "SELECT 1 -- TINYINT(1)",
            "SELECT 1 --\tTINYINT(1)",
            "SELECT 1 --\nLIMIT 1",
            "SELECT 1 --",
        ] {
            assert_eq!(translate(sql), sql);
        }
        // Literals and quoted names keep their dashes.
        assert_eq!(translate("SELECT 'a--b'"), "SELECT 'a--b'");
        assert_eq!(translate("SELECT 1 AS `a--b`"), "SELECT 1 AS \"a--b\"");
        assert_eq!(skip_leading_comments("-- c\nSELECT 1"), "SELECT 1");
        assert_eq!(skip_leading_comments("--1"), "--1");
        assert!(code_view("SELECT 5--1 FROM t").contains("FROM T"));
    }

    #[test]
    fn test_hdb007_backtick_identifier_with_apostrophe_does_not_open_a_string() {
        // The apostrophe in the identifier used to open a phantom string in
        // `translate_backslash_escapes`, which then "closed" on the real
        // literal's opening quote — so the payload came back as `'a = 'b' c'`.
        let sql = r#"UPDATE t SET `it's_col` = 'a = "b" c' WHERE id = 1"#;
        let result = translate(sql);
        assert!(
            result.contains(r#"'a = "b" c'"#),
            "the literal payload must be byte-identical: {result}"
        );
        assert!(result.contains("it's_col"), "identifier name must survive: {result}");
        assert!(!result.contains('`'), "backticks must be stripped: {result}");
    }

    #[test]
    fn test_hdb007_comment_with_quotes_is_untouched_by_escape_pass() {
        // `"bye"` used to be re-quoted to `'bye'` by the escape pass, because
        // the apostrophe-free comment still followed the `AND` heuristic.
        let line = r#"SELECT 1 -- say "hi" AND "bye""#;
        assert_eq!(translate(line), line, "line-comment text must survive verbatim");

        // A block comment is copied through untouched, while a real literal
        // outside it is still escape-normalised.
        let block = r#"SELECT 1 /* it's "x" \n */ , 'y\\z'"#;
        let result = translate(block);
        assert!(
            result.contains(r#"/* it's "x" \n */"#),
            "block-comment bytes must be untouched: {result}"
        );
        assert!(
            result.contains(r"'y\z'"),
            "a real literal is still escape-normalised: {result}"
        );
    }

    #[test]
    fn test_hdb007_executable_comment_with_apostrophe() {
        // `/*! … */` is a comment to the escape pass (copied through untouched)
        // and still visible to `translate_misc`, which strips it whole.
        let sql = "SELECT /*! it's */ 1 LIMIT 5, 10";
        let result = translate(sql);
        assert!(!result.contains("/*!"), "executable comment must be stripped: {result}");
        assert!(
            !result.contains("it's"),
            "executable comment body must be stripped: {result}"
        );
        assert!(
            result.contains("LIMIT 10 OFFSET 5"),
            "the LIMIT after it must still translate: {result}"
        );
    }

    #[test]
    fn test_hdb007_backticked_aliases_in_multi_table_delete_still_resolve() {
        // Backtick names are resolved to bare names; the statement stays one.
        let sql = "DELETE `t`, `tt` FROM wp_terms AS `t` INNER JOIN wp_term_taxonomy AS `tt` \
                   ON `t`.term_id = `tt`.term_id WHERE `tt`.taxonomy = 'nav_menu'";
        let result = translate(sql);
        assert_eq!(
            result,
            "DELETE t, tt FROM wp_terms AS t INNER JOIN wp_term_taxonomy AS tt ON t.term_id = tt.term_id WHERE tt.taxonomy = 'nav_menu'"
        );
    }

    // ---------------------------------------------------------------------
    // sprinter ecc77a75df2b: the backtick → PostgreSQL identifier rendering.
    // The end-to-end proofs live in `tests/mysql_translator_batch_d.rs`;
    // these pin the two private helpers directly.
    // ---------------------------------------------------------------------

    #[test]
    fn test_is_plain_identifier_matches_the_pg_tokenizer() {
        // Accepted: exactly what `PostgreSqlDialect` reads as one identifier.
        for name in ["a", "_a", "wp_posts", "Foo", "a1", "a$b", "_", "café"] {
            assert!(is_plain_identifier(name), "must be one bare identifier: {name}");
        }
        // Rejected: everything that would tokenize as more than one thing —
        // and therefore everything that could carry SQL into the statement.
        for name in [
            "",
            "1a",
            "$a",
            "my col",
            "a) ; DROP TABLE x --",
            "a\"b",
            "it's",
            "a.b",
            "a-b",
            "a;b",
        ] {
            assert!(!is_plain_identifier(name), "must be quoted, not spliced: {name}");
        }
    }

    #[test]
    fn test_render_backtick_identifier() {
        // A plain name is emitted BARE and byte-for-byte: this is the old
        // behaviour, and the parser folds its case exactly as it did before.
        assert_eq!(render_backtick_identifier("wp_posts"), "wp_posts");
        assert_eq!(render_backtick_identifier("TINYINT"), "TINYINT");

        // Anything else is quoted, with `"` doubled so the quoting cannot be
        // closed from inside.
        assert_eq!(render_backtick_identifier("my col"), "\"my col\"");
        assert_eq!(render_backtick_identifier("a\"b"), "\"a\"\"b\"");
        assert_eq!(
            render_backtick_identifier("a) ; DROP TABLE x --"),
            "\"a) ; DROP TABLE x --\""
        );
        assert_eq!(render_backtick_identifier(""), "\"\"");

        // MySQL's doubled-backtick escape collapses to one backtick, and the
        // result is then not a plain name.
        assert_eq!(render_backtick_identifier("a``b"), "\"a`b\"");
    }

    #[test]
    fn http10_decode_wire_sql_bytes_handles_binary_escapes_and_hex_literals() {
        // Raw invalid UTF-8 inside single quotes stays preserved as decode(..., 'hex')
        let raw = b"INSERT INTO t VALUES ('\xFF\x00\xFE\\Z')";
        let decoded = decode_wire_sql_bytes(raw);
        assert!(decoded.contains("decode('ff00fe1a', 'hex')"), "{decoded}");

        // X'...' and 0x... and _binary'...'
        let xlit = translate("INSERT INTO t VALUES (X'deadbeef', 0xcafe, _binary'hi')");
        assert!(xlit.contains("decode('deadbeef', 'hex')"), "{xlit}");
        assert!(xlit.contains("decode('cafe', 'hex')"), "{xlit}");
        assert!(xlit.contains("decode('6869', 'hex')"), "{xlit}");
    }

    #[test]
    fn http12_alter_table_preserves_sibling_clauses_and_rewrites_keys() {
        let sql = "ALTER TABLE wp_posts ADD COLUMN extra INT NOT NULL DEFAULT 0, \
                   ADD PRIMARY KEY (id), ADD UNIQUE KEY idx_slug (slug), \
                   ADD KEY idx_status (status, post_date), ADD FULLTEXT KEY idx_ft (title)";
        let out = translate(sql);
        assert!(out.contains("ADD COLUMN extra INT NOT NULL DEFAULT 0"), "{out}");
        assert!(out.contains("ADD PRIMARY KEY (id)"), "{out}");
        assert!(out.contains("ADD CONSTRAINT idx_slug UNIQUE (slug)"), "{out}");
        assert!(out.contains("CREATE INDEX idx_status ON wp_posts (status, post_date)"), "{out}");
        assert!(out.contains("CREATE INDEX idx_ft ON wp_posts USING gin (title)"), "{out}");
    }

    #[test]
    fn http14_double_dash_without_whitespace_is_not_a_comment() {
        let out = translate("SELECT 1--1 AS two, 5--2 AS seven");
        assert!(out.contains("- -1"), "{out}");
        assert!(out.contains("- -2"), "{out}");
        let real_comment = translate("SELECT 1 -- comment here\n+ 2");
        assert!(!real_comment.contains("- -"), "{real_comment}");
    }

    #[test]
    fn integer_div_and_replace_set_and_like_to_ilike() {
        let div_sql = translate("SELECT 7 DIV 2, (1 + 8) div 4, a.x DIV b.y FROM t");
        assert!(div_sql.contains("__mysql_int_div(7, 2)"), "{div_sql}");
        assert!(div_sql.contains("__mysql_int_div((1 + 8), 4)"), "{div_sql}");
        assert!(div_sql.contains("__mysql_int_div(a.x, b.y)"), "{div_sql}");

        let rep = translate("REPLACE LOW_PRIORITY t SET id = 1, name = 'a'");
        assert_eq!(rep, "INSERT OR REPLACE INTO t (id, name) VALUES (1, 'a')");

        let like_q = translate("SELECT * FROM wp_posts WHERE post_title LIKE '%Hello%'");
        assert!(like_q.contains("ILIKE '%Hello%'"), "{like_q}");

        let like_bin = translate("SELECT * FROM wp_posts WHERE post_title LIKE BINARY '%Hello%'");
        assert!(!like_bin.contains("ILIKE"), "{like_bin}");
        assert!(like_bin.contains("LIKE '%Hello%'"), "{like_bin}");

        let show_like = translate("SHOW VARIABLES LIKE 'sql_mode'");
        assert!(!show_like.contains("ILIKE"), "{show_like}");
    }

    #[test]
    fn c2_1_unifies_dash_operators_vs_comments() {
        assert_eq!(translate("SELECT 5--1"), "SELECT 5- -1");
        assert_eq!(translate("SELECT 5---1"), "SELECT 5-1");
        assert_eq!(translate("SELECT 5----1"), "SELECT 5- -1");
        assert_eq!(translate("SELECT 5 -- 1"), "SELECT 5 -- 1");
        assert_eq!(translate("SELECT 5 --- 1"), "SELECT 5 - 1");
        assert_eq!(translate("SELECT 5 ---- 1"), "SELECT 5 - - 1");
        assert_eq!(translate("SELECT 5----- 1"), "SELECT 5- 1");
        assert_eq!(translate("SELECT -- -1"), "SELECT -- -1");
        assert_eq!(translate("SELECT 5--comment"), "SELECT 5- -comment");
        assert_eq!(translate("SELECT 5--"), "SELECT 5--");

        let decoded_hex = decode_wire_sql_bytes(b"SELECT 5 --- X'61'");
        assert!(decoded_hex.contains("decode('61', 'hex')"), "{decoded_hex}");
        let decoded_bin = decode_wire_sql_bytes(b"SELECT 5 --- '\xFF'");
        assert!(decoded_bin.contains("decode('ff', 'hex')"), "{decoded_bin}");
    }
}
