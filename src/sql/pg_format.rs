//! PostgreSQL-compatible `TO_CHAR` (numeric and date/timestamp templates) and
//! `TO_NUMBER(text, fmt)` template parsing, formatting, and validation.

use crate::{Error, Result, Value};
use chrono::{Datelike, NaiveDateTime, Timelike};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum NumSignMode {
    Default,
    AnchorStart,
    AnchorEnd,
    MinusStart,
    MinusEnd,
    PlusStart,
    PlusEnd,
    AngleBrackets,
}

#[derive(Debug, Clone, PartialEq, Eq)]
enum NumToken {
    Digit { zero: bool },
    DecimalPoint,
    GroupSep,
    Currency,
    Literal(String),
}

#[derive(Debug, Clone)]
struct NumTemplate {
    fm: bool,
    blank_zero: bool,
    roman: Option<bool>,   // Some(true) = RN, Some(false) = rn
    ordinal: Option<bool>, // Some(true) = TH, Some(false) = th
    scientific: bool,
    sign: NumSignMode,
    v_after: Option<usize>,
    tokens: Vec<NumToken>,
    decimal_idx: Option<usize>,
}

fn parse_numeric_template(fmt: &str) -> Result<NumTemplate> {
    if fmt.is_empty() {
        return Err(Error::query_execution("numeric format template cannot be empty"));
    }

    let bytes = fmt.as_bytes();
    let mut i = 0usize;
    let mut fm = false;
    let mut blank_zero = false;
    let mut roman: Option<bool> = None;
    let mut ordinal: Option<bool> = None;
    let mut scientific = false;
    let mut sign = NumSignMode::Default;
    let mut saw_sign = false;
    let mut v_pos: Option<usize> = None;
    let mut decimal_idx: Option<usize> = None;
    let mut tokens: Vec<NumToken> = Vec::new();
    let mut has_digit_or_roman = false;

    while let Some(&b) = bytes.get(i) {
        if b == b'"' {
            i += 1;
            let mut lit = String::new();
            let mut closed = false;
            while let Some(&c) = bytes.get(i) {
                i += 1;
                if c == b'"' {
                    closed = true;
                    break;
                }
                lit.push(c as char);
            }
            if !closed {
                return Err(Error::query_execution(format!(
                    "unterminated quoted literal in format \"{fmt}\""
                )));
            }
            tokens.push(NumToken::Literal(lit));
            continue;
        }

        if b == b'9' {
            has_digit_or_roman = true;
            tokens.push(NumToken::Digit { zero: false });
            i += 1;
            continue;
        }
        if b == b'0' {
            has_digit_or_roman = true;
            tokens.push(NumToken::Digit { zero: true });
            i += 1;
            continue;
        }
        if b == b'.' || b == b'D' || b == b'd' {
            if decimal_idx.is_some() || v_pos.is_some() {
                return Err(Error::query_execution(format!(
                    "multiple decimal points in format \"{fmt}\""
                )));
            }
            decimal_idx = Some(tokens.len());
            tokens.push(NumToken::DecimalPoint);
            i += 1;
            continue;
        }
        if b == b',' || b == b'G' || b == b'g' {
            tokens.push(NumToken::GroupSep);
            i += 1;
            continue;
        }
        if b == b'$' || b == b'L' || b == b'l' {
            tokens.push(NumToken::Currency);
            i += 1;
            continue;
        }
        if b == b'V' || b == b'v' {
            if decimal_idx.is_some() || v_pos.is_some() {
                return Err(Error::query_execution(format!(
                    "cannot combine 'V' with another decimal specifier in \"{fmt}\""
                )));
            }
            v_pos = Some(tokens.len());
            i += 1;
            continue;
        }
        if b == b'B' || b == b'b' {
            // Check for multi-letter unknown tokens starting with B (e.g. BAD)
            if bytes.get(i + 1).is_some_and(|c| c.is_ascii_alphabetic()) {
                return Err(Error::query_execution(format!(
                    "unsupported numeric format pattern in \"{fmt}\""
                )));
            }
            blank_zero = true;
            i += 1;
            continue;
        }

        if bytes.get(i..i + 4).is_some_and(|s| s.eq_ignore_ascii_case(b"EEEE")) {
            scientific = true;
            i += 4;
            continue;
        }
        if bytes.get(i..i + 2).is_some_and(|s| s.eq_ignore_ascii_case(b"FM")) {
            fm = true;
            i += 2;
            continue;
        }
        if bytes.get(i..i + 2).is_some_and(|s| s.eq_ignore_ascii_case(b"PR")) {
            if saw_sign {
                return Err(Error::query_execution(format!(
                    "multiple sign specifiers in format \"{fmt}\""
                )));
            }
            saw_sign = true;
            sign = NumSignMode::AngleBrackets;
            i += 2;
            continue;
        }
        if bytes.get(i..i + 2).is_some_and(|s| s.eq_ignore_ascii_case(b"MI")) {
            if saw_sign {
                return Err(Error::query_execution(format!(
                    "multiple sign specifiers in format \"{fmt}\""
                )));
            }
            saw_sign = true;
            sign = if tokens.iter().any(|t| matches!(t, NumToken::Digit { .. })) {
                NumSignMode::MinusEnd
            } else {
                NumSignMode::MinusStart
            };
            i += 2;
            continue;
        }
        if bytes.get(i..i + 2).is_some_and(|s| s.eq_ignore_ascii_case(b"PL")) {
            if saw_sign {
                return Err(Error::query_execution(format!(
                    "multiple sign specifiers in format \"{fmt}\""
                )));
            }
            saw_sign = true;
            sign = if tokens.iter().any(|t| matches!(t, NumToken::Digit { .. })) {
                NumSignMode::PlusEnd
            } else {
                NumSignMode::PlusStart
            };
            i += 2;
            continue;
        }
        if bytes.get(i..i + 2).is_some_and(|s| s.eq_ignore_ascii_case(b"SG")) {
            if saw_sign {
                return Err(Error::query_execution(format!(
                    "multiple sign specifiers in format \"{fmt}\""
                )));
            }
            saw_sign = true;
            sign = if tokens.iter().any(|t| matches!(t, NumToken::Digit { .. })) {
                NumSignMode::AnchorEnd
            } else {
                NumSignMode::AnchorStart
            };
            i += 2;
            continue;
        }
        if let Some(pair) = bytes.get(i..i + 2) {
            if pair == b"RN" {
                roman = Some(true);
                has_digit_or_roman = true;
                i += 2;
                continue;
            }
            if pair.eq_ignore_ascii_case(b"rn") {
                roman = Some(false);
                has_digit_or_roman = true;
                i += 2;
                continue;
            }
            if pair == b"TH" {
                ordinal = Some(true);
                i += 2;
                continue;
            }
            if pair.eq_ignore_ascii_case(b"th") {
                ordinal = Some(false);
                i += 2;
                continue;
            }
        }
        if b == b'S' || b == b's' {
            if saw_sign {
                return Err(Error::query_execution(format!(
                    "multiple sign specifiers in format \"{fmt}\""
                )));
            }
            saw_sign = true;
            sign = if tokens.iter().any(|t| matches!(t, NumToken::Digit { .. })) {
                NumSignMode::AnchorEnd
            } else {
                NumSignMode::AnchorStart
            };
            i += 1;
            continue;
        }
        if b == b' ' {
            tokens.push(NumToken::Literal(" ".to_string()));
            i += 1;
            continue;
        }

        return Err(Error::query_execution(format!(
            "unsupported numeric format token '{}' in \"{fmt}\"",
            b as char
        )));
    }

    if !has_digit_or_roman {
        return Err(Error::query_execution(format!(
            "format \"{fmt}\" contains no numeric placeholder"
        )));
    }

    let v_after = v_pos.map(|idx| {
        tokens
            .get(idx..)
            .unwrap_or(&[])
            .iter()
            .filter(|t| matches!(t, NumToken::Digit { .. }))
            .count()
    });

    Ok(NumTemplate {
        fm,
        blank_zero,
        roman,
        ordinal,
        scientific,
        sign,
        v_after,
        tokens,
        decimal_idx,
    })
}

#[derive(Debug, Clone)]
struct DecimalParts {
    negative: bool,
    /// Significant digits without leading zeros (empty means zero).
    digits: Vec<u8>,
    /// Number of fractional digits at the tail of `digits` (can exceed `digits.len()`).
    scale: usize,
}

fn value_to_decimal_parts(val: &Value) -> Result<DecimalParts> {
    match val {
        Value::Int2(n) => Ok(int_to_decimal_parts(i128::from(*n))),
        Value::Int4(n) => Ok(int_to_decimal_parts(i128::from(*n))),
        Value::Int8(n) => Ok(int_to_decimal_parts(i128::from(*n))),
        Value::Float4(f) => {
            if !f.is_finite() {
                return Err(Error::query_execution(format!("cannot format non-finite float {f}")));
            }
            parse_decimal_str(&format!("{f}"))
        }
        Value::Float8(f) => {
            if !f.is_finite() {
                return Err(Error::query_execution(format!("cannot format non-finite float {f}")));
            }
            parse_decimal_str(&format!("{f}"))
        }
        Value::Numeric(s) => parse_decimal_str(s),
        other => Err(Error::query_execution(format!(
            "TO_CHAR numeric formatter cannot accept {other:?}"
        ))),
    }
}

fn int_to_decimal_parts(n: i128) -> DecimalParts {
    let negative = n < 0;
    let abs = n.unsigned_abs();
    if abs == 0 {
        return DecimalParts {
            negative: false,
            digits: Vec::new(),
            scale: 0,
        };
    }
    let digits = abs.to_string().into_bytes().into_iter().map(|b| b - b'0').collect();
    DecimalParts {
        negative,
        digits,
        scale: 0,
    }
}

fn parse_decimal_str(raw: &str) -> Result<DecimalParts> {
    let mut s = raw.trim();
    if s.is_empty() {
        return Err(Error::query_execution("empty numeric string"));
    }
    let mut negative = false;
    if let Some(rest) = s.strip_prefix('-') {
        negative = true;
        s = rest;
    } else if let Some(rest) = s.strip_prefix('+') {
        s = rest;
    }

    let (mantissa, exp) = if let Some(idx) = s.find(['e', 'E']) {
        let m = s.get(..idx).unwrap_or("");
        let e_str = s.get(idx + 1..).unwrap_or("");
        let e: i32 = e_str
            .parse()
            .map_err(|_| Error::query_execution(format!("invalid numeric exponent in \"{raw}\"")))?;
        (m, e)
    } else {
        (s, 0i32)
    };

    let mut digits = Vec::new();
    let mut frac_len = 0usize;
    let mut after_dot = false;
    for ch in mantissa.chars() {
        if ch == '.' && !after_dot {
            after_dot = true;
        } else if ch.is_ascii_digit() {
            digits.push(ch as u8 - b'0');
            if after_dot {
                frac_len += 1;
            }
        } else {
            return Err(Error::query_execution(format!("invalid numeric value \"{raw}\"")));
        }
    }

    let mut scale_i64 = frac_len as i64 - i64::from(exp);
    if scale_i64 < 0 {
        let zeros = (-scale_i64) as usize;
        digits.extend(std::iter::repeat_n(0u8, zeros));
        scale_i64 = 0;
    }
    let scale = scale_i64 as usize;

    let first_nz = digits.iter().position(|&d| d != 0);
    let trimmed = match first_nz {
        Some(pos) => digits.get(pos..).unwrap_or(&[]).to_vec(),
        None => Vec::new(),
    };
    if trimmed.is_empty() {
        negative = false;
    }

    Ok(DecimalParts {
        negative,
        digits: trimmed,
        scale,
    })
}

/// Shift decimal point right by `shift` digits (multiplies value by 10^shift).
fn shift_decimal_right(mut parts: DecimalParts, shift: usize) -> DecimalParts {
    if shift == 0 || parts.digits.is_empty() {
        parts.scale = parts.scale.saturating_sub(shift);
        return parts;
    }
    if parts.scale >= shift {
        parts.scale -= shift;
    } else {
        let extra = shift - parts.scale;
        parts.digits.extend(std::iter::repeat_n(0u8, extra));
        parts.scale = 0;
    }
    parts
}

/// Round `parts` to `target_scale` decimal places (half away from zero),
/// returning `(negative, int_digits, frac_digits)` where `frac_digits.len() == target_scale`.
fn round_to_scale(parts: &DecimalParts, target_scale: usize) -> (bool, Vec<u8>, Vec<u8>) {
    if parts.digits.is_empty() {
        return (false, Vec::new(), vec![0u8; target_scale]);
    }

    // Build full digit vector with enough leading zeros so `scale` digits sit at the tail.
    let total_needed = parts.digits.len().max(parts.scale + 1);
    let mut padded = vec![0u8; total_needed - parts.digits.len()];
    padded.extend_from_slice(&parts.digits);

    if parts.scale <= target_scale {
        let int_len = padded.len() - parts.scale;
        let int_raw = padded.get(..int_len).unwrap_or(&[]);
        let mut frac = padded.get(int_len..).unwrap_or(&[]).to_vec();
        frac.extend(std::iter::repeat_n(0u8, target_scale - parts.scale));
        let int_trim = trim_leading_zeros(int_raw);
        let all_zero = int_trim.is_empty() && frac.iter().all(|&d| d == 0);
        return (parts.negative && !all_zero, int_trim, frac);
    }

    let drop = parts.scale - target_scale;
    let keep_len = padded.len().saturating_sub(drop);
    let round_up = padded.get(keep_len).is_some_and(|&d| d >= 5);
    let mut kept = padded.get(..keep_len).unwrap_or(&[]).to_vec();
    if round_up {
        let mut carry = 1u8;
        for d in kept.iter_mut().rev() {
            let sum = *d + carry;
            *d = sum % 10;
            carry = sum / 10;
            if carry == 0 {
                break;
            }
        }
        if carry > 0 {
            kept.insert(0, carry);
        }
    }

    let int_len = kept.len().saturating_sub(target_scale);
    let int_trim = trim_leading_zeros(kept.get(..int_len).unwrap_or(&[]));
    let frac = kept.get(int_len..).unwrap_or(&[]).to_vec();
    let all_zero = int_trim.is_empty() && frac.iter().all(|&d| d == 0);
    (parts.negative && !all_zero, int_trim, frac)
}

fn trim_leading_zeros(digits: &[u8]) -> Vec<u8> {
    match digits.iter().position(|&d| d != 0) {
        Some(pos) => digits.get(pos..).unwrap_or(&[]).to_vec(),
        None => Vec::new(),
    }
}

fn format_ordinal_suffix(val: i128, upper: bool) -> &'static str {
    let abs = val.unsigned_abs();
    let rem100 = abs % 100;
    let suffix = if (11..=13).contains(&rem100) {
        "TH"
    } else {
        match abs % 10 {
            1 => "ST",
            2 => "ND",
            3 => "RD",
            _ => "TH",
        }
    };
    if upper {
        suffix
    } else {
        match suffix {
            "ST" => "st",
            "ND" => "nd",
            "RD" => "rd",
            _ => "th",
        }
    }
}

fn to_roman(mut n: u32, upper: bool) -> String {
    const TABLE: &[(u32, &str)] = &[
        (1000, "M"),
        (900, "CM"),
        (500, "D"),
        (400, "CD"),
        (100, "C"),
        (90, "XC"),
        (50, "L"),
        (40, "XL"),
        (10, "X"),
        (9, "IX"),
        (5, "V"),
        (4, "IV"),
        (1, "I"),
    ];
    let mut out = String::new();
    for &(val, sym) in TABLE {
        while n >= val {
            out.push_str(sym);
            n -= val;
        }
    }
    if upper {
        out
    } else {
        out.to_ascii_lowercase()
    }
}

/// Format a numeric `Value` according to a PostgreSQL numeric template.
pub fn format_pg_number(val: &Value, fmt: &str) -> Result<String> {
    let tmpl = parse_numeric_template(fmt)?;
    let mut parts = value_to_decimal_parts(val)?;

    if let Some(upper) = tmpl.roman {
        let (neg, int_digits, _) = round_to_scale(&parts, 0);
        let val_u32 = if neg || int_digits.is_empty() {
            None
        } else {
            let s: String = int_digits.iter().map(|d| (b'0' + *d) as char).collect();
            s.parse::<u32>().ok().filter(|&n| (1..=3999).contains(&n))
        };
        let rendered = match val_u32 {
            Some(n) => to_roman(n, upper),
            None => "#".repeat(15),
        };
        return Ok(if tmpl.fm || val_u32.is_none() {
            rendered
        } else {
            format!("{rendered:>15}")
        });
    }

    if let Some(v_shift) = tmpl.v_after {
        parts = shift_decimal_right(parts, v_shift);
    }

    if tmpl.scientific {
        return Ok(format_scientific_number(&tmpl, &parts));
    }

    format_fixed_number(&tmpl, &parts)
}

fn format_scientific_number(tmpl: &NumTemplate, parts: &DecimalParts) -> String {
    let int_toks = match tmpl.decimal_idx {
        Some(idx) => tmpl.tokens.get(..idx).unwrap_or(&[]),
        None => tmpl.tokens.as_slice(),
    };
    let frac_toks = match tmpl.decimal_idx {
        Some(idx) => tmpl.tokens.get(idx + 1..).unwrap_or(&[]),
        None => &[],
    };
    let int_slots = int_toks
        .iter()
        .filter(|t| matches!(t, NumToken::Digit { .. }))
        .count()
        .max(1);
    let frac_slots = frac_toks.iter().filter(|t| matches!(t, NumToken::Digit { .. })).count();

    if parts.digits.is_empty() {
        let zero_parts = DecimalParts {
            negative: false,
            digits: Vec::new(),
            scale: 0,
        };
        let body = format_fixed_number(tmpl, &zero_parts).unwrap_or_else(|_| "0".to_string());
        return format!("{body}E+00");
    }

    // Value = d[0..n] * 10^(-scale) = mantissa * 10^exp, where mantissa has `int_slots` integer digits.
    let total_sig = int_slots + frac_slots;
    let first_pos = parts.digits.len() as i32 - parts.scale as i32 - 1;
    let mut exp = first_pos - (int_slots as i32 - 1);

    // Round `parts.digits` to `total_sig` significant digits.
    let mut sig = parts.digits.clone();
    if sig.len() > total_sig {
        let round_up = sig.get(total_sig).is_some_and(|&d| d >= 5);
        sig.truncate(total_sig);
        if round_up {
            let mut carry = 1u8;
            for d in sig.iter_mut().rev() {
                let s = *d + carry;
                *d = s % 10;
                carry = s / 10;
                if carry == 0 {
                    break;
                }
            }
            if carry > 0 {
                sig.insert(0, carry);
                sig.truncate(total_sig);
                exp += 1;
            }
        }
    }

    let mantissa = DecimalParts {
        negative: parts.negative,
        digits: sig,
        scale: frac_slots.max(sig_scale(&parts.digits, total_sig, frac_slots)),
    };
    // Ensure mantissa has exact scale = frac_slots
    let mut mantissa = mantissa;
    if mantissa.digits.len() < total_sig {
        mantissa
            .digits
            .extend(std::iter::repeat_n(0u8, total_sig - mantissa.digits.len()));
    }
    mantissa.scale = frac_slots;

    let body = format_fixed_number(tmpl, &mantissa).unwrap_or_else(|_| "#".to_string());
    let exp_sign = if exp >= 0 { '+' } else { '-' };
    let exp_abs = exp.unsigned_abs();
    format!("{body}E{exp_sign}{exp_abs:02}")
}

fn sig_scale(_digits: &[u8], _total_sig: usize, frac_slots: usize) -> usize {
    frac_slots
}

fn format_fixed_number(tmpl: &NumTemplate, parts: &DecimalParts) -> Result<String> {
    let (int_toks, frac_toks, has_dot) = match tmpl.decimal_idx {
        Some(idx) => (
            tmpl.tokens.get(..idx).unwrap_or(&[]),
            tmpl.tokens.get(idx + 1..).unwrap_or(&[]),
            true,
        ),
        None => (tmpl.tokens.as_slice(), &[][..], false),
    };

    let int_slots = int_toks.iter().filter(|t| matches!(t, NumToken::Digit { .. })).count();
    let frac_slots = frac_toks.iter().filter(|t| matches!(t, NumToken::Digit { .. })).count();
    let (neg, int_digits, frac_digits) = round_to_scale(parts, frac_slots);

    let sign_extra_hash = match tmpl.sign {
        NumSignMode::AngleBrackets => 2,
        NumSignMode::Default if tmpl.fm => 0,
        _ => 1,
    };

    let is_zero = int_digits.is_empty() && frac_digits.iter().all(|&d| d == 0);
    if tmpl.blank_zero && is_zero {
        if tmpl.fm {
            return Ok(String::new());
        }
        return Ok(" ".repeat(tmpl.tokens.len() + sign_extra_hash));
    }

    if int_digits.len() > int_slots {
        return Ok("#".repeat(tmpl.tokens.len() + sign_extra_hash));
    }

    // Build integer slots right-aligned with leading None where no digit exists.
    let pad = int_slots - int_digits.len();
    let mut slot_vals: Vec<Option<u8>> = Vec::with_capacity(int_slots);
    for _ in 0..pad {
        slot_vals.push(None);
    }
    for &d in &int_digits {
        slot_vals.push(Some(d));
    }

    let first_zero_slot = int_toks
        .iter()
        .filter(|t| matches!(t, NumToken::Digit { .. }))
        .position(|t| matches!(t, NumToken::Digit { zero: true }));

    // Track whether any integer digit has become active (or implicit trailing 0 for integer 0).
    let rightmost_int_slot = int_slots.saturating_sub(1);
    let force_last_zero = !has_dot && int_digits.is_empty() && int_slots > 0;

    let mut leading_pad_len = 0usize;
    let mut currency_emitted = false;
    let has_currency = int_toks.iter().any(|t| matches!(t, NumToken::Currency))
        || frac_toks.iter().any(|t| matches!(t, NumToken::Currency));
    let mut int_body = String::new();
    let mut any_digit_seen = false;
    let mut slot_cursor = 0usize;

    for tok in int_toks {
        match tok {
            NumToken::Digit { .. } => {
                let d_opt = slot_vals.get(slot_cursor).copied().flatten();
                let forced = first_zero_slot.is_some_and(|fz| slot_cursor >= fz)
                    || (force_last_zero && slot_cursor == rightmost_int_slot);
                if let Some(d) = d_opt {
                    any_digit_seen = true;
                    int_body.push((b'0' + d) as char);
                } else if any_digit_seen || forced {
                    any_digit_seen = true;
                    int_body.push('0');
                } else if !tmpl.fm {
                    leading_pad_len += 1;
                }
                slot_cursor += 1;
            }
            NumToken::GroupSep => {
                if any_digit_seen {
                    int_body.push(',');
                } else if !tmpl.fm {
                    leading_pad_len += 1;
                }
            }
            NumToken::Currency => {
                currency_emitted = true;
            }
            NumToken::Literal(s) => {
                if any_digit_seen || !tmpl.fm {
                    int_body.push_str(s);
                }
            }
            NumToken::DecimalPoint => {}
        }
    }

    // Format fraction
    let mut frac_chars: Vec<(char, bool)> = Vec::new(); // (char, is_forced_zero)
    let mut frac_cursor = 0usize;
    for tok in frac_toks {
        match tok {
            NumToken::Digit { zero } => {
                let d = frac_digits.get(frac_cursor).copied().unwrap_or(0);
                frac_chars.push(((b'0' + d) as char, *zero));
                frac_cursor += 1;
            }
            NumToken::GroupSep => {
                frac_chars.push((',', true));
            }
            NumToken::Literal(s) => {
                for ch in s.chars() {
                    frac_chars.push((ch, true));
                }
            }
            NumToken::Currency | NumToken::DecimalPoint => {}
        }
    }
    if tmpl.fm {
        while matches!(frac_chars.last(), Some(&('0', false))) {
            frac_chars.pop();
        }
    }
    let frac_str: String = frac_chars.into_iter().map(|(c, _)| c).collect();

    let mut number_str = int_body;
    if has_dot {
        if !(tmpl.fm && frac_str.is_empty() && !number_str.is_empty()) {
            number_str.push('.');
            number_str.push_str(&frac_str);
        } else if tmpl.fm && frac_str.is_empty() && number_str.is_empty() {
            number_str.push('0');
        }
    }

    if let Some(upper) = tmpl.ordinal {
        let int_val = if int_digits.is_empty() {
            0i128
        } else {
            let s: String = int_digits.iter().map(|d| (b'0' + *d) as char).collect();
            let parsed: i128 = s.parse().unwrap_or(0);
            if neg {
                -parsed
            } else {
                parsed
            }
        };
        number_str.push_str(format_ordinal_suffix(int_val, upper));
    }

    let currency = if currency_emitted || has_currency { "$" } else { "" };

    let mut out = String::new();
    match tmpl.sign {
        NumSignMode::Default => {
            if neg {
                if !tmpl.fm {
                    out.push_str(&" ".repeat(leading_pad_len));
                }
                out.push('-');
                out.push_str(currency);
                out.push_str(&number_str);
            } else {
                if !tmpl.fm {
                    out.push(' ');
                    out.push_str(&" ".repeat(leading_pad_len));
                }
                out.push_str(currency);
                out.push_str(&number_str);
            }
        }
        NumSignMode::AnchorStart => {
            if !tmpl.fm {
                out.push_str(&" ".repeat(leading_pad_len));
            }
            out.push(if neg { '-' } else { '+' });
            out.push_str(currency);
            out.push_str(&number_str);
        }
        NumSignMode::AnchorEnd => {
            if !tmpl.fm {
                out.push_str(&" ".repeat(leading_pad_len));
            }
            out.push_str(currency);
            out.push_str(&number_str);
            out.push(if neg { '-' } else { '+' });
        }
        NumSignMode::MinusStart => {
            if !tmpl.fm {
                out.push_str(&" ".repeat(leading_pad_len));
            }
            if neg {
                out.push('-');
            } else if !tmpl.fm {
                out.push(' ');
            }
            out.push_str(currency);
            out.push_str(&number_str);
        }
        NumSignMode::MinusEnd => {
            if !tmpl.fm {
                out.push_str(&" ".repeat(leading_pad_len));
            }
            out.push_str(currency);
            out.push_str(&number_str);
            if neg {
                out.push('-');
            } else if !tmpl.fm {
                out.push(' ');
            }
        }
        NumSignMode::PlusStart => {
            if !tmpl.fm {
                out.push_str(&" ".repeat(leading_pad_len));
            }
            out.push(if neg { '-' } else { '+' });
            out.push_str(currency);
            out.push_str(&number_str);
        }
        NumSignMode::PlusEnd => {
            if !tmpl.fm {
                out.push_str(&" ".repeat(leading_pad_len));
            }
            out.push_str(currency);
            out.push_str(&number_str);
            out.push(if neg { '-' } else { '+' });
        }
        NumSignMode::AngleBrackets => {
            if !tmpl.fm {
                out.push_str(&" ".repeat(leading_pad_len));
            }
            if neg {
                out.push('<');
                out.push_str(currency);
                out.push_str(&number_str);
                out.push('>');
            } else {
                if !tmpl.fm {
                    out.push(' ');
                }
                out.push_str(currency);
                out.push_str(&number_str);
                if !tmpl.fm {
                    out.push(' ');
                }
            }
        }
    }

    Ok(out)
}

/// Parse text according to a PostgreSQL numeric template (`TO_NUMBER(text, fmt)`).
pub fn parse_pg_number(input: &str, fmt: &str) -> Result<String> {
    let tmpl = parse_numeric_template(fmt)?;

    let trimmed = input.trim();
    if trimmed.is_empty() {
        return Err(Error::query_execution(format!(
            "cannot parse empty input with numeric format \"{fmt}\""
        )));
    }

    let mut negative = false;
    let mut work = trimmed;

    if tmpl.sign == NumSignMode::AngleBrackets && work.starts_with('<') && work.ends_with('>') && work.len() >= 2 {
        negative = true;
        work = work.get(1..work.len() - 1).unwrap_or("").trim();
    }

    if let Some(rest) = work.strip_prefix('-') {
        negative = !negative;
        work = rest.trim_start();
    } else if let Some(rest) = work.strip_prefix('+') {
        work = rest.trim_start();
    }

    if let Some(rest) = work.strip_suffix('-') {
        negative = !negative;
        work = rest.trim_end();
    } else if let Some(rest) = work.strip_suffix('+') {
        work = rest.trim_end();
    }

    work = work.strip_prefix('$').map(str::trim_start).unwrap_or(work);

    // Strip group separators and parse decimal + optional scientific exponent.
    let mut cleaned = String::with_capacity(work.len());
    for ch in work.chars() {
        match ch {
            ',' | ' ' => {}
            '0'..='9' | '.' | 'e' | 'E' | '+' | '-' => cleaned.push(ch),
            _ => {
                return Err(Error::query_execution(format!(
                    "invalid character '{ch}' in TO_NUMBER input \"{input}\""
                )));
            }
        }
    }

    let has_explicit_dot = cleaned.contains('.') || cleaned.contains(['e', 'E']);
    let mut parts = parse_decimal_str(&cleaned)?;
    if negative && !parts.digits.is_empty() {
        parts.negative = !parts.negative;
    }

    if let Some(v_shift) = tmpl.v_after {
        if !has_explicit_dot && v_shift > 0 {
            parts.scale += v_shift;
        }
    }

    Ok(decimal_parts_to_numeric_string(&parts))
}

fn decimal_parts_to_numeric_string(parts: &DecimalParts) -> String {
    if parts.digits.is_empty() {
        return if parts.scale > 0 {
            format!("0.{}", "0".repeat(parts.scale))
        } else {
            "0".to_string()
        };
    }

    let mut out = String::new();
    if parts.negative {
        out.push('-');
    }

    if parts.scale == 0 {
        for &d in &parts.digits {
            out.push((b'0' + d) as char);
        }
        return out;
    }

    if parts.digits.len() <= parts.scale {
        out.push_str("0.");
        for _ in 0..(parts.scale - parts.digits.len()) {
            out.push('0');
        }
        for &d in &parts.digits {
            out.push((b'0' + d) as char);
        }
        return out;
    }

    let split = parts.digits.len() - parts.scale;
    for &d in parts.digits.get(..split).unwrap_or(&[]) {
        out.push((b'0' + d) as char);
    }
    out.push('.');
    for &d in parts.digits.get(split..).unwrap_or(&[]) {
        out.push((b'0' + d) as char);
    }
    out
}

// ============================================================================
// Date / Timestamp templates
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum DtKind {
    Year4,
    IsoYear4,
    IsoYear3,
    IsoYear2,
    IsoYear1,
    Year3,
    Year2,
    Year1,
    MonthFullUpper,
    MonthFullCap,
    MonthFullLower,
    MonthAbbrUpper,
    MonthAbbrCap,
    MonthAbbrLower,
    MonthNum,
    DayOfYear,
    DayOfMonth,
    DayFullUpper,
    DayFullCap,
    DayFullLower,
    DayAbbrUpper,
    DayAbbrCap,
    DayAbbrLower,
    DayOfWeek,
    IsoDayOfWeek,
    Hour24,
    Hour12,
    Minute,
    Second,
    MilliSec,
    MicroSec,
    AmPmUpper,
    AmPmLower,
    AmPmDotsUpper,
    AmPmDotsLower,
    IsoWeek,
    WeekOfYear,
    WeekOfMonth,
    Quarter,
    JulianDay,
    TimeZone,
    TzOffset,
}

#[derive(Debug, Clone)]
enum DtItem {
    Token {
        kind: DtKind,
        fm: bool,
        tm: bool,
        ordinal: Option<bool>,
    },
    Literal(String),
}

fn tokenize_datetime_template(fmt: &str) -> Result<Vec<DtItem>> {
    const TABLE: &[(&str, DtKind)] = &[
        ("MONTH", DtKind::MonthFullUpper),
        ("Month", DtKind::MonthFullCap),
        ("month", DtKind::MonthFullLower),
        ("IYYY", DtKind::IsoYear4),
        ("iyyy", DtKind::IsoYear4),
        ("IYY", DtKind::IsoYear3),
        ("iyy", DtKind::IsoYear3),
        ("IY", DtKind::IsoYear2),
        ("iy", DtKind::IsoYear2),
        ("ID", DtKind::IsoDayOfWeek),
        ("id", DtKind::IsoDayOfWeek),
        ("YYYY", DtKind::Year4),
        ("HH24", DtKind::Hour24),
        ("HH12", DtKind::Hour12),
        ("A.M.", DtKind::AmPmDotsUpper),
        ("P.M.", DtKind::AmPmDotsUpper),
        ("a.m.", DtKind::AmPmDotsLower),
        ("p.m.", DtKind::AmPmDotsLower),
        ("YYY", DtKind::Year3),
        ("DAY", DtKind::DayFullUpper),
        ("Day", DtKind::DayFullCap),
        ("day", DtKind::DayFullLower),
        ("MON", DtKind::MonthAbbrUpper),
        ("Mon", DtKind::MonthAbbrCap),
        ("mon", DtKind::MonthAbbrLower),
        ("DDD", DtKind::DayOfYear),
        ("YY", DtKind::Year2),
        ("MM", DtKind::MonthNum),
        ("DD", DtKind::DayOfMonth),
        ("DY", DtKind::DayAbbrUpper),
        ("Dy", DtKind::DayAbbrCap),
        ("dy", DtKind::DayAbbrLower),
        ("HH", DtKind::Hour12),
        ("MI", DtKind::Minute),
        ("SS", DtKind::Second),
        ("MS", DtKind::MilliSec),
        ("US", DtKind::MicroSec),
        ("AM", DtKind::AmPmUpper),
        ("PM", DtKind::AmPmUpper),
        ("am", DtKind::AmPmLower),
        ("pm", DtKind::AmPmLower),
        ("IW", DtKind::IsoWeek),
        ("iw", DtKind::IsoWeek),
        ("WW", DtKind::WeekOfYear),
        ("TZ", DtKind::TimeZone),
        ("OF", DtKind::TzOffset),
        ("Y", DtKind::Year1),
        ("I", DtKind::IsoYear1),
        ("i", DtKind::IsoYear1),
        ("D", DtKind::DayOfWeek),
        ("Q", DtKind::Quarter),
        ("W", DtKind::WeekOfMonth),
        ("J", DtKind::JulianDay),
    ];

    let bytes = fmt.as_bytes();
    let mut items = Vec::new();
    let mut i = 0usize;

    while let Some(&b) = bytes.get(i) {
        if b == b'"' {
            i += 1;
            let mut lit = String::new();
            let mut closed = false;
            while let Some(&c) = bytes.get(i) {
                i += 1;
                if c == b'"' {
                    closed = true;
                    break;
                }
                lit.push(c as char);
            }
            if !closed {
                return Err(Error::query_execution(format!(
                    "unterminated quoted literal in format \"{fmt}\""
                )));
            }
            items.push(DtItem::Literal(lit));
            continue;
        }

        let mut fm = false;
        let mut tm = false;
        let mut prefix_advance = 0usize;
        loop {
            if bytes
                .get(i + prefix_advance..i + prefix_advance + 2)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"FM"))
            {
                fm = true;
                prefix_advance += 2;
            } else if bytes
                .get(i + prefix_advance..i + prefix_advance + 2)
                .is_some_and(|s| s.eq_ignore_ascii_case(b"TM"))
            {
                tm = true;
                prefix_advance += 2;
            } else {
                break;
            }
        }

        let scan_pos = i + prefix_advance;
        let mut matched: Option<(usize, DtKind)> = None;
        for &(pat, kind) in TABLE {
            let plen = pat.len();
            if bytes.get(scan_pos..scan_pos + plen) == Some(pat.as_bytes())
                || (matches!(
                    kind,
                    DtKind::Year4
                        | DtKind::IsoYear4
                        | DtKind::Year3
                        | DtKind::Year2
                        | DtKind::Year1
                        | DtKind::Hour24
                        | DtKind::Hour12
                        | DtKind::MonthNum
                        | DtKind::DayOfYear
                        | DtKind::DayOfMonth
                        | DtKind::Minute
                        | DtKind::Second
                        | DtKind::MilliSec
                        | DtKind::MicroSec
                        | DtKind::IsoWeek
                        | DtKind::WeekOfYear
                        | DtKind::DayOfWeek
                        | DtKind::Quarter
                        | DtKind::WeekOfMonth
                        | DtKind::JulianDay
                ) && bytes
                    .get(scan_pos..scan_pos + plen)
                    .is_some_and(|s| s.eq_ignore_ascii_case(pat.as_bytes())))
            {
                matched = Some((plen, kind));
                break;
            }
        }

        if let Some((plen, kind)) = matched {
            let mut next_i = scan_pos + plen;
            let ordinal = match bytes.get(next_i..next_i + 2) {
                Some(b"TH") => {
                    next_i += 2;
                    Some(true)
                }
                Some(s) if s.eq_ignore_ascii_case(b"th") => {
                    next_i += 2;
                    Some(false)
                }
                _ => None,
            };
            items.push(DtItem::Token { kind, fm, tm, ordinal });
            i = next_i;
            continue;
        }

        if prefix_advance > 0 {
            return Err(Error::query_execution(format!(
                "dangling FM/TM modifier in datetime format \"{fmt}\""
            )));
        }

        if b.is_ascii_alphabetic() {
            return Err(Error::query_execution(format!(
                "unsupported datetime format token starting at '{}' in \"{fmt}\"",
                b as char
            )));
        }

        items.push(DtItem::Literal((b as char).to_string()));
        i += 1;
    }

    Ok(items)
}

/// Format a `NaiveDateTime` using PostgreSQL date/time template patterns
/// (`FM`, `TM`, `TH`/`th` supported; unsupported tokens rejected).
pub fn format_pg_datetime(ndt: NaiveDateTime, fmt: &str) -> Result<String> {
    let items = tokenize_datetime_template(fmt)?;
    let mut out = String::new();

    for item in items {
        match item {
            DtItem::Literal(s) => out.push_str(&s),
            DtItem::Token { kind, fm, tm, ordinal } => {
                let (rendered, num_val): (String, Option<i128>) = match kind {
                    DtKind::Year4 => {
                        let y = i128::from(ndt.year());
                        let s = if fm { format!("{y}") } else { format!("{y:04}") };
                        (s, Some(y))
                    }
                    DtKind::IsoYear4 => {
                        let y = i128::from(ndt.iso_week().year());
                        let s = if fm { format!("{y}") } else { format!("{y:04}") };
                        (s, Some(y))
                    }
                    DtKind::IsoYear3 => {
                        let y = i128::from(ndt.iso_week().year().rem_euclid(1000));
                        let s = if fm { format!("{y}") } else { format!("{y:03}") };
                        (s, Some(y))
                    }
                    DtKind::IsoYear2 => {
                        let y = i128::from(ndt.iso_week().year().rem_euclid(100));
                        let s = if fm { format!("{y}") } else { format!("{y:02}") };
                        (s, Some(y))
                    }
                    DtKind::IsoYear1 => {
                        let y = i128::from(ndt.iso_week().year().rem_euclid(10));
                        (format!("{y}"), Some(y))
                    }
                    DtKind::Year3 => {
                        let y = i128::from(ndt.year().rem_euclid(1000));
                        let s = if fm { format!("{y}") } else { format!("{y:03}") };
                        (s, Some(y))
                    }
                    DtKind::Year2 => {
                        let y = i128::from(ndt.year().rem_euclid(100));
                        let s = if fm { format!("{y}") } else { format!("{y:02}") };
                        (s, Some(y))
                    }
                    DtKind::Year1 => {
                        let y = i128::from(ndt.year().rem_euclid(10));
                        (format!("{y}"), Some(y))
                    }
                    DtKind::MonthNum => {
                        let m = i128::from(ndt.month());
                        let s = if fm { format!("{m}") } else { format!("{m:02}") };
                        (s, Some(m))
                    }
                    DtKind::DayOfMonth => {
                        let d = i128::from(ndt.day());
                        let s = if fm { format!("{d}") } else { format!("{d:02}") };
                        (s, Some(d))
                    }
                    DtKind::DayOfYear => {
                        let d = i128::from(ndt.ordinal());
                        let s = if fm { format!("{d}") } else { format!("{d:03}") };
                        (s, Some(d))
                    }
                    DtKind::DayOfWeek => {
                        let d = i128::from(ndt.weekday().number_from_sunday());
                        (format!("{d}"), Some(d))
                    }
                    DtKind::IsoDayOfWeek => {
                        let d = i128::from(ndt.weekday().number_from_monday());
                        (format!("{d}"), Some(d))
                    }
                    DtKind::Hour24 => {
                        let h = i128::from(ndt.hour());
                        let s = if fm { format!("{h}") } else { format!("{h:02}") };
                        (s, Some(h))
                    }
                    DtKind::Hour12 => {
                        let h12 = i128::from(ndt.hour12().1);
                        let s = if fm { format!("{h12}") } else { format!("{h12:02}") };
                        (s, Some(h12))
                    }
                    DtKind::Minute => {
                        let m = i128::from(ndt.minute());
                        let s = if fm { format!("{m}") } else { format!("{m:02}") };
                        (s, Some(m))
                    }
                    DtKind::Second => {
                        let s_val = i128::from(ndt.second());
                        let s = if fm { format!("{s_val}") } else { format!("{s_val:02}") };
                        (s, Some(s_val))
                    }
                    DtKind::MilliSec => {
                        let ms = i128::from(ndt.and_utc().timestamp_subsec_millis());
                        (format!("{ms:03}"), Some(ms))
                    }
                    DtKind::MicroSec => {
                        let us = i128::from(ndt.and_utc().timestamp_subsec_micros());
                        (format!("{us:06}"), Some(us))
                    }
                    DtKind::IsoWeek => {
                        let w = i128::from(ndt.iso_week().week());
                        let s = if fm { format!("{w}") } else { format!("{w:02}") };
                        (s, Some(w))
                    }
                    DtKind::WeekOfYear => {
                        let w = i128::from((ndt.ordinal() - 1) / 7 + 1);
                        let s = if fm { format!("{w}") } else { format!("{w:02}") };
                        (s, Some(w))
                    }
                    DtKind::WeekOfMonth => {
                        let w = i128::from((ndt.day() - 1) / 7 + 1);
                        (format!("{w}"), Some(w))
                    }
                    DtKind::Quarter => {
                        let q = i128::from((ndt.month() - 1) / 3 + 1);
                        (format!("{q}"), Some(q))
                    }
                    DtKind::JulianDay => {
                        // Julian day number for Gregorian date.
                        let y = i64::from(ndt.year());
                        let m = i64::from(ndt.month());
                        let d = i64::from(ndt.day());
                        let a = (14 - m) / 12;
                        let y2 = y + 4800 - a;
                        let m2 = m + 12 * a - 3;
                        let jdn = d + (153 * m2 + 2) / 5 + 365 * y2 + y2 / 4 - y2 / 100 + y2 / 400 - 32045;
                        (format!("{jdn}"), Some(i128::from(jdn)))
                    }
                    DtKind::MonthFullUpper | DtKind::MonthFullCap | DtKind::MonthFullLower => {
                        let base = ndt.format("%B").to_string();
                        let cased = match kind {
                            DtKind::MonthFullUpper => base.to_uppercase(),
                            DtKind::MonthFullLower => base.to_lowercase(),
                            _ => base,
                        };
                        let padded = if fm || tm { cased } else { format!("{cased:<9}") };
                        (padded, None)
                    }
                    DtKind::MonthAbbrUpper | DtKind::MonthAbbrCap | DtKind::MonthAbbrLower => {
                        let base = ndt.format("%b").to_string();
                        let cased = match kind {
                            DtKind::MonthAbbrUpper => base.to_uppercase(),
                            DtKind::MonthAbbrLower => base.to_lowercase(),
                            _ => base,
                        };
                        (cased, None)
                    }
                    DtKind::DayFullUpper | DtKind::DayFullCap | DtKind::DayFullLower => {
                        let base = ndt.format("%A").to_string();
                        let cased = match kind {
                            DtKind::DayFullUpper => base.to_uppercase(),
                            DtKind::DayFullLower => base.to_lowercase(),
                            _ => base,
                        };
                        let padded = if fm || tm { cased } else { format!("{cased:<9}") };
                        (padded, None)
                    }
                    DtKind::DayAbbrUpper | DtKind::DayAbbrCap | DtKind::DayAbbrLower => {
                        let base = ndt.format("%a").to_string();
                        let cased = match kind {
                            DtKind::DayAbbrUpper => base.to_uppercase(),
                            DtKind::DayAbbrLower => base.to_lowercase(),
                            _ => base,
                        };
                        (cased, None)
                    }
                    DtKind::AmPmUpper => (if ndt.hour() < 12 { "AM" } else { "PM" }.to_string(), None),
                    DtKind::AmPmLower => (if ndt.hour() < 12 { "am" } else { "pm" }.to_string(), None),
                    DtKind::AmPmDotsUpper => (if ndt.hour() < 12 { "A.M." } else { "P.M." }.to_string(), None),
                    DtKind::AmPmDotsLower => (if ndt.hour() < 12 { "a.m." } else { "p.m." }.to_string(), None),
                    DtKind::TimeZone => ("UTC".to_string(), None),
                    DtKind::TzOffset => ("+00".to_string(), None),
                };

                out.push_str(&rendered);
                if let Some(upper) = ordinal {
                    if let Some(n) = num_val {
                        out.push_str(format_ordinal_suffix(n, upper));
                    }
                }
            }
        }
    }

    Ok(out)
}

/// Validate a PostgreSQL date/time template and translate it to a `chrono`
/// parse format for `TO_DATE` / `TO_TIMESTAMP`.
pub fn pg_datetime_parse_to_chrono(fmt: &str) -> Result<String> {
    let items = tokenize_datetime_template(fmt)?;
    let mut out = String::new();
    for item in items {
        match item {
            DtItem::Literal(s) => out.push_str(&s),
            DtItem::Token { kind, .. } => {
                let code = match kind {
                    DtKind::Year4 => "%Y",
                    DtKind::IsoYear4 => "%G",
                    DtKind::Year2 => "%y",
                    DtKind::MonthNum => "%m",
                    DtKind::MonthFullUpper | DtKind::MonthFullCap | DtKind::MonthFullLower => "%B",
                    DtKind::MonthAbbrUpper | DtKind::MonthAbbrCap | DtKind::MonthAbbrLower => "%b",
                    DtKind::DayOfMonth => "%d",
                    DtKind::DayOfYear => "%j",
                    DtKind::DayFullUpper | DtKind::DayFullCap | DtKind::DayFullLower => "%A",
                    DtKind::DayAbbrUpper | DtKind::DayAbbrCap | DtKind::DayAbbrLower => "%a",
                    DtKind::DayOfWeek => "%u",
                    DtKind::Hour24 => "%H",
                    DtKind::Hour12 => "%I",
                    DtKind::Minute => "%M",
                    DtKind::Second => "%S",
                    DtKind::MilliSec => "%3f",
                    DtKind::MicroSec => "%6f",
                    DtKind::AmPmUpper | DtKind::AmPmLower => "%p",
                    DtKind::IsoWeek => "%V",
                    _ => {
                        return Err(Error::query_execution(format!(
                            "format token in \"{fmt}\" is not supported for input parsing"
                        )));
                    }
                };
                out.push_str(code);
            }
        }
    }
    Ok(out)
}
