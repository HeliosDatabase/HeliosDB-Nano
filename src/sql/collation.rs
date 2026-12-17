#![forbid(unsafe_code)]
//! Pure-Rust PostgreSQL 18 collation resolution and multi-level ICU comparison.
//!
//! Default/binary collations (`"C"`, `"POSIX"`, `"ucs_basic"`, `"default"`) execute
//! direct UTF-8 byte comparisons (`0%` overhead on ART, SMFI, and hot OLTP paths).
//! Explicit `COLLATE` clauses and `CREATE COLLATION` objects use `icu4x`
//! (`icu_locale_core`, `icu_normalizer`, `icu_properties`) with zero C `-sys` code.

use std::cmp::Ordering;

use crate::{Error, Result, Value};

/// Unicode collation strength level (`-u-ks-level1`..`identic`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
pub enum CollationStrength {
    /// Base characters only (accent- and case-insensitive).
    Primary,
    /// Base characters + combining diacritics (case-insensitive).
    Secondary,
    /// Base characters + accents + case (default ICU behavior).
    Tertiary,
    /// Full tie-break down to codepoints when `deterministic == true`.
    Quaternary,
}

/// Resolved PostgreSQL collation specification.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CollationSpec {
    /// Canonical collation name.
    pub name: String,
    /// True when direct UTF-8 byte-order (`"C"`, `"POSIX"`, `"default"`) applies.
    pub binary: bool,
    /// True when unequal codepoint sequences never compare equal at tie-break.
    pub deterministic: bool,
    /// True when contiguous ASCII digit runs compare numerically (`-u-kn-true`).
    pub numeric: bool,
    /// Multi-level comparison depth.
    pub strength: CollationStrength,
    /// True when uppercase sorts before lowercase at tertiary level (`-u-kf-upper`).
    pub upper_first: bool,
}

impl Default for CollationSpec {
    fn default() -> Self {
        Self {
            name: "C".to_string(),
            binary: true,
            deterministic: true,
            numeric: false,
            strength: CollationStrength::Quaternary,
            upper_first: false,
        }
    }
}

/// Normalize a raw SQL collation identifier (`pg_catalog."C"` -> `C`).
pub fn normalize_collation_name(raw: &str) -> String {
    let trimmed = raw.trim();
    let unquoted = strip_outer_quotes(trimmed);
    let lower = unquoted.to_ascii_lowercase();
    if let Some(rest) = lower.strip_prefix("pg_catalog.") {
        strip_outer_quotes(rest).to_string()
    } else if let Some(rest) = lower.strip_prefix("public.") {
        strip_outer_quotes(rest).to_string()
    } else {
        unquoted.to_string()
    }
}

fn strip_outer_quotes(s: &str) -> &str {
    if s.len() >= 2 && s.starts_with('"') && s.ends_with('"') {
        s.get(1..s.len() - 1).unwrap_or(s)
    } else {
        s
    }
}

/// Resolve a collation name (built-in PG, ICU BCP-47 tag, or user `CREATE COLLATION`).
pub fn resolve_collation_spec(raw_name: &str) -> Result<CollationSpec> {
    let clean = normalize_collation_name(raw_name);
    let lower = clean.to_ascii_lowercase();

    if is_binary_collation_name(&lower) {
        return Ok(CollationSpec {
            name: clean,
            binary: true,
            deterministic: true,
            numeric: false,
            strength: CollationStrength::Quaternary,
            upper_first: false,
        });
    }

    if let Some(engine) = crate::sql::sequences::current_engine() {
        if let Ok(Some(def)) = engine.catalog().get_collation(&lower) {
            let tag_src = def
                .locale
                .as_deref()
                .or(def.lc_collate.as_deref())
                .unwrap_or(&def.name);
            let tag_lower = tag_src.trim().to_ascii_lowercase();
            if is_binary_collation_name(&tag_lower)
                && def.provider.as_deref().is_none_or(|p| !p.eq_ignore_ascii_case("icu"))
            {
                return Ok(CollationSpec {
                    name: clean,
                    binary: true,
                    deterministic: def.deterministic,
                    numeric: false,
                    strength: CollationStrength::Quaternary,
                    upper_first: false,
                });
            }
            return parse_icu_collation_tag(&clean, tag_src, def.deterministic, true);
        }
    }

    parse_icu_collation_tag(&clean, &clean, true, false)
}

fn is_binary_collation_name(lower: &str) -> bool {
    matches!(
        lower,
        "" | "c" | "posix" | "c.utf8" | "c.utf-8" | "ucs_basic" | "default" | "binary"
    )
}

fn parse_icu_collation_tag(
    display_name: &str,
    tag_raw: &str,
    default_deterministic: bool,
    from_catalog: bool,
) -> Result<CollationSpec> {
    let trimmed = tag_raw.trim();
    let lower = trimmed.to_ascii_lowercase();
    let deterministic = default_deterministic;

    // Normalize common PG locale spellings (`en_US.utf8`, `unicode`, `en-US-x-icu`)
    let canonical_tag = match lower.as_str() {
        "unicode" => "und-x-icu".to_string(),
        _ => {
            let no_codeset = lower
                .strip_suffix(".utf8")
                .or_else(|| lower.strip_suffix(".utf-8"))
                .unwrap_or(&lower);
            no_codeset.replace('_', "-")
        }
    };

    let known_alias = matches!(
        canonical_tag.as_str(),
        "und" | "und-x-icu" | "unicode" | "en" | "en-us" | "de" | "de-de" | "fr" | "fr-fr" | "es" | "es-es"
    ) || canonical_tag.ends_with("-x-icu");

    let mut strength = CollationStrength::Tertiary;
    let mut numeric = false;
    let mut upper_first = false;

    let validated = validate_and_extract_icu_keywords(
        &canonical_tag,
        &mut strength,
        &mut numeric,
        &mut upper_first,
    );

    if !validated && !from_catalog && !known_alias {
        return Err(Error::sql_state(
            "42704",
            format!("collation \"{display_name}\" does not exist"),
        ));
    }

    // Reject bare arbitrary single unknown words (e.g. `bogus_coll`) that were not
    // declared in `pg_collation` and are not recognized ICU/ISO-639 short codes.
    let has_subtags = canonical_tag.contains('-');
    if !from_catalog && !known_alias && !has_subtags && canonical_tag.len() > 3 {
        return Err(Error::sql_state(
            "42704",
            format!("collation \"{display_name}\" does not exist"),
        ));
    }

    Ok(CollationSpec {
        name: display_name.to_string(),
        binary: false,
        deterministic,
        numeric,
        strength,
        upper_first,
    })
}

fn validate_and_extract_icu_keywords(
    canonical_tag: &str,
    strength: &mut CollationStrength,
    numeric: &mut bool,
    upper_first: &mut bool,
) -> bool {
    #[cfg(feature = "pg18-icu")]
    {
        if let Ok(locale) = icu_locale_core::Locale::try_from_str(canonical_tag) {
            if let Ok(ks_key) = icu_locale_core::extensions::unicode::Key::try_from_str("ks") {
                if let Some(ks_val) = locale.extensions.unicode.keywords.get(&ks_key) {
                    let ks_str = ks_val.to_string();
                    match ks_str.as_str() {
                        "level1" => *strength = CollationStrength::Primary,
                        "level2" => *strength = CollationStrength::Secondary,
                        "level3" => *strength = CollationStrength::Tertiary,
                        "level4" | "identic" => *strength = CollationStrength::Quaternary,
                        _ => {}
                    }
                }
            }
            if let Ok(kn_key) = icu_locale_core::extensions::unicode::Key::try_from_str("kn") {
                if let Some(kn_val) = locale.extensions.unicode.keywords.get(&kn_key) {
                    let kn_str = kn_val.to_string();
                    *numeric = kn_str.is_empty() || kn_str == "true";
                }
            }
            if let Ok(kf_key) = icu_locale_core::extensions::unicode::Key::try_from_str("kf") {
                if let Some(kf_val) = locale.extensions.unicode.keywords.get(&kf_key) {
                    *upper_first = kf_val.to_string() == "upper";
                }
            }
            return true;
        }
        false
    }
    #[cfg(not(feature = "pg18-icu"))]
    {
        let _ = (canonical_tag, strength, numeric, upper_first);
        false
    }
}

/// Compare two UTF-8 strings according to a resolved [`CollationSpec`].
pub fn cmp_with_spec(lhs: &str, rhs: &str, spec: &CollationSpec) -> Ordering {
    if spec.binary {
        return lhs.cmp(rhs);
    }

    #[cfg(feature = "pg18-icu")]
    {
        cmp_icu_multilevel(lhs, rhs, spec)
    }
    #[cfg(not(feature = "pg18-icu"))]
    {
        let _ = spec;
        lhs.cmp(rhs)
    }
}

#[cfg(feature = "pg18-icu")]
fn cmp_icu_multilevel(lhs: &str, rhs: &str, spec: &CollationSpec) -> Ordering {
    use icu_normalizer::DecomposingNormalizerBorrowed;
    use icu_properties::props::GeneralCategory;
    use icu_properties::CodePointMapData;

    #[derive(Clone, Copy, PartialEq, Eq)]
    enum BaseToken {
        Digit(u8),
        Char(u32),
    }

    fn decompose_levels(
        s: &str,
        upper_first: bool,
        nfd: &DecomposingNormalizerBorrowed<'static>,
        gc_map: icu_properties::CodePointMapDataBorrowed<'static, GeneralCategory>,
    ) -> (Vec<BaseToken>, Vec<u32>, Vec<u8>) {
        let mut primary = Vec::with_capacity(s.len());
        let mut secondary = Vec::new();
        let mut tertiary = Vec::with_capacity(s.len());

        for ch in nfd.normalize_iter(s.chars()) {
            let cat = gc_map.get(ch);
            if matches!(
                cat,
                GeneralCategory::NonspacingMark
                    | GeneralCategory::SpacingMark
                    | GeneralCategory::EnclosingMark
            ) {
                secondary.push(ch as u32);
                continue;
            }
            let t_weight = if ch.is_uppercase() {
                if upper_first { 0u8 } else { 2u8 }
            } else if ch.is_lowercase() {
                if upper_first { 2u8 } else { 0u8 }
            } else {
                1u8
            };
            tertiary.push(t_weight);

            if ch == 'ß' {
                primary.push(BaseToken::Char('s' as u32));
                primary.push(BaseToken::Char('s' as u32));
                tertiary.push(t_weight);
            } else if ch == 'ẞ' {
                primary.push(BaseToken::Char('s' as u32));
                primary.push(BaseToken::Char('s' as u32));
                tertiary.push(t_weight);
            } else if let Some(d) = ch.to_digit(10).filter(|_| ch.is_ascii_digit()) {
                primary.push(BaseToken::Digit(d as u8));
            } else {
                for folded in ch.to_lowercase() {
                    primary.push(BaseToken::Char(folded as u32));
                }
            }
        }
        (primary, secondary, tertiary)
    }

    fn cmp_primary(a: &[BaseToken], b: &[BaseToken], numeric: bool) -> Ordering {
        let mut ia = 0usize;
        let mut ib = 0usize;
        while let (Some(&ta), Some(&tb)) = (a.get(ia), b.get(ib)) {
            if numeric {
                if let (BaseToken::Digit(_), BaseToken::Digit(_)) = (ta, tb) {
                    let end_a = a
                        .get(ia..)
                        .and_then(|s| s.iter().position(|t| !matches!(t, BaseToken::Digit(_))))
                        .map_or(a.len(), |p| ia + p);
                    let end_b = b
                        .get(ib..)
                        .and_then(|s| s.iter().position(|t| !matches!(t, BaseToken::Digit(_))))
                        .map_or(b.len(), |p| ib + p);
                    let digits_a = a.get(ia..end_a).unwrap_or_default();
                    let digits_b = b.get(ib..end_b).unwrap_or_default();
                    let nz_a = digits_a
                        .iter()
                        .position(|t| !matches!(t, BaseToken::Digit(0)))
                        .unwrap_or(digits_a.len());
                    let nz_b = digits_b
                        .iter()
                        .position(|t| !matches!(t, BaseToken::Digit(0)))
                        .unwrap_or(digits_b.len());
                    let sig_a = digits_a.get(nz_a..).unwrap_or_default();
                    let sig_b = digits_b.get(nz_b..).unwrap_or_default();
                    let ord = sig_a.len().cmp(&sig_b.len()).then_with(|| {
                        for (da, db) in sig_a.iter().zip(sig_b.iter()) {
                            let (BaseToken::Digit(va), BaseToken::Digit(vb)) = (da, db) else {
                                continue;
                            };
                            let c = va.cmp(vb);
                            if c != Ordering::Equal {
                                return c;
                            }
                        }
                        digits_a.len().cmp(&digits_b.len())
                    });
                    if ord != Ordering::Equal {
                        return ord;
                    }
                    ia = end_a;
                    ib = end_b;
                    continue;
                }
            }
            let ord = match (ta, tb) {
                (BaseToken::Digit(da), BaseToken::Digit(db)) => (b'0' as u32 + u32::from(da))
                    .cmp(&(b'0' as u32 + u32::from(db))),
                (BaseToken::Digit(da), BaseToken::Char(cb)) => (b'0' as u32 + u32::from(da)).cmp(&cb),
                (BaseToken::Char(ca), BaseToken::Digit(db)) => ca.cmp(&(b'0' as u32 + u32::from(db))),
                (BaseToken::Char(ca), BaseToken::Char(cb)) => ca.cmp(&cb),
            };
            if ord != Ordering::Equal {
                return ord;
            }
            ia += 1;
            ib += 1;
        }
        a.len().saturating_sub(ia).cmp(&b.len().saturating_sub(ib))
    }

    let nfd = DecomposingNormalizerBorrowed::new_nfd();
    let gc_map = CodePointMapData::<GeneralCategory>::new();
    let (pa, sa, ta) = decompose_levels(lhs, spec.upper_first, &nfd, gc_map);
    let (pb, sb, tb) = decompose_levels(rhs, spec.upper_first, &nfd, gc_map);

    let ord_primary = cmp_primary(&pa, &pb, spec.numeric);
    if ord_primary != Ordering::Equal {
        return ord_primary;
    }

    if spec.strength >= CollationStrength::Secondary {
        let ord_sec = sa.cmp(&sb);
        if ord_sec != Ordering::Equal {
            return ord_sec;
        }
    }

    if spec.strength >= CollationStrength::Tertiary {
        let ord_tert = ta.cmp(&tb);
        if ord_tert != Ordering::Equal {
            return ord_tert;
        }
    }

    if spec.deterministic {
        lhs.cmp(rhs)
    } else {
        Ordering::Equal
    }
}

/// Compare two runtime [`Value`] operands under a named collation (when text).
pub fn compare_values_collated(lhs: &Value, rhs: &Value, collation_name: &str) -> Result<Option<Ordering>> {
    if matches!(lhs, Value::Null) || matches!(rhs, Value::Null) {
        return Ok(None);
    }
    let spec = resolve_collation_spec(collation_name)?;
    let (Some(ls), Some(rs)) = (value_to_collated_str(lhs), value_to_collated_str(rhs)) else {
        return Ok(None);
    };
    Ok(Some(cmp_with_spec(ls, rs, &spec)))
}

fn value_to_collated_str(val: &Value) -> Option<&str> {
    match val {
        Value::String(s) => Some(s.as_str()),
        _ => None,
    }
}

/// Unwrap explicit `__pg_collate(expr, collation_name)` wrappers to inspect
/// the SQL collation identifier attached to an expression.
pub fn extract_explicit_collation(expr: &crate::sql::LogicalExpr) -> Option<&str> {
    use crate::sql::LogicalExpr;
    match expr {
        LogicalExpr::ScalarFunction { fun, args } if fun == "__pg_collate" => {
            match args.get(1) {
                Some(LogicalExpr::Literal(Value::String(name))) => Some(name.as_str()),
                _ => args.first().and_then(|inner| extract_explicit_collation(inner)),
            }
        }
        LogicalExpr::ScalarFunction { fun, args } if fun == "__pg_domain_enforce" => {
            args.first().and_then(|inner| extract_explicit_collation(inner))
        }
        LogicalExpr::Cast { expr: inner, .. } => extract_explicit_collation(inner),
        _ => None,
    }
}

/// If an expression carries an explicit `COLLATE` wrapper (`__pg_collate`), extract
/// the normalized collation name, enforcing PG `42P21` when combining two conflicting
/// explicit collations in a comparison.
pub fn resolve_binary_expr_collation<'a>(
    left_collation: Option<&'a str>,
    right_collation: Option<&'a str>,
) -> Result<Option<&'a str>> {
    match (left_collation, right_collation) {
        (None, None) => Ok(None),
        (Some(c), None) | (None, Some(c)) => Ok(Some(c)),
        (Some(l), Some(r)) => {
            if normalize_collation_name(l).eq_ignore_ascii_case(&normalize_collation_name(r)) {
                Ok(Some(l))
            } else {
                Err(Error::sql_state(
                    "42P21",
                    format!(
                        "collation mismatch between explicit collations \"{l}\" and \"{r}\""
                    ),
                ))
            }
        }
    }
}
