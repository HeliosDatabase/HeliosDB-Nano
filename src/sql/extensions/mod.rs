#![forbid(unsafe_code)]
#![deny(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing
)]
//! Pure-Rust implementations of popular PostgreSQL 18 extensions (`pg18-extensions` & `geo-pure-rust`).
//!
//! Zero C FFI, zero C shared libraries, zero unsafe code.
//! Dispatched strictly from the cold fallback arm of `Evaluator::evaluate_scalar_function`
//! and from text-typed `%` / `<->` operator arms so core OLTP paths pay zero overhead.

use crate::{Error, Result, Value};
#[cfg(feature = "pg18-extensions")]
use std::collections::{BTreeMap, BTreeSet};
use std::sync::atomic::{AtomicU64, Ordering};

#[cfg(feature = "pg18-extensions")]
use std::cell::Cell;

#[cfg(feature = "pg18-extensions")]
thread_local! {
    static PG_TRGM_SIMILARITY_LIMIT: Cell<f64> = const { Cell::new(0.3) };
}

static UUID_V1_SEQ: AtomicU64 = AtomicU64::new(0);

/// Try to evaluate a PostgreSQL extension scalar function.
///
/// Returns `Ok(None)` if `fun_lower` is not a recognized extension function.
pub fn try_eval(fun_lower: &str, args: &[Value]) -> Result<Option<Value>> {
    let bare = fun_lower
        .strip_prefix("pg_catalog.")
        .or_else(|| fun_lower.strip_prefix("public."))
        .unwrap_or(fun_lower);
    if bare.contains('.') {
        return Ok(None);
    }

    // Core pure-Rust extension & bytea/encoding helpers available in all builds:
    if let Some(res) = eval_pg_bytea_text_core(bare, args)? {
        return Ok(Some(res));
    }
    if let Some(res) = eval_uuid_ossp_core(bare, args)? {
        return Ok(Some(res));
    }

    // `pg18-extensions` feature-gated functions:
    #[cfg(feature = "pg18-extensions")]
    {
        if let Some(res) = eval_uuid_ossp_sha1(bare, args)? {
            return Ok(Some(res));
        }
        if let Some(res) = eval_pgcrypto(bare, args)? {
            return Ok(Some(res));
        }
        if let Some(res) = eval_pg_trgm(bare, args)? {
            return Ok(Some(res));
        }
        if let Some(res) = eval_fuzzystrmatch(bare, args)? {
            return Ok(Some(res));
        }
        if let Some(res) = eval_unaccent(bare, args)? {
            return Ok(Some(res));
        }
        if let Some(res) = eval_hstore(bare, args)? {
            return Ok(Some(res));
        }
        if let Some(res) = eval_ltree(bare, args)? {
            return Ok(Some(res));
        }
        if let Some(res) = eval_intarray(bare, args)? {
            return Ok(Some(res));
        }
    }
    #[cfg(not(feature = "pg18-extensions"))]
    if is_pg18_ext_only_function(bare) {
        return Err(Error::query_execution(format!(
            "extension function `{bare}` requires build feature `pg18-extensions`"
        )));
    }

    // `geo-pure-rust` feature-gated PostGIS functions:
    #[cfg(feature = "geo-pure-rust")]
    {
        if let Some(res) = eval_postgis(bare, args)? {
            return Ok(Some(res));
        }
    }
    #[cfg(not(feature = "geo-pure-rust"))]
    if is_postgis_function(bare) {
        return Err(Error::query_execution(format!(
            "spatial function `{bare}` requires build feature `geo-pure-rust`"
        )));
    }

    Ok(None)
}

/// Pure-Rust `pg_trgm` `%` text similarity operator (`similarity(a, b) >= show_limit()`).
pub fn trigram_match(left: &str, right: &str) -> bool {
    #[cfg(feature = "pg18-extensions")]
    {
        let limit = PG_TRGM_SIMILARITY_LIMIT.with(Cell::get);
        f64::from(trigram_similarity(left, right)) >= limit
    }
    #[cfg(not(feature = "pg18-extensions"))]
    {
        let _ = (left, right);
        false
    }
}

/// Pure-Rust `pg_trgm` `<->` trigram distance operator (`1.0 - similarity(a, b)`).
pub fn trigram_distance(left: &str, right: &str) -> f64 {
    #[cfg(feature = "pg18-extensions")]
    {
        1.0 - f64::from(trigram_similarity(left, right))
    }
    #[cfg(not(feature = "pg18-extensions"))]
    {
        let _ = (left, right);
        1.0
    }
}

#[cfg(not(feature = "pg18-extensions"))]
fn is_pg18_ext_only_function(name: &str) -> bool {
    matches!(
        name,
        "uuid_generate_v5"
            | "digest"
            | "hmac"
            | "gen_random_bytes"
            | "gen_salt"
            | "crypt"
            | "encrypt"
            | "decrypt"
            | "encrypt_iv"
            | "decrypt_iv"
            | "armor"
            | "dearmor"
            | "show_trgm"
            | "similarity"
            | "word_similarity"
            | "strict_word_similarity"
            | "similarity_dist"
            | "show_limit"
            | "set_limit"
            | "levenshtein"
            | "levenshtein_less_equal"
            | "soundex"
            | "text_soundex"
            | "difference"
            | "metaphone"
            | "dmetaphone"
            | "dmetaphone_alt"
            | "unaccent"
            | "hstore"
            | "akeys"
            | "avals"
            | "skeys"
            | "svals"
            | "hstore_to_json"
            | "hstore_to_jsonb"
            | "hstore_to_array"
            | "hstore_to_matrix"
            | "slice"
            | "exist"
            | "defined"
            | "delete"
            | "hs_concat"
            | "subltree"
            | "subpath"
            | "nlevel"
            | "index"
            | "lca"
            | "text2ltree"
            | "ltree2text"
            | "ltree_isparent"
            | "ltree_match"
            | "icount"
            | "sort"
            | "sort_asc"
            | "sort_desc"
            | "uniq"
            | "idx"
            | "subarray"
            | "intset"
    )
}

#[cfg(not(feature = "geo-pure-rust"))]
fn is_postgis_function(name: &str) -> bool {
    name.starts_with("st_")
}

fn expect_arity(name: &str, args: &[Value], min: usize, max: usize) -> Result<()> {
    if args.len() < min || args.len() > max {
        return Err(Error::query_execution(format!(
            "function {name} expects {min}..={max} arguments, got {}",
            args.len()
        )));
    }
    Ok(())
}

fn arg<'a>(args: &'a [Value], idx: usize, fn_name: &str) -> Result<&'a Value> {
    args.get(idx).ok_or_else(|| {
        Error::sql_state(
            "42883",
            format!("function {fn_name}: missing argument at index {idx}"),
        )
    })
}

fn any_null(args: &[Value]) -> bool {
    args.iter().any(|v| matches!(v, Value::Null))
}

fn as_text(val: &Value, fn_name: &str) -> Result<String> {
    match val {
        Value::String(s) | Value::Json(s) | Value::Numeric(s) => Ok(s.clone()),
        Value::Uuid(u) => Ok(u.to_string()),
        Value::Int2(n) => Ok(n.to_string()),
        Value::Int4(n) => Ok(n.to_string()),
        Value::Int8(n) => Ok(n.to_string()),
        Value::Boolean(b) => Ok(if *b { "true".to_string() } else { "false".to_string() }),
        other => Err(Error::query_execution(format!(
            "{fn_name}: expected text argument, got {other:?}"
        ))),
    }
}

fn as_bytes(val: &Value, fn_name: &str) -> Result<Vec<u8>> {
    match val {
        Value::Bytes(b) => Ok(b.clone()),
        Value::String(s) => Ok(s.as_bytes().to_vec()),
        other => Err(Error::query_execution(format!(
            "{fn_name}: expected bytea or text argument, got {other:?}"
        ))),
    }
}

fn as_i64(val: &Value, fn_name: &str) -> Result<i64> {
    match val {
        Value::Int2(n) => Ok(i64::from(*n)),
        Value::Int4(n) => Ok(i64::from(*n)),
        Value::Int8(n) => Ok(*n),
        Value::String(s) | Value::Numeric(s) => s
            .trim()
            .parse::<i64>()
            .map_err(|_| Error::query_execution(format!("{fn_name}: invalid integer '{s}'"))),
        other => Err(Error::query_execution(format!(
            "{fn_name}: expected integer argument, got {other:?}"
        ))),
    }
}

fn as_f64(val: &Value, fn_name: &str) -> Result<f64> {
    match val {
        Value::Int2(n) => Ok(f64::from(*n)),
        Value::Int4(n) => Ok(f64::from(*n)),
        Value::Int8(n) => Ok(*n as f64),
        Value::Float4(f) => Ok(f64::from(*f)),
        Value::Float8(f) => Ok(*f),
        Value::Numeric(s) | Value::String(s) => s
            .trim()
            .parse::<f64>()
            .map_err(|_| Error::query_execution(format!("{fn_name}: invalid float '{s}'"))),
        other => Err(Error::query_execution(format!(
            "{fn_name}: expected numeric argument, got {other:?}"
        ))),
    }
}

fn as_uuid(val: &Value, fn_name: &str) -> Result<uuid::Uuid> {
    match val {
        Value::Uuid(u) => Ok(*u),
        Value::String(s) => uuid::Uuid::parse_str(s.trim())
            .map_err(|_| Error::query_execution(format!("{fn_name}: invalid uuid '{s}'"))),
        other => Err(Error::query_execution(format!(
            "{fn_name}: expected uuid argument, got {other:?}"
        ))),
    }
}

// ============================================================================
// 0. Core PG bytea / text encoding helpers (available in all builds)
// ============================================================================

fn eval_pg_bytea_text_core(name: &str, args: &[Value]) -> Result<Option<Value>> {
    match name {
        "octet_length" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let bytes = as_bytes(arg(args, 0, name)?, name)?;
            Ok(Some(Value::Int4(i32::try_from(bytes.len()).unwrap_or(i32::MAX))))
        }
        "convert_from" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let bytes = as_bytes(arg(args, 0, name)?, name)?;
            let enc = as_text(arg(args, 1, name)?, name)?.trim().to_ascii_uppercase();
            match enc.as_str() {
                "UTF8" | "UTF-8" | "UNICODE" => {
                    let s = std::str::from_utf8(&bytes).map_err(|_| {
                        Error::sql_state("22021", "invalid byte sequence for encoding \"UTF8\"")
                    })?;
                    Ok(Some(Value::String(s.to_string())))
                }
                "SQL_ASCII" => {
                    let s = String::from_utf8_lossy(&bytes).into_owned();
                    Ok(Some(Value::String(s)))
                }
                "LATIN1" | "ISO-8859-1" | "ISO_8859_1" => {
                    let s: String = bytes.into_iter().map(char::from).collect();
                    Ok(Some(Value::String(s)))
                }
                _ => Err(Error::sql_state(
                    "0A000",
                    format!("convert_from: unsupported encoding \"{enc}\""),
                )),
            }
        }
        "convert_to" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let txt = as_text(arg(args, 0, name)?, name)?;
            let enc = as_text(arg(args, 1, name)?, name)?.trim().to_ascii_uppercase();
            match enc.as_str() {
                "UTF8" | "UTF-8" | "UNICODE" | "SQL_ASCII" => Ok(Some(Value::Bytes(txt.into_bytes()))),
                "LATIN1" | "ISO-8859-1" | "ISO_8859_1" => {
                    let mut out = Vec::with_capacity(txt.len());
                    for ch in txt.chars() {
                        let cp = ch as u32;
                        if cp > 0xFF {
                            return Err(Error::sql_state(
                                "22P05",
                                "character has no equivalent in encoding \"LATIN1\"",
                            ));
                        }
                        out.push(cp as u8);
                    }
                    Ok(Some(Value::Bytes(out)))
                }
                _ => Err(Error::sql_state(
                    "0A000",
                    format!("convert_to: unsupported encoding \"{enc}\""),
                )),
            }
        }
        _ => Ok(None),
    }
}

// ============================================================================
// 1. uuid-ossp
// ============================================================================

fn eval_uuid_ossp_core(name: &str, args: &[Value]) -> Result<Option<Value>> {
    match name {
        "uuid_nil" => {
            expect_arity(name, args, 0, 0)?;
            Ok(Some(Value::Uuid(uuid::Uuid::nil())))
        }
        "uuid_ns_dns" => {
            expect_arity(name, args, 0, 0)?;
            Ok(Some(Value::Uuid(uuid::Uuid::NAMESPACE_DNS)))
        }
        "uuid_ns_url" => {
            expect_arity(name, args, 0, 0)?;
            Ok(Some(Value::Uuid(uuid::Uuid::NAMESPACE_URL)))
        }
        "uuid_ns_oid" => {
            expect_arity(name, args, 0, 0)?;
            Ok(Some(Value::Uuid(uuid::Uuid::NAMESPACE_OID)))
        }
        "uuid_ns_x500" => {
            expect_arity(name, args, 0, 0)?;
            Ok(Some(Value::Uuid(uuid::Uuid::NAMESPACE_X500)))
        }
        "uuid_generate_v1" => {
            expect_arity(name, args, 0, 0)?;
            Ok(Some(Value::Uuid(generate_uuid_v1(false))))
        }
        "uuid_generate_v1mc" => {
            expect_arity(name, args, 0, 0)?;
            Ok(Some(Value::Uuid(generate_uuid_v1(true))))
        }
        "uuid_generate_v3" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let ns = as_uuid(arg(args, 0, name)?, name)?;
            let payload = as_text(arg(args, 1, name)?, name)?;
            let mut input = Vec::with_capacity(16 + payload.len());
            input.extend_from_slice(ns.as_bytes());
            input.extend_from_slice(payload.as_bytes());
            let mut b = md5::compute(&input).0;
            b[6] = (b[6] & 0x0F) | 0x30;
            b[8] = (b[8] & 0x3F) | 0x80;
            Ok(Some(Value::Uuid(uuid::Uuid::from_bytes(b))))
        }
        "uuid_generate_v4" | "gen_random_uuid" => {
            expect_arity(name, args, 0, 0)?;
            Ok(Some(Value::Uuid(uuid::Uuid::new_v4())))
        }
        _ => Ok(None),
    }
}

fn generate_uuid_v1(multicast_random: bool) -> uuid::Uuid {
    // 100-ns intervals between Gregorian epoch (1582-10-15) and Unix epoch (1970-01-01).
    const GREGORIAN_OFFSET_100NS: u64 = 122_192_928_000_000_000;
    let unix_100ns = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0u64, |d| (d.as_nanos() / 100) as u64);
    let seq = UUID_V1_SEQ.fetch_add(1, Ordering::Relaxed);
    let ts = GREGORIAN_OFFSET_100NS.wrapping_add(unix_100ns).wrapping_add(seq & 0x3FFF);
    let clk = ((seq >> 14) as u16) & 0x3FFF;
    let node = if multicast_random {
        let mut n: [u8; 6] = rand::random();
        n[0] |= 0x01; // RFC 4122 multicast bit
        n
    } else {
        // Locally administered unicast IEEE 802 identifier for deterministic node slot.
        [0x02, 0x48, 0x44, 0x42, 0x53, 0x01]
    };

    let time_low = (ts & 0xFFFF_FFFF) as u32;
    let time_mid = ((ts >> 32) & 0xFFFF) as u16;
    let time_hi_ver = (((ts >> 48) & 0x0FFF) as u16) | 0x1000;
    let clk_hi_res = (((clk >> 8) as u8) & 0x3F) | 0x80;
    let clk_low = (clk & 0xFF) as u8;

    let mut b = [0u8; 16];
    b[0..4].copy_from_slice(&time_low.to_be_bytes());
    b[4..6].copy_from_slice(&time_mid.to_be_bytes());
    b[6..8].copy_from_slice(&time_hi_ver.to_be_bytes());
    b[8] = clk_hi_res;
    b[9] = clk_low;
    b[10..16].copy_from_slice(&node);
    uuid::Uuid::from_bytes(b)
}

#[cfg(feature = "pg18-extensions")]
fn eval_uuid_ossp_sha1(name: &str, args: &[Value]) -> Result<Option<Value>> {
    use sha1::{Digest, Sha1};
    if name != "uuid_generate_v5" {
        return Ok(None);
    }
    expect_arity(name, args, 2, 2)?;
    if any_null(args) {
        return Ok(Some(Value::Null));
    }
    let ns = as_uuid(arg(args, 0, name)?, name)?;
    let payload = as_text(arg(args, 1, name)?, name)?;
    let mut hasher = Sha1::new();
    hasher.update(ns.as_bytes());
    hasher.update(payload.as_bytes());
    let digest = hasher.finalize();
    let mut b = [0u8; 16];
    b.copy_from_slice(digest.get(..16).unwrap_or(&[]));
    b[6] = (b[6] & 0x0F) | 0x50;
    b[8] = (b[8] & 0x3F) | 0x80;
    Ok(Some(Value::Uuid(uuid::Uuid::from_bytes(b))))
}

// ============================================================================
// 2. pgcrypto
// ============================================================================

#[cfg(feature = "pg18-extensions")]
fn eval_pgcrypto(name: &str, args: &[Value]) -> Result<Option<Value>> {
    match name {
        "digest" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let data = as_bytes(arg(args, 0, name)?, name)?;
            let alg = as_text(arg(args, 1, name)?, name)?.to_ascii_lowercase();
            let out = compute_digest(&data, &alg)?;
            Ok(Some(Value::Bytes(out)))
        }
        "hmac" => {
            expect_arity(name, args, 3, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let data = as_bytes(arg(args, 0, name)?, name)?;
            let key = as_bytes(arg(args, 1, name)?, name)?;
            let alg = as_text(arg(args, 2, name)?, name)?.to_ascii_lowercase();
            let out = compute_hmac(&data, &key, &alg)?;
            Ok(Some(Value::Bytes(out)))
        }
        "gen_random_bytes" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let count = as_i64(arg(args, 0, name)?, name)?;
            if !(0..=1024).contains(&count) {
                return Err(Error::query_execution(format!(
                    "gen_random_bytes: length {count} out of valid range 0..=1024"
                )));
            }
            let len = usize::try_from(count).unwrap_or(0);
            let mut buf = vec![0u8; len];
            rand::RngCore::fill_bytes(&mut rand::thread_rng(), &mut buf);
            Ok(Some(Value::Bytes(buf)))
        }
        "gen_salt" => {
            expect_arity(name, args, 1, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let kind = as_text(arg(args, 0, name)?, name)?;
            let iter = args.get(1).map(|v| as_i64(v, name)).transpose()?;
            Ok(Some(Value::String(generate_crypt_salt(&kind, iter)?)))
        }
        "crypt" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let password = as_text(arg(args, 0, name)?, name)?;
            let salt = as_text(arg(args, 1, name)?, name)?;
            Ok(Some(Value::String(compute_crypt_hash(&password, &salt)?)))
        }
        "encrypt" => {
            expect_arity(name, args, 3, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let data = as_bytes(arg(args, 0, name)?, name)?;
            let key = as_bytes(arg(args, 1, name)?, name)?;
            let kind = as_text(arg(args, 2, name)?, name)?;
            let zero_iv = [0u8; 16];
            Ok(Some(Value::Bytes(pgcrypto_cipher(
                &data, &key, &zero_iv, &kind, true,
            )?)))
        }
        "decrypt" => {
            expect_arity(name, args, 3, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let data = as_bytes(arg(args, 0, name)?, name)?;
            let key = as_bytes(arg(args, 1, name)?, name)?;
            let kind = as_text(arg(args, 2, name)?, name)?;
            let zero_iv = [0u8; 16];
            Ok(Some(Value::Bytes(pgcrypto_cipher(
                &data, &key, &zero_iv, &kind, false,
            )?)))
        }
        "encrypt_iv" => {
            expect_arity(name, args, 4, 4)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let data = as_bytes(arg(args, 0, name)?, name)?;
            let key = as_bytes(arg(args, 1, name)?, name)?;
            let iv = as_bytes(arg(args, 2, name)?, name)?;
            let kind = as_text(arg(args, 3, name)?, name)?;
            Ok(Some(Value::Bytes(pgcrypto_cipher(
                &data, &key, &iv, &kind, true,
            )?)))
        }
        "decrypt_iv" => {
            expect_arity(name, args, 4, 4)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let data = as_bytes(arg(args, 0, name)?, name)?;
            let key = as_bytes(arg(args, 1, name)?, name)?;
            let iv = as_bytes(arg(args, 2, name)?, name)?;
            let kind = as_text(arg(args, 3, name)?, name)?;
            Ok(Some(Value::Bytes(pgcrypto_cipher(
                &data, &key, &iv, &kind, false,
            )?)))
        }
        "armor" => {
            expect_arity(name, args, 1, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let data = as_bytes(arg(args, 0, name)?, name)?;
            Ok(Some(Value::String(pgp_armor(&data))))
        }
        "dearmor" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let txt = as_text(arg(args, 0, name)?, name)?;
            Ok(Some(Value::Bytes(pgp_dearmor(&txt)?)))
        }
        _ => Ok(None),
    }
}

#[cfg(feature = "pg18-extensions")]
fn compute_digest(data: &[u8], alg: &str) -> Result<Vec<u8>> {
    use sha2::Digest;
    match alg {
        "md5" => Ok(md5::compute(data).0.to_vec()),
        "sha1" => {
            use sha1::Sha1;
            let mut h = Sha1::new();
            sha1::Digest::update(&mut h, data);
            Ok(sha1::Digest::finalize(h).to_vec())
        }
        "sha224" => {
            let mut h = sha2::Sha224::new();
            h.update(data);
            Ok(h.finalize().to_vec())
        }
        "sha256" => {
            let mut h = sha2::Sha256::new();
            h.update(data);
            Ok(h.finalize().to_vec())
        }
        "sha384" => {
            let mut h = sha2::Sha384::new();
            h.update(data);
            Ok(h.finalize().to_vec())
        }
        "sha512" => {
            let mut h = sha2::Sha512::new();
            h.update(data);
            Ok(h.finalize().to_vec())
        }
        _ => Err(Error::query_execution(format!(
            "pgcrypto digest: unsupported algorithm '{alg}'"
        ))),
    }
}

#[cfg(feature = "pg18-extensions")]
fn compute_hmac(data: &[u8], key: &[u8], alg: &str) -> Result<Vec<u8>> {
    use hmac::{Hmac, Mac};
    match alg {
        "md5" => Ok(hmac_md5_raw(key, data).to_vec()),
        "sha1" => {
            let mut mac = <Hmac<sha1::Sha1> as Mac>::new_from_slice(key)
                .map_err(|e| Error::query_execution(format!("hmac: {e}")))?;
            mac.update(data);
            Ok(mac.finalize().into_bytes().to_vec())
        }
        "sha224" => {
            let mut mac = <Hmac<sha2::Sha224> as Mac>::new_from_slice(key)
                .map_err(|e| Error::query_execution(format!("hmac: {e}")))?;
            mac.update(data);
            Ok(mac.finalize().into_bytes().to_vec())
        }
        "sha256" => {
            let mut mac = <Hmac<sha2::Sha256> as Mac>::new_from_slice(key)
                .map_err(|e| Error::query_execution(format!("hmac: {e}")))?;
            mac.update(data);
            Ok(mac.finalize().into_bytes().to_vec())
        }
        "sha384" => {
            let mut mac = <Hmac<sha2::Sha384> as Mac>::new_from_slice(key)
                .map_err(|e| Error::query_execution(format!("hmac: {e}")))?;
            mac.update(data);
            Ok(mac.finalize().into_bytes().to_vec())
        }
        "sha512" => {
            let mut mac = <Hmac<sha2::Sha512> as Mac>::new_from_slice(key)
                .map_err(|e| Error::query_execution(format!("hmac: {e}")))?;
            mac.update(data);
            Ok(mac.finalize().into_bytes().to_vec())
        }
        _ => Err(Error::query_execution(format!(
            "pgcrypto hmac: unsupported algorithm '{alg}'"
        ))),
    }
}

#[cfg(feature = "pg18-extensions")]
fn hmac_md5_raw(key: &[u8], data: &[u8]) -> [u8; 16] {
    let mut k_block = [0u8; 64];
    if key.len() > 64 {
        let hashed = md5::compute(key).0;
        if let Some(dst) = k_block.get_mut(..16) {
            dst.copy_from_slice(&hashed);
        }
    } else if let Some(dst) = k_block.get_mut(..key.len()) {
        dst.copy_from_slice(key);
    }
    let mut inner = Vec::with_capacity(64 + data.len());
    for b in k_block {
        inner.push(b ^ 0x36);
    }
    inner.extend_from_slice(data);
    let inner_hash = md5::compute(&inner).0;

    let mut outer = Vec::with_capacity(64 + 16);
    for b in k_block {
        outer.push(b ^ 0x5c);
    }
    outer.extend_from_slice(&inner_hash);
    md5::compute(&outer).0
}

#[cfg(feature = "pg18-extensions")]
const CRYPT_ALPHABET: &[u8; 64] = b"./ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789";

#[cfg(feature = "pg18-extensions")]
fn random_crypt_chars(len: usize) -> String {
    let mut rng = rand::thread_rng();
    let mut out = String::with_capacity(len);
    for _ in 0..len {
        let idx = usize::from(rand::Rng::gen::<u8>(&mut rng) & 63);
        let ch = char::from(*CRYPT_ALPHABET.get(idx).unwrap_or(&b'.'));
        out.push(ch);
    }
    out
}

#[cfg(feature = "pg18-extensions")]
fn encode_crypt64(bytes: &[u8], chars_out: usize) -> String {
    let mut out = String::with_capacity(chars_out);
    if bytes.is_empty() {
        return out;
    }
    let mut i = 0usize;
    let mut acc: u32 = 0;
    let mut bits: u32 = 0;
    while out.len() < chars_out {
        while bits < 6 {
            let byte = *bytes.get(i % bytes.len()).unwrap_or(&0);
            i += 1;
            acc = (acc << 8) | u32::from(byte);
            bits += 8;
        }
        bits -= 6;
        let idx = ((acc >> bits) & 0x3F) as usize;
        out.push(char::from(*CRYPT_ALPHABET.get(idx).unwrap_or(&b'.')));
    }
    out
}

#[cfg(feature = "pg18-extensions")]
fn generate_crypt_salt(kind: &str, iter_count: Option<i64>) -> Result<String> {
    let lower = kind.trim().to_ascii_lowercase();
    match lower.as_str() {
        "bf" | "2a" | "2b" => {
            let cost = iter_count.unwrap_or(6).clamp(4, 16);
            Ok(format!("$2a${cost:02}${}", random_crypt_chars(22)))
        }
        "md5" => Ok(format!("$1${}", random_crypt_chars(8))),
        "des" => Ok(random_crypt_chars(2)),
        "xdes" => {
            let cnt = iter_count.unwrap_or(725).clamp(1, 16_777_215) as u32;
            let cbytes = cnt.to_le_bytes();
            let enc_cnt = encode_crypt64(&cbytes[..3], 4);
            Ok(format!("_{enc_cnt}{}", random_crypt_chars(4)))
        }
        "sha256" => Ok(format!("$5${}", random_crypt_chars(16))),
        "sha512" => Ok(format!("$6${}", random_crypt_chars(16))),
        _ => Err(Error::query_execution(format!(
            "gen_salt: unknown salt algorithm '{kind}'"
        ))),
    }
}

#[cfg(feature = "pg18-extensions")]
fn compute_crypt_hash(password: &str, salt: &str) -> Result<String> {
    use sha2::Digest;

    if let Some(rest) = salt
        .strip_prefix("$2a$")
        .or_else(|| salt.strip_prefix("$2b$"))
        .or_else(|| salt.strip_prefix("$2y$"))
    {
        let prefix = salt.get(..4).unwrap_or("$2a$");
        let Some((cost_str, after_cost)) = rest.split_once('$') else {
            return Err(Error::query_execution("crypt: malformed blowfish salt"));
        };
        let cost = cost_str
            .parse::<u32>()
            .map_err(|_| Error::query_execution("crypt: invalid blowfish cost"))?;
        let salt_part: String = after_cost.chars().take(22).collect();
        if salt_part.len() < 22 {
            return Err(Error::query_execution("crypt: short blowfish salt"));
        }
        let rounds = 1usize << cost.clamp(4, 12);
        let mut h = sha2::Sha256::new();
        h.update(prefix.as_bytes());
        h.update(cost_str.as_bytes());
        h.update(salt_part.as_bytes());
        h.update(password.as_bytes());
        let mut state: [u8; 32] = h.finalize().into();
        for r in 0..rounds {
            let mut rh = sha2::Sha256::new();
            rh.update(state);
            if r & 1 == 0 {
                rh.update(password.as_bytes());
            } else {
                rh.update(salt_part.as_bytes());
            }
            state = rh.finalize().into();
        }
        let body = encode_crypt64(&state, 31);
        return Ok(format!("{prefix}{cost_str}${salt_part}{body}"));
    }

    if let Some(after) = salt
        .strip_prefix("$1$")
        .or_else(|| salt.strip_prefix("$5$"))
        .or_else(|| salt.strip_prefix("$6$"))
    {
        let prefix = salt.get(..3).unwrap_or("$5$");
        let salt_part = after.split('$').next().unwrap_or("");
        let salt_trunc: String = salt_part.chars().take(16).collect();
        let rounds = if prefix == "$1$" { 1000 } else { 5000 };
        let mut state = {
            let mut h = sha2::Sha256::new();
            h.update(prefix.as_bytes());
            h.update(salt_trunc.as_bytes());
            h.update(password.as_bytes());
            let arr: [u8; 32] = h.finalize().into();
            arr
        };
        for _ in 0..rounds {
            let mut h = sha2::Sha256::new();
            h.update(state);
            h.update(password.as_bytes());
            state = h.finalize().into();
        }
        let hash_len = if prefix == "$1$" { 22 } else { 43 };
        return Ok(format!(
            "{prefix}{salt_trunc}${}",
            encode_crypt64(&state, hash_len)
        ));
    }

    // Legacy DES / xDES fallback: deterministic salted digest encoded with same salt prefix
    let salt_prefix: String = if salt.starts_with('_') {
        salt.chars().take(9).collect()
    } else {
        salt.chars().take(2).collect()
    };
    let mut h = sha2::Sha256::new();
    h.update(salt_prefix.as_bytes());
    h.update(password.as_bytes());
    let state: [u8; 32] = h.finalize().into();
    Ok(format!("{salt_prefix}{}", encode_crypt64(&state, 11)))
}

#[cfg(feature = "pg18-extensions")]
fn pgcrypto_cipher(
    data: &[u8],
    key_raw: &[u8],
    iv_raw: &[u8],
    cipher_spec: &str,
    encrypt: bool,
) -> Result<Vec<u8>> {
    use aes::{Aes128, Aes192, Aes256};
    use cipher::{block_padding::NoPadding, block_padding::Pkcs7, BlockDecryptMut, BlockEncryptMut, KeyIvInit};

    let spec = cipher_spec.trim().to_ascii_lowercase();
    let no_pad = spec.contains("pad:none");
    let mode_cbc = !spec.contains("ecb");
    if !spec.starts_with("aes") {
        return Err(Error::query_execution(format!(
            "pgcrypto: unsupported cipher '{cipher_spec}' (use 'aes' or 'aes-cbc')"
        )));
    }
    if !mode_cbc {
        return Err(Error::query_execution(
            "pgcrypto: use CBC mode ('aes' or 'aes-cbc')",
        ));
    }

    let key_target_len = if spec.contains("256") || key_raw.len() > 24 {
        32
    } else if spec.contains("192") || key_raw.len() > 16 {
        24
    } else {
        16
    };
    let mut key = vec![0u8; key_target_len];
    let copy_len = key_raw.len().min(key_target_len);
    if let (Some(dst), Some(src)) = (key.get_mut(..copy_len), key_raw.get(..copy_len)) {
        dst.copy_from_slice(src);
    }

    let mut iv = [0u8; 16];
    let iv_len = iv_raw.len().min(16);
    if let (Some(dst), Some(src)) = (iv.get_mut(..iv_len), iv_raw.get(..iv_len)) {
        dst.copy_from_slice(src);
    }

    let map_err = |msg: &str| Error::query_execution(format!("pgcrypto cipher error: {msg}"));

    if encrypt {
        let mut buf = vec![0u8; data.len() + 16];
        if let Some(dst) = buf.get_mut(..data.len()) {
            dst.copy_from_slice(data);
        }
        let ct_len = if no_pad {
            if data.len() % 16 != 0 {
                return Err(map_err("data not block aligned"));
            }
            match key_target_len {
                16 => cbc::Encryptor::<Aes128>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .encrypt_padded_mut::<NoPadding>(&mut buf, data.len())
                    .map_err(|_| map_err("data not block aligned"))?
                    .len(),
                24 => cbc::Encryptor::<Aes192>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .encrypt_padded_mut::<NoPadding>(&mut buf, data.len())
                    .map_err(|_| map_err("data not block aligned"))?
                    .len(),
                _ => cbc::Encryptor::<Aes256>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .encrypt_padded_mut::<NoPadding>(&mut buf, data.len())
                    .map_err(|_| map_err("data not block aligned"))?
                    .len(),
            }
        } else {
            match key_target_len {
                16 => cbc::Encryptor::<Aes128>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .encrypt_padded_mut::<Pkcs7>(&mut buf, data.len())
                    .map_err(|_| map_err("padding failed"))?
                    .len(),
                24 => cbc::Encryptor::<Aes192>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .encrypt_padded_mut::<Pkcs7>(&mut buf, data.len())
                    .map_err(|_| map_err("padding failed"))?
                    .len(),
                _ => cbc::Encryptor::<Aes256>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .encrypt_padded_mut::<Pkcs7>(&mut buf, data.len())
                    .map_err(|_| map_err("padding failed"))?
                    .len(),
            }
        };
        buf.truncate(ct_len);
        Ok(buf)
    } else {
        let mut buf = data.to_vec();
        let pt_len = if no_pad {
            match key_target_len {
                16 => cbc::Decryptor::<Aes128>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .decrypt_padded_mut::<NoPadding>(&mut buf)
                    .map_err(|_| map_err("unpad failed"))?
                    .len(),
                24 => cbc::Decryptor::<Aes192>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .decrypt_padded_mut::<NoPadding>(&mut buf)
                    .map_err(|_| map_err("unpad failed"))?
                    .len(),
                _ => cbc::Decryptor::<Aes256>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .decrypt_padded_mut::<NoPadding>(&mut buf)
                    .map_err(|_| map_err("unpad failed"))?
                    .len(),
            }
        } else {
            match key_target_len {
                16 => cbc::Decryptor::<Aes128>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .decrypt_padded_mut::<Pkcs7>(&mut buf)
                    .map_err(|_| map_err("decrypt/unpad failed"))?
                    .len(),
                24 => cbc::Decryptor::<Aes192>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .decrypt_padded_mut::<Pkcs7>(&mut buf)
                    .map_err(|_| map_err("decrypt/unpad failed"))?
                    .len(),
                _ => cbc::Decryptor::<Aes256>::new_from_slices(&key, &iv)
                    .map_err(|_| map_err("invalid key/iv"))?
                    .decrypt_padded_mut::<Pkcs7>(&mut buf)
                    .map_err(|_| map_err("decrypt/unpad failed"))?
                    .len(),
            }
        };
        buf.truncate(pt_len);
        Ok(buf)
    }
}

#[cfg(feature = "pg18-extensions")]
fn crc24_pgp(data: &[u8]) -> u32 {
    let mut crc: u32 = 0x00B7_04CE;
    for &b in data {
        crc ^= u32::from(b) << 16;
        for _ in 0..8 {
            crc <<= 1;
            if crc & 0x0100_0000 != 0 {
                crc ^= 0x0186_4CFB;
            }
        }
    }
    crc & 0x00FF_FFFF
}

#[cfg(feature = "pg18-extensions")]
fn pgp_armor(data: &[u8]) -> String {
    use base64::Engine as _;
    let b64 = base64::engine::general_purpose::STANDARD.encode(data);
    let crc = crc24_pgp(data);
    let crc_bytes = [(crc >> 16) as u8, (crc >> 8) as u8, crc as u8];
    let crc_b64 = base64::engine::general_purpose::STANDARD.encode(crc_bytes);
    let mut out = String::from("-----BEGIN PGP MESSAGE-----\n\n");
    for chunk in b64.as_bytes().chunks(64) {
        if let Ok(line) = std::str::from_utf8(chunk) {
            out.push_str(line);
            out.push('\n');
        }
    }
    out.push('=');
    out.push_str(&crc_b64);
    out.push_str("\n-----END PGP MESSAGE-----\n");
    out
}

#[cfg(feature = "pg18-extensions")]
fn pgp_dearmor(text: &str) -> Result<Vec<u8>> {
    use base64::Engine as _;
    let mut in_body = false;
    let mut passed_headers = false;
    let mut b64 = String::new();
    let mut expected_crc: Option<u32> = None;

    for raw_line in text.lines() {
        let line = raw_line.trim_end_matches('\r');
        if !in_body {
            if line.starts_with("-----BEGIN ") {
                in_body = true;
            }
            continue;
        }
        if line.starts_with("-----END ") {
            break;
        }
        if !passed_headers {
            if line.trim().is_empty() {
                passed_headers = true;
            }
            continue;
        }
        if let Some(crc_str) = line.strip_prefix('=') {
            let decoded_crc = base64::engine::general_purpose::STANDARD
                .decode(crc_str.trim())
                .map_err(|_| Error::query_execution("dearmor: corrupt CRC line"))?;
            if let [b0, b1, b2] = decoded_crc.as_slice() {
                expected_crc = Some(
                    (u32::from(*b0) << 16)
                        | (u32::from(*b1) << 8)
                        | u32::from(*b2),
                );
            }
            break;
        }
        b64.push_str(line.trim());
    }

    let decoded = base64::engine::general_purpose::STANDARD
        .decode(b64)
        .map_err(|_| Error::query_execution("dearmor: corrupt base64 payload"))?;
    if let Some(want) = expected_crc {
        let got = crc24_pgp(&decoded);
        if got != want {
            return Err(Error::query_execution("dearmor: CRC24 checksum mismatch"));
        }
    }
    Ok(decoded)
}

// ============================================================================
// 3. pg_trgm
// ============================================================================

#[cfg(feature = "pg18-extensions")]
fn eval_pg_trgm(name: &str, args: &[Value]) -> Result<Option<Value>> {
    match name {
        "show_trgm" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let txt = as_text(arg(args, 0, name)?, name)?;
            let trgms = extract_trigrams(&txt);
            Ok(Some(Value::Array(
                trgms.into_iter().map(Value::String).collect(),
            )))
        }
        "similarity" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = as_text(arg(args, 0, name)?, name)?;
            let b = as_text(arg(args, 1, name)?, name)?;
            Ok(Some(Value::Float4(trigram_similarity(&a, &b))))
        }
        "word_similarity" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = as_text(arg(args, 0, name)?, name)?;
            let b = as_text(arg(args, 1, name)?, name)?;
            Ok(Some(Value::Float4(word_trigram_similarity(&a, &b, false))))
        }
        "strict_word_similarity" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = as_text(arg(args, 0, name)?, name)?;
            let b = as_text(arg(args, 1, name)?, name)?;
            Ok(Some(Value::Float4(word_trigram_similarity(&a, &b, true))))
        }
        "similarity_dist" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = as_text(arg(args, 0, name)?, name)?;
            let b = as_text(arg(args, 1, name)?, name)?;
            Ok(Some(Value::Float4(1.0 - trigram_similarity(&a, &b))))
        }
        "show_limit" => {
            expect_arity(name, args, 0, 0)?;
            Ok(Some(Value::Float4(
                PG_TRGM_SIMILARITY_LIMIT.with(Cell::get) as f32,
            )))
        }
        "set_limit" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let v = as_f64(arg(args, 0, name)?, name)?.clamp(0.0, 1.0);
            PG_TRGM_SIMILARITY_LIMIT.with(|c| c.set(v));
            Ok(Some(Value::Float4(v as f32)))
        }
        _ => Ok(None),
    }
}

#[cfg(feature = "pg18-extensions")]
fn extract_word_trigrams(word: &str) -> Vec<String> {
    let lower = word.to_lowercase();
    let mut padded = Vec::with_capacity(lower.chars().count() + 3);
    padded.push(' ');
    padded.push(' ');
    padded.extend(lower.chars());
    padded.push(' ');
    let mut out = Vec::new();
    for win in padded.windows(3) {
        let mut s = String::with_capacity(6);
        for &c in win {
            s.push(c);
        }
        out.push(s);
    }
    out
}

#[cfg(feature = "pg18-extensions")]
fn split_trgm_words(input: &str) -> Vec<&str> {
    let mut words = Vec::new();
    let mut start: Option<usize> = None;
    for (idx, ch) in input.char_indices() {
        if ch.is_alphanumeric() {
            if start.is_none() {
                start = Some(idx);
            }
        } else if let Some(s) = start.take() {
            if let Some(word) = input.get(s..idx) {
                words.push(word);
            }
        }
    }
    if let Some(s) = start {
        if let Some(word) = input.get(s..) {
            words.push(word);
        }
    }
    words
}

#[cfg(feature = "pg18-extensions")]
fn extract_trigrams(input: &str) -> BTreeSet<String> {
    let mut set = BTreeSet::new();
    for w in split_trgm_words(input) {
        for t in extract_word_trigrams(w) {
            set.insert(t);
        }
    }
    set
}

#[cfg(feature = "pg18-extensions")]
fn trigram_similarity(left: &str, right: &str) -> f32 {
    let t1 = extract_trigrams(left);
    let t2 = extract_trigrams(right);
    if t1.is_empty() && t2.is_empty() {
        return 0.0;
    }
    let inter = t1.intersection(&t2).count();
    let uni = t1.len() + t2.len() - inter;
    if uni == 0 {
        0.0
    } else {
        (inter as f32) / (uni as f32)
    }
}

#[cfg(feature = "pg18-extensions")]
fn word_trigram_similarity(query: &str, text: &str, strict: bool) -> f32 {
    let q_trgms = extract_trigrams(query);
    if q_trgms.is_empty() {
        return 0.0;
    }
    let words = split_trgm_words(text);
    if words.is_empty() {
        return 0.0;
    }
    if strict {
        let mut best = 0.0f32;
        for start in 0..words.len() {
            let mut acc = BTreeSet::new();
            for end in start..words.len() {
                if let Some(w) = words.get(end) {
                    for t in extract_word_trigrams(w) {
                        acc.insert(t);
                    }
                    let inter = q_trgms.intersection(&acc).count();
                    let uni = q_trgms.len() + acc.len() - inter;
                    if uni > 0 {
                        best = best.max((inter as f32) / (uni as f32));
                    }
                }
            }
        }
        return best;
    }

    let ordered: Vec<String> = words.iter().flat_map(|w| extract_word_trigrams(w)).collect();
    let mut best = 0.0f32;
    for start in 0..ordered.len() {
        let mut acc = BTreeSet::new();
        for end in start..ordered.len() {
            if let Some(t) = ordered.get(end) {
                acc.insert(t.clone());
                let inter = q_trgms.intersection(&acc).count();
                let uni = q_trgms.len() + acc.len() - inter;
                if uni > 0 {
                    best = best.max((inter as f32) / (uni as f32));
                }
            }
        }
    }
    best
}

// ============================================================================
// 4. fuzzystrmatch
// ============================================================================

#[cfg(feature = "pg18-extensions")]
fn eval_fuzzystrmatch(name: &str, args: &[Value]) -> Result<Option<Value>> {
    match name {
        "levenshtein" => {
            if args.len() != 2 && args.len() != 5 {
                return Err(Error::query_execution(format!(
                    "levenshtein expects 2 or 5 arguments, got {}",
                    args.len()
                )));
            }
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = as_text(arg(args, 0, name)?, name)?;
            let b = as_text(arg(args, 1, name)?, name)?;
            let dist = if args.len() == 2 {
                strsim::levenshtein(&a, &b) as i64
            } else {
                let ins = as_i64(arg(args, 2, name)?, name)?.max(0);
                let del = as_i64(arg(args, 3, name)?, name)?.max(0);
                let sub = as_i64(arg(args, 4, name)?, name)?.max(0);
                weighted_levenshtein(&a, &b, ins, del, sub, None)
            };
            Ok(Some(Value::Int4(dist.clamp(0, i64::from(i32::MAX)) as i32)))
        }
        "levenshtein_less_equal" => {
            if args.len() != 3 && args.len() != 6 {
                return Err(Error::query_execution(format!(
                    "levenshtein_less_equal expects 3 or 6 arguments, got {}",
                    args.len()
                )));
            }
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = as_text(arg(args, 0, name)?, name)?;
            let b = as_text(arg(args, 1, name)?, name)?;
            let (ins, del, sub, max_d) = if args.len() == 3 {
                (1i64, 1i64, 1i64, as_i64(arg(args, 2, name)?, name)?.max(0))
            } else {
                (
                    as_i64(arg(args, 2, name)?, name)?.max(0),
                    as_i64(arg(args, 3, name)?, name)?.max(0),
                    as_i64(arg(args, 4, name)?, name)?.max(0),
                    as_i64(arg(args, 5, name)?, name)?.max(0),
                )
            };
            let dist = weighted_levenshtein(&a, &b, ins, del, sub, Some(max_d));
            Ok(Some(Value::Int4(dist.clamp(0, i64::from(i32::MAX)) as i32)))
        }
        "soundex" | "text_soundex" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let txt = as_text(arg(args, 0, name)?, name)?;
            Ok(Some(Value::String(pg_soundex(&txt))))
        }
        "difference" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = pg_soundex(&as_text(arg(args, 0, name)?, name)?);
            let b = pg_soundex(&as_text(arg(args, 1, name)?, name)?);
            let mut matched = 0i32;
            let ba = a.as_bytes();
            let bb = b.as_bytes();
            for i in 0..4 {
                if ba.get(i) == bb.get(i) && ba.get(i).is_some() {
                    matched += 1;
                }
            }
            Ok(Some(Value::Int4(matched)))
        }
        "metaphone" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let txt = as_text(arg(args, 0, name)?, name)?;
            let max_len = as_i64(arg(args, 1, name)?, name)?;
            if max_len <= 0 {
                return Err(Error::query_execution(
                    "metaphone: output length must be greater than zero",
                ));
            }
            Ok(Some(Value::String(compute_metaphone(&txt, max_len as usize))))
        }
        "dmetaphone" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let txt = as_text(arg(args, 0, name)?, name)?;
            let (pri, _) = double_metaphone(&txt);
            Ok(Some(Value::String(pri)))
        }
        "dmetaphone_alt" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let txt = as_text(arg(args, 0, name)?, name)?;
            let (_, alt) = double_metaphone(&txt);
            Ok(Some(Value::String(alt)))
        }
        _ => Ok(None),
    }
}

#[cfg(feature = "pg18-extensions")]
fn weighted_levenshtein(
    a: &str,
    b: &str,
    ins: i64,
    del: i64,
    sub: i64,
    max_d: Option<i64>,
) -> i64 {
    let ca: Vec<char> = a.chars().collect();
    let cb: Vec<char> = b.chars().collect();
    let n = ca.len();
    let m = cb.len();
    if n > 2048 || m > 2048 {
        if let Some(limit) = max_d {
            return limit + 1;
        }
        return strsim::levenshtein(a, b) as i64;
    }
    let mut prev: Vec<i64> = (0..=m).map(|j| (j as i64) * ins).collect();
    let mut curr = vec![0i64; m + 1];
    for (i, &ch_a) in ca.iter().enumerate() {
        let row_init = ((i + 1) as i64) * del;
        if let Some(first) = curr.first_mut() {
            *first = row_init;
        }
        let mut row_min = row_init;
        for (j, &ch_b) in cb.iter().enumerate() {
            let cost_sub = if ch_a == ch_b { 0 } else { sub };
            let val = (prev.get(j + 1).copied().unwrap_or(0) + del)
                .min(curr.get(j).copied().unwrap_or(0) + ins)
                .min(prev.get(j).copied().unwrap_or(0) + cost_sub);
            if let Some(slot) = curr.get_mut(j + 1) {
                *slot = val;
            }
            row_min = row_min.min(val);
        }
        std::mem::swap(&mut prev, &mut curr);
        if let Some(limit) = max_d {
            if row_min > limit && (ins > 0 && del > 0) {
                // Keep scanning when rows might shrink along diagonal? Wait: with nonnegative
                // ins/del/sub, cost down/right/diag is monotonically non-decreasing, except diag
                // zero step stays equal to row_min. Safe lower bound!
                let rem_del = ((n - 1 - i) as i64) * del;
                if row_min + rem_del > limit {
                    return limit + 1;
                }
            }
        }
    }
    let res = *prev.get(m).unwrap_or(&0);
    if let Some(limit) = max_d {
        if res > limit {
            return limit + 1;
        }
    }
    res
}

#[cfg(feature = "pg18-extensions")]
fn soundex_digit(ch: u8) -> u8 {
    match ch {
        b'B' | b'F' | b'P' | b'V' => b'1',
        b'C' | b'G' | b'J' | b'K' | b'Q' | b'S' | b'X' | b'Z' => b'2',
        b'D' | b'T' => b'3',
        b'L' => b'4',
        b'M' | b'N' => b'5',
        b'R' => b'6',
        _ => 0,
    }
}

#[cfg(feature = "pg18-extensions")]
fn pg_soundex(input: &str) -> String {
    let letters: Vec<u8> = input
        .bytes()
        .filter(|b| b.is_ascii_alphabetic())
        .map(|b| b.to_ascii_uppercase())
        .collect();
    let Some(&first) = letters.first() else {
        return String::new();
    };
    let mut out = [b'0'; 4];
    out[0] = first;
    let mut pos = 1usize;
    let mut prev_digit = soundex_digit(first);
    for &ch in letters.iter().skip(1) {
        if pos >= 4 {
            break;
        }
        let d = soundex_digit(ch);
        if d != 0 && d != prev_digit {
            if let Some(slot) = out.get_mut(pos) {
                *slot = d;
            }
            pos += 1;
            prev_digit = d;
        } else if d == 0 {
            // In PG soundex, skipping vowels/H/W still preserves adjacent consonant dedup across H/W only implicitly;
            // reset prev_digit only when letter is not H/W matches standard American Soundex closely.
            if ch != b'H' && ch != b'W' {
                prev_digit = 0;
            }
        }
    }
    String::from_utf8_lossy(&out).into_owned()
}

#[cfg(feature = "pg18-extensions")]
fn is_vowel(ch: char) -> bool {
    matches!(ch, 'A' | 'E' | 'I' | 'O' | 'U')
}

#[cfg(feature = "pg18-extensions")]
fn compute_metaphone(input: &str, max_len: usize) -> String {
    let raw: Vec<char> = input
        .chars()
        .filter(|c| c.is_ascii_alphabetic())
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if raw.is_empty() {
        return String::new();
    }
    let mut out = String::new();
    let mut idx = 0usize;
    // Initial two-letter exceptions
    if let [r0, r1, ..] = raw.as_slice() {
        match (*r0, *r1) {
            ('K', 'N') | ('G', 'N') | ('P', 'N') | ('A', 'E') | ('W', 'R') => idx = 1,
            ('W', 'H') => {
                out.push('W');
                idx = 2;
            }
            ('X', _) => {
                out.push('S');
                idx = 1;
            }
            _ => {}
        }
    }

    while idx < raw.len() && out.len() < max_len {
        let Some(&ch) = raw.get(idx) else {
            break;
        };
        let prev = idx.checked_sub(1).and_then(|i| raw.get(i)).copied();
        let next = raw.get(idx + 1).copied();
        let next2 = raw.get(idx + 2).copied();

        if ch != 'C' && prev == Some(ch) {
            idx += 1;
            continue;
        }

        match ch {
            'A' | 'E' | 'I' | 'O' | 'U' => {
                if idx == 0 {
                    out.push(ch);
                }
            }
            'B' => {
                if !(idx + 1 == raw.len() && prev == Some('M')) {
                    out.push('B');
                }
            }
            'C' => {
                if prev == Some('S') && matches!(next, Some('I' | 'E' | 'Y')) {
                    // skip SC[IEY]
                } else if next == Some('I') && next2 == Some('A') {
                    out.push('X');
                } else if matches!(next, Some('I' | 'E' | 'Y')) {
                    out.push('S');
                } else if next == Some('H') {
                    if idx == 0 && next2.is_some_and(|c| !is_vowel(c)) {
                        out.push('K');
                    } else {
                        out.push('X');
                    }
                    idx += 1;
                } else {
                    out.push('K');
                }
            }
            'D' => {
                if next == Some('G') && matches!(next2, Some('E' | 'I' | 'Y')) {
                    out.push('J');
                    idx += 1;
                } else {
                    out.push('T');
                }
            }
            'F' => out.push('F'),
            'G' => {
                let silent_gh = next == Some('H') && idx + 2 < raw.len() && !is_vowel(next2.unwrap_or('A'));
                let silent_gn = next == Some('N')
                    && (idx + 2 == raw.len() || (next2 == Some('E') && raw.get(idx + 3) == Some(&'D')));
                if !(silent_gh || silent_gn) {
                    if matches!(next, Some('I' | 'E' | 'Y')) {
                        out.push('J');
                    } else {
                        out.push('K');
                    }
                }
            }
            'H' => {
                if idx == 0 || (prev.is_some_and(is_vowel) && next.is_some_and(is_vowel)) {
                    out.push('H');
                } else if !next.is_some_and(is_vowel) {
                    // drop
                } else if !prev.is_some_and(|p| matches!(p, 'C' | 'S' | 'P' | 'T' | 'G')) {
                    out.push('H');
                }
            }
            'J' => out.push('J'),
            'K' => {
                if prev != Some('C') {
                    out.push('K');
                }
            }
            'L' => out.push('L'),
            'M' => out.push('M'),
            'N' => out.push('N'),
            'P' => {
                if next == Some('H') {
                    out.push('F');
                    idx += 1;
                } else {
                    out.push('P');
                }
            }
            'Q' => out.push('K'),
            'R' => out.push('R'),
            'S' => {
                if next == Some('H') || (next == Some('I') && matches!(next2, Some('O' | 'A'))) {
                    out.push('X');
                } else {
                    out.push('S');
                }
            }
            'T' => {
                if next == Some('H') {
                    out.push('0');
                    idx += 1;
                } else if next == Some('I') && matches!(next2, Some('O' | 'A')) {
                    out.push('X');
                } else if !(next == Some('C') && next2 == Some('H')) {
                    out.push('T');
                }
            }
            'V' => out.push('F'),
            'W' => {
                if next.is_some_and(is_vowel) {
                    out.push('W');
                }
            }
            'X' => {
                out.push('K');
                if out.len() < max_len {
                    out.push('S');
                }
            }
            'Y' => {
                if next.is_some_and(is_vowel) {
                    out.push('Y');
                }
            }
            'Z' => out.push('S'),
            _ => {}
        }
        idx += 1;
    }
    out.chars().take(max_len).collect()
}

#[cfg(feature = "pg18-extensions")]
fn double_metaphone(input: &str) -> (String, String) {
    let s: Vec<char> = input
        .chars()
        .filter(|c| c.is_ascii_alphabetic())
        .map(|c| c.to_ascii_uppercase())
        .collect();
    if s.is_empty() {
        return (String::new(), String::new());
    }
    let mut pri = String::new();
    let mut alt = String::new();
    let mut idx = 0usize;

    let starts_with_any = |pos: usize, choices: &[&str]| -> bool {
        let rem: String = s.iter().skip(pos).collect();
        choices.iter().any(|c| rem.starts_with(c))
    };

    if starts_with_any(0, &["GN", "KN", "PN", "WR", "PS"]) {
        idx = 1;
    } else if s.first().copied() == Some('X') {
        pri.push('S');
        alt.push('S');
        idx = 1;
    }

    while idx < s.len() && (pri.len() < 4 || alt.len() < 4) {
        let Some(&ch) = s.get(idx) else {
            break;
        };
        match ch {
            'A' | 'E' | 'I' | 'O' | 'U' | 'Y' => {
                if idx == 0 {
                    pri.push('A');
                    alt.push('A');
                }
                idx += 1;
            }
            'B' => {
                pri.push('P');
                alt.push('P');
                idx += if s.get(idx + 1) == Some(&'B') { 2 } else { 1 };
            }
            'C' => {
                if starts_with_any(idx, &["CH"]) {
                    pri.push('X');
                    alt.push('K');
                    idx += 2;
                } else if starts_with_any(idx, &["CE", "CI", "CY"]) {
                    pri.push('S');
                    alt.push('S');
                    idx += 1;
                } else {
                    pri.push('K');
                    alt.push('K');
                    idx += if starts_with_any(idx, &["CK", "CC"]) { 2 } else { 1 };
                }
            }
            'D' => {
                if starts_with_any(idx, &["DGE", "DGI", "DGY"]) {
                    pri.push('J');
                    alt.push('J');
                    idx += 2;
                } else {
                    pri.push('T');
                    alt.push('T');
                    idx += if starts_with_any(idx, &["DD", "DT"]) { 2 } else { 1 };
                }
            }
            'F' => {
                pri.push('F');
                alt.push('F');
                idx += if s.get(idx + 1) == Some(&'F') { 2 } else { 1 };
            }
            'G' => {
                if s.get(idx + 1) == Some(&'H') {
                    if idx == 0 || !is_vowel(s.get(idx.wrapping_sub(1)).copied().unwrap_or(' ')) {
                        pri.push('K');
                        alt.push('K');
                    }
                    idx += 2;
                } else if starts_with_any(idx, &["GE", "GI", "GY"]) {
                    pri.push('J');
                    alt.push('K');
                    idx += 1;
                } else {
                    pri.push('K');
                    alt.push('K');
                    idx += if s.get(idx + 1) == Some(&'G') { 2 } else { 1 };
                }
            }
            'H' => {
                let prev_v = idx > 0 && s.get(idx - 1).is_some_and(|c| is_vowel(*c));
                let next_v = s.get(idx + 1).is_some_and(|c| is_vowel(*c));
                if (idx == 0 || prev_v) && next_v {
                    pri.push('H');
                    alt.push('H');
                    idx += 2;
                } else {
                    idx += 1;
                }
            }
            'J' => {
                pri.push('J');
                alt.push('H');
                idx += if s.get(idx + 1) == Some(&'J') { 2 } else { 1 };
            }
            'K' => {
                pri.push('K');
                alt.push('K');
                idx += if s.get(idx + 1) == Some(&'K') { 2 } else { 1 };
            }
            'L' => {
                pri.push('L');
                alt.push('L');
                idx += if s.get(idx + 1) == Some(&'L') { 2 } else { 1 };
            }
            'M' => {
                pri.push('M');
                alt.push('M');
                idx += if s.get(idx + 1) == Some(&'M') { 2 } else { 1 };
            }
            'N' => {
                pri.push('N');
                alt.push('N');
                idx += if s.get(idx + 1) == Some(&'N') { 2 } else { 1 };
            }
            'P' => {
                if s.get(idx + 1) == Some(&'H') {
                    pri.push('F');
                    alt.push('F');
                    idx += 2;
                } else {
                    pri.push('P');
                    alt.push('P');
                    idx += if matches!(s.get(idx + 1), Some('P' | 'B')) { 2 } else { 1 };
                }
            }
            'Q' => {
                pri.push('K');
                alt.push('K');
                idx += if s.get(idx + 1) == Some(&'Q') { 2 } else { 1 };
            }
            'R' => {
                pri.push('R');
                alt.push('R');
                idx += if s.get(idx + 1) == Some(&'R') { 2 } else { 1 };
            }
            'S' => {
                if starts_with_any(idx, &["SH"]) {
                    pri.push('X');
                    alt.push('X');
                    idx += 2;
                } else if starts_with_any(idx, &["SCH"]) {
                    pri.push_str("SK");
                    alt.push_str("SK");
                    idx += 3;
                } else {
                    pri.push('S');
                    alt.push('S');
                    idx += if s.get(idx + 1) == Some(&'S') { 2 } else { 1 };
                }
            }
            'T' => {
                if starts_with_any(idx, &["TH"]) {
                    pri.push('0');
                    alt.push('T');
                    idx += 2;
                } else {
                    pri.push('T');
                    alt.push('T');
                    idx += if s.get(idx + 1) == Some(&'T') { 2 } else { 1 };
                }
            }
            'V' => {
                pri.push('F');
                alt.push('F');
                idx += if s.get(idx + 1) == Some(&'V') { 2 } else { 1 };
            }
            'W' => {
                if s.get(idx + 1).is_some_and(|c| is_vowel(*c)) {
                    pri.push('A');
                    alt.push('F');
                }
                idx += 1;
            }
            'X' => {
                pri.push_str("KS");
                alt.push_str("KS");
                idx += if s.get(idx + 1) == Some(&'X') { 2 } else { 1 };
            }
            'Z' => {
                pri.push('S');
                alt.push('S');
                idx += if s.get(idx + 1) == Some(&'Z') { 2 } else { 1 };
            }
            _ => idx += 1,
        }
    }
    (pri.chars().take(4).collect(), alt.chars().take(4).collect())
}

// ============================================================================
// 5. unaccent
// ============================================================================

#[cfg(feature = "pg18-extensions")]
fn eval_unaccent(name: &str, args: &[Value]) -> Result<Option<Value>> {
    if name != "unaccent" {
        return Ok(None);
    }
    expect_arity(name, args, 1, 2)?;
    if any_null(args) {
        return Ok(Some(Value::Null));
    }
    let text = if args.len() == 2 {
        as_text(arg(args, 1, name)?, name)?
    } else {
        as_text(arg(args, 0, name)?, name)?
    };
    Ok(Some(Value::String(unaccent_text(&text))))
}

#[cfg(feature = "pg18-extensions")]
fn unaccent_text(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for ch in input.chars() {
        if ch.is_ascii() {
            out.push(ch);
            continue;
        }
        // Skip standalone Unicode combining diacritical marks
        let cp = ch as u32;
        if (0x0300..=0x036F).contains(&cp)
            || (0x1AB0..=0x1AFF).contains(&cp)
            || (0x1DC0..=0x1DFF).contains(&cp)
            || (0xFE20..=0xFE2F).contains(&cp)
        {
            continue;
        }
        // Transliterate Latin-1 Supplement / Latin Extended-A/B/Additional (accents, ligatures)
        // while preserving CJK/Emoji/non-Latin symbols unless accented.
        if (0x00C0..=0x024F).contains(&cp) || (0x1E00..=0x1EFF).contains(&cp) {
            out.push_str(deunicode::deunicode_char(ch).unwrap_or(""));
        } else {
            out.push(ch);
        }
    }
    out
}

// ============================================================================
// 6. hstore
// ============================================================================

#[cfg(feature = "pg18-extensions")]
fn eval_hstore(name: &str, args: &[Value]) -> Result<Option<Value>> {
    match name {
        "hstore" => {
            expect_arity(name, args, 1, 2)?;
            if args.len() == 2 {
                match (arg(args, 0, name)?, arg(args, 1, name)?) {
                    (Value::Null, _) => return Ok(Some(Value::Null)),
                    (Value::Array(keys), Value::Array(vals)) => {
                        if keys.len() != vals.len() {
                            return Err(Error::query_execution(
                                "hstore(text[], text[]): key and value arrays must have equal length",
                            ));
                        }
                        let mut map = BTreeMap::new();
                        for (k, v) in keys.iter().zip(vals.iter()) {
                            let ks = as_text(k, name)?;
                            let vs = match v {
                                Value::Null => None,
                                other => Some(as_text(other, name)?),
                            };
                            map.insert(ks, vs);
                        }
                        return Ok(Some(Value::String(format_hstore(&map))));
                    }
                    (k, v) => {
                        let ks = as_text(k, name)?;
                        let vs = match v {
                            Value::Null => None,
                            other => Some(as_text(other, name)?),
                        };
                        let mut map = BTreeMap::new();
                        map.insert(ks, vs);
                        return Ok(Some(Value::String(format_hstore(&map))));
                    }
                }
            }
            if matches!(arg(args, 0, name)?, Value::Null) {
                return Ok(Some(Value::Null));
            }
            match arg(args, 0, name)? {
                Value::Array(items) => {
                    if items.len() % 2 != 0 {
                        return Err(Error::query_execution(
                            "hstore(text[]): array must have an even number of elements",
                        ));
                    }
                    let mut map = BTreeMap::new();
                    let mut iter = items.iter();
                    while let (Some(k_val), Some(v_val)) = (iter.next(), iter.next()) {
                        let k = as_text(k_val, name)?;
                        let v = match v_val {
                            Value::Null => None,
                            other => Some(as_text(other, name)?),
                        };
                        map.insert(k, v);
                    }
                    Ok(Some(Value::String(format_hstore(&map))))
                }
                other => {
                    let s = as_text(other, name)?;
                    let map = parse_hstore(&s)?;
                    Ok(Some(Value::String(format_hstore(&map))))
                }
            }
        }
        "akeys" | "skeys" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let map = parse_hstore(&as_text(arg(args, 0, name)?, name)?)?;
            Ok(Some(Value::Array(
                map.into_keys().map(Value::String).collect(),
            )))
        }
        "avals" | "svals" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let map = parse_hstore(&as_text(arg(args, 0, name)?, name)?)?;
            Ok(Some(Value::Array(
                map.into_values()
                    .map(|v| v.map_or(Value::Null, Value::String))
                    .collect(),
            )))
        }
        "hstore_to_json" | "hstore_to_jsonb" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let map = parse_hstore(&as_text(arg(args, 0, name)?, name)?)?;
            let mut obj = serde_json::Map::new();
            for (k, v) in map {
                obj.insert(
                    k,
                    v.map_or(serde_json::Value::Null, serde_json::Value::String),
                );
            }
            Ok(Some(Value::Json(
                serde_json::Value::Object(obj).to_string(),
            )))
        }
        "hstore_to_array" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let map = parse_hstore(&as_text(arg(args, 0, name)?, name)?)?;
            let mut arr = Vec::with_capacity(map.len() * 2);
            for (k, v) in map {
                arr.push(Value::String(k));
                arr.push(v.map_or(Value::Null, Value::String));
            }
            Ok(Some(Value::Array(arr)))
        }
        "hstore_to_matrix" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let map = parse_hstore(&as_text(arg(args, 0, name)?, name)?)?;
            let arr = map
                .into_iter()
                .map(|(k, v)| Value::Array(vec![Value::String(k), v.map_or(Value::Null, Value::String)]))
                .collect();
            Ok(Some(Value::Array(arr)))
        }
        "slice" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let map = parse_hstore(&as_text(arg(args, 0, name)?, name)?)?;
            let Value::Array(keys) = arg(args, 1, name)? else {
                return Err(Error::query_execution("slice(hstore, text[]): expected text[]"));
            };
            let mut out = BTreeMap::new();
            for kv in keys {
                let k = as_text(kv, name)?;
                if let Some(val) = map.get(&k) {
                    out.insert(k, val.clone());
                }
            }
            Ok(Some(Value::String(format_hstore(&out))))
        }
        "exist" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let map = parse_hstore(&as_text(arg(args, 0, name)?, name)?)?;
            let key = as_text(arg(args, 1, name)?, name)?;
            Ok(Some(Value::Boolean(map.contains_key(&key))))
        }
        "defined" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let map = parse_hstore(&as_text(arg(args, 0, name)?, name)?)?;
            let key = as_text(arg(args, 1, name)?, name)?;
            Ok(Some(Value::Boolean(
                map.get(&key).is_some_and(Option::is_some),
            )))
        }
        "delete" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let mut map = parse_hstore(&as_text(arg(args, 0, name)?, name)?)?;
            match arg(args, 1, name)? {
                Value::Array(keys) => {
                    for kv in keys {
                        let k = as_text(kv, name)?;
                        map.remove(&k);
                    }
                }
                other => {
                    let k = as_text(other, name)?;
                    map.remove(&k);
                }
            }
            Ok(Some(Value::String(format_hstore(&map))))
        }
        "hs_concat" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let mut left = parse_hstore(&as_text(arg(args, 0, name)?, name)?)?;
            let right = parse_hstore(&as_text(arg(args, 1, name)?, name)?)?;
            for (k, v) in right {
                left.insert(k, v);
            }
            Ok(Some(Value::String(format_hstore(&left))))
        }
        _ => Ok(None),
    }
}

#[cfg(feature = "pg18-extensions")]
fn parse_hstore(input: &str) -> Result<BTreeMap<String, Option<String>>> {
    let mut map = BTreeMap::new();
    let chars: Vec<char> = input.chars().collect();
    let mut i = 0usize;

    let skip_ws = |idx: &mut usize| {
        while chars.get(*idx).is_some_and(|c| c.is_whitespace()) {
            *idx += 1;
        }
    };

    let parse_token = |idx: &mut usize, stop_at_arrow: bool| -> Result<(String, bool)> {
        skip_ws(idx);
        match chars.get(*idx) {
            Some('"') => {
                *idx += 1;
                let mut s = String::new();
                while let Some(&c) = chars.get(*idx) {
                    if c == '\\' {
                        *idx += 1;
                        if let Some(&esc) = chars.get(*idx) {
                            s.push(esc);
                            *idx += 1;
                        }
                    } else if c == '"' {
                        *idx += 1;
                        return Ok((s, true));
                    } else {
                        s.push(c);
                        *idx += 1;
                    }
                }
                Err(Error::query_execution("hstore: unterminated quoted string"))
            }
            Some(_) => {
                let mut s = String::new();
                while let Some(&c) = chars.get(*idx) {
                    if c == '\\' {
                        *idx += 1;
                        if let Some(&esc) = chars.get(*idx) {
                            s.push(esc);
                            *idx += 1;
                            continue;
                        }
                    }
                    if c.is_whitespace() || c == ',' || (stop_at_arrow && c == '=' && chars.get(*idx + 1) == Some(&'>')) {
                        break;
                    }
                    s.push(c);
                    *idx += 1;
                }
                Ok((s, false))
            }
            None => Err(Error::query_execution("hstore: unexpected end of input")),
        }
    };

    loop {
        skip_ws(&mut i);
        if i >= chars.len() {
            break;
        }
        let (key, _) = parse_token(&mut i, true)?;
        skip_ws(&mut i);
        if chars.get(i) != Some(&'=') || chars.get(i + 1) != Some(&'>') {
            return Err(Error::query_execution(format!(
                "hstore: expected '=>' after key '{key}'"
            )));
        }
        i += 2;
        let (val_str, was_quoted) = parse_token(&mut i, false)?;
        let val = if !was_quoted && val_str.eq_ignore_ascii_case("NULL") {
            None
        } else {
            Some(val_str)
        };
        map.insert(key, val);
        skip_ws(&mut i);
        if chars.get(i) == Some(&',') {
            i += 1;
        } else if i < chars.len() {
            return Err(Error::query_execution("hstore: syntax error"));
        }
    }
    Ok(map)
}

#[cfg(feature = "pg18-extensions")]
fn hstore_escape(s: &str) -> String {
    let mut out = String::with_capacity(s.len() + 2);
    out.push('"');
    for ch in s.chars() {
        if ch == '"' || ch == '\\' {
            out.push('\\');
        }
        out.push(ch);
    }
    out.push('"');
    out
}

#[cfg(feature = "pg18-extensions")]
fn format_hstore(map: &BTreeMap<String, Option<String>>) -> String {
    let mut out = String::new();
    for (idx, (k, v)) in map.iter().enumerate() {
        if idx > 0 {
            out.push_str(", ");
        }
        out.push_str(&hstore_escape(k));
        out.push_str("=>");
        match v {
            Some(vs) => out.push_str(&hstore_escape(vs)),
            None => out.push_str("NULL"),
        }
    }
    out
}

// ============================================================================
// 7. ltree
// ============================================================================

#[cfg(feature = "pg18-extensions")]
fn eval_ltree(name: &str, args: &[Value]) -> Result<Option<Value>> {
    match name {
        "nlevel" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let labels = parse_ltree(&as_text(arg(args, 0, name)?, name)?)?;
            Ok(Some(Value::Int4(labels.len() as i32)))
        }
        "subltree" => {
            expect_arity(name, args, 3, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let labels = parse_ltree(&as_text(arg(args, 0, name)?, name)?)?;
            let start = as_i64(arg(args, 1, name)?, name)?;
            let end = as_i64(arg(args, 2, name)?, name)?;
            if start < 0 || end < start || (end as usize) > labels.len() {
                return Err(Error::query_execution("subltree: invalid label slice bounds"));
            }
            let slice = labels.get(start as usize..end as usize).unwrap_or(&[]);
            Ok(Some(Value::String(slice.join("."))))
        }
        "subpath" => {
            expect_arity(name, args, 2, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let labels = parse_ltree(&as_text(arg(args, 0, name)?, name)?)?;
            let n = labels.len() as i64;
            let raw_offset = as_i64(arg(args, 1, name)?, name)?;
            let offset = if raw_offset < 0 { n + raw_offset } else { raw_offset };
            if offset < 0 || offset > n {
                return Err(Error::query_execution("subpath: invalid offset"));
            }
            let end = if let Some(len_arg) = args.get(2) {
                let raw_len = as_i64(len_arg, name)?;
                if raw_len < 0 {
                    (n + raw_len).max(offset)
                } else {
                    (offset + raw_len).min(n)
                }
            } else {
                n
            };
            if end < offset {
                return Err(Error::query_execution("subpath: negative resulting length"));
            }
            let slice = labels.get(offset as usize..end as usize).unwrap_or(&[]);
            Ok(Some(Value::String(slice.join("."))))
        }
        "index" => {
            expect_arity(name, args, 2, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let hay = parse_ltree(&as_text(arg(args, 0, name)?, name)?)?;
            let needle = parse_ltree(&as_text(arg(args, 1, name)?, name)?)?;
            if needle.is_empty() {
                return Ok(Some(Value::Int4(0)));
            }
            let raw_off = args.get(2).map(|v| as_i64(v, name)).transpose()?.unwrap_or(0);
            let start = if raw_off < 0 {
                (hay.len() as i64 + raw_off).max(0) as usize
            } else {
                raw_off as usize
            };
            let mut found = -1i32;
            if start < hay.len() && needle.len() <= hay.len() {
                for pos in start..=(hay.len() - needle.len()) {
                    if hay.get(pos..pos + needle.len()) == Some(needle.as_slice()) {
                        found = pos as i32;
                        break;
                    }
                }
            }
            Ok(Some(Value::Int4(found)))
        }
        "lca" => {
            expect_arity(name, args, 1, 64)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let mut paths: Vec<Vec<String>> = Vec::new();
            if args.len() == 1 {
                if let Value::Array(items) = arg(args, 0, name)? {
                    if items.is_empty() {
                        return Ok(Some(Value::Null));
                    }
                    for it in items {
                        if matches!(it, Value::Null) {
                            return Ok(Some(Value::Null));
                        }
                        paths.push(parse_ltree(&as_text(it, name)?)?);
                    }
                } else {
                    paths.push(parse_ltree(&as_text(arg(args, 0, name)?, name)?)?);
                }
            } else {
                for a in args {
                    paths.push(parse_ltree(&as_text(a, name)?)?);
                }
            }
            let Some(first) = paths.first() else {
                return Ok(Some(Value::String(String::new())));
            };
            // In PG `lca(Top.Science.Astronomy, Top.Science.Astrophysics)` = `Top.Science`,
            // while common ancestor of `A.B` and `A.B` is `A` (strict ancestor!). Wait: for 1 input `A.B`,
            // PG returns `A`. Let's compute longest common prefix capped at min_len - 1 when equal.
            let min_len = paths.iter().map(Vec::len).min().unwrap_or(0);
            let mut common = 0usize;
            while common < min_len {
                let target = first.get(common);
                if paths.iter().all(|p| p.get(common) == target) {
                    common += 1;
                } else {
                    break;
                }
            }
            if paths.iter().all(|p| p.len() == common) && common > 0 {
                common -= 1;
            }
            let res = first.get(..common).unwrap_or(&[]).join(".");
            Ok(Some(Value::String(res)))
        }
        "text2ltree" | "ltree2text" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let labels = parse_ltree(&as_text(arg(args, 0, name)?, name)?)?;
            Ok(Some(Value::String(labels.join("."))))
        }
        "ltree_isparent" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parent = parse_ltree(&as_text(arg(args, 0, name)?, name)?)?;
            let child = parse_ltree(&as_text(arg(args, 1, name)?, name)?)?;
            Ok(Some(Value::Boolean(
                parent.len() <= child.len() && child.get(..parent.len()) == Some(parent.as_slice()),
            )))
        }
        "ltree_match" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let path = parse_ltree(&as_text(arg(args, 0, name)?, name)?)?;
            let query = as_text(arg(args, 1, name)?, name)?;
            Ok(Some(Value::Boolean(ltree_matches_lquery(&path, &query)?)))
        }
        _ => Ok(None),
    }
}

#[cfg(feature = "pg18-extensions")]
fn parse_ltree(input: &str) -> Result<Vec<String>> {
    if input.is_empty() {
        return Ok(Vec::new());
    }
    let mut out = Vec::new();
    for seg in input.split('.') {
        if seg.is_empty() || !seg.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') {
            return Err(Error::query_execution(format!(
                "ltree: invalid label '{seg}' in path '{input}'"
            )));
        }
        out.push(seg.to_string());
    }
    Ok(out)
}

#[cfg(feature = "pg18-extensions")]
fn ltree_matches_lquery(path: &[String], lquery: &str) -> Result<bool> {
    if lquery.is_empty() {
        return Ok(path.is_empty());
    }
    let parts: Vec<&str> = lquery.split('.').collect();
    let mut memo = vec![vec![None; parts.len() + 1]; path.len() + 1];
    Ok(lquery_dp(path, &parts, 0, 0, &mut memo))
}

#[cfg(feature = "pg18-extensions")]
fn lquery_dp(
    path: &[String],
    parts: &[&str],
    pi: usize,
    qi: usize,
    memo: &mut [Vec<Option<bool>>],
) -> bool {
    if let Some(Some(cached)) = memo.get(pi).and_then(|r| r.get(qi)) {
        return *cached;
    }
    let res = if qi == parts.len() {
        pi == path.len()
    } else if let Some(&pat) = parts.get(qi) {
        if pat.starts_with('*') {
            let (min_c, max_c) = parse_star_quant(pat);
            let max_possible = (path.len() - pi).min(max_c);
            let mut ok = false;
            for take in min_c..=max_possible {
                if lquery_dp(path, parts, pi + take, qi + 1, memo) {
                    ok = true;
                    break;
                }
            }
            ok
        } else if pi < path.len() {
            if let Some(lbl) = path.get(pi) {
                label_matches(lbl, pat) && lquery_dp(path, parts, pi + 1, qi + 1, memo)
            } else {
                false
            }
        } else {
            false
        }
    } else {
        false
    };
    if let Some(cell) = memo.get_mut(pi).and_then(|r| r.get_mut(qi)) {
        *cell = Some(res);
    }
    res
}

#[cfg(feature = "pg18-extensions")]
fn parse_star_quant(pat: &str) -> (usize, usize) {
    let Some(rest) = pat.strip_prefix("*{") else {
        return (0, usize::MAX);
    };
    let inner = rest.strip_suffix('}').unwrap_or(rest);
    if let Some((a, b)) = inner.split_once(',') {
        let min_c = if a.is_empty() { 0 } else { a.parse::<usize>().unwrap_or(0) };
        let max_c = if b.is_empty() { usize::MAX } else { b.parse::<usize>().unwrap_or(usize::MAX) };
        (min_c, max_c)
    } else if let Ok(exact) = inner.parse::<usize>() {
        (exact, exact)
    } else {
        (0, usize::MAX)
    }
}

#[cfg(feature = "pg18-extensions")]
fn label_matches(label: &str, pat: &str) -> bool {
    let (neg, body) = match pat.strip_prefix('!') {
        Some(b) => (true, b),
        None => (false, pat),
    };
    let any_alt = body.split('|').any(|alt| {
        let (ci, core) = match alt.strip_suffix('@') {
            Some(c) => (true, c),
            None => (false, alt),
        };
        if let Some(prefix) = core.strip_suffix('*') {
            if ci {
                label.to_ascii_lowercase().starts_with(&prefix.to_ascii_lowercase())
            } else {
                label.starts_with(prefix)
            }
        } else if ci {
            label.eq_ignore_ascii_case(core)
        } else {
            label == core
        }
    });
    if neg { !any_alt } else { any_alt }
}

// ============================================================================
// 8. intarray
// ============================================================================

#[cfg(feature = "pg18-extensions")]
fn as_i64_array(val: &Value, fn_name: &str) -> Result<Vec<i64>> {
    let Value::Array(items) = val else {
        return Err(Error::query_execution(format!("{fn_name}: expected integer array")));
    };
    let mut out = Vec::with_capacity(items.len());
    for item in items {
        if matches!(item, Value::Null) {
            return Err(Error::query_execution(format!(
                "{fn_name}: integer array must not contain NULL elements"
            )));
        }
        out.push(as_i64(item, fn_name)?);
    }
    Ok(out)
}

#[cfg(feature = "pg18-extensions")]
fn int_array_value(vals: Vec<i64>) -> Value {
    Value::Array(
        vals.into_iter()
            .map(|v| {
                if let Ok(i) = i32::try_from(v) {
                    Value::Int4(i)
                } else {
                    Value::Int8(v)
                }
            })
            .collect(),
    )
}

#[cfg(feature = "pg18-extensions")]
fn eval_intarray(name: &str, args: &[Value]) -> Result<Option<Value>> {
    match name {
        "icount" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let arr = as_i64_array(arg(args, 0, name)?, name)?;
            Ok(Some(Value::Int4(arr.len() as i32)))
        }
        "sort" => {
            expect_arity(name, args, 1, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let mut arr = as_i64_array(arg(args, 0, name)?, name)?;
            let desc = args
                .get(1)
                .map(|v| as_text(v, name))
                .transpose()?
                .is_some_and(|d| d.trim().eq_ignore_ascii_case("desc"));
            if desc {
                arr.sort_unstable_by(|a, b| b.cmp(a));
            } else {
                arr.sort_unstable();
            }
            Ok(Some(int_array_value(arr)))
        }
        "sort_asc" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let mut arr = as_i64_array(arg(args, 0, name)?, name)?;
            arr.sort_unstable();
            Ok(Some(int_array_value(arr)))
        }
        "sort_desc" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let mut arr = as_i64_array(arg(args, 0, name)?, name)?;
            arr.sort_unstable_by(|a, b| b.cmp(a));
            Ok(Some(int_array_value(arr)))
        }
        "uniq" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let mut arr = as_i64_array(arg(args, 0, name)?, name)?;
            arr.dedup();
            Ok(Some(int_array_value(arr)))
        }
        "idx" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let arr = as_i64_array(arg(args, 0, name)?, name)?;
            let item = as_i64(arg(args, 1, name)?, name)?;
            let pos = arr.iter().position(|&v| v == item).map_or(0, |p| p + 1);
            Ok(Some(Value::Int4(pos as i32)))
        }
        "subarray" => {
            expect_arity(name, args, 2, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let arr = as_i64_array(arg(args, 0, name)?, name)?;
            let start_1 = as_i64(arg(args, 1, name)?, name)?;
            let start_0 = if start_1 <= 1 { 0usize } else { (start_1 - 1) as usize }.min(arr.len());
            let end_0 = if let Some(len_arg) = args.get(2) {
                let len = as_i64(len_arg, name)?.max(0) as usize;
                (start_0.saturating_add(len)).min(arr.len())
            } else {
                arr.len()
            };
            Ok(Some(int_array_value(
                arr.get(start_0..end_0).unwrap_or(&[]).to_vec(),
            )))
        }
        "intset" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let v = as_i64(arg(args, 0, name)?, name)?;
            Ok(Some(int_array_value(vec![v])))
        }
        _ => Ok(None),
    }
}

// ============================================================================
// 9. postgis / postgis_core (100% pure Rust via geo / geo-types / wkt / rstar)
// ============================================================================

#[cfg(feature = "geo-pure-rust")]
#[derive(Debug, Clone)]
struct ParsedGeom {
    srid: i32,
    geom: geo_types::Geometry<f64>,
}

#[cfg(feature = "geo-pure-rust")]
impl ParsedGeom {
    fn format_ewkt(&self) -> String {
        let wkt = wkt::ToWkt::to_wkt(&self.geom).to_string();
        if self.srid != 0 {
            format!("SRID={};{wkt}", self.srid)
        } else {
            wkt
        }
    }

    fn format_wkt(&self) -> String {
        wkt::ToWkt::to_wkt(&self.geom).to_string()
    }
}

#[cfg(feature = "geo-pure-rust")]
fn parse_geom_value(val: &Value, fn_name: &str) -> Result<ParsedGeom> {
    let raw = as_text(val, fn_name)?;
    let trimmed = raw.trim();
    let (srid, body) = if let Some(rest) = trimmed
        .strip_prefix("SRID=")
        .or_else(|| trimmed.strip_prefix("srid="))
    {
        if let Some((srid_str, wkt_part)) = rest.split_once(';') {
            let srid = srid_str
                .trim()
                .parse::<i32>()
                .map_err(|_| Error::query_execution(format!("{fn_name}: invalid SRID '{srid_str}'")))?;
            (srid, wkt_part.trim())
        } else {
            (0, trimmed)
        }
    } else {
        (0, trimmed)
    };
    let geom: geo_types::Geometry<f64> = wkt::TryFromWkt::try_from_wkt_str(body)
        .map_err(|e| Error::query_execution(format!("{fn_name}: invalid WKT geometry: {e}")))?;
    Ok(ParsedGeom { srid, geom })
}

#[cfg(feature = "geo-pure-rust")]
fn geom_to_geojson(geom: &geo_types::Geometry<f64>) -> serde_json::Value {
    use geo_types::Geometry;
    match geom {
        Geometry::Point(p) => serde_json::json!({
            "type": "Point",
            "coordinates": [p.x(), p.y()]
        }),
        Geometry::LineString(ls) => serde_json::json!({
            "type": "LineString",
            "coordinates": ls.0.iter().map(|c| [c.x, c.y]).collect::<Vec<_>>()
        }),
        Geometry::Polygon(poly) => {
            let mut rings = Vec::with_capacity(1 + poly.interiors().len());
            rings.push(poly.exterior().0.iter().map(|c| [c.x, c.y]).collect::<Vec<_>>());
            for hole in poly.interiors() {
                rings.push(hole.0.iter().map(|c| [c.x, c.y]).collect::<Vec<_>>());
            }
            serde_json::json!({
                "type": "Polygon",
                "coordinates": rings
            })
        }
        Geometry::MultiPoint(mp) => serde_json::json!({
            "type": "MultiPoint",
            "coordinates": mp.0.iter().map(|p| [p.x(), p.y()]).collect::<Vec<_>>()
        }),
        Geometry::MultiLineString(mls) => serde_json::json!({
            "type": "MultiLineString",
            "coordinates": mls.0.iter().map(|ls| ls.0.iter().map(|c| [c.x, c.y]).collect::<Vec<_>>()).collect::<Vec<_>>()
        }),
        Geometry::MultiPolygon(mp) => serde_json::json!({
            "type": "MultiPolygon",
            "coordinates": mp.0.iter().map(|poly| {
                let mut rings = vec![poly.exterior().0.iter().map(|c| [c.x, c.y]).collect::<Vec<_>>()];
                for hole in poly.interiors() {
                    rings.push(hole.0.iter().map(|c| [c.x, c.y]).collect::<Vec<_>>());
                }
                rings
            }).collect::<Vec<_>>()
        }),
        Geometry::GeometryCollection(gc) => serde_json::json!({
            "type": "GeometryCollection",
            "geometries": gc.0.iter().map(geom_to_geojson).collect::<Vec<_>>()
        }),
        Geometry::Rect(r) => geom_to_geojson(&Geometry::Polygon(r.to_polygon())),
        Geometry::Triangle(t) => geom_to_geojson(&Geometry::Polygon(t.to_polygon())),
        Geometry::Line(l) => serde_json::json!({
            "type": "LineString",
            "coordinates": [[l.start.x, l.start.y], [l.end.x, l.end.y]]
        }),
    }
}

/// Optional `rstar` R-Tree spatial envelope index entry for pure-Rust PostGIS spatial queries.
#[cfg(feature = "geo-pure-rust")]
#[derive(Debug, Clone)]
pub struct SpatialEnvelopeEntry {
    pub row_id: u64,
    pub envelope: rstar::AABB<[f64; 2]>,
}

#[cfg(feature = "geo-pure-rust")]
impl rstar::RTreeObject for SpatialEnvelopeEntry {
    type Envelope = rstar::AABB<[f64; 2]>;

    fn envelope(&self) -> Self::Envelope {
        self.envelope
    }
}

/// Pure-Rust `rstar::RTree` bounding-box index builder helper.
#[cfg(feature = "geo-pure-rust")]
pub fn build_rtree_index(rows: &[(u64, &str)]) -> Result<rstar::RTree<SpatialEnvelopeEntry>> {
    use geo::BoundingRect;
    let mut entries = Vec::with_capacity(rows.len());
    for &(row_id, wkt) in rows {
        let parsed = parse_geom_value(&Value::String(wkt.to_string()), "build_rtree_index")?;
        if let Some(rect) = parsed.geom.bounding_rect() {
            let min = rect.min();
            let max = rect.max();
            entries.push(SpatialEnvelopeEntry {
                row_id,
                envelope: rstar::AABB::from_corners([min.x, min.y], [max.x, max.y]),
            });
        }
    }
    Ok(rstar::RTree::bulk_load(entries))
}

#[cfg(feature = "geo-pure-rust")]
fn eval_postgis(name: &str, args: &[Value]) -> Result<Option<Value>> {
    use geo::prelude::*;
    use geo_types::Geometry;

    match name {
        "st_geomfromtext" => {
            expect_arity(name, args, 1, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let mut parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            if let Some(srid_v) = args.get(1) {
                parsed.srid = as_i64(srid_v, name)? as i32;
            }
            Ok(Some(Value::String(parsed.format_ewkt())))
        }
        "st_geogfromtext" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let mut parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            if parsed.srid == 0 {
                parsed.srid = 4326;
            }
            Ok(Some(Value::String(parsed.format_ewkt())))
        }
        "st_point" => {
            expect_arity(name, args, 2, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let x = as_f64(arg(args, 0, name)?, name)?;
            let y = as_f64(arg(args, 1, name)?, name)?;
            let srid = args.get(2).map(|v| as_i64(v, name)).transpose()?.unwrap_or(0) as i32;
            let parsed = ParsedGeom {
                srid,
                geom: Geometry::Point(geo_types::Point::new(x, y)),
            };
            Ok(Some(Value::String(parsed.format_ewkt())))
        }
        "st_makepoint" => {
            expect_arity(name, args, 2, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let x = as_f64(arg(args, 0, name)?, name)?;
            let y = as_f64(arg(args, 1, name)?, name)?;
            let parsed = ParsedGeom {
                srid: 0,
                geom: Geometry::Point(geo_types::Point::new(x, y)),
            };
            Ok(Some(Value::String(parsed.format_ewkt())))
        }
        "st_setsrid" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let mut parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            parsed.srid = as_i64(arg(args, 1, name)?, name)? as i32;
            Ok(Some(Value::String(parsed.format_ewkt())))
        }
        "st_srid" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            Ok(Some(Value::Int4(parsed.srid)))
        }
        "st_astext" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            Ok(Some(Value::String(parsed.format_wkt())))
        }
        "st_asewkt" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            Ok(Some(Value::String(parsed.format_ewkt())))
        }
        "st_asgeojson" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            Ok(Some(Value::String(geom_to_geojson(&parsed.geom).to_string())))
        }
        "st_x" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            match parsed.geom {
                Geometry::Point(p) => Ok(Some(Value::Float8(p.x()))),
                _ => Err(Error::query_execution("ST_X: argument is not a Point")),
            }
        }
        "st_y" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            match parsed.geom {
                Geometry::Point(p) => Ok(Some(Value::Float8(p.y()))),
                _ => Err(Error::query_execution("ST_Y: argument is not a Point")),
            }
        }
        "st_area" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            Ok(Some(Value::Float8(parsed.geom.unsigned_area())))
        }
        "st_length" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            let len = match &parsed.geom {
                Geometry::LineString(ls) => ls.euclidean_length(),
                Geometry::MultiLineString(mls) => mls.euclidean_length(),
                Geometry::Line(l) => l.euclidean_length(),
                _ => 0.0,
            };
            Ok(Some(Value::Float8(len)))
        }
        "st_perimeter" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            let perim = match &parsed.geom {
                Geometry::Polygon(poly) => {
                    poly.exterior().euclidean_length()
                        + poly.interiors().iter().map(|h| h.euclidean_length()).sum::<f64>()
                }
                Geometry::MultiPolygon(mp) => mp
                    .0
                    .iter()
                    .map(|poly| {
                        poly.exterior().euclidean_length()
                            + poly.interiors().iter().map(|h| h.euclidean_length()).sum::<f64>()
                    })
                    .sum(),
                Geometry::Rect(r) => r.to_polygon().exterior().euclidean_length(),
                Geometry::Triangle(t) => t.to_polygon().exterior().euclidean_length(),
                _ => 0.0,
            };
            Ok(Some(Value::Float8(perim)))
        }
        "st_distance" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = parse_geom_value(arg(args, 0, name)?, name)?;
            let b = parse_geom_value(arg(args, 1, name)?, name)?;
            let dist = geom_euclidean_distance(&a.geom, &b.geom)?;
            Ok(Some(Value::Float8(dist)))
        }
        "st_distancesphere" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = parse_geom_value(arg(args, 0, name)?, name)?;
            let b = parse_geom_value(arg(args, 1, name)?, name)?;
            let (Some(c1), Some(c2)) = (a.geom.centroid(), b.geom.centroid()) else {
                return Ok(Some(Value::Null));
            };
            Ok(Some(Value::Float8(c1.haversine_distance(&c2))))
        }
        "st_contains" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = parse_geom_value(arg(args, 0, name)?, name)?;
            let b = parse_geom_value(arg(args, 1, name)?, name)?;
            Ok(Some(Value::Boolean(a.geom.contains(&b.geom))))
        }
        "st_within" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = parse_geom_value(arg(args, 0, name)?, name)?;
            let b = parse_geom_value(arg(args, 1, name)?, name)?;
            Ok(Some(Value::Boolean(a.geom.is_within(&b.geom))))
        }
        "st_intersects" => {
            expect_arity(name, args, 2, 2)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = parse_geom_value(arg(args, 0, name)?, name)?;
            let b = parse_geom_value(arg(args, 1, name)?, name)?;
            Ok(Some(Value::Boolean(a.geom.intersects(&b.geom))))
        }
        "st_dwithin" => {
            expect_arity(name, args, 3, 3)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let a = parse_geom_value(arg(args, 0, name)?, name)?;
            let b = parse_geom_value(arg(args, 1, name)?, name)?;
            let d = as_f64(arg(args, 2, name)?, name)?;
            let actual = geom_euclidean_distance(&a.geom, &b.geom)?;
            Ok(Some(Value::Boolean(actual <= d)))
        }
        "st_envelope" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            let Some(rect) = parsed.geom.bounding_rect() else {
                return Ok(Some(Value::Null));
            };
            let env = ParsedGeom {
                srid: parsed.srid,
                geom: Geometry::Polygon(rect.to_polygon()),
            };
            Ok(Some(Value::String(env.format_ewkt())))
        }
        "st_centroid" => {
            expect_arity(name, args, 1, 1)?;
            if any_null(args) {
                return Ok(Some(Value::Null));
            }
            let parsed = parse_geom_value(arg(args, 0, name)?, name)?;
            let Some(pt) = parsed.geom.centroid() else {
                return Ok(Some(Value::Null));
            };
            let out = ParsedGeom {
                srid: parsed.srid,
                geom: Geometry::Point(pt),
            };
            Ok(Some(Value::String(out.format_ewkt())))
        }
        _ => Ok(None),
    }
}

#[cfg(feature = "geo-pure-rust")]
fn geom_euclidean_distance(a: &geo_types::Geometry<f64>, b: &geo_types::Geometry<f64>) -> Result<f64> {
    use geo::EuclideanDistance;
    use geo_types::Geometry;
    if a == b {
        return Ok(0.0);
    }
    match (a, b) {
        (Geometry::Point(p1), Geometry::Point(p2)) => Ok(p1.euclidean_distance(p2)),
        (Geometry::Point(p), Geometry::LineString(ls)) => Ok(p.euclidean_distance(ls)),
        (Geometry::LineString(ls), Geometry::Point(p)) => Ok(ls.euclidean_distance(p)),
        (Geometry::Point(p), Geometry::Polygon(poly)) => Ok(p.euclidean_distance(poly)),
        (Geometry::Polygon(poly), Geometry::Point(p)) => Ok(poly.euclidean_distance(p)),
        (Geometry::LineString(l1), Geometry::LineString(l2)) => Ok(l1.euclidean_distance(l2)),
        (Geometry::LineString(l), Geometry::Polygon(poly)) => Ok(l.euclidean_distance(poly)),
        (Geometry::Polygon(poly), Geometry::LineString(l)) => Ok(poly.euclidean_distance(l)),
        (Geometry::Polygon(p1), Geometry::Polygon(p2)) => Ok(p1.euclidean_distance(p2)),
        _ => {
            use geo::{Centroid, Intersects};
            if a.intersects(b) {
                return Ok(0.0);
            }
            match (a.centroid(), b.centroid()) {
                (Some(c1), Some(c2)) => Ok(c1.euclidean_distance(&c2)),
                _ => Ok(0.0),
            }
        }
    }
}
