#![forbid(unsafe_code)]
//! RFC 8785 JSON Canonicalization Scheme (JCS), SHA-256 digesting, and PK Merkle roots.

use serde_json::Value as JsonValue;
use sha2::{Digest, Sha256};

use super::error::OadsError;

/// Canonicalize a JSON value according to RFC 8785 (JCS):
/// - Object keys sorted by UTF-16 code unit sequence.
/// - No insignificant whitespace.
/// - Strings escaped minimally per ECMAScript/RFC 8785 rules.
/// - Finite numbers formatted via `ryu` (shortest round-trip decimal) with `-0.0` normalized to `0`.
pub fn to_jcs_string(value: &JsonValue) -> Result<String, OadsError> {
    let mut out = String::new();
    write_jcs(value, &mut out)?;
    Ok(out)
}

/// Compute lowercase hex SHA-256 over the RFC 8785 canonical JSON representation.
pub fn jcs_sha256_hex(value: &JsonValue) -> Result<String, OadsError> {
    let canonical = to_jcs_string(value)?;
    let mut hasher = Sha256::new();
    hasher.update(canonical.as_bytes());
    Ok(hex::encode(hasher.finalize()))
}

/// Compute a deterministic SHA-256 binary Merkle root over `(table, pk_json, row_sha256)` leaves.
/// Leaves are sorted lexicographically so insertion order never alters the root.
#[must_use]
pub fn pk_merkle_root(leaves: &[(String, String, String)]) -> String {
    if leaves.is_empty() {
        let mut h = Sha256::new();
        h.update(b"");
        return hex::encode(h.finalize());
    }
    let mut sorted: Vec<(&str, &str, &str)> = leaves
        .iter()
        .map(|(t, pk, digest)| (t.as_str(), pk.as_str(), digest.as_str()))
        .collect();
    sorted.sort_unstable();

    let mut level: Vec<[u8; 32]> = sorted
        .into_iter()
        .map(|(t, pk, digest)| {
            let mut h = Sha256::new();
            h.update(b"\x00");
            h.update((t.len() as u64).to_be_bytes());
            h.update(t.as_bytes());
            h.update((pk.len() as u64).to_be_bytes());
            h.update(pk.as_bytes());
            h.update(digest.as_bytes());
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&h.finalize());
            arr
        })
        .collect();

    while level.len() > 1 {
        let mut next = Vec::with_capacity(level.len().div_ceil(2));
        let mut idx = 0usize;
        while let Some(left) = level.get(idx) {
            let right = level.get(idx.saturating_add(1)).unwrap_or(left);
            let mut h = Sha256::new();
            h.update(b"\x01");
            h.update(left);
            h.update(right);
            let mut arr = [0u8; 32];
            arr.copy_from_slice(&h.finalize());
            next.push(arr);
            idx = idx.saturating_add(2);
        }
        level = next;
    }

    level.first().map(hex::encode).unwrap_or_default()
}

fn write_jcs(value: &JsonValue, out: &mut String) -> Result<(), OadsError> {
    match value {
        JsonValue::Null => out.push_str("null"),
        JsonValue::Bool(true) => out.push_str("true"),
        JsonValue::Bool(false) => out.push_str("false"),
        JsonValue::Number(num) => write_jcs_number(num, out)?,
        JsonValue::String(s) => write_jcs_string(s, out),
        JsonValue::Array(items) => {
            out.push('[');
            for (i, item) in items.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_jcs(item, out)?;
            }
            out.push(']');
        }
        JsonValue::Object(map) => {
            let mut entries: Vec<(&String, &JsonValue, Vec<u16>)> = map
                .iter()
                .map(|(k, v)| (k, v, k.encode_utf16().collect()))
                .collect();
            entries.sort_by(|a, b| a.2.cmp(&b.2));
            out.push('{');
            for (i, (k, v, _)) in entries.iter().enumerate() {
                if i > 0 {
                    out.push(',');
                }
                write_jcs_string(k, out);
                out.push(':');
                write_jcs(v, out)?;
            }
            out.push('}');
        }
    }
    Ok(())
}

fn write_jcs_number(num: &serde_json::Number, out: &mut String) -> Result<(), OadsError> {
    if let Some(i) = num.as_i64() {
        let mut buf = itoa::Buffer::new();
        out.push_str(buf.format(i));
        return Ok(());
    }
    if let Some(u) = num.as_u64() {
        let mut buf = itoa::Buffer::new();
        out.push_str(buf.format(u));
        return Ok(());
    }
    let f = num
        .as_f64()
        .ok_or_else(|| OadsError::Internal("non-representable JSON number".into()))?;
    if !f.is_finite() {
        return Err(OadsError::InvalidSyntax(
            "non-finite float is forbidden in RFC 8785 JCS".into(),
        ));
    }
    if f == 0.0 {
        out.push('0');
        return Ok(());
    }
    let mut buf = ryu::Buffer::new();
    let s = buf.format_finite(f);
    // ryu emits `.0` on whole numbers (e.g. `1.0`), whereas RFC 8785 expects `1`.
    if let Some(stripped) = s.strip_suffix(".0") {
        out.push_str(stripped);
    } else {
        out.push_str(s);
    }
    Ok(())
}

fn write_jcs_string(s: &str, out: &mut String) {
    out.push('"');
    for ch in s.chars() {
        match ch {
            '"' => out.push_str("\\\""),
            '\\' => out.push_str("\\\\"),
            '\u{0008}' => out.push_str("\\b"),
            '\u{000C}' => out.push_str("\\f"),
            '\n' => out.push_str("\\n"),
            '\r' => out.push_str("\\r"),
            '\t' => out.push_str("\\t"),
            c if (c as u32) < 0x20 => {
                let code = c as u32;
                out.push_str(&format!("\\u{code:04x}"));
            }
            c => out.push(c),
        }
    }
    out.push('"');
}

/// Compute lowercase hex SHA-256 of raw UTF-8 text.
#[must_use]
pub fn sha256_hex(bytes: &[u8]) -> String {
    let mut h = Sha256::new();
    h.update(bytes);
    hex::encode(h.finalize())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn jcs_sorts_keys_and_normalizes_numbers() {
        let v = json!({"z": 1.0, "a": -0.0, "b": [true, null, "hi\n\"\\"]});
        let got = to_jcs_string(&v).unwrap_or_default();
        assert_eq!(got, r#"{"a":0,"b":[true,null,"hi\n\"\\"],"z":1}"#);
    }

    #[test]
    fn jcs_orders_utf16_code_units() {
        // U+E000 (0xE000) sorts after ASCII/BMP below 0xD800, and supplementary U+1F600
        // (surrogate pair starting with 0xD83D) sorts BEFORE U+E000 in UTF-16!
        let mut map = serde_json::Map::new();
        map.insert("\u{E000}".to_string(), json!(1));
        map.insert("\u{1F600}".to_string(), json!(2));
        let got = to_jcs_string(&JsonValue::Object(map)).unwrap_or_default();
        assert_eq!(got, "{\"😀\":2,\"\u{E000}\":1}");
    }

    #[test]
    fn merkle_root_is_order_independent() {
        let a = vec![
            ("t".to_string(), "{\"id\":1}".to_string(), "aa".to_string()),
            ("t".to_string(), "{\"id\":2}".to_string(), "bb".to_string()),
        ];
        let b = vec![
            ("t".to_string(), "{\"id\":2}".to_string(), "bb".to_string()),
            ("t".to_string(), "{\"id\":1}".to_string(), "aa".to_string()),
        ];
        assert_eq!(pk_merkle_root(&a), pk_merkle_root(&b));
        assert_eq!(pk_merkle_root(&[]).len(), 64);
    }
}
