//! Array values bound as parameters, in PostgreSQL's text form (`{1,2,NULL}`) and binary form
//! (header, dimensions, length-prefixed elements). Multi-dimensional arrays become nested
//! `Value::Array`; `NULL` elements become `Value::Null`.

use super::prepared::decode_parameter;
use crate::{Error, Result, Value};

/// Parse a text array literal whose elements have type `elem_oid`.
pub(super) fn decode_text(text: &str, elem_oid: i32) -> Result<Value> {
    let mut s = text.trim();
    // Optional dimension decoration: `[1:3]={...}`.
    if s.starts_with('[') {
        s = s
            .split_once('=')
            .map(|(_, rest)| rest.trim())
            .ok_or_else(|| Error::protocol("Malformed array literal"))?;
    }
    let chars: Vec<char> = s.chars().collect();
    let mut pos = 0;
    let value = parse_level(&chars, &mut pos, elem_oid, 1)?;
    if chars
        .get(pos..)
        .is_some_and(|rest| rest.iter().any(|c| !c.is_whitespace()))
    {
        return Err(Error::protocol("Junk after closing right brace of array literal"));
    }
    Ok(value)
}

/// PostgreSQL's MAXDIM: no array has more dimensions than this.
const MAX_DIMENSIONS: usize = 6;

fn parse_level(chars: &[char], pos: &mut usize, elem_oid: i32, dimension: usize) -> Result<Value> {
    if dimension > MAX_DIMENSIONS {
        return Err(Error::sql_state(
            "54000",
            format!("number of array dimensions exceeds the maximum allowed ({MAX_DIMENSIONS})"),
        ));
    }
    if chars.get(*pos) != Some(&'{') {
        return Err(Error::protocol("Array value must start with \"{\""));
    }
    *pos += 1;
    let mut items = Vec::new();
    loop {
        while chars.get(*pos).is_some_and(|c| c.is_whitespace()) {
            *pos += 1;
        }
        match chars.get(*pos) {
            None => return Err(Error::protocol("Unexpected end of array literal")),
            Some('}') => {
                *pos += 1;
                return Ok(Value::Array(items));
            }
            Some(',') => {
                *pos += 1;
            }
            Some('{') => items.push(parse_level(chars, pos, elem_oid, dimension + 1)?),
            Some('"') => {
                *pos += 1;
                let mut buf = String::new();
                loop {
                    match chars.get(*pos) {
                        None => return Err(Error::protocol("Unterminated quoted array element")),
                        Some('\\') => {
                            *pos += 1;
                            if let Some(c) = chars.get(*pos) {
                                buf.push(*c);
                            }
                        }
                        Some('"') => break,
                        Some(c) => buf.push(*c),
                    }
                    *pos += 1;
                }
                *pos += 1;
                items.push(decode_parameter(buf.as_bytes(), 0, elem_oid)?);
            }
            Some(_) => {
                let start = *pos;
                while chars.get(*pos).is_some_and(|c| *c != ',' && *c != '}') {
                    *pos += 1;
                }
                let raw: String = chars.get(start..*pos).unwrap_or_default().iter().collect();
                let raw = raw.trim();
                if raw.eq_ignore_ascii_case("NULL") {
                    items.push(Value::Null);
                } else {
                    items.push(decode_parameter(raw.as_bytes(), 0, elem_oid)?);
                }
            }
        }
    }
}

fn be_i32(data: &[u8], at: usize) -> Result<i32> {
    data.get(at..at + 4)
        .and_then(|b| <[u8; 4]>::try_from(b).ok())
        .map(i32::from_be_bytes)
        .ok_or_else(|| Error::protocol("Truncated binary array"))
}

/// Parse a binary array; the element type comes from the array's own header when it names one,
/// else from `elem_oid`.
pub(super) fn decode_binary(data: &[u8], elem_oid: i32) -> Result<Value> {
    let ndim = be_i32(data, 0)?;
    let header_elem = be_i32(data, 8)?;
    let elem_oid = if header_elem > 0 { header_elem } else { elem_oid };
    if !(0..=6).contains(&ndim) {
        return Err(Error::protocol("Invalid number of array dimensions"));
    }
    if ndim == 0 {
        return Ok(Value::Array(Vec::new()));
    }
    let mut dims = Vec::new();
    let mut at = 12;
    for _ in 0..ndim {
        let n = be_i32(data, at)?;
        if n < 0 {
            return Err(Error::protocol("Invalid array dimension"));
        }
        dims.push(n as usize);
        at += 8;
    }
    // Every element costs at least its 4-byte length on the wire: a header that promises more
    // elements than the message can hold is refused before anything is allocated for it.
    let total = dims
        .iter()
        .try_fold(1usize, |acc, n| acc.checked_mul(*n))
        .ok_or_else(|| Error::protocol("Array size exceeds the maximum allowed"))?;
    if total == 0 {
        return Ok(Value::Array(Vec::new()));
    }
    if total > data.len().saturating_sub(at) / 4 {
        return Err(Error::protocol("Truncated binary array"));
    }
    build(data, &mut at, &dims, elem_oid)
}

fn build(data: &[u8], at: &mut usize, dims: &[usize], elem_oid: i32) -> Result<Value> {
    let Some((&n, rest)) = dims.split_first() else {
        return Err(Error::protocol("Invalid array dimensions"));
    };
    let mut items = Vec::with_capacity(n.min(1024));
    for _ in 0..n {
        if rest.is_empty() {
            let len = be_i32(data, *at)?;
            *at += 4;
            if len < 0 {
                items.push(Value::Null);
            } else {
                let end = *at + len as usize;
                let bytes = data
                    .get(*at..end)
                    .ok_or_else(|| Error::protocol("Truncated binary array"))?;
                items.push(decode_parameter(bytes, 1, elem_oid)?);
                *at = end;
            }
        } else {
            items.push(build(data, at, rest, elem_oid)?);
        }
    }
    Ok(Value::Array(items))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn text_arrays() {
        assert_eq!(
            decode_parameter(b"{1,NULL,3}", 0, 1016).unwrap(),
            Value::Array(vec![Value::Int8(1), Value::Null, Value::Int8(3)])
        );
        assert_eq!(
            decode_parameter(br#"{"a b","c\"d"}"#, 0, 1009).unwrap(),
            Value::Array(vec![Value::String("a b".into()), Value::String("c\"d".into())])
        );
        assert_eq!(
            decode_parameter(b"{{1,2},{3,4}}", 0, 1007).unwrap(),
            Value::Array(vec![
                Value::Array(vec![Value::Int4(1), Value::Int4(2)]),
                Value::Array(vec![Value::Int4(3), Value::Int4(4)])
            ])
        );
        assert_eq!(decode_parameter(b"{}", 0, 1016).unwrap(), Value::Array(vec![]));
        assert!(decode_parameter(b"{1,2", 0, 1016).is_err());
    }

    /// PostgreSQL 18.4: six dimensions are read, a seventh is `54000 number of
    /// array dimensions exceeds the maximum allowed (6)`, whatever follows it.
    #[test]
    fn a_text_array_has_at_most_six_dimensions() {
        let nested = |n: usize| format!("{}1{}", "{".repeat(n), "}".repeat(n));
        assert!(decode_parameter(nested(6).as_bytes(), 0, 1007).is_ok());
        for text in [nested(7), "{".repeat(1_000_000)] {
            let answer = decode_parameter(text.as_bytes(), 0, 1007);
            assert!(matches!(answer, Err(Error::Raised { sqlstate, .. }) if sqlstate == "54000"));
        }
    }

    #[test]
    fn binary_arrays() {
        // int8[] {1, NULL}
        let mut d = Vec::new();
        for v in [1i32, 1, 20, 2, 1] {
            d.extend_from_slice(&v.to_be_bytes());
        }
        d.extend_from_slice(&8i32.to_be_bytes());
        d.extend_from_slice(&1i64.to_be_bytes());
        d.extend_from_slice(&(-1i32).to_be_bytes());
        assert_eq!(
            decode_parameter(&d, 1, 1016).unwrap(),
            Value::Array(vec![Value::Int8(1), Value::Null])
        );
        assert!(decode_parameter(&d[..20], 1, 1016).is_err());
    }
}
