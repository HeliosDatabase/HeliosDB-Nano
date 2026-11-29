//! Result-column encodings PostgreSQL defines for the date/time types, interval, json and jsonb,
//! `bpchar`, `vector` (sent as its text) and arrays: the binary `typsend` forms and the text form
//! of an array (`array_out`).
//!
//! [`super::codec`] decides per column whether binary is granted; it asks [`has_encoder`] for the
//! types listed here and calls [`encode`] for the bytes. A value the declared type cannot carry
//! yields `None`, which the caller refuses with SQLSTATE 22P03.

use super::codec::{encode_binary, ColumnCodec, TextForm};
use super::handler::{datatype_to_oid, datatype_to_size};
use super::param_infer::array_oid_of;
use crate::{DataType, Tuple, Value};

/// Microseconds between the Unix epoch and PostgreSQL's epoch (2000-01-01 00:00:00 UTC).
const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;
/// Microseconds in one day.
const DAY_MICROS: i64 = 86_400_000_000;

/// The PostgreSQL epoch as a calendar date.
fn pg_epoch_date() -> Option<chrono::NaiveDate> {
    chrono::NaiveDate::from_ymd_opt(2000, 1, 1)
}

/// True when [`encode`] produces the binary form of `data_type`.
pub(super) fn has_encoder(data_type: &DataType) -> bool {
    match data_type {
        DataType::Date
        | DataType::Time
        | DataType::Timestamp
        | DataType::Timestamptz
        | DataType::Interval
        | DataType::Json
        | DataType::Jsonb
        | DataType::Char(_)
        | DataType::Vector(_) => true,
        DataType::Array(inner) => {
            // Only a one-level declared array has a real array OID; its element must have a
            // binary encoder of its own.
            !matches!(inner.as_ref(), DataType::Array(_))
                && array_oid_of(datatype_to_oid(inner)).is_some()
                && element_codec(inner).is_some()
        }
        _ => false,
    }
}

/// The binary form of `value` under the declared `data_type`, or `None` when the value cannot be
/// represented in that type.
pub(super) fn encode(value: &Value, data_type: &DataType) -> Option<Vec<u8>> {
    match (data_type, value) {
        (DataType::Date, Value::Date(d)) => {
            let days = d.signed_duration_since(pg_epoch_date()?).num_days();
            i32::try_from(days).ok().map(|d| d.to_be_bytes().to_vec())
        }
        // A timestamp under a column declared `date` is sent as its day.
        (DataType::Date, Value::Timestamp(ts)) => {
            let days = ts.date_naive().signed_duration_since(pg_epoch_date()?).num_days();
            i32::try_from(days).ok().map(|d| d.to_be_bytes().to_vec())
        }
        (DataType::Time, Value::Time(t)) => {
            use chrono::Timelike;
            let micros = i64::from(t.num_seconds_from_midnight()) * 1_000_000 + i64::from(t.nanosecond() / 1_000);
            Some(micros.to_be_bytes().to_vec())
        }
        (DataType::Timestamp | DataType::Timestamptz, Value::Timestamp(ts)) => ts
            .timestamp_micros()
            .checked_sub(PG_EPOCH_UNIX_MICROS)
            .map(|m| m.to_be_bytes().to_vec()),
        (DataType::Timestamp | DataType::Timestamptz, Value::Date(d)) => {
            let days = d.signed_duration_since(pg_epoch_date()?).num_days();
            days.checked_mul(DAY_MICROS).map(|m| m.to_be_bytes().to_vec())
        }
        (DataType::Interval, Value::Interval(micros)) => {
            // Same split as the text form: whole days, then the time of day; no months.
            let days = i32::try_from(micros / DAY_MICROS).ok()?;
            let time = micros % DAY_MICROS;
            let mut out = Vec::with_capacity(16);
            out.extend_from_slice(&time.to_be_bytes());
            out.extend_from_slice(&days.to_be_bytes());
            out.extend_from_slice(&0i32.to_be_bytes());
            Some(out)
        }
        (DataType::Json, Value::Json(s) | Value::String(s)) => Some(s.as_bytes().to_vec()),
        (DataType::Jsonb, Value::Json(s) | Value::String(s)) => {
            // jsonb_send: a version byte (1) and the JSON text.
            let mut out = Vec::with_capacity(s.len() + 1);
            out.push(1);
            out.extend_from_slice(s.as_bytes());
            Some(out)
        }
        (DataType::Char(_), Value::String(s)) => Some(s.as_bytes().to_vec()),
        // `vector` is advertised as `text` (OID 25): its binary form is the bytes of its text.
        (DataType::Vector(_), Value::Vector(_)) => text_of(value),
        (DataType::Array(inner), Value::Array(items)) => encode_array(items, inner),
        _ => None,
    }
}

/// A codec for array elements of `element` in binary, when that type has a binary encoder of
/// its own. Nested array types and `vector` (advertised as `text`) are not array elements here.
fn element_codec(element: &DataType) -> Option<ColumnCodec> {
    let encodable = !matches!(element, DataType::Array(_) | DataType::Vector(_))
        && super::codec::datatype_has_binary_result(element);
    encodable.then(|| ColumnCodec {
        data_type: element.clone(),
        oid: datatype_to_oid(element),
        size: datatype_to_size(element),
        format: 1,
        text: TextForm::Natural,
    })
}

/// `array_send`: dimensions, a has-null flag, the element OID, `(size, lower bound)` per
/// dimension, then each element as a length-prefixed value (`-1` for NULL). Nested
/// `Value::Array`s are the inner dimensions and must be rectangular.
fn encode_array(items: &[Value], element: &DataType) -> Option<Vec<u8>> {
    let codec = element_codec(element)?;
    let mut dims = Vec::new();
    let mut level = items;
    loop {
        dims.push(level.len());
        match level.first() {
            Some(Value::Array(inner)) => level = inner.as_slice(),
            _ => break,
        }
    }
    if dims.first() == Some(&0) {
        dims.clear();
    }
    let mut leaves: Vec<&Value> = Vec::new();
    if !dims.is_empty() {
        flatten(items, &dims, 0, &mut leaves)?;
    }
    let has_null = leaves.iter().any(|v| matches!(v, Value::Null));
    let mut out = Vec::new();
    out.extend_from_slice(&i32::try_from(dims.len()).ok()?.to_be_bytes());
    out.extend_from_slice(&i32::from(has_null).to_be_bytes());
    out.extend_from_slice(&codec.oid.to_be_bytes());
    for d in &dims {
        out.extend_from_slice(&i32::try_from(*d).ok()?.to_be_bytes());
        out.extend_from_slice(&1i32.to_be_bytes());
    }
    for leaf in leaves {
        if matches!(leaf, Value::Null) {
            out.extend_from_slice(&(-1i32).to_be_bytes());
            continue;
        }
        let bytes = encode_binary(leaf, &codec).ok()?;
        out.extend_from_slice(&i32::try_from(bytes.len()).ok()?.to_be_bytes());
        out.extend_from_slice(&bytes);
    }
    Some(out)
}

/// Collect the leaves of a rectangular nested array in row-major order; `None` when a level has
/// another length than `dims` says or mixes arrays and scalars.
fn flatten<'a>(items: &'a [Value], dims: &[usize], depth: usize, out: &mut Vec<&'a Value>) -> Option<()> {
    if dims.get(depth) != Some(&items.len()) {
        return None;
    }
    let last = depth + 1 == dims.len();
    for item in items {
        match (item, last) {
            (Value::Array(inner), false) => flatten(inner, dims, depth + 1, out)?,
            (Value::Array(_), true) | (_, false) => return None,
            (leaf, true) => out.push(leaf),
        }
    }
    Some(())
}

/// The text form of one scalar value, as the result encoders print it.
fn text_of(value: &Value) -> Option<Vec<u8>> {
    super::handler::tuple_to_pg_values(&Tuple::new(vec![value.clone()]))
        .into_iter()
        .next()
        .flatten()
}

/// PostgreSQL's `array_out`: `{a,b,NULL}`, nested braces for inner dimensions, and an element
/// double-quoted (with `"` and `\` escaped) when it is empty, spells `NULL`, or contains a brace,
/// a comma, a quote, a backslash or white space.
pub(super) fn array_text(items: &[Value]) -> String {
    let mut out = String::with_capacity(items.len() * 8 + 2);
    write_array_text(items, &mut out);
    out
}

fn write_array_text(items: &[Value], out: &mut String) {
    out.push('{');
    for (i, item) in items.iter().enumerate() {
        if i > 0 {
            out.push(',');
        }
        match item {
            Value::Null => out.push_str("NULL"),
            Value::Array(inner) => write_array_text(inner, out),
            other => {
                let bytes = text_of(other).unwrap_or_default();
                let text = String::from_utf8_lossy(&bytes);
                push_array_element(&text, out);
            }
        }
    }
    out.push('}');
}

fn push_array_element(text: &str, out: &mut String) {
    let needs_quotes = text.is_empty()
        || text.eq_ignore_ascii_case("NULL")
        || text
            .chars()
            .any(|c| matches!(c, '{' | '}' | ',' | '"' | '\\') || c.is_ascii_whitespace() || c == '\u{0B}');
    if !needs_quotes {
        out.push_str(text);
        return;
    }
    out.push('"');
    for c in text.chars() {
        if c == '"' || c == '\\' {
            out.push('\\');
        }
        out.push(c);
    }
    out.push('"');
}

/// Binary bind parameters of the types whose receive form [`super::prepared`] does not read
/// itself: `interval`, `json`, `jsonb` and `bpchar`. `None` for any other type.
pub(super) fn decode_binary_param(data: &[u8], type_oid: i32) -> Option<crate::Result<Value>> {
    let bad = |what: &str| crate::Error::protocol(format!("Invalid binary {what} parameter"));
    Some(match type_oid {
        1186 => {
            // interval_recv: microseconds (i64), days (i32), months (i32). A month is 30 days,
            // the same convention PostgreSQL uses to compare intervals.
            let time = data
                .get(0..8)
                .and_then(|b| <[u8; 8]>::try_from(b).ok())
                .map(i64::from_be_bytes);
            let days = data
                .get(8..12)
                .and_then(|b| <[u8; 4]>::try_from(b).ok())
                .map(i32::from_be_bytes);
            let months = data
                .get(12..16)
                .and_then(|b| <[u8; 4]>::try_from(b).ok())
                .map(i32::from_be_bytes);
            match (time, days, months, data.len()) {
                (Some(t), Some(d), Some(m), 16) => (i64::from(m) * 30 + i64::from(d))
                    .checked_mul(DAY_MICROS)
                    .and_then(|dm| dm.checked_add(t))
                    .map(Value::Interval)
                    .ok_or_else(|| bad("interval")),
                _ => Err(bad("interval")),
            }
        }
        114 | 3802 => {
            // jsonb_recv: a version byte (only 1 exists) before the text.
            let text = if type_oid == 3802 {
                match data.split_first() {
                    Some((&1, rest)) => rest,
                    _ => return Some(Err(bad("jsonb"))),
                }
            } else {
                data
            };
            std::str::from_utf8(text)
                .ok()
                .filter(|t| serde_json::from_str::<serde_json::Value>(t).is_ok())
                .map(|t| Value::Json(t.to_string()))
                .ok_or_else(|| bad("json"))
        }
        1042 => std::str::from_utf8(data)
            .map(|t| Value::String(t.to_string()))
            .map_err(|_| bad("character")),
        _ => return None,
    })
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn be32(v: i32) -> [u8; 4] {
        v.to_be_bytes()
    }

    #[test]
    fn date_time_timestamp_interval_binary() {
        let d = chrono::NaiveDate::from_ymd_opt(2000, 1, 2).unwrap();
        assert_eq!(encode(&Value::Date(d), &DataType::Date).unwrap(), be32(1).to_vec());
        let before = chrono::NaiveDate::from_ymd_opt(1999, 12, 31).unwrap();
        assert_eq!(
            encode(&Value::Date(before), &DataType::Date).unwrap(),
            be32(-1).to_vec()
        );

        let t = chrono::NaiveTime::from_hms_micro_opt(1, 0, 0, 5).unwrap();
        assert_eq!(
            encode(&Value::Time(t), &DataType::Time).unwrap(),
            3_600_000_005i64.to_be_bytes().to_vec()
        );

        let ts = chrono::DateTime::parse_from_rfc3339("2000-01-01T00:00:01Z")
            .unwrap()
            .with_timezone(&chrono::Utc);
        for dt in [DataType::Timestamp, DataType::Timestamptz] {
            assert_eq!(
                encode(&Value::Timestamp(ts), &dt).unwrap(),
                1_000_000i64.to_be_bytes().to_vec()
            );
        }

        let iv = encode(&Value::Interval(DAY_MICROS + 5), &DataType::Interval).unwrap();
        assert_eq!(&iv[0..8], &5i64.to_be_bytes());
        assert_eq!(&iv[8..12], &be32(1));
        assert_eq!(&iv[12..16], &be32(0));

        // Not representable: refused.
        assert!(encode(&Value::Int4(1), &DataType::Date).is_none());
        assert!(encode(&Value::String("x".into()), &DataType::Timestamp).is_none());
    }

    #[test]
    fn json_and_jsonb_binary() {
        let v = Value::Json("{\"a\":1}".into());
        assert_eq!(encode(&v, &DataType::Json).unwrap(), b"{\"a\":1}".to_vec());
        let jb = encode(&v, &DataType::Jsonb).unwrap();
        assert_eq!(jb[0], 1);
        assert_eq!(&jb[1..], b"{\"a\":1}");
    }

    #[test]
    fn array_binary_one_and_two_dimensions_with_null() {
        let dt = DataType::Int4;
        let v = Value::Array(vec![Value::Int4(1), Value::Null, Value::Int4(3)]);
        let b = encode(&v, &DataType::Array(Box::new(dt.clone()))).unwrap();
        let mut want = Vec::new();
        for w in [1, 1, 23, 3, 1] {
            want.extend_from_slice(&be32(w));
        }
        want.extend_from_slice(&be32(4));
        want.extend_from_slice(&be32(1));
        want.extend_from_slice(&be32(-1));
        want.extend_from_slice(&be32(4));
        want.extend_from_slice(&be32(3));
        assert_eq!(b, want);

        let two = Value::Array(vec![
            Value::Array(vec![Value::Int8(1), Value::Int8(2)]),
            Value::Array(vec![Value::Int8(3), Value::Int8(4)]),
        ]);
        let b = encode(&two, &DataType::Array(Box::new(DataType::Int8))).unwrap();
        assert_eq!(&b[0..4], &be32(2));
        assert_eq!(&b[8..12], &be32(20));
        assert_eq!(&b[12..16], &be32(2));
        assert_eq!(&b[20..24], &be32(2));

        // Ragged: refused.
        let ragged = Value::Array(vec![
            Value::Array(vec![Value::Int8(1)]),
            Value::Array(vec![Value::Int8(3), Value::Int8(4)]),
        ]);
        assert!(encode(&ragged, &DataType::Array(Box::new(DataType::Int8))).is_none());

        // Empty: zero dimensions.
        let empty = encode(&Value::Array(vec![]), &DataType::Array(Box::new(DataType::Text))).unwrap();
        assert_eq!(empty, [be32(0), be32(0), be32(25)].concat());
    }

    #[test]
    fn array_has_encoder_only_for_encodable_elements() {
        assert!(has_encoder(&DataType::Array(Box::new(DataType::Int4))));
        assert!(has_encoder(&DataType::Array(Box::new(DataType::Timestamptz))));
        assert!(!has_encoder(&DataType::Array(Box::new(DataType::Vector(3)))));
        assert!(!has_encoder(&DataType::Array(Box::new(DataType::Array(Box::new(
            DataType::Int4
        ))))));
    }

    #[test]
    fn array_text_quotes_like_postgresql() {
        let v = vec![
            Value::String("a".into()),
            Value::String("b c".into()),
            Value::String(String::new()),
            Value::String("NULL".into()),
            Value::String("q\"\\".into()),
            Value::Null,
        ];
        assert_eq!(array_text(&v), r#"{a,"b c","","NULL","q\"\\",NULL}"#);
        let nested = vec![
            Value::Array(vec![Value::Int4(1), Value::Int4(2)]),
            Value::Array(vec![Value::Int4(3), Value::Null]),
        ];
        assert_eq!(array_text(&nested), "{{1,2},{3,NULL}}");
        assert_eq!(array_text(&[Value::Boolean(true), Value::Boolean(false)]), "{t,f}");
        assert_eq!(array_text(&[]), "{}");
    }

    #[test]
    fn binary_params_interval_json_jsonb() {
        let mut iv = Vec::new();
        iv.extend_from_slice(&5i64.to_be_bytes());
        iv.extend_from_slice(&be32(1));
        iv.extend_from_slice(&be32(1));
        assert_eq!(
            decode_binary_param(&iv, 1186).unwrap().unwrap(),
            Value::Interval(31 * DAY_MICROS + 5)
        );
        assert!(decode_binary_param(&iv[..12], 1186).unwrap().is_err());
        assert_eq!(
            decode_binary_param(b"\x01{\"a\":1}", 3802).unwrap().unwrap(),
            Value::Json("{\"a\":1}".into())
        );
        assert!(decode_binary_param(b"{\"a\":1}", 3802).unwrap().is_err());
        assert_eq!(
            decode_binary_param(b"[1]", 114).unwrap().unwrap(),
            Value::Json("[1]".into())
        );
        assert!(decode_binary_param(b"x", 23).is_none());
    }
}
