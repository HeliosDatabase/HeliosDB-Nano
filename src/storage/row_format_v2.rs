#![forbid(unsafe_code)]
#![deny(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! Slotted `RowFormatV2` binary row encoding with O(1) zero-copy column projection
//! and dual-read compatibility with `RowFormatV1` (`bincode`).
//!
//! Layout:
//! - `0..4`: `ROW_FORMAT_V2_MAGIC = [0xFF, 0x4E, 0x52, 0x02]`
//!   (Impossible in V1 `bincode::serialize(&Tuple)`, whose first 8 bytes are `u64` LE `values.len()`.)
//! - `4..6`: `ncols: u16` LE
//! - `null_bitmap`: `(ncols + 7) / 8` bytes (bit `i` = 1 iff column `i` is `Value::Null`)
//! - `tags`: `ncols` bytes (1-byte `ValueTag` per column)
//! - `end_offsets`: `ncols * 4` bytes (`u32` LE cumulative byte end-offset into `payload`)
//! - `payload`: contiguous fixed and varlen column bytes (`payload[start..end]`)

use bincode::Options;

use super::prefix_decode::DecodedNumericValue;
use super::row_shape::MissingValues;
use crate::types::{Tuple, Value};
use crate::{Error, Result};

/// Unambiguous 4-byte magic prefix for `RowFormatV2`.
pub const ROW_FORMAT_V2_MAGIC: [u8; 4] = [0xFF, 0x4E, 0x52, 0x02];

const HEADER_PREFIX_LEN: usize = 6; // 4-byte magic + 2-byte ncols

#[repr(u8)]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum ValueTag {
    Null = 0,
    BoolFalse = 1,
    BoolTrue = 2,
    Int2 = 3,
    Int4 = 4,
    Int8 = 5,
    Float4 = 6,
    Float8 = 7,
    Numeric = 8,
    String = 9,
    Bytes = 10,
    Uuid = 11,
    Date = 12,
    Time = 13,
    Timestamp = 14,
    Interval = 15,
    Json = 16,
    Array = 17,
    Vector = 18,
    DictRef = 19,
    CasRef = 20,
    ColumnarRef = 21,
    PgScalar = 22,
}

impl ValueTag {
    #[inline]
    fn from_u8(b: u8) -> Option<Self> {
        match b {
            0 => Some(Self::Null),
            1 => Some(Self::BoolFalse),
            2 => Some(Self::BoolTrue),
            3 => Some(Self::Int2),
            4 => Some(Self::Int4),
            5 => Some(Self::Int8),
            6 => Some(Self::Float4),
            7 => Some(Self::Float8),
            8 => Some(Self::Numeric),
            9 => Some(Self::String),
            10 => Some(Self::Bytes),
            11 => Some(Self::Uuid),
            12 => Some(Self::Date),
            13 => Some(Self::Time),
            14 => Some(Self::Timestamp),
            15 => Some(Self::Interval),
            16 => Some(Self::Json),
            17 => Some(Self::Array),
            18 => Some(Self::Vector),
            19 => Some(Self::DictRef),
            20 => Some(Self::CasRef),
            21 => Some(Self::ColumnarRef),
            22 => Some(Self::PgScalar),
            _ => None,
        }
    }

    #[inline]
    fn expected_fixed_len(self) -> Option<usize> {
        match self {
            Self::Null | Self::BoolFalse | Self::BoolTrue | Self::ColumnarRef => Some(0),
            Self::Int2 => Some(2),
            Self::Int4 | Self::Float4 | Self::DictRef => Some(4),
            Self::Int8 | Self::Float8 | Self::Interval => Some(8),
            Self::Uuid => Some(16),
            Self::CasRef => Some(32),
            Self::Numeric
            | Self::String
            | Self::Bytes
            | Self::Date
            | Self::Time
            | Self::Timestamp
            | Self::Json
            | Self::Array
            | Self::Vector
            | Self::PgScalar => None,
        }
    }
}

#[inline]
pub fn is_v2_row(bytes: &[u8]) -> bool {
    bytes.get(..4) == Some(ROW_FORMAT_V2_MAGIC.as_slice())
}

/// Zero-copy borrowed view of a `RowFormatV2` record.
#[derive(Debug, Clone, Copy)]
pub struct RowV2Ref<'a> {
    ncols: usize,
    null_bitmap: &'a [u8],
    tags: &'a [u8],
    end_offsets: &'a [u8],
    payload: &'a [u8],
}

impl<'a> RowV2Ref<'a> {
    /// Parse header and validate layout bounds in O(1) without touching column payloads.
    pub fn parse(bytes: &'a [u8]) -> Option<Self> {
        if !is_v2_row(bytes) || bytes.len() < HEADER_PREFIX_LEN {
            return None;
        }
        let ncols_bytes: [u8; 2] = bytes.get(4..6)?.try_into().ok()?;
        let ncols = usize::from(u16::from_le_bytes(ncols_bytes));
        let bitmap_len = ncols.div_ceil(8);
        let tags_start = HEADER_PREFIX_LEN.checked_add(bitmap_len)?;
        let offsets_start = tags_start.checked_add(ncols)?;
        let payload_start = offsets_start.checked_add(ncols.checked_mul(4)?)?;
        if payload_start > bytes.len() {
            return None;
        }
        let null_bitmap = bytes.get(HEADER_PREFIX_LEN..tags_start)?;
        let tags = bytes.get(tags_start..offsets_start)?;
        let end_offsets = bytes.get(offsets_start..payload_start)?;
        let payload = bytes.get(payload_start..)?;
        Some(Self {
            ncols,
            null_bitmap,
            tags,
            end_offsets,
            payload,
        })
    }

    #[inline]
    pub fn ncols(&self) -> usize {
        self.ncols
    }

    #[inline]
    fn is_null(&self, col_idx: usize) -> bool {
        self.null_bitmap
            .get(col_idx / 8)
            .is_some_and(|b| (b & (1u8 << (col_idx % 8))) != 0)
    }

    #[inline]
    fn end_offset(&self, col_idx: usize) -> Option<usize> {
        let off = col_idx.checked_mul(4)?;
        let raw: [u8; 4] = self.end_offsets.get(off..off + 4)?.try_into().ok()?;
        usize::try_from(u32::from_le_bytes(raw)).ok()
    }

    /// Return `(tag, raw_slice)` for column `col_idx` in O(1) with zero copying.
    #[inline]
    pub(crate) fn column_raw(&self, col_idx: usize) -> Option<(ValueTag, &'a [u8])> {
        if col_idx >= self.ncols {
            return None;
        }
        let tag_byte = *self.tags.get(col_idx)?;
        let tag = ValueTag::from_u8(tag_byte)?;
        if self.is_null(col_idx) {
            if tag != ValueTag::Null {
                return None;
            }
            return Some((ValueTag::Null, &[]));
        }
        let start = if col_idx == 0 {
            0
        } else {
            self.end_offset(col_idx - 1)?
        };
        let end = self.end_offset(col_idx)?;
        if end < start {
            return None;
        }
        let slice = self.payload.get(start..end)?;
        if let Some(expected) = tag.expected_fixed_len() {
            if slice.len() != expected {
                return None;
            }
        }
        Some((tag, slice))
    }

    /// Decode a single column value in O(1).
    pub fn decode_column(&self, col_idx: usize) -> Option<Value> {
        let (tag, slice) = self.column_raw(col_idx)?;
        decode_tagged_value(tag, slice)
    }

    /// Validate every column slot, offset monotonicity, and payload length.
    pub fn validate_full(&self) -> bool {
        let mut prev = 0usize;
        for col_idx in 0..self.ncols {
            let Some(&tag_byte) = self.tags.get(col_idx) else {
                return false;
            };
            let Some(tag) = ValueTag::from_u8(tag_byte) else {
                return false;
            };
            let Some(end) = self.end_offset(col_idx) else {
                return false;
            };
            if end < prev || end > self.payload.len() {
                return false;
            }
            let Some(slice) = self.payload.get(prev..end) else {
                return false;
            };
            if self.is_null(col_idx) {
                if tag != ValueTag::Null || !slice.is_empty() {
                    return false;
                }
            } else if tag == ValueTag::Null {
                return false;
            } else if let Some(expected) = tag.expected_fixed_len() {
                if slice.len() != expected {
                    return false;
                }
            } else if decode_tagged_value(tag, slice).is_none() {
                return false;
            }
            prev = end;
        }
        prev == self.payload.len()
    }
}

/// Strict structural validation used by TDE plaintext probing.
pub fn is_valid_v2_row(bytes: &[u8]) -> bool {
    RowV2Ref::parse(bytes).is_some_and(|row| row.validate_full())
}

fn bincode_strict_opts() -> impl Options {
    bincode::DefaultOptions::new()
        .with_fixint_encoding()
        .with_little_endian()
}

fn decode_tagged_value(tag: ValueTag, slice: &[u8]) -> Option<Value> {
    match tag {
        ValueTag::Null => Some(Value::Null),
        ValueTag::BoolFalse => Some(Value::Boolean(false)),
        ValueTag::BoolTrue => Some(Value::Boolean(true)),
        ValueTag::Int2 => Some(Value::Int2(i16::from_le_bytes(slice.try_into().ok()?))),
        ValueTag::Int4 => Some(Value::Int4(i32::from_le_bytes(slice.try_into().ok()?))),
        ValueTag::Int8 => Some(Value::Int8(i64::from_le_bytes(slice.try_into().ok()?))),
        ValueTag::Float4 => Some(Value::Float4(f32::from_le_bytes(slice.try_into().ok()?))),
        ValueTag::Float8 => Some(Value::Float8(f64::from_le_bytes(slice.try_into().ok()?))),
        ValueTag::Numeric => Some(Value::Numeric(std::str::from_utf8(slice).ok()?.to_string())),
        ValueTag::String => Some(Value::String(std::str::from_utf8(slice).ok()?.to_string())),
        ValueTag::Bytes => Some(Value::Bytes(slice.to_vec())),
        ValueTag::Uuid => {
            let bytes: [u8; 16] = slice.try_into().ok()?;
            Some(Value::Uuid(uuid::Uuid::from_bytes(bytes)))
        }
        ValueTag::Date => {
            let d = bincode_strict_opts()
                .deserialize::<chrono::NaiveDate>(slice)
                .ok()?;
            Some(Value::Date(d))
        }
        ValueTag::Time => {
            let t = bincode_strict_opts()
                .deserialize::<chrono::NaiveTime>(slice)
                .ok()?;
            Some(Value::Time(t))
        }
        ValueTag::Timestamp => {
            let ts = bincode_strict_opts()
                .deserialize::<chrono::DateTime<chrono::Utc>>(slice)
                .ok()?;
            Some(Value::Timestamp(ts))
        }
        ValueTag::Interval => Some(Value::Interval(i64::from_le_bytes(slice.try_into().ok()?))),
        ValueTag::Json => Some(Value::Json(std::str::from_utf8(slice).ok()?.to_string())),
        ValueTag::Array => {
            let arr = bincode_strict_opts().deserialize::<Vec<Value>>(slice).ok()?;
            Some(Value::Array(arr))
        }
        ValueTag::Vector => {
            let (chunks, rem) = slice.as_chunks::<4>();
            if !rem.is_empty() {
                return None;
            }
            let mut out = Vec::with_capacity(chunks.len());
            for chunk in chunks {
                out.push(f32::from_le_bytes(*chunk));
            }
            Some(Value::Vector(out))
        }
        ValueTag::DictRef => Some(Value::DictRef {
            dict_id: u32::from_le_bytes(slice.try_into().ok()?),
        }),
        ValueTag::CasRef => {
            let hash: [u8; 32] = slice.try_into().ok()?;
            Some(Value::CasRef { hash })
        }
        ValueTag::ColumnarRef => Some(Value::ColumnarRef),
        ValueTag::PgScalar => {
            let scalar = bincode_strict_opts()
                .deserialize::<crate::pg_scalar::SharedPgScalar>(slice)
                .ok()?;
            Some(Value::PgScalar(scalar))
        }
    }
}

/// Encode `tuple` in slotted `RowFormatV2`.
pub fn encode_tuple_v2(tuple: &Tuple) -> Result<Vec<u8>> {
    let ncols = tuple.values.len();
    let ncols_u16 = u16::try_from(ncols)
        .map_err(|_| Error::storage(format!("RowFormatV2 column count {ncols} exceeds u16::MAX")))?;
    let bitmap_len = ncols.div_ceil(8);
    let header_len = HEADER_PREFIX_LEN
        .checked_add(bitmap_len)
        .and_then(|v| v.checked_add(ncols))
        .and_then(|v| v.checked_add(ncols.saturating_mul(4)))
        .ok_or_else(|| Error::storage("RowFormatV2 header overflow"))?;

    let mut out = vec![0u8; header_len];
    if let Some(m) = out.get_mut(0..4) {
        m.copy_from_slice(&ROW_FORMAT_V2_MAGIC);
    }
    if let Some(c) = out.get_mut(4..6) {
        c.copy_from_slice(&ncols_u16.to_le_bytes());
    }

    let tags_start = HEADER_PREFIX_LEN + bitmap_len;
    let offsets_start = tags_start + ncols;

    for (idx, val) in tuple.values.iter().enumerate() {
        let tag = match val {
            Value::Null => {
                if let Some(byte) = out.get_mut(HEADER_PREFIX_LEN + (idx / 8)) {
                    *byte |= 1u8 << (idx % 8);
                }
                ValueTag::Null
            }
            Value::Boolean(false) => ValueTag::BoolFalse,
            Value::Boolean(true) => ValueTag::BoolTrue,
            Value::Int2(v) => {
                out.extend_from_slice(&v.to_le_bytes());
                ValueTag::Int2
            }
            Value::Int4(v) => {
                out.extend_from_slice(&v.to_le_bytes());
                ValueTag::Int4
            }
            Value::Int8(v) => {
                out.extend_from_slice(&v.to_le_bytes());
                ValueTag::Int8
            }
            Value::Float4(v) => {
                out.extend_from_slice(&v.to_le_bytes());
                ValueTag::Float4
            }
            Value::Float8(v) => {
                out.extend_from_slice(&v.to_le_bytes());
                ValueTag::Float8
            }
            Value::Numeric(s) => {
                out.extend_from_slice(s.as_bytes());
                ValueTag::Numeric
            }
            Value::String(s) => {
                out.extend_from_slice(s.as_bytes());
                ValueTag::String
            }
            Value::Bytes(b) => {
                out.extend_from_slice(b);
                ValueTag::Bytes
            }
            Value::Uuid(u) => {
                out.extend_from_slice(u.as_bytes());
                ValueTag::Uuid
            }
            Value::Date(d) => {
                let encoded = bincode_strict_opts()
                    .serialize(d)
                    .map_err(|e| Error::storage(format!("RowFormatV2 date encode error: {e}")))?;
                out.extend_from_slice(&encoded);
                ValueTag::Date
            }
            Value::Time(t) => {
                let encoded = bincode_strict_opts()
                    .serialize(t)
                    .map_err(|e| Error::storage(format!("RowFormatV2 time encode error: {e}")))?;
                out.extend_from_slice(&encoded);
                ValueTag::Time
            }
            Value::Timestamp(ts) => {
                let encoded = bincode_strict_opts()
                    .serialize(ts)
                    .map_err(|e| Error::storage(format!("RowFormatV2 timestamp encode error: {e}")))?;
                out.extend_from_slice(&encoded);
                ValueTag::Timestamp
            }
            Value::Interval(iv) => {
                out.extend_from_slice(&iv.to_le_bytes());
                ValueTag::Interval
            }
            Value::Json(j) => {
                out.extend_from_slice(j.as_bytes());
                ValueTag::Json
            }
            Value::Array(arr) => {
                let encoded = bincode_strict_opts()
                    .serialize(arr)
                    .map_err(|e| Error::storage(format!("RowFormatV2 array encode error: {e}")))?;
                out.extend_from_slice(&encoded);
                ValueTag::Array
            }
            Value::Vector(vec) => {
                out.reserve(vec.len().saturating_mul(4));
                for f in vec {
                    out.extend_from_slice(&f.to_le_bytes());
                }
                ValueTag::Vector
            }
            Value::DictRef { dict_id } => {
                out.extend_from_slice(&dict_id.to_le_bytes());
                ValueTag::DictRef
            }
            Value::CasRef { hash } => {
                out.extend_from_slice(hash);
                ValueTag::CasRef
            }
            Value::ColumnarRef => ValueTag::ColumnarRef,
            Value::PgScalar(s) => {
                let encoded = bincode_strict_opts()
                    .serialize(s)
                    .map_err(|e| Error::storage(format!("RowFormatV2 pg_scalar encode error: {e}")))?;
                out.extend_from_slice(&encoded);
                ValueTag::PgScalar
            }
        };

        if let Some(slot) = out.get_mut(tags_start + idx) {
            *slot = tag as u8;
        }
        let payload_len = out.len().saturating_sub(header_len);
        let end_u32 = u32::try_from(payload_len)
            .map_err(|_| Error::storage("RowFormatV2 payload exceeds u32::MAX"))?;
        let off = offsets_start + idx * 4;
        if let Some(dst) = out.get_mut(off..off + 4) {
            dst.copy_from_slice(&end_u32.to_le_bytes());
        }
    }
    Ok(out)
}

/// Decode a `RowFormatV2` record into a `Tuple`.
pub fn decode_tuple_v2(bytes: &[u8]) -> Result<Tuple> {
    let row = RowV2Ref::parse(bytes).ok_or_else(|| Error::storage("Invalid RowFormatV2 header"))?;
    let mut values = Vec::with_capacity(row.ncols());
    for col_idx in 0..row.ncols() {
        let val = row
            .decode_column(col_idx)
            .ok_or_else(|| Error::storage(format!("Invalid RowFormatV2 column {col_idx}")))?;
        values.push(val);
    }
    Ok(Tuple {
        values,
        row_id: None,
        branch_id: None,
    })
}

/// Dual-read helper supporting both `RowFormatV1` (`bincode`) and `RowFormatV2`.
#[inline]
pub fn decode_row_auto(bytes: &[u8]) -> Result<Tuple> {
    if is_v2_row(bytes) {
        decode_tuple_v2(bytes)
    } else {
        bincode::deserialize(bytes).map_err(|e| Error::storage(format!("Failed to deserialize tuple: {e}")))
    }
}

/// Dual-read helper returning `bincode::Result<Tuple>` for call sites expecting `bincode::Result`.
#[inline]
pub(crate) fn decode_row_auto_bincode(bytes: &[u8]) -> bincode::Result<Tuple> {
    if is_v2_row(bytes) {
        decode_tuple_v2(bytes).map_err(|e| Box::new(bincode::ErrorKind::Custom(e.to_string())))
    } else {
        bincode::deserialize(bytes)
    }
}

/// Encode `tuple` as `RowFormatV2` when `use_v2` is true, else `RowFormatV1` (`bincode`).
#[inline]
pub fn encode_row_for_storage(tuple: &Tuple, use_v2: bool) -> Result<Vec<u8>> {
    if use_v2 {
        encode_tuple_v2(tuple)
    } else {
        bincode::serialize(tuple).map_err(|e| Error::storage(format!("Failed to serialize tuple: {e}")))
    }
}

pub(crate) fn decode_v2_prefix(
    bytes: &[u8],
    prefix_len: usize,
    total_cols: usize,
    missing: Option<&MissingValues>,
) -> bincode::Result<Tuple> {
    let row = RowV2Ref::parse(bytes)
        .ok_or_else(|| Box::new(bincode::ErrorKind::Custom("Invalid RowFormatV2 header".to_string())))?;
    let mut values = Vec::with_capacity(total_cols.max(prefix_len));
    let decode_limit = prefix_len.min(row.ncols());
    for col_idx in 0..decode_limit {
        let v = row.decode_column(col_idx).ok_or_else(|| {
            Box::new(bincode::ErrorKind::Custom(format!(
                "Invalid RowFormatV2 column {col_idx}"
            )))
        })?;
        values.push(v);
    }
    if let Some(missing) = missing {
        while values.len() < prefix_len.min(total_cols) {
            let col = values.len();
            values.push(missing.value(col).clone());
        }
    }
    while values.len() < total_cols {
        values.push(Value::Null);
    }
    Ok(Tuple {
        values,
        row_id: None,
        branch_id: None,
    })
}

pub(crate) fn decode_v2_columns(
    bytes: &[u8],
    columns: &[usize],
    total_cols: usize,
    missing: Option<&MissingValues>,
) -> bincode::Result<Tuple> {
    let row = RowV2Ref::parse(bytes)
        .ok_or_else(|| Box::new(bincode::ErrorKind::Custom("Invalid RowFormatV2 header".to_string())))?;
    let mut values = vec![Value::Null; total_cols];
    for &col_idx in columns {
        let val = if col_idx < row.ncols() {
            row.decode_column(col_idx).ok_or_else(|| {
                Box::new(bincode::ErrorKind::Custom(format!(
                    "Invalid RowFormatV2 column {col_idx}"
                )))
            })?
        } else if let Some(m) = missing {
            m.value(col_idx).clone()
        } else {
            Value::Null
        };
        if let Some(slot) = values.get_mut(col_idx) {
            *slot = val;
        }
    }
    Ok(Tuple {
        values,
        row_id: None,
        branch_id: None,
    })
}

pub(crate) fn decode_v2_column_values_into(
    bytes: &[u8],
    columns: &[usize],
    missing: Option<&MissingValues>,
    out: &mut Vec<Value>,
) -> bincode::Result<()> {
    let row = RowV2Ref::parse(bytes)
        .ok_or_else(|| Box::new(bincode::ErrorKind::Custom("Invalid RowFormatV2 header".to_string())))?;
    out.clear();
    out.reserve(columns.len());
    for &col_idx in columns {
        let val = if col_idx < row.ncols() {
            row.decode_column(col_idx).ok_or_else(|| {
                Box::new(bincode::ErrorKind::Custom(format!(
                    "Invalid RowFormatV2 column {col_idx}"
                )))
            })?
        } else if let Some(m) = missing {
            m.value(col_idx).clone()
        } else {
            Value::Null
        };
        out.push(val);
    }
    Ok(())
}

#[inline]
fn read_v2_numeric_col(row: &RowV2Ref<'_>, col_idx: usize, missing: Option<&MissingValues>) -> Option<DecodedNumericValue> {
    if col_idx >= row.ncols() {
        return match missing {
            Some(m) => m.numeric(col_idx),
            None => Some(DecodedNumericValue::Null),
        };
    }
    let (tag, slice) = row.column_raw(col_idx)?;
    match tag {
        ValueTag::Null => Some(DecodedNumericValue::Null),
        ValueTag::Int2 => Some(DecodedNumericValue::Int(i64::from(i16::from_le_bytes(
            slice.try_into().ok()?,
        )))),
        ValueTag::Int4 => Some(DecodedNumericValue::Int(i64::from(i32::from_le_bytes(
            slice.try_into().ok()?,
        )))),
        ValueTag::Int8 => Some(DecodedNumericValue::Int(i64::from_le_bytes(
            slice.try_into().ok()?,
        ))),
        ValueTag::Float4 => Some(DecodedNumericValue::Float(f64::from(f32::from_le_bytes(
            slice.try_into().ok()?,
        )))),
        ValueTag::Float8 => Some(DecodedNumericValue::Float(f64::from_le_bytes(
            slice.try_into().ok()?,
        ))),
        _ => None,
    }
}

pub(crate) fn decode_v2_numeric_column_values_into(
    bytes: &[u8],
    columns: &[usize],
    missing: Option<&MissingValues>,
    out: &mut Vec<DecodedNumericValue>,
) -> Option<()> {
    let row = RowV2Ref::parse(bytes)?;
    out.clear();
    out.reserve(columns.len());
    for &col_idx in columns {
        out.push(read_v2_numeric_col(&row, col_idx, missing)?);
    }
    Some(())
}

pub(crate) fn decode_v2_numeric_column_value(
    bytes: &[u8],
    column: usize,
    missing: Option<&MissingValues>,
) -> Option<DecodedNumericValue> {
    let row = RowV2Ref::parse(bytes)?;
    read_v2_numeric_col(&row, column, missing)
}

pub(crate) fn v2_string_column_eq(
    bytes: &[u8],
    column: usize,
    expected: &str,
    missing: Option<&MissingValues>,
) -> Option<bool> {
    let row = RowV2Ref::parse(bytes)?;
    if column >= row.ncols() {
        return match missing.map(|m| m.value(column)) {
            None | Some(Value::Null) => Some(false),
            Some(Value::String(s)) => Some(s == expected),
            Some(_) => None,
        };
    }
    let (tag, slice) = row.column_raw(column)?;
    match tag {
        ValueTag::Null => Some(false),
        ValueTag::String => Some(slice == expected.as_bytes()),
        _ => None,
    }
}

pub(crate) fn decode_v2_text_and_int_columns<'a>(
    bytes: &'a [u8],
    text_column: usize,
    int_column: usize,
    missing: Option<&'a MissingValues>,
) -> Option<(Option<&'a str>, Option<i64>)> {
    if text_column == int_column {
        return None;
    }
    let row = RowV2Ref::parse(bytes)?;
    let text = if text_column >= row.ncols() {
        match missing.map(|m| m.value(text_column)) {
            None | Some(Value::Null) => None,
            Some(Value::String(s)) => Some(s.as_str()),
            Some(_) => return None,
        }
    } else {
        let (tag, slice) = row.column_raw(text_column)?;
        match tag {
            ValueTag::Null => None,
            ValueTag::String => Some(std::str::from_utf8(slice).ok()?),
            _ => return None,
        }
    };
    let int = match read_v2_numeric_col(&row, int_column, missing)? {
        DecodedNumericValue::Null => None,
        DecodedNumericValue::Int(v) => Some(v),
        DecodedNumericValue::Float(_) => return None,
    };
    Some((text, int))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn row_format_v2_round_trips_all_value_types() {
        let uuid = uuid::Uuid::new_v4();
        let date = chrono::NaiveDate::from_ymd_opt(2026, 5, 17).unwrap();
        let time = chrono::NaiveTime::from_hms_micro_opt(12, 34, 56, 789).unwrap();
        let ts = chrono::Utc::now();
        let tuple = Tuple::new(vec![
            Value::Null,
            Value::Boolean(false),
            Value::Boolean(true),
            Value::Int2(-42),
            Value::Int4(123_456),
            Value::Int8(-9_876_543_210),
            Value::Float4(1.5),
            Value::Float8(2.75),
            Value::Numeric("12345.6789".to_string()),
            Value::String("hello-v2".to_string()),
            Value::Bytes(vec![1, 2, 3, 255]),
            Value::Uuid(uuid),
            Value::Date(date),
            Value::Time(time),
            Value::Timestamp(ts),
            Value::Interval(60_000_000),
            Value::Json("{\"k\":1}".to_string()),
            Value::Array(vec![Value::Int4(1), Value::String("x".to_string())]),
            Value::Vector(vec![0.5, -1.25]),
            Value::DictRef { dict_id: 77 },
            Value::CasRef { hash: [9u8; 32] },
            Value::ColumnarRef,
        ]);

        let encoded = encode_tuple_v2(&tuple).unwrap();
        assert!(is_v2_row(&encoded));
        assert!(is_valid_v2_row(&encoded));
        let decoded = decode_row_auto(&encoded).unwrap();
        assert_eq!(decoded.values, tuple.values);
        assert!(super::super::tde::value_is_recognisable_plaintext(
            b"data:t:1",
            &encoded,
        ));
    }

    #[test]
    fn row_format_v2_never_collides_with_two_col_v1_bincode() {
        let two_col = Tuple::new(vec![Value::Int4(10), Value::String("abc".to_string())]);
        let v1_bytes = bincode::serialize(&two_col).unwrap();
        assert!(!is_v2_row(&v1_bytes));
        assert!(!is_valid_v2_row(&v1_bytes));
        assert_eq!(decode_row_auto(&v1_bytes).unwrap().values, two_col.values);

        let v2_bytes = encode_tuple_v2(&two_col).unwrap();
        assert!(is_v2_row(&v2_bytes));
        assert_eq!(decode_row_auto(&v2_bytes).unwrap().values, two_col.values);
    }

    #[test]
    fn row_format_v2_zero_copy_projections_and_tde_validation() {
        let tuple = Tuple::new(vec![
            Value::Int4(7),
            Value::String("alpha".to_string()),
            Value::Int8(900),
            Value::Float8(3.5),
        ]);
        let encoded = encode_tuple_v2(&tuple).unwrap();

        let pref = decode_v2_prefix(&encoded, 2, 4, None).unwrap();
        assert_eq!(
            pref.values,
            vec![
                Value::Int4(7),
                Value::String("alpha".to_string()),
                Value::Null,
                Value::Null
            ]
        );

        let proj = decode_v2_columns(&encoded, &[1, 3], 4, None).unwrap();
        assert_eq!(
            proj.values,
            vec![
                Value::Null,
                Value::String("alpha".to_string()),
                Value::Null,
                Value::Float8(3.5)
            ]
        );

        let mut vals = Vec::new();
        decode_v2_column_values_into(&encoded, &[2, 0], None, &mut vals).unwrap();
        assert_eq!(vals, vec![Value::Int8(900), Value::Int4(7)]);

        assert_eq!(v2_string_column_eq(&encoded, 1, "alpha", None), Some(true));
        assert_eq!(v2_string_column_eq(&encoded, 1, "beta", None), Some(false));
        assert_eq!(
            decode_v2_text_and_int_columns(&encoded, 1, 2, None),
            Some((Some("alpha"), Some(900)))
        );

        let mut nums = Vec::new();
        decode_v2_numeric_column_values_into(&encoded, &[0, 2, 3], None, &mut nums).unwrap();
        assert_eq!(
            nums,
            vec![
                DecodedNumericValue::Int(7),
                DecodedNumericValue::Int(900),
                DecodedNumericValue::Float(3.5)
            ]
        );

        // Corrupt tail fails strict validation.
        let mut corrupt = encoded.clone();
        corrupt.pop();
        assert!(!is_valid_v2_row(&corrupt));
        assert!(!super::super::tde::value_is_recognisable_plaintext(
            b"data:t:1",
            &corrupt,
        ));
    }
}
