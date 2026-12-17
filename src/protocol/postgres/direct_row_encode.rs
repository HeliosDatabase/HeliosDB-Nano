//! Zero-allocation mixed binary/text PostgreSQL `DataRow` frame encoder.
//!
//! Writes `'D'` + backpatched frame length + column count + encoded payloads
//! straight into `handler.write_buf: BytesMut`, avoiding per-column `Vec<u8>`
//! and per-row `Vec<Option<Vec<u8>>>` heap allocations on hot binary (`format = 1`)
//! and text (`format = 0`) OLTP paths while preserving exact PGWire validation
//! (`22P03` invalid binary representation, `54000` 1 GiB max row size).

use bytes::{BufMut, BytesMut};

use super::codec::{encode_binary, ColumnCodec, INVALID_BINARY_REPRESENTATION_MARKER};
use super::handler::is_declared_ts_column;
use crate::session::scoped::WireFormatSettings;
use crate::{DataType, Error, Result, Tuple, Value};

const MAX_WIRE_ROW_BYTES: usize = (1usize << 30) - 1;
const PG_EPOCH_UNIX_MICROS: i64 = 946_684_800_000_000;

#[inline]
fn pg_epoch_date() -> Option<chrono::NaiveDate> {
    chrono::NaiveDate::from_ymd_opt(2000, 1, 1)
}

#[inline]
fn patch_i32_be(buf: &mut BytesMut, pos: usize, val: i32) {
    if let Some(slot) = buf.get_mut(pos..pos + 4) {
        slot.copy_from_slice(&val.to_be_bytes());
    }
}

#[inline]
fn refuse_binary(value: &Value, codec: &ColumnCodec) -> Error {
    Error::query_execution(format!(
        "{INVALID_BINARY_REPRESENTATION_MARKER}: a {} value cannot be sent as {} (OID {}) in binary format",
        value.data_type(),
        codec.data_type,
        codec.oid
    ))
}

#[inline]
fn write_binary_len_and_slice(buf: &mut BytesMut, bytes: &[u8]) {
    buf.put_i32(bytes.len() as i32);
    buf.put_slice(bytes);
}

fn write_binary_cell(buf: &mut BytesMut, value: &Value, codec: &ColumnCodec) -> Result<()> {
    match &codec.data_type {
        DataType::Boolean => match value {
            Value::Boolean(b) => {
                buf.put_i32(1);
                buf.put_u8(u8::from(*b));
                Ok(())
            }
            _ => Err(refuse_binary(value, codec)),
        },
        DataType::Int2 => {
            let n = match value {
                Value::Int2(i) => *i,
                Value::Int4(i) => i16::try_from(*i).map_err(|_| refuse_binary(value, codec))?,
                Value::Int8(i) => i16::try_from(*i).map_err(|_| refuse_binary(value, codec))?,
                _ => return Err(refuse_binary(value, codec)),
            };
            buf.put_i32(2);
            buf.put_i16(n);
            Ok(())
        }
        DataType::Int4 => {
            let n = match value {
                Value::Int2(i) => i32::from(*i),
                Value::Int4(i) => *i,
                Value::Int8(i) => i32::try_from(*i).map_err(|_| refuse_binary(value, codec))?,
                _ => return Err(refuse_binary(value, codec)),
            };
            buf.put_i32(4);
            buf.put_i32(n);
            Ok(())
        }
        DataType::Int8 => {
            let n = match value {
                Value::Int2(i) => i64::from(*i),
                Value::Int4(i) => i64::from(*i),
                Value::Int8(i) => *i,
                _ => return Err(refuse_binary(value, codec)),
            };
            buf.put_i32(8);
            buf.put_i64(n);
            Ok(())
        }
        DataType::Float4 => {
            let f = match value {
                Value::Float4(f) => *f,
                Value::Float8(f) => *f as f32,
                Value::Int2(i) => f32::from(*i),
                Value::Int4(i) => *i as f32,
                Value::Int8(i) => *i as f32,
                _ => return Err(refuse_binary(value, codec)),
            };
            buf.put_i32(4);
            buf.put_slice(&f.to_be_bytes());
            Ok(())
        }
        DataType::Float8 => {
            let f = match value {
                Value::Float4(f) => f64::from(*f),
                Value::Float8(f) => *f,
                Value::Int2(i) => f64::from(*i),
                Value::Int4(i) => f64::from(*i),
                Value::Int8(i) => *i as f64,
                _ => return Err(refuse_binary(value, codec)),
            };
            buf.put_i32(8);
            buf.put_slice(&f.to_be_bytes());
            Ok(())
        }
        DataType::Text | DataType::Varchar(_) => match value {
            Value::String(s) | Value::Json(s) => {
                write_binary_len_and_slice(buf, s.as_bytes());
                Ok(())
            }
            _ => Err(refuse_binary(value, codec)),
        },
        DataType::Char(_) => match value {
            Value::String(s) => {
                write_binary_len_and_slice(buf, s.as_bytes());
                Ok(())
            }
            _ => Err(refuse_binary(value, codec)),
        },
        DataType::Bytea => match value {
            Value::Bytes(b) => {
                write_binary_len_and_slice(buf, b);
                Ok(())
            }
            _ => Err(refuse_binary(value, codec)),
        },
        DataType::Uuid => match value {
            Value::Uuid(u) => {
                write_binary_len_and_slice(buf, u.as_bytes());
                Ok(())
            }
            Value::String(s) => {
                let u = uuid::Uuid::parse_str(s).map_err(|_| refuse_binary(value, codec))?;
                write_binary_len_and_slice(buf, u.as_bytes());
                Ok(())
            }
            _ => Err(refuse_binary(value, codec)),
        },
        DataType::Date => match (pg_epoch_date(), value) {
            (Some(epoch), Value::Date(d)) => {
                let days = i32::try_from(d.signed_duration_since(epoch).num_days())
                    .map_err(|_| refuse_binary(value, codec))?;
                buf.put_i32(4);
                buf.put_i32(days);
                Ok(())
            }
            (Some(epoch), Value::Timestamp(ts)) => {
                let days = i32::try_from(ts.date_naive().signed_duration_since(epoch).num_days())
                    .map_err(|_| refuse_binary(value, codec))?;
                buf.put_i32(4);
                buf.put_i32(days);
                Ok(())
            }
            _ => Err(refuse_binary(value, codec)),
        },
        DataType::Timestamp | DataType::Timestamptz => match value {
            Value::Timestamp(ts) => {
                let micros = ts
                    .timestamp_micros()
                    .checked_sub(PG_EPOCH_UNIX_MICROS)
                    .ok_or_else(|| refuse_binary(value, codec))?;
                buf.put_i32(8);
                buf.put_i64(micros);
                Ok(())
            }
            _ => {
                let encoded = encode_binary(value, codec)?;
                write_binary_len_and_slice(buf, &encoded);
                Ok(())
            }
        },
        _ => {
            let encoded = encode_binary(value, codec)?;
            write_binary_len_and_slice(buf, &encoded);
            Ok(())
        }
    }
}

fn write_text_cell_default(
    buf: &mut BytesMut,
    value: &Value,
    codec: Option<&ColumnCodec>,
    itoa_buf: &mut itoa::Buffer,
    ryu_buf: &mut ryu::Buffer,
) {
    match value {
        Value::Null => buf.put_i32(-1),
        Value::Boolean(b) => {
            buf.put_i32(1);
            buf.put_u8(if *b { b't' } else { b'f' });
        }
        Value::Int2(i) => {
            let s = itoa_buf.format(*i);
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::Int4(i) => {
            let s = itoa_buf.format(*i);
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::Int8(i) => {
            let s = itoa_buf.format(*i);
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::Float4(f) => {
            let s = ryu_buf.format(*f);
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::Float8(f) => {
            let s = ryu_buf.format(*f);
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::String(s) | Value::Numeric(s) => write_binary_len_and_slice(buf, s.as_bytes()),
        Value::Bytes(b) => {
            let hex = hex::encode(b);
            buf.put_i32((2 + hex.len()) as i32);
            buf.put_slice(b"\\x");
            buf.put_slice(hex.as_bytes());
        }
        Value::Json(j) => {
            let is_ts = is_declared_ts_column(codec.map(|c| &c.data_type));
            if is_ts {
                let s = crate::sql::evaluator::fts_value_to_pg_text(value);
                write_binary_len_and_slice(buf, s.as_bytes());
            } else {
                write_binary_len_and_slice(buf, j.as_bytes());
            }
        }
        Value::Uuid(u) => {
            let mut ubuf = uuid::Uuid::encode_buffer();
            let s = u.hyphenated().encode_lower(&mut ubuf);
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::Date(d) => {
            let s = d.format("%Y-%m-%d").to_string();
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::Time(t) => {
            let s = t.format("%H:%M:%S%.6f").to_string();
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::Timestamp(ts) => {
            let s = ts.naive_utc().format("%Y-%m-%d %H:%M:%S%.6f").to_string();
            let suffix = if matches!(codec.map(|c| &c.data_type), Some(DataType::Timestamptz)) {
                "+00"
            } else {
                ""
            };
            buf.put_i32((s.len() + suffix.len()) as i32);
            buf.put_slice(s.as_bytes());
            buf.put_slice(suffix.as_bytes());
        }
        Value::Interval(micros) => {
            let total_secs = micros / 1_000_000;
            let days = total_secs / 86400;
            let hours = (total_secs % 86400) / 3600;
            let mins = (total_secs % 3600) / 60;
            let secs = total_secs % 60;
            let s = if days > 0 {
                format!("{days} days {hours:02}:{mins:02}:{secs:02}")
            } else {
                format!("{hours:02}:{mins:02}:{secs:02}")
            };
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::Array(arr) => {
            let s = super::wire_types::array_text(arr);
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::Vector(v) => {
            let val_length_pos = buf.len();
            buf.put_i32(0);
            buf.put_u8(b'[');
            for (i, x) in v.iter().enumerate() {
                if i > 0 {
                    buf.put_u8(b',');
                }
                let s = ryu_buf.format(*x);
                buf.put_slice(s.as_bytes());
            }
            buf.put_u8(b']');
            let val_len = (buf.len().saturating_sub(val_length_pos).saturating_sub(4)) as i32;
            patch_i32_be(buf, val_length_pos, val_len);
        }
        Value::DictRef { dict_id } => {
            let s = itoa_buf.format(*dict_id);
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::CasRef { hash } => {
            let s = hex::encode(hash);
            write_binary_len_and_slice(buf, s.as_bytes());
        }
        Value::ColumnarRef => {
            write_binary_len_and_slice(buf, b"<columnar>");
        }
        Value::PgScalar(s) => {
            let text = s.0.to_pg_text();
            write_binary_len_and_slice(buf, text.as_bytes());
        }
    }
}

/// Encode a full `DataRow` frame (supporting mixed text/binary column formats)
/// directly into `buf` with zero per-cell heap allocations for standard types.
/// On cell refusal (`22P03` or row > 1 GiB), rolls back `buf` to its entry length
/// so partial garbage is never sent over the stream.
pub(super) fn encode_data_row_with_formats_direct(
    buf: &mut BytesMut,
    row: &Tuple,
    plan: &[ColumnCodec],
    nondefault_wf: Option<&WireFormatSettings>,
    itoa_buf: &mut itoa::Buffer,
    ryu_buf: &mut ryu::Buffer,
) -> Result<()> {
    if row.values.len() != plan.len() {
        return Err(crate::storage::row_shape::refuse_mismatched_row(
            row.values.len(),
            plan.len(),
        ));
    }
    let frame_start = buf.len();
    buf.put_u8(b'D');
    let length_pos = buf.len();
    buf.put_i32(0);
    buf.put_i16(row.values.len() as i16);

    for (val, codec) in row.values.iter().zip(plan) {
        if matches!(val, Value::Null) {
            buf.put_i32(-1);
        } else if codec.format == 1 {
            if let Err(err) = write_binary_cell(buf, val, codec) {
                buf.truncate(frame_start);
                return Err(err);
            }
        } else if let Some(wf) = nondefault_wf {
            match super::wire_format::format_value_text_with_settings(val, Some(codec), wf) {
                Some(bytes) => write_binary_len_and_slice(buf, &bytes),
                None => buf.put_i32(-1),
            }
        } else {
            write_text_cell_default(buf, val, Some(codec), itoa_buf, ryu_buf);
        }
    }

    let msg_len = buf.len().saturating_sub(length_pos);
    if msg_len > MAX_WIRE_ROW_BYTES {
        buf.truncate(frame_start);
        return Err(Error::sql_state(
            "54000",
            format!("row is too big ({msg_len} bytes, maximum {MAX_WIRE_ROW_BYTES})"),
        ));
    }
    patch_i32_be(buf, length_pos, msg_len as i32);
    Ok(())
}
