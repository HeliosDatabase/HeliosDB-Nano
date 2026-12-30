//! PostgreSQL binary `COPY` wire codec (`FORMAT binary`, `PGCOPY\n\xff\r\n\0`).
//!
//! Implements both `COPY ... TO STDOUT WITH (FORMAT binary)` encoding and
//! incremental streaming `COPY ... FROM STDIN WITH (FORMAT binary)` decoding
//! across arbitrary `CopyData` frame boundaries, bounded by `max_rows` and
//! `max_record_bytes`.

use super::codec::{datatype_has_binary_result, encode_binary, ColumnCodec, TextForm};
use super::handler::{datatype_to_oid, datatype_to_size, single_value_to_pg_text};
use super::prepared::decode_parameter;
use crate::{DataType, Result, Schema, Tuple, Value};

/// PostgreSQL binary COPY file signature (`PGCOPY\n\377\r\n\0`, 11 bytes).
pub(super) const PGCOPY_SIGNATURE: &[u8; 11] = b"PGCOPY\n\xff\r\n\0";

/// Total fixed header size: 11-byte signature + 4-byte flags + 4-byte extension length.
const HEADER_FIXED_LEN: usize = 19;

/// Flags bit 16: per-tuple OID column is included before field count / fields.
const FLAG_OIDS_INCLUDED: u32 = 0x0001_0000;

/// Bits 16..31 carry critical format flags (PostgreSQL `copyfromparse.c`).
const CRITICAL_FLAGS_MASK: u32 = 0xFFFF_0000;

/// Structured wire error returned by the binary COPY codec.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CopyBinaryError {
    pub code: &'static str,
    pub message: String,
}

impl CopyBinaryError {
    fn bad_format(msg: impl Into<String>) -> Self {
        Self {
            code: "22P04",
            message: msg.into(),
        }
    }

    fn invalid_binary(msg: impl Into<String>) -> Self {
        Self {
            code: "22P03",
            message: msg.into(),
        }
    }

    fn unsupported(msg: impl Into<String>) -> Self {
        Self {
            code: "0A000",
            message: msg.into(),
        }
    }

    fn limit_exceeded(msg: impl Into<String>) -> Self {
        Self {
            code: "54000",
            message: msg.into(),
        }
    }
}

/// Build per-column binary codecs for `COPY ... TO STDOUT WITH (FORMAT binary)`.
pub(super) fn binary_output_codecs(schema: &Schema) -> Vec<ColumnCodec> {
    schema
        .columns
        .iter()
        .map(|col| ColumnCodec {
            data_type: col.data_type.clone(),
            oid: datatype_to_oid(&col.data_type),
            size: datatype_to_size(&col.data_type),
            format: 1,
            text: if matches!(col.data_type, DataType::Timestamptz) {
                TextForm::TimestamptzUtc
            } else {
                TextForm::Natural
            },
        })
        .collect()
}

/// Encode the 19-byte binary COPY header (`PGCOPY` signature + flags=0 + ext_len=0).
pub(super) fn encode_binary_header() -> Vec<u8> {
    let mut out = Vec::with_capacity(HEADER_FIXED_LEN);
    out.extend_from_slice(PGCOPY_SIGNATURE);
    out.extend_from_slice(&0i32.to_be_bytes());
    out.extend_from_slice(&0i32.to_be_bytes());
    out
}

/// Encode the 2-byte binary COPY trailer (`-1i16` = `0xFFFF`).
pub(super) fn encode_binary_trailer() -> Vec<u8> {
    (-1i16).to_be_bytes().to_vec()
}

/// Encode a single tuple in PostgreSQL binary COPY format (`[ncols: i16]` + `[len: i32][bytes]*`).
pub(super) fn encode_binary_tuple(row: &Tuple, codecs: &[ColumnCodec]) -> Result<Vec<u8>> {
    if row.values.len() != codecs.len() {
        return Err(crate::storage::row_shape::refuse_mismatched_row(
            row.values.len(),
            codecs.len(),
        ));
    }
    let ncols = i16::try_from(codecs.len())
        .map_err(|_| crate::Error::query_execution("COPY binary tuple exceeds maximum column count (32767)"))?;
    let mut out = Vec::with_capacity(2 + codecs.len() * 12);
    out.extend_from_slice(&ncols.to_be_bytes());

    for (val, codec) in row.values.iter().zip(codecs.iter()) {
        if matches!(val, Value::Null) {
            out.extend_from_slice(&(-1i32).to_be_bytes());
            continue;
        }
        let payload = if datatype_has_binary_result(&codec.data_type) {
            encode_binary(val, codec)?
        } else {
            single_value_to_pg_text(val, Some(codec)).unwrap_or_default()
        };
        if payload.len() >= (1usize << 30) {
            return Err(crate::Error::sql_state(
                "54000",
                format!(
                    "COPY binary field size ({}) exceeds maximum allowed size (1073741823)",
                    payload.len()
                ),
            ));
        }
        let len_i32 = i32::try_from(payload.len())
            .map_err(|_| crate::Error::sql_state("54000", "COPY binary field exceeds i32 length"))?;
        out.extend_from_slice(&len_i32.to_be_bytes());
        out.extend_from_slice(&payload);
    }

    if out.len() >= (1usize << 30) {
        return Err(crate::Error::sql_state(
            "54000",
            format!("row is too big ({} bytes, maximum 1073741823)", out.len()),
        ));
    }
    Ok(out)
}

#[derive(Debug, Clone)]
enum DecoderStage {
    Header,
    HeaderExt { remaining: usize },
    TupleStart,
    TupleOid,
    FieldHeader { col_idx: usize },
    FieldData { col_idx: usize, len: usize },
    AfterTrailer,
}

/// Incremental streaming decoder for `COPY ... FROM STDIN WITH (FORMAT binary)`.
pub(super) struct BinaryCopyDecoder {
    col_types: Vec<DataType>,
    col_oids: Vec<i32>,
    max_rows: usize,
    max_record_bytes: usize,
    buf: Vec<u8>,
    cursor: usize,
    stage: DecoderStage,
    has_oids: bool,
    current_row: Vec<Value>,
    current_row_bytes: usize,
    rows: Vec<Vec<Value>>,
    buffered_bytes: usize,
    error: Option<CopyBinaryError>,
}

impl BinaryCopyDecoder {
    pub(super) fn new(col_types: Vec<DataType>, max_rows: usize, max_record_bytes: usize) -> Self {
        let col_oids = col_types.iter().map(datatype_to_oid).collect();
        let cap = col_types.len();
        Self {
            col_types,
            col_oids,
            max_rows,
            max_record_bytes,
            buf: Vec::new(),
            cursor: 0,
            stage: DecoderStage::Header,
            has_oids: false,
            current_row: Vec::with_capacity(cap),
            current_row_bytes: 0,
            rows: Vec::new(),
            buffered_bytes: 0,
            error: None,
        }
    }

    fn available(&self) -> &[u8] {
        self.buf.get(self.cursor..).unwrap_or(&[])
    }

    fn consume(&mut self, n: usize) {
        self.cursor = self.cursor.saturating_add(n);
        if self.cursor >= 4096 && self.cursor * 2 >= self.buf.len() {
            self.buf.drain(..self.cursor);
            self.cursor = 0;
        }
    }

    fn read_i16(&mut self) -> Option<i16> {
        let avail = self.available();
        let bytes: [u8; 2] = avail.get(..2)?.try_into().ok()?;
        self.consume(2);
        Some(i16::from_be_bytes(bytes))
    }

    fn read_i32(&mut self) -> Option<i32> {
        let avail = self.available();
        let bytes: [u8; 4] = avail.get(..4)?.try_into().ok()?;
        self.consume(4);
        Some(i32::from_be_bytes(bytes))
    }

    fn fail(&mut self, err: CopyBinaryError) {
        self.error = Some(err);
        self.rows.clear();
        self.buffered_bytes = 0;
        self.current_row.clear();
        self.buf.clear();
        self.cursor = 0;
    }

    /// Push one `CopyData` payload chunk into the decoder.
    pub(super) fn push(&mut self, chunk: &[u8]) {
        if self.error.is_some() || chunk.is_empty() {
            return;
        }
        self.buf.extend_from_slice(chunk);
        self.advance();
    }

    fn advance(&mut self) {
        while self.error.is_none() {
            match self.stage.clone() {
                DecoderStage::Header => {
                    let avail = self.available();
                    if avail.len() < HEADER_FIXED_LEN {
                        break;
                    }
                    let sig = avail.get(..11).unwrap_or(&[]);
                    if sig != PGCOPY_SIGNATURE {
                        self.fail(CopyBinaryError::bad_format("COPY file signature not recognized"));
                        return;
                    }
                    let flags_bytes: [u8; 4] = match avail.get(11..15).and_then(|s| s.try_into().ok()) {
                        Some(b) => b,
                        None => break,
                    };
                    let ext_bytes: [u8; 4] = match avail.get(15..19).and_then(|s| s.try_into().ok()) {
                        Some(b) => b,
                        None => break,
                    };
                    self.consume(HEADER_FIXED_LEN);

                    let flags = i32::from_be_bytes(flags_bytes) as u32;
                    let unknown_critical = (flags & CRITICAL_FLAGS_MASK) & !FLAG_OIDS_INCLUDED;
                    if unknown_critical != 0 {
                        self.fail(CopyBinaryError::unsupported(format!(
                            "COPY file signature has unrecognized critical flags ({flags:#010x})"
                        )));
                        return;
                    }
                    self.has_oids = (flags & FLAG_OIDS_INCLUDED) != 0;

                    let ext_len_i32 = i32::from_be_bytes(ext_bytes);
                    let Ok(ext_len) = usize::try_from(ext_len_i32) else {
                        self.fail(CopyBinaryError::bad_format(
                            "COPY binary header extension length cannot be negative",
                        ));
                        return;
                    };
                    if self.max_record_bytes > 0 && ext_len > self.max_record_bytes {
                        self.fail(CopyBinaryError::limit_exceeded(format!(
                            "COPY binary header extension ({ext_len} bytes) exceeded copy_max_record_bytes ({})",
                            self.max_record_bytes
                        )));
                        return;
                    }
                    self.stage = if ext_len == 0 {
                        DecoderStage::TupleStart
                    } else {
                        DecoderStage::HeaderExt { remaining: ext_len }
                    };
                }
                DecoderStage::HeaderExt { remaining } => {
                    let avail_len = self.available().len();
                    if avail_len == 0 {
                        break;
                    }
                    let step = avail_len.min(remaining);
                    self.consume(step);
                    let left = remaining - step;
                    self.stage = if left == 0 {
                        DecoderStage::TupleStart
                    } else {
                        DecoderStage::HeaderExt { remaining: left }
                    };
                }
                DecoderStage::TupleStart => {
                    let Some(field_count) = self.read_i16() else {
                        break;
                    };
                    if field_count == -1 {
                        self.stage = DecoderStage::AfterTrailer;
                        continue;
                    }
                    if field_count < -1 {
                        self.fail(CopyBinaryError::bad_format(format!(
                            "invalid field count {field_count} in COPY binary data"
                        )));
                        return;
                    }
                    let expected = self.col_types.len();
                    if usize::try_from(field_count).ok() != Some(expected) {
                        self.fail(CopyBinaryError::bad_format(format!(
                            "row field count is {field_count}, expected {expected}"
                        )));
                        return;
                    }
                    self.current_row.clear();
                    self.current_row_bytes = 0;
                    if self.has_oids {
                        self.stage = DecoderStage::TupleOid;
                    } else if expected == 0 {
                        self.push_completed_row();
                    } else {
                        self.stage = DecoderStage::FieldHeader { col_idx: 0 };
                    }
                }
                DecoderStage::TupleOid => {
                    if self.available().len() < 4 {
                        break;
                    }
                    let _oid = self.read_i32();
                    if self.col_types.is_empty() {
                        self.stage = DecoderStage::TupleStart;
                        self.push_completed_row();
                    } else {
                        self.stage = DecoderStage::FieldHeader { col_idx: 0 };
                    }
                }
                DecoderStage::FieldHeader { col_idx } => {
                    let Some(len_i32) = self.read_i32() else {
                        break;
                    };
                    if len_i32 == -1 {
                        self.current_row.push(Value::Null);
                        self.advance_after_field(col_idx);
                        continue;
                    }
                    let Ok(len) = usize::try_from(len_i32) else {
                        self.fail(CopyBinaryError::bad_format(format!(
                            "invalid field size {len_i32} in COPY binary data"
                        )));
                        return;
                    };
                    self.current_row_bytes = self.current_row_bytes.saturating_add(len);
                    if self.max_record_bytes > 0 && self.current_row_bytes > self.max_record_bytes {
                        self.fail(CopyBinaryError::limit_exceeded(format!(
                            "COPY aborted because in-progress record size exceeded copy_max_record_bytes ({})",
                            self.max_record_bytes
                        )));
                        return;
                    }
                    self.stage = DecoderStage::FieldData { col_idx, len };
                }
                DecoderStage::FieldData { col_idx, len } => {
                    let avail = self.available();
                    if avail.len() < len {
                        break;
                    }
                    let data_slice = match avail.get(..len) {
                        Some(s) => s,
                        None => break,
                    };
                    let col_type = self.col_types.get(col_idx).cloned().unwrap_or(DataType::Text);
                    let col_oid = self.col_oids.get(col_idx).copied().unwrap_or(25);
                    let decoded = decode_binary_copy_cell(data_slice, &col_type, col_oid);
                    self.consume(len);
                    match decoded {
                        Ok(val) => {
                            self.current_row.push(val);
                            self.advance_after_field(col_idx);
                        }
                        Err(err) => {
                            self.fail(err);
                            return;
                        }
                    }
                }
                DecoderStage::AfterTrailer => {
                    if !self.available().is_empty() {
                        self.fail(CopyBinaryError::bad_format(
                            "received extra data after COPY binary trailer",
                        ));
                        return;
                    }
                    break;
                }
            }
        }
    }

    fn advance_after_field(&mut self, col_idx: usize) {
        let next = col_idx + 1;
        if next >= self.col_types.len() {
            self.stage = DecoderStage::TupleStart;
            self.push_completed_row();
        } else {
            self.stage = DecoderStage::FieldHeader { col_idx: next };
        }
    }

    pub(super) fn error(&self) -> Option<&CopyBinaryError> {
        self.error.as_ref()
    }

    pub(super) fn buffered_rows(&self) -> usize {
        self.rows.len()
    }

    pub(super) fn buffered_bytes(&self) -> usize {
        self.buffered_bytes
    }

    pub(super) fn take_buffered_rows(&mut self) -> Vec<Vec<Value>> {
        self.buffered_bytes = 0;
        std::mem::take(&mut self.rows)
    }

    fn push_completed_row(&mut self) {
        let completed = std::mem::take(&mut self.current_row);
        self.buffered_bytes = self
            .buffered_bytes
            .saturating_add(32)
            .saturating_add(self.current_row_bytes)
            .saturating_add(completed.len() * 24);
        self.rows.push(completed);
        if self.max_rows > 0 && self.rows.len() > self.max_rows {
            let cap = self.max_rows;
            self.fail(CopyBinaryError::limit_exceeded(format!(
                "COPY aborted because buffered row count exceeded copy_max_buffered_rows ({cap})"
            )));
        }
    }

    /// Finish decoding at `CopyDone` and return the decoded rows or the first error.
    pub(super) fn finish(self) -> std::result::Result<Vec<Vec<Value>>, CopyBinaryError> {
        if let Some(err) = self.error {
            return Err(err);
        }
        match self.stage {
            DecoderStage::AfterTrailer => Ok(self.rows),
            DecoderStage::Header if self.available().is_empty() => Err(CopyBinaryError::bad_format(
                "COPY binary stream is empty (missing PGCOPY header)",
            )),
            _ => Err(CopyBinaryError::bad_format(
                "COPY binary stream ended before 0xffff trailer",
            )),
        }
    }
}

fn decode_binary_copy_cell(
    bytes: &[u8],
    col_type: &DataType,
    col_oid: i32,
) -> std::result::Result<Value, CopyBinaryError> {
    match col_type {
        DataType::Bytea => return Ok(Value::Bytes(bytes.to_vec())),
        DataType::Vector(expected_dim) => {
            // Accept both UTF-8 `[1.0,2.0,...]` (what OID 25 text-advertised vector emits)
            // and pgvector's binary format (`[dim: u16][unused: u16][f32 * dim]`).
            if bytes.first() == Some(&b'[') {
                let s = std::str::from_utf8(bytes).map_err(|e| {
                    CopyBinaryError::invalid_binary(format!("invalid UTF-8 vector in binary COPY ({e})"))
                })?;
                return Ok(Value::String(s.to_string()));
            }
            if bytes.len() >= 4 {
                if let Some((dim_b, rest)) = bytes.split_first_chunk::<2>() {
                    let dim = usize::from(u16::from_be_bytes(*dim_b));
                    let flags = rest
                        .get(..2)
                        .and_then(|b| <[u8; 2]>::try_from(b).ok())
                        .map(u16::from_be_bytes)
                        .unwrap_or(1);
                    if flags == 0 && bytes.len() == 4 + dim * 4 {
                        if *expected_dim > 0 && *expected_dim != dim {
                            return Err(CopyBinaryError::invalid_binary(format!(
                                "expected vector dimension {expected_dim}, got {dim}"
                            )));
                        }
                        let mut floats = Vec::with_capacity(dim);
                        for idx in 0..dim {
                            let off = 4 + idx * 4;
                            let fb: [u8; 4] = bytes
                                .get(off..off + 4)
                                .and_then(|s| s.try_into().ok())
                                .ok_or_else(|| CopyBinaryError::invalid_binary("truncated binary vector"))?;
                            floats.push(f32::from_be_bytes(fb));
                        }
                        return Ok(Value::Vector(floats));
                    }
                }
            }
            let s = std::str::from_utf8(bytes)
                .map_err(|_| CopyBinaryError::invalid_binary("invalid binary representation for vector"))?;
            return Ok(Value::String(s.to_string()));
        }
        _ => {}
    }

    decode_parameter(bytes, 1, col_oid)
        .map_err(|e| CopyBinaryError::invalid_binary(format!("invalid binary representation ({e})")))
}

/// Build a parameterized `INSERT INTO <rel> (<cols>) VALUES ($1, $2), ...` batch
/// and flat parameter vector for a slice of binary-decoded rows. `overriding`: the
/// rows give a `GENERATED ALWAYS` column its value, which COPY stores.
pub(super) fn build_parameterized_insert_batch(
    quoted_rel: &str,
    col_names: &[String],
    overriding: bool,
    rows: &[Vec<Value>],
) -> Option<(String, Vec<Value>)> {
    if rows.is_empty() || col_names.is_empty() {
        return None;
    }
    let quoted_cols: Vec<String> = col_names
        .iter()
        .map(|c| format!("\"{}\"", c.replace('"', "\"\"")))
        .collect();
    let ncols = col_names.len();
    let mut params = Vec::with_capacity(rows.len() * ncols);
    let mut tuples_sql = Vec::with_capacity(rows.len());
    let mut next_idx = 1usize;

    for row in rows {
        let mut placeholders = Vec::with_capacity(ncols);
        for val in row.iter().take(ncols) {
            placeholders.push(format!("${next_idx}"));
            params.push(val.clone());
            next_idx += 1;
        }
        tuples_sql.push(format!("({})", placeholders.join(", ")));
    }

    let clause = if overriding {
        format!(" {}", crate::serial_columns::overriding_system_clause())
    } else {
        String::new()
    };
    let sql = format!(
        "INSERT INTO {} ({}){} VALUES {}",
        quoted_rel,
        quoted_cols.join(", "),
        clause,
        tuples_sql.join(", ")
    );
    Some((sql, params))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::Column;

    #[test]
    fn binary_header_and_tuple_roundtrip_across_every_byte_split() {
        let schema = Schema::new(vec![
            Column::new("id", DataType::Int4),
            Column::new("name", DataType::Text),
            Column::new("raw", DataType::Bytea),
            Column::new("ok", DataType::Boolean),
        ]);
        let codecs = binary_output_codecs(&schema);
        let row1 = Tuple::new(vec![
            Value::Int4(42),
            Value::String("hello\0world".to_string()),
            Value::Bytes(vec![0x00, 0xFF, 0x5C, 0x0A]),
            Value::Boolean(true),
        ]);
        let row2 = Tuple::new(vec![Value::Int4(-7), Value::Null, Value::Null, Value::Boolean(false)]);

        let mut stream = encode_binary_header();
        stream.extend_from_slice(&encode_binary_tuple(&row1, &codecs).unwrap());
        stream.extend_from_slice(&encode_binary_tuple(&row2, &codecs).unwrap());
        stream.extend_from_slice(&encode_binary_trailer());

        // Single chunk AND byte-by-byte streaming must decode identically.
        let types = vec![DataType::Int4, DataType::Text, DataType::Bytea, DataType::Boolean];
        let mut full = BinaryCopyDecoder::new(types.clone(), 0, 0);
        full.push(&stream);
        let expected = full.finish().unwrap();
        assert_eq!(expected.len(), 2);
        assert_eq!(expected[0], row1.values);
        assert_eq!(expected[1], row2.values);

        let mut bytewise = BinaryCopyDecoder::new(types, 0, 0);
        for b in &stream {
            bytewise.push(std::slice::from_ref(b));
        }
        assert_eq!(bytewise.finish().unwrap(), expected);
    }

    #[test]
    fn bad_signature_missing_trailer_and_wrong_arity_are_refused() {
        let mut bad_sig = BinaryCopyDecoder::new(vec![DataType::Int4], 0, 0);
        bad_sig.push(&[0u8; 19]);
        assert_eq!(bad_sig.finish().unwrap_err().code, "22P04");

        let mut missing_trailer = BinaryCopyDecoder::new(vec![DataType::Int4], 0, 0);
        missing_trailer.push(&encode_binary_header());
        assert_eq!(missing_trailer.finish().unwrap_err().code, "22P04");

        let mut wrong_cols = encode_binary_header();
        wrong_cols.extend_from_slice(&2i16.to_be_bytes());
        let mut dec = BinaryCopyDecoder::new(vec![DataType::Int4], 0, 0);
        dec.push(&wrong_cols);
        assert_eq!(dec.finish().unwrap_err().code, "22P04");
    }
}
