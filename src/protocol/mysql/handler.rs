//! MySQL wire protocol handler for HeliosDB Nano.
//!
//! Implements the MySQL protocol v10 (HandshakeV10, COM_QUERY, COM_STMT_*,
//! etc.) on top of Nano's [`EmbeddedDatabase`] API.  All SQL execution is
//! delegated to `EmbeddedDatabase::execute()` / `query_with_columns()`, making
//! this handler dramatically simpler than Full's storage-level implementation.
//!
//! Protocol reference:
//! <https://dev.mysql.com/doc/dev/mysql-server/latest/page_protocol.html>

#![allow(dead_code, unused_variables)]

use bytes::{Buf, BufMut, Bytes, BytesMut};
use sha2::{Digest, Sha256};
use std::collections::HashMap;
use std::io::ErrorKind;
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
#[cfg(unix)]
use tokio::net::UnixStream;
use tracing::{debug, error, info, warn};

use crate::protocol::postgres::timeouts::{ConnectionTimeouts, SessionActivity};
// The one identifier quoter in this crate (`"x"`, doubling an embedded `"`).
// Reused rather than re-spelled so every generated statement quotes the same
// way — see `query_last_serial_id`.
use crate::storage::dump::sql_text::quote_ident as quote_sql_ident;
use crate::{EmbeddedDatabase, Tuple, Value};

mod admin;
mod compat_rewrite;
mod login;
mod session;

// ============================================================================
// Constants
// ============================================================================

const PROTOCOL_VERSION: u8 = 10;
const SERVER_VERSION: &str = concat!("8.0.35-HeliosDB-Nano-", env!("CARGO_PKG_VERSION"));

/// Default character set: utf8mb4_general_ci.
pub(crate) const UTF8MB4_GENERAL_CI: u8 = 45;
/// Binary character set (used for BLOB/BINARY wire columns).
pub(crate) const BINARY_CHARSET: u8 = 63;
/// Default `max_allowed_packet` (64 MiB), matching `vars::MAX_ALLOWED_PACKET`.
pub(crate) const MAX_ALLOWED_PACKET: usize = super::vars::MAX_ALLOWED_PACKET;
/// Maximum payload bytes of a single physical MySQL packet (`2^24 - 1`).
const MAX_PACKET_PAYLOAD: usize = 0x00FF_FFFF;

// ============================================================================
// Capability Flags
// ============================================================================

/// MySQL capability flags (bitmask).
///
/// Reference: <https://dev.mysql.com/doc/dev/mysql-server/latest/group__group__cs__capabilities__flags.html>
#[derive(Debug, Clone, Copy)]
pub struct CapabilityFlags(u32);

impl CapabilityFlags {
    pub const CLIENT_LONG_PASSWORD: u32 = 0x0000_0001;
    pub const CLIENT_FOUND_ROWS: u32 = 0x0000_0002;
    pub const CLIENT_LONG_FLAG: u32 = 0x0000_0004;
    pub const CLIENT_CONNECT_WITH_DB: u32 = 0x0000_0008;
    pub const CLIENT_NO_SCHEMA: u32 = 0x0000_0010;
    pub const CLIENT_COMPRESS: u32 = 0x0000_0020;
    pub const CLIENT_ODBC: u32 = 0x0000_0040;
    pub const CLIENT_LOCAL_FILES: u32 = 0x0000_0080;
    pub const CLIENT_IGNORE_SPACE: u32 = 0x0000_0100;
    pub const CLIENT_PROTOCOL_41: u32 = 0x0000_0200;
    pub const CLIENT_INTERACTIVE: u32 = 0x0000_0400;
    pub const CLIENT_SSL: u32 = 0x0000_0800;
    pub const CLIENT_IGNORE_SIGPIPE: u32 = 0x0000_1000;
    pub const CLIENT_TRANSACTIONS: u32 = 0x0000_2000;
    pub const CLIENT_RESERVED: u32 = 0x0000_4000;
    pub const CLIENT_SECURE_CONNECTION: u32 = 0x0000_8000;
    pub const CLIENT_MULTI_STATEMENTS: u32 = 0x0001_0000;
    pub const CLIENT_MULTI_RESULTS: u32 = 0x0002_0000;
    pub const CLIENT_PS_MULTI_RESULTS: u32 = 0x0004_0000;
    pub const CLIENT_PLUGIN_AUTH: u32 = 0x0008_0000;
    pub const CLIENT_CONNECT_ATTRS: u32 = 0x0010_0000;
    pub const CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA: u32 = 0x0020_0000;
    pub const CLIENT_CAN_HANDLE_EXPIRED_PASSWORDS: u32 = 0x0040_0000;
    pub const CLIENT_SESSION_TRACK: u32 = 0x0080_0000;
    pub const CLIENT_DEPRECATE_EOF: u32 = 0x0100_0000;

    pub fn new(flags: u32) -> Self {
        Self(flags)
    }

    pub fn has(&self, flag: u32) -> bool {
        (self.0 & flag) != 0
    }

    pub fn set(&mut self, flag: u32) {
        self.0 |= flag;
    }

    pub fn clear(&mut self, flag: u32) {
        self.0 &= !flag;
    }

    pub fn as_u32(&self) -> u32 {
        self.0
    }

    /// Sensible server-side defaults. `has_tls` ORs in `CLIENT_SSL` only when
    /// the listener was constructed with TLS configured — a server that
    /// cannot actually upgrade the connection must not advertise the bit.
    pub fn server_default(has_tls: bool) -> Self {
        let base = Self::CLIENT_LONG_PASSWORD
            | Self::CLIENT_FOUND_ROWS
            | Self::CLIENT_LONG_FLAG
            | Self::CLIENT_CONNECT_WITH_DB
            | Self::CLIENT_NO_SCHEMA
            | Self::CLIENT_ODBC
            | Self::CLIENT_LOCAL_FILES
            | Self::CLIENT_IGNORE_SPACE
            | Self::CLIENT_PROTOCOL_41
            | Self::CLIENT_INTERACTIVE
            | Self::CLIENT_IGNORE_SIGPIPE
            | Self::CLIENT_TRANSACTIONS
            | Self::CLIENT_SECURE_CONNECTION
            | Self::CLIENT_MULTI_STATEMENTS
            | Self::CLIENT_MULTI_RESULTS
            | Self::CLIENT_PS_MULTI_RESULTS
            | Self::CLIENT_PLUGIN_AUTH
            | Self::CLIENT_CONNECT_ATTRS
            | Self::CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA
            | Self::CLIENT_SESSION_TRACK
            | Self::CLIENT_DEPRECATE_EOF;
        Self(if has_tls { base | Self::CLIENT_SSL } else { base })
    }
}

// ============================================================================
// Status Flags
// ============================================================================

#[derive(Debug, Clone, Copy)]
pub struct StatusFlags(u16);

impl StatusFlags {
    pub const SERVER_STATUS_IN_TRANS: u16 = 0x0001;
    pub const SERVER_STATUS_AUTOCOMMIT: u16 = 0x0002;
    pub const SERVER_MORE_RESULTS_EXISTS: u16 = 0x0008;
    pub const SERVER_PS_OUT_PARAMS: u16 = 0x1000;

    pub fn new(flags: u16) -> Self {
        Self(flags)
    }

    pub fn has(&self, flag: u16) -> bool {
        (self.0 & flag) != 0
    }

    pub fn set(&mut self, flag: u16) {
        self.0 |= flag;
    }

    pub fn clear(&mut self, flag: u16) {
        self.0 &= !flag;
    }

    pub fn as_u16(&self) -> u16 {
        self.0
    }

    pub fn default_flags() -> Self {
        Self(Self::SERVER_STATUS_AUTOCOMMIT)
    }
}

// ============================================================================
// MySQL Column Types
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq)]
#[repr(u8)]
pub enum ColumnType {
    Decimal = 0x00,
    Tiny = 0x01,
    Short = 0x02,
    Long = 0x03,
    Float = 0x04,
    Double = 0x05,
    Null = 0x06,
    Timestamp = 0x07,
    LongLong = 0x08,
    Int24 = 0x09,
    Date = 0x0a,
    Time = 0x0b,
    DateTime = 0x0c,
    Year = 0x0d,
    VarChar = 0x0f,
    Bit = 0x10,
    Json = 0xf5,
    NewDecimal = 0xf6,
    Blob = 0xfc,
    VarString = 0xfd,
    String = 0xfe,
}

impl ColumnType {
    /// Map a Nano `Value` to the closest MySQL column type.
    fn from_value(v: &Value) -> Self {
        match v {
            Value::Null => ColumnType::Null,
            Value::Boolean(_) => ColumnType::Tiny,
            Value::Int2(_) => ColumnType::Short,
            Value::Int4(_) => ColumnType::Long,
            Value::Int8(_) => ColumnType::LongLong,
            Value::Float4(_) => ColumnType::Float,
            Value::Float8(_) => ColumnType::Double,
            Value::Numeric(_) => ColumnType::NewDecimal,
            Value::String(_) => ColumnType::VarString,
            Value::Bytes(_) => ColumnType::Blob,
            Value::Uuid(_) => ColumnType::VarString,
            Value::Timestamp(_) => ColumnType::Timestamp,
            Value::Date(_) => ColumnType::Date,
            Value::Time(_) => ColumnType::Time,
            Value::Interval(_) => ColumnType::VarString,
            Value::Json(_) => ColumnType::Json,
            Value::Array(_) => ColumnType::Json,
            Value::Vector(_) => ColumnType::Json,
            Value::DictRef { .. } => ColumnType::LongLong,
            Value::CasRef { .. } => ColumnType::VarString,
            Value::ColumnarRef => ColumnType::VarString,
            Value::PgScalar(_) => ColumnType::VarString,
        }
    }

    /// Map a Nano schema `DataType` to the MySQL column type (used when a
    /// result set is empty or a column contains only NULL values).
    fn from_data_type(dt: &crate::DataType) -> Self {
        match dt {
            crate::DataType::Boolean => ColumnType::Tiny,
            crate::DataType::Int2 => ColumnType::Short,
            crate::DataType::Int4 => ColumnType::Long,
            crate::DataType::Int8 => ColumnType::LongLong,
            crate::DataType::Float4 => ColumnType::Float,
            crate::DataType::Float8 => ColumnType::Double,
            crate::DataType::Numeric => ColumnType::NewDecimal,
            crate::DataType::Bytea => ColumnType::Blob,
            crate::DataType::Date => ColumnType::Date,
            crate::DataType::Time => ColumnType::Time,
            crate::DataType::Timestamp | crate::DataType::Timestamptz => ColumnType::Timestamp,
            crate::DataType::Json
            | crate::DataType::Jsonb
            | crate::DataType::Array(_)
            | crate::DataType::Vector(_) => ColumnType::Json,
            _ => ColumnType::VarString,
        }
    }

    /// Widen two observed `ColumnType`s across rows of the same column so that
    /// binary result-set encoding never truncates or mis-decodes later rows.
    fn widen(acc: Self, next: Self) -> Self {
        if acc == ColumnType::Null {
            return next;
        }
        if next == ColumnType::Null || acc == next {
            return acc;
        }
        let int_rank = |t: ColumnType| -> Option<u8> {
            match t {
                ColumnType::Tiny => Some(0),
                ColumnType::Short => Some(1),
                ColumnType::Long | ColumnType::Int24 => Some(2),
                ColumnType::LongLong => Some(3),
                _ => None,
            }
        };
        if let (Some(a), Some(b)) = (int_rank(acc), int_rank(next)) {
            return match a.max(b) {
                0 => ColumnType::Tiny,
                1 => ColumnType::Short,
                2 => ColumnType::Long,
                _ => ColumnType::LongLong,
            };
        }
        let is_float = |t: ColumnType| matches!(t, ColumnType::Float | ColumnType::Double);
        if (is_float(acc) || int_rank(acc).is_some()) && (is_float(next) || int_rank(next).is_some()) {
            return ColumnType::Double;
        }
        let is_numeric_compat = |t: ColumnType| {
            int_rank(t).is_some() || is_float(t) || matches!(t, ColumnType::NewDecimal | ColumnType::Decimal)
        };
        if is_numeric_compat(acc) && is_numeric_compat(next) {
            return ColumnType::NewDecimal;
        }
        let is_date_time = |t: ColumnType| matches!(t, ColumnType::Date | ColumnType::Timestamp | ColumnType::DateTime);
        if is_date_time(acc) && is_date_time(next) {
            return ColumnType::Timestamp;
        }
        ColumnType::VarString
    }
}

/// Infer lossless MySQL column types across all rows, falling back to `Schema`
/// metadata when a column is empty or all-NULL.
fn infer_column_types(schema: Option<&crate::Schema>, rows: &[Tuple], num_cols: usize) -> Vec<ColumnType> {
    (0..num_cols)
        .map(|i| {
            let mut acc = ColumnType::Null;
            for row in rows {
                if let Some(val) = row.values.get(i) {
                    if !matches!(val, Value::Null) {
                        acc = ColumnType::widen(acc, ColumnType::from_value(val));
                    }
                }
            }
            if acc == ColumnType::Null {
                schema
                    .and_then(|s| s.columns.get(i))
                    .map(|c| ColumnType::from_data_type(&c.data_type))
                    .filter(|t| *t != ColumnType::Null)
                    .unwrap_or(ColumnType::VarString)
            } else {
                acc
            }
        })
        .collect()
}

// ============================================================================
// Command byte constants
// ============================================================================

#[derive(Debug, Clone, Copy, PartialEq)]
#[repr(u8)]
pub enum Command {
    ComQuit = 0x01,
    ComInitDb = 0x02,
    ComQuery = 0x03,
    ComFieldList = 0x04,
    ComStatistics = 0x09,
    ComPing = 0x0e,
    ComChangeUser = 0x11,
    ComStmtPrepare = 0x16,
    ComStmtExecute = 0x17,
    ComStmtSendLongData = 0x18,
    ComStmtClose = 0x19,
    ComStmtReset = 0x1a,
    ComSetOption = 0x1b,
    ComResetConnection = 0x1f,
}

impl Command {
    pub fn from_u8(value: u8) -> Option<Self> {
        match value {
            0x01 => Some(Self::ComQuit),
            0x02 => Some(Self::ComInitDb),
            0x03 => Some(Self::ComQuery),
            0x04 => Some(Self::ComFieldList),
            0x09 => Some(Self::ComStatistics),
            0x0e => Some(Self::ComPing),
            0x11 => Some(Self::ComChangeUser),
            0x16 => Some(Self::ComStmtPrepare),
            0x17 => Some(Self::ComStmtExecute),
            0x18 => Some(Self::ComStmtSendLongData),
            0x19 => Some(Self::ComStmtClose),
            0x1a => Some(Self::ComStmtReset),
            0x1b => Some(Self::ComSetOption),
            0x1f => Some(Self::ComResetConnection),
            _ => None,
        }
    }
}

// ============================================================================
// Error type
// ============================================================================

#[derive(Debug)]
pub enum MySqlError {
    Io(std::io::Error),
    Protocol(String),
    PacketTooLarge(u8),
    ConnectionClosed,
    Unsupported(u8),
    StatementNotFound(u32),
    Db(crate::Error),
}

impl From<std::io::Error> for MySqlError {
    fn from(e: std::io::Error) -> Self {
        Self::Io(e)
    }
}

impl From<crate::Error> for MySqlError {
    fn from(e: crate::Error) -> Self {
        Self::Db(e)
    }
}

impl std::fmt::Display for MySqlError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Io(e) => write!(f, "IO: {}", e),
            Self::Protocol(msg) => write!(f, "Protocol: {}", msg),
            Self::PacketTooLarge(_) => write!(f, "Got a packet bigger than 'max_allowed_packet' bytes"),
            Self::ConnectionClosed => write!(f, "Connection closed"),
            Self::Unsupported(c) => write!(f, "Unsupported command: 0x{:02x}", c),
            Self::StatementNotFound(id) => write!(f, "Statement {} not found", id),
            Self::Db(e) => write!(f, "DB: {}", e),
        }
    }
}

pub type Result<T> = std::result::Result<T, MySqlError>;

// ============================================================================
// Low-level packet I/O
// ============================================================================

/// Read one logical MySQL packet (reassembling `0xFFFFFF` continuation
/// fragments, validating sequence IDs, and enforcing `max_packet_size` before
/// allocating). The idle `deadline` applies ONLY to the first byte of the first
/// physical packet.
async fn read_logical_packet_deadlined<S: AsyncRead + Unpin>(
    stream: &mut S,
    deadline: Option<std::time::Duration>,
    expected_first_seq: Option<u8>,
    max_packet_size: usize,
) -> Result<Option<(u8, Bytes)>> {
    let mut hdr = [0u8; 4];
    let (first, rest) = hdr.split_at_mut(1);
    let first_read = match deadline {
        Some(budget) => match tokio::time::timeout(budget, stream.read(first)).await {
            Ok(read) => read,
            Err(_elapsed) => return Ok(None),
        },
        None => stream.read(first).await,
    };
    match first_read {
        Ok(0) => return Err(MySqlError::ConnectionClosed),
        Ok(_) => {}
        Err(e) if e.kind() == ErrorKind::UnexpectedEof => return Err(MySqlError::ConnectionClosed),
        Err(e) => return Err(MySqlError::Io(e)),
    }
    // FIRST BYTE DISARMS: the remainder of this logical packet is read untimed.
    stream.read_exact(rest).await.map_err(|e| {
        if e.kind() == ErrorKind::UnexpectedEof {
            MySqlError::ConnectionClosed
        } else {
            MySqlError::Io(e)
        }
    })?;
    let [h0, h1, h2, mut seq] = hdr;
    let first_len = u32::from_le_bytes([h0, h1, h2, 0]) as usize;
    if let Some(expected) = expected_first_seq {
        if seq != expected {
            return Err(MySqlError::Protocol(format!(
                "packets out of order: expected {expected}, got {seq}"
            )));
        }
    }
    if first_len > max_packet_size {
        return Err(MySqlError::PacketTooLarge(seq));
    }

    let mut buf = BytesMut::with_capacity(first_len);
    if first_len > 0 {
        buf.resize(first_len, 0);
        stream.read_exact(&mut buf).await.map_err(|e| {
            if e.kind() == ErrorKind::UnexpectedEof {
                MySqlError::ConnectionClosed
            } else {
                MySqlError::Io(e)
            }
        })?;
    }

    let mut last_len = first_len;
    while last_len == MAX_PACKET_PAYLOAD {
        let mut next_hdr = [0u8; 4];
        stream.read_exact(&mut next_hdr).await.map_err(|e| {
            if e.kind() == ErrorKind::UnexpectedEof {
                MySqlError::ConnectionClosed
            } else {
                MySqlError::Io(e)
            }
        })?;
        let [n0, n1, n2, next_seq] = next_hdr;
        let next_len = u32::from_le_bytes([n0, n1, n2, 0]) as usize;
        let expected_next = seq.wrapping_add(1);
        if next_seq != expected_next {
            return Err(MySqlError::Protocol(format!(
                "packets out of order: expected {expected_next}, got {next_seq}"
            )));
        }
        seq = next_seq;
        if buf.len().saturating_add(next_len) > max_packet_size {
            return Err(MySqlError::PacketTooLarge(seq));
        }
        if next_len > 0 {
            let old_len = buf.len();
            buf.resize(old_len + next_len, 0);
            if let Some(dst) = buf.get_mut(old_len..) {
                stream.read_exact(dst).await.map_err(|e| {
                    if e.kind() == ErrorKind::UnexpectedEof {
                        MySqlError::ConnectionClosed
                    } else {
                        MySqlError::Io(e)
                    }
                })?;
            }
        }
        last_len = next_len;
    }

    Ok(Some((seq, buf.freeze())))
}

/// Read one logical MySQL packet (including `>= 0xFFFFFF` multi-packet reassembly).
pub(crate) async fn read_packet<S: AsyncRead + Unpin>(stream: &mut S) -> Result<(u8, Bytes)> {
    match read_logical_packet_deadlined(stream, None, None, MAX_ALLOWED_PACKET).await? {
        Some(pkt) => Ok(pkt),
        None => Err(MySqlError::ConnectionClosed),
    }
}

/// GH#28 (candidate 2): [`read_packet`] with the idle deadline armed ONLY
/// around the wait for the packet's FIRST byte.
async fn read_packet_deadlined<S: AsyncRead + Unpin>(
    stream: &mut S,
    deadline: Option<std::time::Duration>,
) -> Result<Option<(u8, Bytes)>> {
    read_logical_packet_deadlined(stream, deadline, None, MAX_ALLOWED_PACKET).await
}

/// Write one logical MySQL packet, splitting payloads `>= 0xFFFFFF` across
/// `0xFFFFFF` frames (plus a trailing 0-byte packet when an exact multiple),
/// and return the next sequence number.
async fn write_packet_seq<S: AsyncWrite + Unpin>(stream: &mut S, mut seq: u8, payload: &[u8]) -> Result<u8> {
    if payload.is_empty() {
        stream.write_all(&[0, 0, 0, seq]).await?;
        stream.flush().await?;
        return Ok(seq.wrapping_add(1));
    }
    let mut offset = 0usize;
    while offset < payload.len() {
        let remaining = payload.len() - offset;
        let chunk_len = remaining.min(MAX_PACKET_PAYLOAD);
        let len_u32 = chunk_len as u32;
        let hdr = [
            (len_u32 & 0xFF) as u8,
            ((len_u32 >> 8) & 0xFF) as u8,
            ((len_u32 >> 16) & 0xFF) as u8,
            seq,
        ];
        stream.write_all(&hdr).await?;
        if let Some(chunk) = payload.get(offset..offset + chunk_len) {
            stream.write_all(chunk).await?;
        }
        seq = seq.wrapping_add(1);
        offset += chunk_len;
        if chunk_len == MAX_PACKET_PAYLOAD && offset == payload.len() {
            stream.write_all(&[0, 0, 0, seq]).await?;
            seq = seq.wrapping_add(1);
        }
    }
    stream.flush().await?;
    Ok(seq)
}

/// Write one MySQL packet (splitting `>= 0xFFFFFF` payloads automatically).
pub(crate) async fn write_packet<S: AsyncWrite + Unpin>(stream: &mut S, seq: u8, payload: &[u8]) -> Result<()> {
    let _ = write_packet_seq(stream, seq, payload).await?;
    Ok(())
}

/// Build the HandshakeV10 greeting payload (protocol version, server
/// version, connection id, auth-plugin-data / seed, capability flags,
/// character set, status flags, auth-plugin name). Extracted so
/// `protocol::mysql::server` can send the SAME greeting bytes as
/// `MySqlHandler::send_handshake` while negotiating TLS BEFORE the handler
/// (with its final, possibly-upgraded stream type) is constructed.
pub(crate) fn build_handshake_v10(
    connection_id: u32,
    auth_seed: &[u8; 20],
    capabilities: &CapabilityFlags,
    character_set: u8,
    status_flags: &StatusFlags,
    auth_plugin: &str,
) -> BytesMut {
    let mut p = BytesMut::new();

    // Protocol version
    p.put_u8(PROTOCOL_VERSION);

    // Server version (null-terminated)
    p.put_slice(SERVER_VERSION.as_bytes());
    p.put_u8(0);

    // Connection ID
    p.put_u32_le(connection_id);

    // Auth-plugin-data part 1 (8 bytes)
    #[allow(clippy::indexing_slicing)]
    p.put_slice(&auth_seed[0..8]);

    // Filler
    p.put_u8(0);

    // Capability flags lower 2 bytes
    p.put_u16_le((capabilities.as_u32() & 0xFFFF) as u16);

    // Character set
    p.put_u8(character_set);

    // Status flags
    p.put_u16_le(status_flags.as_u16());

    // Capability flags upper 2 bytes
    p.put_u16_le(((capabilities.as_u32() >> 16) & 0xFFFF) as u16);

    // Auth-plugin data length (1 byte) — total seed len + 1
    p.put_u8(21);

    // Reserved (10 zero bytes)
    p.put_bytes(0, 10);

    // Auth-plugin-data part 2 (12 bytes + null)
    #[allow(clippy::indexing_slicing)]
    p.put_slice(&auth_seed[8..20]);
    p.put_u8(0);

    // Auth-plugin name (null-terminated)
    if capabilities.has(CapabilityFlags::CLIENT_PLUGIN_AUTH) {
        p.put_slice(auth_plugin.as_bytes());
        p.put_u8(0);
    }

    p
}

// ============================================================================
// Length-encoded integer/string helpers
// ============================================================================

fn write_lenenc_int(buf: &mut BytesMut, value: u64) {
    if value < 251 {
        buf.put_u8(value as u8);
    } else if value < 65536 {
        buf.put_u8(0xFC);
        buf.put_u16_le(value as u16);
    } else if value < 16_777_216 {
        buf.put_u8(0xFD);
        buf.put_u8((value & 0xFF) as u8);
        buf.put_u8(((value >> 8) & 0xFF) as u8);
        buf.put_u8(((value >> 16) & 0xFF) as u8);
    } else {
        buf.put_u8(0xFE);
        buf.put_u64_le(value);
    }
}

fn write_lenenc_str(buf: &mut BytesMut, s: &str) {
    write_lenenc_int(buf, s.len() as u64);
    buf.put_slice(s.as_bytes());
}

fn write_lenenc_bytes(buf: &mut BytesMut, bytes: &[u8]) {
    write_lenenc_int(buf, bytes.len() as u64);
    buf.put_slice(bytes);
}

fn read_lenenc_int(buf: &mut Bytes) -> Result<u64> {
    if buf.is_empty() {
        return Err(MySqlError::Protocol("empty buffer in lenenc_int".into()));
    }
    let first = buf.get_u8();
    match first {
        0xFB => Ok(0),
        0xFC => {
            if buf.remaining() < 2 {
                return Err(MySqlError::Protocol("short lenenc_int (2)".into()));
            }
            Ok(u64::from(buf.get_u16_le()))
        }
        0xFD => {
            if buf.remaining() < 3 {
                return Err(MySqlError::Protocol("short lenenc_int (3)".into()));
            }
            let b1 = u64::from(buf.get_u8());
            let b2 = u64::from(buf.get_u8());
            let b3 = u64::from(buf.get_u8());
            Ok(b1 | (b2 << 8) | (b3 << 16))
        }
        0xFE => {
            if buf.remaining() < 8 {
                return Err(MySqlError::Protocol("short lenenc_int (8)".into()));
            }
            Ok(buf.get_u64_le())
        }
        _ => Ok(u64::from(first)),
    }
}

fn read_lenenc_str(buf: &mut Bytes) -> Result<String> {
    let len = read_lenenc_int(buf)? as usize;
    if buf.remaining() < len {
        return Err(MySqlError::Protocol("short lenenc_str".into()));
    }
    let bytes = buf.copy_to_bytes(len);
    String::from_utf8(bytes.to_vec()).map_err(|e| MySqlError::Protocol(format!("invalid utf-8: {}", e)))
}

fn read_lenenc_bytes(buf: &mut Bytes) -> Result<Vec<u8>> {
    let len = read_lenenc_int(buf)? as usize;
    if buf.remaining() < len {
        return Err(MySqlError::Protocol("short lenenc_bytes".into()));
    }
    Ok(buf.copy_to_bytes(len).to_vec())
}

fn read_null_terminated(buf: &mut Bytes) -> Result<String> {
    let mut out = Vec::new();
    loop {
        if buf.is_empty() {
            return Err(MySqlError::Protocol("unterminated null string".into()));
        }
        let b = buf.get_u8();
        if b == 0 {
            break;
        }
        out.push(b);
    }
    String::from_utf8(out).map_err(|e| MySqlError::Protocol(format!("invalid utf-8: {}", e)))
}

fn read_null_terminated_bytes(buf: &mut Bytes) -> Result<Vec<u8>> {
    let mut out = Vec::new();
    loop {
        if buf.is_empty() {
            return Err(MySqlError::Protocol("unterminated null bytes".into()));
        }
        let b = buf.get_u8();
        if b == 0 {
            break;
        }
        out.push(b);
    }
    Ok(out)
}

// ============================================================================
// Handshake response decoder
// ============================================================================

#[derive(Debug)]
pub(crate) struct HandshakeResponse {
    capability_flags: CapabilityFlags,
    max_packet_size: u32,
    character_set: u8,
    username: String,
    auth_response: Vec<u8>,
    database: Option<String>,
    auth_plugin_name: Option<String>,
    connect_attrs: HashMap<String, String>,
}

impl HandshakeResponse {
    pub(crate) fn decode(mut payload: Bytes, server_caps: &CapabilityFlags) -> Result<Self> {
        if payload.remaining() < 4 {
            return Err(MySqlError::Protocol("handshake response too short".into()));
        }
        let client_flags = CapabilityFlags::new(payload.get_u32_le());
        let max_packet_size = payload.get_u32_le();
        let character_set = payload.get_u8();

        // 23 reserved bytes
        if payload.remaining() < 23 {
            return Err(MySqlError::Protocol("handshake response too short (reserved)".into()));
        }
        payload.advance(23);

        let username = read_null_terminated(&mut payload)?;

        let auth_response = if client_flags.has(CapabilityFlags::CLIENT_PLUGIN_AUTH_LENENC_CLIENT_DATA) {
            read_lenenc_bytes(&mut payload)?
        } else if client_flags.has(CapabilityFlags::CLIENT_SECURE_CONNECTION) {
            let len = payload.get_u8() as usize;
            if payload.remaining() < len {
                return Err(MySqlError::Protocol("auth response truncated".into()));
            }
            payload.copy_to_bytes(len).to_vec()
        } else {
            read_null_terminated_bytes(&mut payload)?
        };

        let database = if client_flags.has(CapabilityFlags::CLIENT_CONNECT_WITH_DB) && payload.has_remaining() {
            Some(read_null_terminated(&mut payload)?)
        } else {
            None
        };

        let auth_plugin_name = if client_flags.has(CapabilityFlags::CLIENT_PLUGIN_AUTH) && payload.has_remaining() {
            Some(read_null_terminated(&mut payload)?)
        } else {
            None
        };

        let mut connect_attrs = HashMap::new();
        if client_flags.has(CapabilityFlags::CLIENT_CONNECT_ATTRS) && payload.has_remaining() {
            let attrs_len = read_lenenc_int(&mut payload)? as usize;
            let mut attrs = payload.copy_to_bytes(attrs_len.min(payload.remaining()));
            while attrs.has_remaining() {
                let key = read_lenenc_str(&mut attrs)?;
                let val = read_lenenc_str(&mut attrs)?;
                connect_attrs.insert(key, val);
            }
        }

        Ok(Self {
            capability_flags: client_flags,
            max_packet_size,
            character_set,
            username,
            auth_response,
            database,
            auth_plugin_name,
            connect_attrs,
        })
    }
}

// ============================================================================
// Prepared statement cache
// ============================================================================

#[derive(Debug, Clone)]
struct PreparedStatement {
    id: u32,
    /// Original wire SQL decoded from client bytes (for `SET` / `KILL` / `accounts`).
    raw_sql: String,
    /// Translated SQL with `?` placeholders intact.
    sql: String,
    /// Same SQL with `?` placeholders rewritten to the `$N` form the
    /// engine's parameter binding expects (quote-aware).
    param_sql: String,
    num_params: u16,
    /// Parameter types from the most recent COM_STMT_EXECUTE that had the
    /// new-params-bound flag set: `(mysql_type, is_unsigned)`. Reused on
    /// subsequent executes where the client sends new-params-bound = 0.
    param_types: Vec<(u8, bool)>,
    /// Accumulated `COM_STMT_SEND_LONG_DATA` chunks keyed by 0-based param index.
    long_data: HashMap<u16, Vec<u8>>,
    /// True when the prepared SELECT carried `SQL_CALC_FOUND_ROWS`.
    calc_found_rows: bool,
}

/// Rewrite `?` placeholders to PostgreSQL-style `$1..$N` (the form the
/// engine's positional-parameter binding expects) and return the rewritten
/// SQL together with the placeholder count.
///
/// The scan is quote-aware: `?` inside single-quoted strings (with `''` and
/// backslash escapes), double-quoted identifiers, and backtick identifiers
/// is left untouched and NOT counted — the previous naive
/// `sql.matches('?').count()` overcounted placeholders for statements like
/// `INSERT INTO t VALUES ('what?', ?)`, which broke COM_STMT_PREPARE's
/// reported parameter count.
fn convert_qmark_placeholders(sql: &str) -> (String, u16) {
    let mut out = String::with_capacity(sql.len() + 8);
    let mut count: u16 = 0;
    let mut chars = sql.chars().peekable();
    let mut in_single = false;
    let mut in_double = false;
    let mut in_backtick = false;

    while let Some(ch) = chars.next() {
        match ch {
            '\'' if !in_double && !in_backtick => {
                if in_single {
                    out.push(ch);
                    // `''` escape — stay inside the string
                    if chars.peek() == Some(&'\'') {
                        out.push(chars.next().unwrap_or('\''));
                    } else {
                        in_single = false;
                    }
                } else {
                    in_single = true;
                    out.push(ch);
                }
            }
            '\\' if in_single => {
                // Backslash escape inside a string — copy both chars
                out.push(ch);
                if let Some(next) = chars.next() {
                    out.push(next);
                }
            }
            '"' if !in_single && !in_backtick => {
                in_double = !in_double;
                out.push(ch);
            }
            '`' if !in_single && !in_double => {
                in_backtick = !in_backtick;
                out.push(ch);
            }
            '?' if !in_single && !in_double && !in_backtick => {
                count = count.saturating_add(1);
                out.push('$');
                out.push_str(itoa::Buffer::new().format(count));
            }
            _ => out.push(ch),
        }
    }

    (out, count)
}

/// Decode one binary-protocol parameter value (COM_STMT_EXECUTE) into a
/// crate [`Value`]. `unsigned` is the 0x80 bit from the parameter type pair.
///
/// Type coverage (MySQL binary wire encodings → crate values):
/// - TINY/SHORT/YEAR/INT24/LONG/LONGLONG → Int2/Int4/Int8 (width-matched;
///   unsigned values that overflow the signed container widen, and an
///   unsigned LONGLONG above `i64::MAX` becomes `Numeric` to avoid wrap)
/// - FLOAT → Float4, DOUBLE → Float8
/// - NULL → Null (clients normally signal NULL via the bitmap instead)
/// - DECIMAL/NEWDECIMAL → Numeric (length-encoded decimal string)
/// - VARCHAR/VAR_STRING/STRING and the BLOB family → String when valid
///   UTF-8, Bytes otherwise (string params are routinely tagged BLOB by
///   client libraries, so a strict Bytes mapping would break text equality)
/// - DATE → Date; DATETIME/TIMESTAMP → Timestamp (UTC);
///   TIME → Time (day-spanning / negative TIME becomes Interval)
/// - JSON → Json, BIT → Int8 for ≤ 8 bytes (big-endian), Bytes otherwise
// SAFETY: every fixed-width read is guarded by a `remaining()` check.
#[allow(clippy::indexing_slicing)]
fn decode_binary_param(payload: &mut Bytes, mysql_type: u8, unsigned: bool) -> Result<Value> {
    const TYPE_DECIMAL: u8 = 0x00;
    const TYPE_TINY: u8 = 0x01;
    const TYPE_SHORT: u8 = 0x02;
    const TYPE_LONG: u8 = 0x03;
    const TYPE_FLOAT: u8 = 0x04;
    const TYPE_DOUBLE: u8 = 0x05;
    const TYPE_NULL: u8 = 0x06;
    const TYPE_TIMESTAMP: u8 = 0x07;
    const TYPE_LONGLONG: u8 = 0x08;
    const TYPE_INT24: u8 = 0x09;
    const TYPE_DATE: u8 = 0x0a;
    const TYPE_TIME: u8 = 0x0b;
    const TYPE_DATETIME: u8 = 0x0c;
    const TYPE_YEAR: u8 = 0x0d;
    const TYPE_VARCHAR: u8 = 0x0f;
    const TYPE_BIT: u8 = 0x10;
    const TYPE_JSON: u8 = 0xf5;
    const TYPE_NEWDECIMAL: u8 = 0xf6;
    const TYPE_TINY_BLOB: u8 = 0xf9;
    const TYPE_MEDIUM_BLOB: u8 = 0xfa;
    const TYPE_LONG_BLOB: u8 = 0xfb;
    const TYPE_BLOB: u8 = 0xfc;
    const TYPE_VAR_STRING: u8 = 0xfd;
    const TYPE_STRING: u8 = 0xfe;

    fn need(payload: &Bytes, n: usize, what: &str) -> Result<()> {
        if payload.remaining() < n {
            return Err(MySqlError::Protocol(format!(
                "COM_STMT_EXECUTE truncated in {what} parameter"
            )));
        }
        Ok(())
    }

    match mysql_type {
        TYPE_NULL => Ok(Value::Null),
        TYPE_TINY => {
            need(payload, 1, "TINY")?;
            let b = payload.get_u8();
            Ok(Value::Int2(if unsigned { b as i16 } else { b as i8 as i16 }))
        }
        TYPE_SHORT | TYPE_YEAR => {
            need(payload, 2, "SHORT")?;
            let v = payload.get_u16_le();
            if unsigned {
                Ok(Value::Int4(v as i32))
            } else {
                Ok(Value::Int2(v as i16))
            }
        }
        TYPE_LONG | TYPE_INT24 => {
            need(payload, 4, "LONG")?;
            let v = payload.get_u32_le();
            if unsigned {
                Ok(Value::Int8(v as i64))
            } else {
                Ok(Value::Int4(v as i32))
            }
        }
        TYPE_LONGLONG => {
            need(payload, 8, "LONGLONG")?;
            let v = payload.get_u64_le();
            if unsigned && v > i64::MAX as u64 {
                // No unsigned 64-bit container — preserve the value as an
                // arbitrary-precision numeric instead of wrapping negative.
                Ok(Value::Numeric(v.to_string()))
            } else {
                Ok(Value::Int8(v as i64))
            }
        }
        TYPE_FLOAT => {
            need(payload, 4, "FLOAT")?;
            Ok(Value::Float4(payload.get_f32_le()))
        }
        TYPE_DOUBLE => {
            need(payload, 8, "DOUBLE")?;
            Ok(Value::Float8(payload.get_f64_le()))
        }
        TYPE_DECIMAL | TYPE_NEWDECIMAL => {
            let bytes = read_lenenc_bytes(payload)?;
            let s = String::from_utf8(bytes)
                .map_err(|_| MySqlError::Protocol("DECIMAL parameter is not valid UTF-8".into()))?;
            Ok(Value::Numeric(s))
        }
        TYPE_JSON => {
            let bytes = read_lenenc_bytes(payload)?;
            let s = String::from_utf8(bytes)
                .map_err(|_| MySqlError::Protocol("JSON parameter is not valid UTF-8".into()))?;
            Ok(Value::Json(s))
        }
        TYPE_BIT => {
            let bytes = read_lenenc_bytes(payload)?;
            if bytes.len() <= 8 {
                let mut v: u64 = 0;
                for b in &bytes {
                    v = (v << 8) | u64::from(*b);
                }
                Ok(Value::Int8(v as i64))
            } else {
                Ok(Value::Bytes(bytes))
            }
        }
        TYPE_TINY_BLOB | TYPE_MEDIUM_BLOB | TYPE_LONG_BLOB | TYPE_BLOB => {
            let bytes = read_lenenc_bytes(payload)?;
            Ok(Value::Bytes(bytes))
        }
        TYPE_VARCHAR | TYPE_VAR_STRING | TYPE_STRING => {
            let bytes = read_lenenc_bytes(payload)?;
            match String::from_utf8(bytes) {
                Ok(s) => Ok(Value::String(s)),
                Err(e) => Ok(Value::Bytes(e.into_bytes())),
            }
        }
        TYPE_DATE | TYPE_DATETIME | TYPE_TIMESTAMP => {
            need(payload, 1, "DATE/DATETIME length byte of")?;
            let len = payload.get_u8() as usize;
            need(payload, len, "DATE/DATETIME body of")?;
            if len == 0 {
                // MySQL zero-date — Nano has no zero-date; closest is NULL.
                return Ok(Value::Null);
            }
            if len < 4 {
                return Err(MySqlError::Protocol("Invalid binary DATE length".into()));
            }
            let year = payload.get_u16_le() as i32;
            let month = payload.get_u8() as u32;
            let day = payload.get_u8() as u32;
            let date = chrono::NaiveDate::from_ymd_opt(year, month, day)
                .ok_or_else(|| MySqlError::Protocol("Invalid binary DATE value".into()))?;
            if mysql_type == TYPE_DATE && len == 4 {
                return Ok(Value::Date(date));
            }
            let (hour, min, sec) = if len >= 7 {
                (
                    payload.get_u8() as u32,
                    payload.get_u8() as u32,
                    payload.get_u8() as u32,
                )
            } else {
                (0, 0, 0)
            };
            let micros = if len >= 11 { payload.get_u32_le() } else { 0 };
            let time = chrono::NaiveTime::from_hms_micro_opt(hour, min, sec, micros)
                .ok_or_else(|| MySqlError::Protocol("Invalid binary DATETIME time".into()))?;
            let ndt = chrono::NaiveDateTime::new(date, time);
            if mysql_type == TYPE_DATE {
                // DATE wire value with time payload — truncate to the date.
                Ok(Value::Date(date))
            } else {
                Ok(Value::Timestamp(chrono::DateTime::from_naive_utc_and_offset(
                    ndt,
                    chrono::Utc,
                )))
            }
        }
        TYPE_TIME => {
            need(payload, 1, "TIME length byte of")?;
            let len = payload.get_u8() as usize;
            need(payload, len, "TIME body of")?;
            if len == 0 {
                return Ok(Value::Time(chrono::NaiveTime::MIN));
            }
            if len < 8 {
                return Err(MySqlError::Protocol("Invalid binary TIME length".into()));
            }
            let negative = payload.get_u8() != 0;
            let days = payload.get_u32_le() as i64;
            let hour = payload.get_u8() as i64;
            let min = payload.get_u8() as i64;
            let sec = payload.get_u8() as i64;
            let micros = if len >= 12 { payload.get_u32_le() as i64 } else { 0 };
            if !negative && days == 0 {
                let time = chrono::NaiveTime::from_hms_micro_opt(hour as u32, min as u32, sec as u32, micros as u32)
                    .ok_or_else(|| MySqlError::Protocol("Invalid binary TIME value".into()))?;
                Ok(Value::Time(time))
            } else {
                // MySQL TIME spans -838h..838h — beyond a time-of-day.
                // Represent day-spanning / negative values as an interval.
                let total = (((days * 24 + hour) * 60 + min) * 60 + sec) * 1_000_000 + micros;
                Ok(Value::Interval(if negative { -total } else { total }))
            }
        }
        other => Err(MySqlError::Protocol(format!(
            "Unsupported binary parameter type: 0x{other:02x}"
        ))),
    }
}

// ============================================================================
// Case-insensitive prefix check (same helper as PG handler)
// ============================================================================

/// Split SQL on semicolons, but only OUTSIDE quoted regions.
///
/// Two regions, and both of them matter:
///
/// * A single-quoted string literal, so serialized PHP data like
///   `'a:1:{s:13:"admin";b:1;}'` is not split.
/// * A double-quoted IDENTIFIER — sprinter ecc77a75df2b. The translator now
///   renders a backtick-quoted name that is not a plain identifier as
///   `"…"` rather than splicing it bare, so a name carrying `;` arrives here
///   inside quotes. Splitting on that `;` would hand the tail straight back to
///   the executor as its own statement and undo the fix: the whole point is
///   that a NAME can never become a second statement. A `""` inside is an
///   escaped quote, not a close; a backslash is not an escape in an
///   identifier, so that arm stays single-quote-only.
///
/// The PostgreSQL twin this is documented as mirroring
/// (`pg_split_sql_respecting_quotes`) already tracked both regions; only this
/// one did not.
fn split_sql_respecting_quotes(sql: &str) -> Vec<String> {
    let bytes = sql.as_bytes();
    let mut statements = Vec::new();
    let mut start = 0usize;
    let mut i = 0usize;

    while let Some(&b) = bytes.get(i) {
        match b {
            b'\'' => {
                i += 1;
                while let Some(&c) = bytes.get(i) {
                    if c == b'\\' {
                        i += 1;
                        if let Some(ch) = sql.get(i..).and_then(|s| s.chars().next()) {
                            i += ch.len_utf8();
                        } else {
                            i = bytes.len();
                        }
                        continue;
                    }
                    if c == b'\'' {
                        if bytes.get(i + 1) == Some(&b'\'') {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            b'"' | b'`' => {
                i += 1;
                while let Some(&c) = bytes.get(i) {
                    if c == b {
                        if bytes.get(i + 1) == Some(&b) {
                            i += 2;
                            continue;
                        }
                        i += 1;
                        break;
                    }
                    i += 1;
                }
            }
            _ => {
                if let Some(clen) = super::translator::comment_byte_len(bytes, i) {
                    i += clen;
                    continue;
                }
                if b == b';' {
                    push_split_statement(&mut statements, sql.get(start..i).unwrap_or(""));
                    i += 1;
                    start = i;
                } else {
                    i += 1;
                }
            }
        }
    }
    push_split_statement(&mut statements, sql.get(start..).unwrap_or(""));

    // A CREATE TRIGGER / PROCEDURE / FUNCTION with an inline body (`BEGIN …; …; END`) is one statement.
    crate::sql::trigger_syntax::rejoin_inline_triggers_mysql(statements)
}

/// Keep one piece of [`split_sql_respecting_quotes`], unless it is empty or
/// holds comments only.
fn push_split_statement(statements: &mut Vec<String>, piece: &str) {
    let piece = piece.trim();
    if !super::translator::skip_leading_comments(piece).trim().is_empty() {
        statements.push(piece.to_string());
    }
}

/// Spec R5.1: a statement MySQL commits the open transaction for before it runs, and
/// runs by itself: one that defines data (`CREATE`, `ALTER`, `DROP`, `RENAME`,
/// `TRUNCATE`), except on a `TEMPORARY` table.
fn causes_implicit_commit(sql: &str) -> bool {
    let mut words = sql.split_whitespace();
    let Some(first) = words.next() else {
        return false;
    };
    if ["ALTER", "RENAME", "TRUNCATE"]
        .iter()
        .any(|keyword| first.eq_ignore_ascii_case(keyword))
    {
        return true;
    }
    if first.eq_ignore_ascii_case("CREATE") || first.eq_ignore_ascii_case("DROP") {
        return !words.next().is_some_and(|word| word.eq_ignore_ascii_case("TEMPORARY"));
    }
    false
}

/// A statement that defines data (`CREATE`, `ALTER`, `DROP`, `RENAME`,
/// `TRUNCATE`) and so affects no rows in MySQL's OK packet. `CREATE TABLE ...
/// SELECT` affects the rows it copies and is not one of them.
fn defines_data_without_rows(sql: &str) -> bool {
    let Some(first) = sql.split_whitespace().next() else {
        return false;
    };
    if ["ALTER", "RENAME", "TRUNCATE", "DROP"]
        .iter()
        .any(|keyword| first.eq_ignore_ascii_case(keyword))
    {
        return true;
    }
    first.eq_ignore_ascii_case("CREATE") && !sql.to_ascii_uppercase().split_whitespace().any(|word| word == "SELECT")
}

/// `SET NODE ALIAS …` (only a build with `ha-tier1` has the statement).
#[cfg(feature = "ha-tier1")]
fn is_set_node_alias(sql: &str) -> bool {
    crate::sql::Parser::is_set_node_alias(sql)
}

#[cfg(not(feature = "ha-tier1"))]
fn is_set_node_alias(_sql: &str) -> bool {
    false
}

fn strip_mysql_hash_comments(sql: &str) -> std::borrow::Cow<'_, str> {
    if !sql.contains('#') {
        return std::borrow::Cow::Borrowed(sql);
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    while let Some(&b) = bytes.get(i) {
        if matches!(b, b'\'' | b'"' | b'`') {
            let start = i;
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c == b {
                    if bytes.get(i + 1) == Some(&b) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(sql.get(start..i).unwrap_or(""));
            continue;
        }
        if let Some(clen) = super::translator::comment_byte_len(bytes, i) {
            if b == b'#' {
                let slice = sql.get(i..i + clen).unwrap_or("");
                if slice.ends_with('\n') {
                    out.push('\n');
                }
            } else {
                out.push_str(sql.get(i..i + clen).unwrap_or(""));
            }
            i += clen;
            continue;
        }
        let ch = sql.get(i..).and_then(|s| s.chars().next()).unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8().max(1);
    }
    std::borrow::Cow::Owned(out)
}

#[inline]
fn starts_with_icase(s: &str, prefix: &str) -> bool {
    s.len() >= prefix.len()
        && s.as_bytes()
            .get(..prefix.len())
            .map_or(false, |b| b.eq_ignore_ascii_case(prefix.as_bytes()))
}

#[inline]
fn is_explain_statement(sql: &str) -> bool {
    starts_with_icase(sql, "EXPLAIN")
        && sql
            .as_bytes()
            .get(7)
            .is_none_or(|b| !(b.is_ascii_alphanumeric() || *b == b'_'))
}

#[inline]
fn is_row_returning_statement(sql: &str) -> bool {
    starts_with_icase(sql, "SELECT")
        || starts_with_icase(sql, "WITH")
        || starts_with_icase(sql, "VALUES")
        || starts_with_icase(sql, "TABLE ")
        || is_explain_statement(sql)
        // `(SELECT ...) UNION (SELECT ...)`: a parenthesised query returns rows.
        || sql.starts_with('(')
        || crate::repl::pipe_syntax::looks_like_pipe_query(sql)
}

#[inline]
fn starts_with_word_icase(s: &str, word: &str) -> bool {
    let trimmed = s.trim_start();
    trimmed.get(..word.len()).is_some_and(|head| {
        head.eq_ignore_ascii_case(word)
            && trimmed
                .as_bytes()
                .get(word.len())
                .is_none_or(|b| !b.is_ascii_alphanumeric() && *b != b'_')
    })
}

fn substitute_dollar_params(sql: &str, params: &[Value]) -> String {
    if params.is_empty() || !sql.contains('$') {
        return sql.to_string();
    }
    let bytes = sql.as_bytes();
    let mut out = String::with_capacity(sql.len());
    let mut i = 0usize;
    while let Some(&b) = bytes.get(i) {
        if let Some(clen) = super::translator::comment_byte_len(bytes, i) {
            out.push_str(sql.get(i..i + clen).unwrap_or(""));
            i += clen;
            continue;
        }
        if matches!(b, b'\'' | b'"' | b'`') {
            let start = i;
            i += 1;
            while let Some(&c) = bytes.get(i) {
                if c == b {
                    if bytes.get(i + 1) == Some(&b) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            out.push_str(sql.get(start..i).unwrap_or(""));
            continue;
        }
        if b == b'$'
            && i.checked_sub(1)
                .and_then(|p| bytes.get(p))
                .is_none_or(|p| !p.is_ascii_alphanumeric() && *p != b'_' && *p != b'$')
        {
            let digit_start = i + 1;
            let mut digit_end = digit_start;
            while bytes.get(digit_end).is_some_and(u8::is_ascii_digit) {
                digit_end += 1;
            }
            if digit_end > digit_start
                && bytes
                    .get(digit_end)
                    .is_none_or(|n| !n.is_ascii_alphanumeric() && *n != b'_')
            {
                if let Some(val) = sql
                    .get(digit_start..digit_end)
                    .and_then(|s| s.parse::<usize>().ok())
                    .and_then(|idx| idx.checked_sub(1))
                    .and_then(|idx| params.get(idx))
                {
                    out.push_str(&super::vars::sql_literal(val));
                    i = digit_end;
                    continue;
                }
            }
        }
        let ch = sql.get(i..).and_then(|s| s.chars().next()).unwrap_or('\0');
        out.push(ch);
        i += ch.len_utf8().max(1);
    }
    out
}

// ---------------------------------------------------------------------------
// Session-function interception (FOUND_ROWS() / LAST_INSERT_ID() / VERSION())
// ---------------------------------------------------------------------------

/// The MySQL session functions the listener evaluates itself.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum SessionFn {
    FoundRows,
    LastInsertId,
    Version,
    /// `CONNECTION_ID()`: the id of the greeting, the one `KILL` takes.
    ConnectionId,
}

impl SessionFn {
    const ALL: [(&'static str, SessionFn); 4] = [
        ("FOUND_ROWS", SessionFn::FoundRows),
        ("LAST_INSERT_ID", SessionFn::LastInsertId),
        ("VERSION", SessionFn::Version),
        ("CONNECTION_ID", SessionFn::ConnectionId),
    ];

    /// Column name MySQL gives the bare call.
    fn column(self) -> &'static str {
        match self {
            SessionFn::FoundRows => "FOUND_ROWS()",
            SessionFn::LastInsertId => "LAST_INSERT_ID()",
            SessionFn::Version => "VERSION()",
            SessionFn::ConnectionId => "CONNECTION_ID()",
        }
    }
}

/// Every `NAME()` call of a session function in `view` (the code-only view
/// from `translator::code_view`), as `(start, end, function)` byte ranges.
/// Text inside literals, quoted identifiers and comments is blank in the
/// view, so it never matches.
fn find_session_calls(view: &str) -> Vec<(usize, usize, SessionFn)> {
    let bytes = view.as_bytes();
    let mut found = Vec::new();
    for (name, kind) in SessionFn::ALL {
        let mut from = 0usize;
        while let Some(rel) = view.get(from..).and_then(|t| t.find(name)) {
            let start = from + rel;
            from = start + name.len();
            let before_ok = start == 0
                || bytes
                    .get(start - 1)
                    .is_none_or(|b| !(b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$' | b'.' | b'@')));
            if !before_ok {
                continue;
            }
            let mut i = start + name.len();
            let skip_ws = |mut i: usize| {
                while bytes.get(i).is_some_and(|b| b.is_ascii_whitespace()) {
                    i += 1;
                }
                i
            };
            i = skip_ws(i);
            if bytes.get(i) != Some(&b'(') {
                continue;
            }
            i = skip_ws(i + 1);
            if bytes.get(i) != Some(&b')') {
                continue;
            }
            found.push((start, i + 1, kind));
        }
    }
    found.sort_by_key(|c| c.0);
    found
}

/// If the whole statement is `SELECT <session fn>() [[AS] alias]` (optionally
/// `;`-terminated) return the function and the column name to answer with.
/// Anything else (a FROM clause, more select items, an INSERT, a WHERE that
/// mentions the call) is not exact and must be run by the engine.
fn exact_session_select(sql: &str, view: &str, calls: &[(usize, usize, SessionFn)]) -> Option<(SessionFn, String)> {
    let [(start, end, kind)] = calls else {
        return None;
    };
    let head = view.get(..*start)?;
    if !head.starts_with("SELECT") || !head.get(6..).is_some_and(|t| t.trim().is_empty()) {
        return None;
    }
    if head.len() == 6 {
        return None; // `SELECTVERSION()` is not a SELECT
    }
    let tail_view = view.get(*end..)?.trim().trim_end_matches(';').trim_end();
    let tail_sql = sql.get(*end..)?.trim().trim_end_matches(';').trim_end();
    if tail_view.is_empty() {
        return Some((*kind, kind.column().to_string()));
    }
    // [AS] alias — one token, not a clause keyword.
    let mut view_tokens = tail_view.split_whitespace();
    let mut sql_tokens = tail_sql.split_whitespace();
    let mut v = view_tokens.next()?;
    let a = if v == "AS" {
        v = view_tokens.next()?;
        sql_tokens.next()?;
        sql_tokens.next()?
    } else {
        sql_tokens.next()?
    };
    if view_tokens.next().is_some() {
        return None;
    }
    const CLAUSES: [&str; 12] = [
        "FROM",
        "WHERE",
        "LIMIT",
        "UNION",
        "ORDER",
        "GROUP",
        "HAVING",
        "INTO",
        "FOR",
        "LOCK",
        "PROCEDURE",
        "WINDOW",
    ];
    let quoted = v.len() >= 2 && matches!(v.as_bytes().first(), Some(b'"' | b'`' | b'\''));
    let word = v.bytes().all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'$'));
    if !(quoted || word) || (word && CLAUSES.contains(&v)) {
        return None;
    }
    let alias = a.trim_matches(|c| c == '"' || c == '`' || c == '\'');
    if alias.is_empty() {
        return None;
    }
    Some((*kind, alias.to_string()))
}

/// First keyword of a code-only view is SELECT / WITH, or it opens a
/// parenthesised SELECT.
fn view_is_query(view: &str) -> bool {
    let t = view.trim_start();
    let word_is = |w: &str| {
        t.starts_with(w)
            && !t
                .as_bytes()
                .get(w.len())
                .is_some_and(|b| b.is_ascii_alphanumeric() || *b == b'_')
    };
    word_is("SELECT") || word_is("WITH") || t.starts_with('(') || crate::repl::pipe_syntax::looks_like_pipe_query(t)
}

/// A query reading `information_schema` — answered by the catalog handler.
fn view_reads_information_schema(sql: &str, view: &str) -> bool {
    view_is_query(view)
        && (view.contains("INFORMATION_SCHEMA") || sql.to_ascii_lowercase().contains("\"information_schema\""))
}

// ============================================================================
// MySqlHandler — the main connection handler
// ============================================================================

/// Per-connection MySQL protocol handler.
///
/// All SQL is delegated to `EmbeddedDatabase`, mirroring how the PG handler
/// works.  The handler owns the stream and sequence counter.
///
/// The stream is generic so the same handler works over both TCP and Unix
/// domain sockets (required for embedded / localhost deployments such as
/// WordPress talking to `/var/run/mysqld/mysqld.sock`).
pub struct MySqlHandler<S: AsyncRead + AsyncWrite + Unpin + Send> {
    database: Arc<EmbeddedDatabase>,
    stream: S,
    seq: u8,
    connection_id: u32,
    capabilities: CapabilityFlags,
    status_flags: StatusFlags,
    character_set: u8,
    auth_seed: [u8; 20],
    auth_plugin: String,
    username: Option<String>,
    current_database: Option<String>,
    in_transaction: bool,
    /// First word of the statement being run, for the wording of a privilege refusal.
    statement_verb: String,
    prepared_statements: HashMap<u32, PreparedStatement>,
    next_stmt_id: u32,
    last_row_count: u64,
    /// Persistent `FOUND_ROWS()` value across non-SELECT statements (`SQL_CALC_FOUND_ROWS`).
    found_rows: u64,
    /// Last auto-generated ID from INSERT (for `SELECT LAST_INSERT_ID()`)
    last_insert_id: u64,
    /// Set while sending a `COM_STMT_EXECUTE` `OUT`/`INOUT` parameter result set.
    ps_out_params: bool,
    /// Per-connection database session (R0.1): transactions opened by this
    /// connection live in the session, not in the process-global slot.
    session_id: crate::session::SessionId,
    /// GH#28: the listener's connection-lifetime policy (authentication and
    /// idle deadlines). Disabled unless the listener installs one.
    timeouts: ConnectionTimeouts,
    /// Whether TLS is actually configured on this server instance — drives
    /// the `have_ssl` / `have_openssl` `SHOW VARIABLES` answer. Never derived
    /// from the negotiated connection alone: a listener with TLS configured
    /// but talking to a plaintext client still reports `YES` (matching
    /// MySQL's own `have_ssl`, which reflects server capability, not the
    /// current session).
    tls_enabled: bool,
    /// Negotiated TLS key-exchange group for THIS connection (e.g.
    /// `"X25519MLKEM768"` for the PQ hybrid group, `"X25519"` for classical),
    /// captured once at TLS accept time by
    /// [`super::server::MysqlServer::negotiate`]. `None` on a plaintext
    /// connection. Exposed as `Ssl_kx_group` / `@@ssl_kx_group`.
    tls_kx_group: Option<String>,
    /// The listener's authenticator; `None` is `trust` (every login accepted).
    auth: Option<Arc<super::auth::MysqlAuth>>,
    /// Is THIS connection encrypted (TLS) or local (the Unix socket)? Decides
    /// whether a password may travel as it is. Not `tls_enabled`, which says
    /// what the server has configured.
    transport_secure: bool,
    /// What this session has `SET`, and its user variables.
    vars: super::vars::SessionVars,
    /// The listener's policy, which `wait_timeout = DEFAULT` and a reset go back to.
    listener_timeouts: ConnectionTimeouts,
    /// Another statement of the same `COM_QUERY` follows the one being answered.
    more_results: bool,
    /// The statement being answered was answered with an ERR packet.
    last_was_error: bool,
    /// The open transaction is `READ ONLY`.
    txn_read_only: bool,
    /// `SET TRANSACTION ...` without `SESSION`: the next transaction only.
    next_txn_isolation: Option<String>,
    next_txn_read_only: Option<bool>,
    /// The isolation level the engine session was last set to.
    applied_isolation: String,
    /// Statements this connection has sent (`SHOW STATUS LIKE 'Questions'`).
    questions: u64,
    /// The session's backend id: this connection's id on the wire.
    backend_pid: i32,
    /// What `KILL CONNECTION` from another session trips.
    kill_switch: Arc<super::kill::KillSwitch>,
    /// The session's cancel request flag (`KILL QUERY`), cleared when a new
    /// command arrives: a request that found nothing running does nothing.
    cancel_flag: Arc<std::sync::atomic::AtomicBool>,
    /// Client socket address captured at accept time.
    peer_addr: Option<std::net::SocketAddr>,
    /// SQLSTATE of the last ERR packet sent for audit outcome recording.
    last_error_state: String,
}

/// A wire session opened before the connection's handler exists, so that the
/// handshake can already carry the session's id as the connection id. Ended
/// again if the connection never gets as far as a handler.
pub(crate) struct ReservedSession {
    database: Arc<EmbeddedDatabase>,
    session_id: Option<crate::session::SessionId>,
    backend_pid: i32,
}

impl ReservedSession {
    pub(crate) fn open(database: &Arc<EmbeddedDatabase>) -> crate::Result<Self> {
        let session_id = database.create_network_session("mysql_wire")?;
        let _ = database.set_session_origin(session_id, crate::admin::SessionOrigin::mysql());
        let backend_pid = database.session_backend_pid(session_id).unwrap_or(0);
        Ok(Self {
            database: Arc::clone(database),
            session_id: Some(session_id),
            backend_pid,
        })
    }

    /// The id the handshake announces for this connection.
    pub(crate) fn connection_id(&self, fallback: u32) -> u32 {
        u32::try_from(self.backend_pid)
            .ok()
            .filter(|id| *id != 0)
            .unwrap_or(fallback)
    }

    fn take(mut self) -> Option<(crate::session::SessionId, i32)> {
        self.session_id.take().map(|id| (id, self.backend_pid))
    }
}

impl Drop for ReservedSession {
    fn drop(&mut self) {
        if let Some(session_id) = self.session_id.take() {
            let _ = self.database.destroy_session(session_id);
        }
    }
}

/// GH#28: MySQL's own wording (ER_CLIENT_INTERACTION_TIMEOUT, 4031) for a
/// server-side idle disconnect.
const MYSQL_IDLE_DISCONNECT_MESSAGE: &str = "The client was disconnected by the server because of inactivity. \
                                             See wait_timeout and interactive_timeout for configuring this behavior.";

/// MySQL's own "effectively never" value for the session timeout variables:
/// the documented MAXIMUM of `wait_timeout` / `interactive_timeout` /
/// `net_read_timeout` / `net_write_timeout` (31 536 000 s = 365 days on every
/// non-Windows build).
///
/// MySQL has no `0 = disabled` spelling for these — `0` is below their
/// documented minimum of `1` — so a listener whose `idle_session_timeout` is
/// DISABLED reports the maximum instead. A connection pool that sizes its idle
/// recycling from `wait_timeout` then simply never recycles on a timeout,
/// which is exactly what this server does.
const MYSQL_TIMEOUT_NEVER_SECS: i64 = 31_536_000;

impl<S: AsyncRead + AsyncWrite + Unpin + Send> Drop for MySqlHandler<S> {
    fn drop(&mut self) {
        // Roll back any open transaction and release the session when the
        // connection ends, however it ends.
        super::kill::unregister(self.backend_pid);
        let _ = self.database.destroy_session(self.session_id);
    }
}

impl<S: AsyncRead + AsyncWrite + Unpin + Send> MySqlHandler<S> {
    /// sprinter 1703dba8e82d: publish THIS connection's session-private table
    /// namespace around a piece of work that lists tables AHEAD of the engine.
    ///
    /// `SHOW TABLES`, `SHOW TABLE STATUS` and the `information_schema` route
    /// (which delegates to the PostgreSQL catalog interceptor) all read
    /// `Catalog::list_tables()` directly, without entering an
    /// `EmbeddedDatabase` `_for_session` funnel — so the per-statement
    /// scoped-state thread-local is not installed and the filter would treat
    /// this connection as having no session, hiding its OWN temp tables. The
    /// `SessionId` is the answer on this path; see
    /// `crate::protocol::postgres::handler::PgConnectionHandler::temp_namespace_guard`.
    ///
    /// `None` until some connection to this database creates a temp table. The
    /// guard is `!Send`; keep it inside the synchronous call it wraps.
    ///
    /// sprinter 6bc4a4040eb7 (phase B3): also publishes the session's backend
    /// state when it is on a branch, so `SHOW TABLES` and the catalog
    /// interceptor list the branch's tables (see the PostgreSQL handler's
    /// twin).
    fn temp_namespace_guard(&self) -> crate::ProtocolCatalogGuard {
        let temp = if self.database.storage.temp_tables_present() {
            self.database
                .session_backend_pid(self.session_id)
                .ok()
                .map(crate::sql::temp_tables::TempNamespaceGuard::install)
        } else {
            None
        };
        crate::ProtocolCatalogGuard::new(temp, self.database.session_catalog_probe_scope(self.session_id))
    }

    // ------------------------------------------------------------------
    // Construction
    // ------------------------------------------------------------------

    /// Shared inner constructor: everything both [`Self::new`] and
    /// [`Self::new_pre_negotiated`] set up identically — session creation,
    /// prepared-statement/transaction/counter state, and the disabled
    /// timeouts a caller may later override via [`Self::set_timeouts`]. Only
    /// the handshake-related fields (`seq`, `auth_seed`, `capabilities`,
    /// `character_set`, `status_flags`, `auth_plugin`, `tls_enabled`) differ
    /// between the two call sites and are taken as arguments.
    #[allow(clippy::too_many_arguments)]
    fn new_inner(
        database: Arc<EmbeddedDatabase>,
        stream: S,
        connection_id: u32,
        seq: u8,
        auth_seed: [u8; 20],
        capabilities: CapabilityFlags,
        character_set: u8,
        status_flags: StatusFlags,
        auth_plugin: String,
        tls_enabled: bool,
        tls_kx_group: Option<String>,
        reserved: Option<ReservedSession>,
    ) -> Self {
        let (session_id, backend_pid) = match reserved.and_then(ReservedSession::take) {
            Some(pair) => pair,
            None => {
                let session_id = database
                    .create_network_session("mysql_wire")
                    .expect("wire session creation is infallible");
                (session_id, database.session_backend_pid(session_id).unwrap_or(0))
            }
        };
        let _ = database.set_session_origin(session_id, crate::admin::SessionOrigin::mysql());
        let connection_id = u32::try_from(backend_pid)
            .ok()
            .filter(|id| *id != 0)
            .unwrap_or(connection_id);
        let kill_switch = super::kill::register(backend_pid, database.storage.instance_id());
        let cancel_flag = database
            .session_manager
            .get_session(session_id)
            .ok()
            .map(|session| {
                let scoped = Arc::clone(&session.read().scoped);
                scoped.arm_cancel(rand::random())
            })
            .unwrap_or_default();
        super::listener_started();
        let _ = database.set_session_isolation(session_id, crate::session::IsolationLevel::RepeatableRead);
        Self {
            database,
            stream,
            seq,
            connection_id,
            capabilities,
            status_flags,
            character_set,
            auth_seed,
            auth_plugin,
            username: None,
            current_database: None,
            in_transaction: false,
            statement_verb: String::new(),
            prepared_statements: HashMap::new(),
            next_stmt_id: 1,
            last_row_count: 0,
            found_rows: 0,
            last_insert_id: 0,
            ps_out_params: false,
            session_id,
            timeouts: ConnectionTimeouts::disabled(),
            tls_enabled,
            tls_kx_group,
            auth: None,
            transport_secure: false,
            vars: super::vars::SessionVars::default(),
            listener_timeouts: ConnectionTimeouts::disabled(),
            more_results: false,
            last_was_error: false,
            txn_read_only: false,
            next_txn_isolation: None,
            next_txn_read_only: None,
            applied_isolation: "REPEATABLE-READ".to_string(),
            questions: 0,
            backend_pid,
            kill_switch,
            cancel_flag,
            peer_addr: None,
            last_error_state: String::new(),
        }
    }

    /// Record the peer socket address captured at `accept` time and publish it
    /// to `pg_stat_activity` / `hdb_sessions` and the audit log.
    pub(crate) fn set_peer_address(&mut self, addr: Option<std::net::SocketAddr>) {
        self.peer_addr = addr;
        if let Some(a) = addr {
            let ip = a.ip().to_string();
            let _ = self
                .database
                .set_session_client_address(self.session_id, Some(&ip), i32::from(a.port()));
        }
    }

    /// Audit log context for this MySQL connection.
    pub(super) fn audit_context(&self) -> crate::audit::sink::Context {
        let session = u64::try_from(self.backend_pid).unwrap_or(self.session_id.0);
        let branch = self
            .database
            .session_manager
            .get_session(self.session_id)
            .ok()
            .map_or_else(|| "main".to_string(), |s| s.read().scoped.branch_name());
        let client = self.peer_addr.map_or_else(|| "mysql".to_string(), |a| a.to_string());
        let database = self
            .current_database
            .clone()
            .filter(|d| !d.is_empty())
            .unwrap_or_else(|| "heliosdb".to_string());
        crate::audit::sink::Context {
            session,
            role: self.username.clone().unwrap_or_default(),
            client,
            database,
            branch,
        }
    }

    /// Admit the authenticated MySQL login against per-role connection limits and
    /// the audit log (`[audit] on_error = "refuse"`), publishing database name and
    /// emitting the `"connect"` audit record.
    pub(super) async fn admit_mysql_login(&mut self) -> Result<()> {
        if let Err(e) = crate::audit::sink::preflight(Some(crate::audit::chain::EventClass::Connection)) {
            let msg = e.to_string();
            let _ = crate::audit::sink::record_connection(&self.audit_context(), "login failed", &msg, "58030");
            let _ = self.send_error(1105, "58030", &msg).await;
            return Err(MySqlError::ConnectionClosed);
        }
        if let Err(e) = self
            .database
            .set_session_login_user(self.session_id, self.username.clone())
        {
            let text = e.to_string();
            if text.contains(crate::session::role_limits::CONFIGURATION_LIMIT_EXCEEDED_MARKER) {
                let clean = text
                    .strip_prefix("Query execution error: ")
                    .unwrap_or(&text)
                    .strip_prefix("configuration_limit_exceeded: ")
                    .unwrap_or(&text)
                    .to_string();
                let _ = crate::audit::sink::record_connection(&self.audit_context(), "login failed", &clean, "53400");
                let _ = self.send_error(1203, "53400", &clean).await;
                return Err(MySqlError::ConnectionClosed);
            }
            return Err(MySqlError::Db(e));
        }
        if let Some(ref db_name) = self.current_database {
            if !db_name.is_empty() {
                let _ = self.database.set_session_database_name(self.session_id, db_name);
            }
        }
        let detail = if self.auth.is_some() {
            "listener mysql, authentication password"
        } else {
            "listener mysql, authentication trust"
        };
        if let Err(e) = crate::audit::sink::record_connection(&self.audit_context(), "connect", detail, "ok") {
            tracing::error!("audit log: MySQL connection not recorded: {e}");
        }
        Ok(())
    }

    /// Install the listener's authenticator and say whether this connection's
    /// transport is secure (TLS or the Unix socket). Before the handshake is
    /// sent: with an authenticator the greeting names `caching_sha2_password`.
    pub(crate) fn set_auth(&mut self, auth: Option<Arc<super::auth::MysqlAuth>>, transport_secure: bool) {
        if auth.is_some() {
            self.auth_plugin = super::auth::CACHING_SHA2_PASSWORD.to_string();
        }
        self.auth = auth;
        self.transport_secure = transport_secure;
    }

    fn new(database: Arc<EmbeddedDatabase>, stream: S, connection_id: u32) -> Self {
        let mut auth_seed = [0u8; 20];
        use rand::Rng;
        rand::thread_rng().fill(&mut auth_seed);

        Self::new_inner(
            database,
            stream,
            connection_id,
            0,
            auth_seed,
            CapabilityFlags::server_default(false),
            UTF8MB4_GENERAL_CI,
            StatusFlags::default_flags(),
            "mysql_native_password".into(),
            false,
            None,
            None,
        )
    }

    /// Construct a handler whose HandshakeV10 greeting has ALREADY been sent
    /// and whose `HandshakeResponse41` has ALREADY been read (and, for a TLS
    /// upgrade, re-read over the now-encrypted stream) by
    /// `protocol::mysql::server::MysqlServer::negotiate` — the same
    /// `auth_seed` / `capabilities` / `character_set` / `status_flags` /
    /// `auth_plugin` used to build that already-sent greeting must be passed
    /// in here so the handler's own state matches what the client saw.
    /// `seq` is the NEXT sequence number the handler should use (one past the
    /// client's `HandshakeResponse41`). Call [`Self::finish_handshake`]
    /// immediately after construction to complete authentication.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_pre_negotiated(
        database: Arc<EmbeddedDatabase>,
        stream: S,
        connection_id: u32,
        seq: u8,
        auth_seed: [u8; 20],
        capabilities: CapabilityFlags,
        character_set: u8,
        status_flags: StatusFlags,
        auth_plugin: String,
        tls_enabled: bool,
        tls_kx_group: Option<String>,
    ) -> Self {
        Self::new_inner(
            database,
            stream,
            connection_id,
            seq,
            auth_seed,
            capabilities,
            character_set,
            status_flags,
            auth_plugin,
            tls_enabled,
            tls_kx_group,
            None,
        )
    }

    /// [`Self::new_pre_negotiated`] on a session opened before the greeting
    /// was sent, whose id the greeting announced.
    #[allow(clippy::too_many_arguments)]
    pub(crate) fn new_pre_negotiated_on(
        reserved: ReservedSession,
        database: Arc<EmbeddedDatabase>,
        stream: S,
        connection_id: u32,
        seq: u8,
        auth_seed: [u8; 20],
        capabilities: CapabilityFlags,
        character_set: u8,
        status_flags: StatusFlags,
        auth_plugin: String,
        tls_enabled: bool,
        tls_kx_group: Option<String>,
    ) -> Self {
        Self::new_inner(
            database,
            stream,
            connection_id,
            seq,
            auth_seed,
            capabilities,
            character_set,
            status_flags,
            auth_plugin,
            tls_enabled,
            tls_kx_group,
            Some(reserved),
        )
    }

    /// GH#28: install the listener's connection-lifetime policy after
    /// construction (used by [`crate::protocol::mysql::server::MysqlServer`],
    /// which negotiates TLS — and therefore constructs the handler — before
    /// the idle-timeout loop starts).
    pub(crate) fn set_timeouts(&mut self, timeouts: ConnectionTimeouts) {
        self.listener_timeouts = timeouts.clone();
        self.timeouts = timeouts;
    }

    /// Complete authentication for a [`Self::new_pre_negotiated`] handler
    /// using an already-decoded `HandshakeResponse41` (read by
    /// `MysqlServer::negotiate` over whichever stream — plain or
    /// TLS-upgraded — the client ended up on). Mirrors the tail of
    /// [`Self::handshake_and_authenticate`] after `receive_handshake_response`.
    pub(crate) async fn finish_handshake(&mut self, hs: HandshakeResponse) -> Result<()> {
        self.authenticate(&hs).await?;
        self.admit_mysql_login().await?;
        // sprinter d03de7fc3b22: the MySQL listener's equivalent of the
        // PostgreSQL startup binding. `CLIENT_CONNECT_WITH_DB` carries the
        // database name in the handshake response, and `authenticate` above has
        // just published it as `self.current_database`; that name is resolved
        // against TENANT NAMES by the same rule the PG path uses, so a MySQL
        // client gets the same per-connection metering and RLS gating.
        //
        // NOT a validity check. This listener never refused an unknown database
        // name and still does not — adding that here would break every existing
        // client that connects with a name this server does not model. An
        // unrecognised or reserved name simply binds nothing and falls through
        // to the process-global context exactly as before.
        self.bind_current_database_tenant().await?;
        self.send_ok(0, 0).await?;
        Ok(())
    }

    /// Bind (or rebind) this connection to the tenant named by
    /// `self.current_database` — sprinter d03de7fc3b22.
    ///
    /// Called from the handshake and from `COM_INIT_DB`, the two places MySQL
    /// names a database. A refusal is a spent `max_connections` budget, reported
    /// as ER_CON_COUNT_ERROR (1040 / 08004), which is MySQL's own answer for it.
    async fn bind_current_database_tenant(&mut self) -> Result<()> {
        let Some(db_name) = self.current_database.clone() else {
            return Ok(());
        };
        let login = self.username.clone().unwrap_or_default();
        match self.database.bind_session_tenant(self.session_id, &db_name, &login) {
            Ok(_) => Ok(()),
            Err(e) => {
                // The wire message is MySQL's own wording and nothing more: the
                // internal text names the tenant's UUID, which the peer has no
                // business learning from a refusal. It goes to the log instead.
                warn!(database = %db_name, error = %e, "refusing connection: tenant connection limit");
                let message = format!("Too many connections for database '{db_name}'");
                self.send_error(1040, "08004", &message).await?;
                Err(MySqlError::Db(crate::Error::query_execution(message)))
            }
        }
    }

    /// `have_ssl` / `have_openssl` `SHOW VARIABLES` answer — `YES` only when
    /// TLS is actually configured on this server instance (HDB security fix:
    /// this used to unconditionally report `YES`).
    fn have_ssl_value(&self) -> &'static str {
        if self.tls_enabled {
            "YES"
        } else {
            "NO"
        }
    }

    /// `Ssl_kx_group` / `@@ssl_kx_group` value: the TLS key-exchange group
    /// actually negotiated by THIS connection (empty string on a plaintext
    /// connection — matches MySQL's own convention for unset `Ssl_*` status
    /// variables).
    fn ssl_kx_group_value(&self) -> String {
        self.tls_kx_group.clone().unwrap_or_default()
    }

    /// The value THIS connection reports for MySQL's session timeout
    /// variables — `wait_timeout`, `interactive_timeout`, `net_read_timeout`
    /// and `net_write_timeout` — in SECONDS.
    ///
    /// All four used to be MySQL's stock defaults (`28800` / `30`) spliced in
    /// verbatim, which LIED the moment a listener was configured: a connection
    /// pool that sizes its idle recycling from `wait_timeout` was told 8 hours
    /// while the server was closing idle sessions after (say) 45 seconds, and
    /// the client only found out when its pooled connection came back dead.
    ///
    /// This listener enforces exactly ONE peer-wait budget on an authenticated
    /// connection — GH#28's `idle_session_timeout` (see
    /// [`Self::run_command_loop`]) — and does not distinguish a read timeout
    /// from a write one, so all four variables report that one budget. Values
    /// are converted from the policy's milliseconds to MySQL's seconds, a
    /// sub-second budget rounding UP to `1` (MySQL's minimum) rather than down
    /// to `0`, which would read as "no timeout". A DISABLED budget reports
    /// [`MYSQL_TIMEOUT_NEVER_SECS`].
    ///
    /// Mirrors what the PostgreSQL wire does for `SHOW idle_session_timeout`
    /// (`PgHandler::resolve_session_show_parameter`), rendered in the units
    /// MySQL clients parse. Unlike that handler there is no session-level
    /// override to layer on: the MySQL listener has no `SET` surface for the
    /// idle GUCs, so the listener policy IS the effective policy.
    fn session_timeout_secs(&self) -> i64 {
        let ms = self.timeouts.idle_session_timeout.as_millis();
        if ms == 0 {
            return MYSQL_TIMEOUT_NEVER_SECS;
        }
        let secs = i64::try_from(ms / 1_000).unwrap_or(MYSQL_TIMEOUT_NEVER_SECS);
        secs.clamp(1, MYSQL_TIMEOUT_NEVER_SECS)
    }

    // ------------------------------------------------------------------
    // Sequence helpers
    // ------------------------------------------------------------------

    fn next_seq(&mut self) -> u8 {
        let s = self.seq;
        self.seq = self.seq.wrapping_add(1);
        s
    }

    fn reset_seq(&mut self) {
        self.seq = 0;
    }

    /// Write a MySQL packet, automatically consuming and advancing sequence ids
    /// (including `>= 0xFFFFFF` multi-packet splitting).
    async fn write_pkt(&mut self, payload: &[u8]) -> Result<()> {
        let seq = self.seq;
        self.seq = write_packet_seq(&mut self.stream, seq, payload).await?;
        Ok(())
    }

    // ------------------------------------------------------------------
    // Public entry point
    // ------------------------------------------------------------------

    /// Accept a MySQL client, perform handshake + auth, then enter the
    /// command loop. No connection-lifetime deadlines (the pre-GH#28
    /// behaviour; embedders and tests). Listeners use
    /// [`Self::handle_connection_with_timeouts`].
    pub async fn handle_connection(database: Arc<EmbeddedDatabase>, stream: S, connection_id: u32) -> Result<()> {
        Self::handle_connection_with_timeouts(database, stream, connection_id, ConnectionTimeouts::disabled()).await
    }

    /// GH#28: [`Self::handle_connection`] under the listener's policy. The
    /// handshake + authentication runs under ONE absolute
    /// `authentication_timeout` deadline (expiry: write nothing, return `Ok`,
    /// the `Drop` impl releases the session and the caller its permit); each
    /// wait for the next command is bounded by `idle_session_timeout` /
    /// `idle_in_transaction_session_timeout` (expiry: ERR 4031 under the same
    /// bound, then close). Statement execution is never bounded.
    pub async fn handle_connection_with_timeouts(
        database: Arc<EmbeddedDatabase>,
        stream: S,
        connection_id: u32,
        timeouts: ConnectionTimeouts,
    ) -> Result<()> {
        Self::handle_connection_with_auth(database, stream, connection_id, timeouts, None, false).await
    }

    /// [`Self::handle_connection_with_timeouts`] for a listener that asks for
    /// a password: `auth` is its authenticator (`None` is `trust`), and
    /// `transport_secure` says whether this stream is encrypted or local (TLS,
    /// the Unix socket), which decides how the password may travel.
    pub async fn handle_connection_with_auth(
        database: Arc<EmbeddedDatabase>,
        stream: S,
        connection_id: u32,
        timeouts: ConnectionTimeouts,
        auth: Option<Arc<super::auth::MysqlAuth>>,
        transport_secure: bool,
    ) -> Result<()> {
        let mut handler = Self::new(database, stream, connection_id);
        handler.set_timeouts(timeouts);
        handler.set_auth(auth, transport_secure);
        let connection_id = handler.connection_id;
        info!("New MySQL connection: id={}", connection_id);

        // Handshake + authenticate under one absolute deadline.
        let auth_deadline = handler
            .timeouts
            .read_deadline(SessionActivity::Authenticating)
            .map(|d| tokio::time::Instant::now() + d);
        match auth_deadline {
            Some(at) => match tokio::time::timeout_at(at, handler.handshake_and_authenticate()).await {
                Ok(result) => result?,
                Err(_elapsed) => {
                    // DEBUG, not higher: scanners produce this at volume.
                    debug!(
                        "MySQL connection {}: authentication_timeout expired during handshake; closing",
                        connection_id
                    );
                    return Ok(());
                }
            },
            None => handler.handshake_and_authenticate().await?,
        }

        handler.run_command_loop().await
    }

    /// The command loop, run after handshake + authentication have already
    /// completed. Split out of [`Self::handle_connection_with_timeouts`] so
    /// [`crate::protocol::mysql::server::MysqlServer`] can negotiate TLS (and
    /// therefore handshake + authenticate) itself — with a handler
    /// constructed via [`Self::new_pre_negotiated`] /
    /// [`Self::finish_handshake`] — and then drive the same command loop.
    ///
    /// The idle deadline bounds ONLY the wait for the first byte of the next
    /// command packet (first byte disarms, like the PostgreSQL path) — never
    /// the rest of a packet already arriving, and never statement execution.
    pub(crate) async fn run_command_loop(&mut self) -> Result<()> {
        let connection_id = self.connection_id;
        loop {
            self.reset_seq();
            let activity = if self.in_transaction {
                SessionActivity::IdleInTransaction
            } else {
                SessionActivity::Idle
            };
            let budget = self.timeouts.read_deadline(activity);
            // `KILL CONNECTION` from another session ends the wait (and the
            // connection); checked first, so a kill that arrived while a
            // statement ran is honoured before the next command is read.
            let kill_switch = Arc::clone(&self.kill_switch);
            let next = tokio::select! {
                biased;
                () = kill_switch.killed() => None,
                received = self.receive_command_deadlined(budget) => Some(received),
            };
            let Some(next) = next else {
                info!("MySQL connection {} closed: killed by another session", connection_id);
                let _ = tokio::time::timeout(
                    std::time::Duration::from_secs(1),
                    self.send_error(1053, "08S01", "Server shutdown in progress: this connection was killed"),
                )
                .await;
                break;
            };
            // A `KILL QUERY` that found no statement running does nothing.
            self.cancel_flag.store(false, std::sync::atomic::Ordering::Release);
            let received = match next {
                Ok(Some(received)) => Ok(received),
                Ok(None) => {
                    info!(
                        "MySQL connection {} closed: idle for longer than the configured {:?} timeout",
                        connection_id, activity
                    );
                    // Bounded teardown: a peer that stopped reading must
                    // not become the new immortal await. The bound is the
                    // budget that just expired (`None` is unreachable here:
                    // an unarmed wait never expires).
                    let _ = tokio::time::timeout(
                        budget.unwrap_or(std::time::Duration::from_secs(1)),
                        self.send_error(4031, "HY000", MYSQL_IDLE_DISCONNECT_MESSAGE),
                    )
                    .await;
                    break;
                }
                Err(e) => Err(e),
            };
            match received {
                Ok((cmd, payload)) => {
                    if let Err(e) = self.dispatch_command(cmd, payload).await {
                        match e {
                            MySqlError::ConnectionClosed => {
                                info!("MySQL connection {} closed", connection_id);
                                break;
                            }
                            MySqlError::Db(ref db_err) => {
                                error!("Command error: {}", e);
                                let _ = self.send_statement_error_for(db_err).await;
                            }
                            MySqlError::PacketTooLarge(last_seq) => {
                                self.seq = last_seq.wrapping_add(1);
                                let _ = self
                                    .send_error(
                                        1153,
                                        "08S01",
                                        "Got a packet bigger than 'max_allowed_packet' bytes",
                                    )
                                    .await;
                                info!(
                                    "MySQL connection {} closed: packet exceeded max_allowed_packet ({} bytes)",
                                    connection_id, MAX_ALLOWED_PACKET
                                );
                                break;
                            }
                            _ => {
                                error!("Command error: {}", e);
                                let _ = self.send_statement_error(&e.to_string()).await;
                            }
                        }
                    }
                    if self.kill_switch.is_killed() {
                        info!("MySQL connection {} closed: killed while statement ran", connection_id);
                        break;
                    }
                }
                Err(MySqlError::ConnectionClosed) => {
                    info!("MySQL connection {} disconnected", connection_id);
                    break;
                }
                Err(MySqlError::PacketTooLarge(last_seq)) => {
                    self.seq = last_seq.wrapping_add(1);
                    let _ = self
                        .send_error(1153, "08S01", "Got a packet bigger than 'max_allowed_packet' bytes")
                        .await;
                    info!(
                        "MySQL connection {} closed: packet exceeded max_allowed_packet ({} bytes)",
                        connection_id, MAX_ALLOWED_PACKET
                    );
                    break;
                }
                Err(e) => {
                    error!("Receive error: {}", e);
                    break;
                }
            }
        }
        if let Err(e) = crate::audit::sink::record_connection(&self.audit_context(), "disconnect", "", "ok") {
            tracing::error!("audit log: MySQL disconnect not recorded: {e}");
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // Handshake
    // ------------------------------------------------------------------

    /// Handshake + (trust) authentication + the first OK packet — the whole
    /// pre-authentication exchange, bounded as ONE unit by the caller.
    async fn handshake_and_authenticate(&mut self) -> Result<()> {
        self.send_handshake().await?;
        let hs = self.receive_handshake_response().await?;
        // Trust without an authenticator, the password exchange with one
        // (`handler/login.rs`).
        self.authenticate(&hs).await?;
        self.admit_mysql_login().await?;
        self.send_ok(0, 0).await?;
        Ok(())
    }

    async fn send_handshake(&mut self) -> Result<()> {
        let p = build_handshake_v10(
            self.connection_id,
            &self.auth_seed,
            &self.capabilities,
            self.character_set,
            &self.status_flags,
            &self.auth_plugin,
        );
        self.write_pkt(&p).await?;
        debug!("Sent HandshakeV10");
        Ok(())
    }

    async fn receive_handshake_response(&mut self) -> Result<HandshakeResponse> {
        let (seq, payload) = read_packet(&mut self.stream).await?;
        self.seq = seq.wrapping_add(1);
        HandshakeResponse::decode(payload, &self.capabilities)
    }

    // ------------------------------------------------------------------
    // Command receive / dispatch
    // ------------------------------------------------------------------

    async fn receive_command(&mut self) -> Result<(Command, Bytes)> {
        match self.receive_command_deadlined(None).await? {
            Some(received) => Ok(received),
            // An unarmed wait never expires; treat the impossible as a close
            // rather than panic.
            None => Err(MySqlError::ConnectionClosed),
        }
    }

    /// GH#28 (c2): receive the next command, bounding ONLY the wait for its
    /// first byte by `deadline` (see [`read_packet_deadlined`]). `Ok(None)` =
    /// the deadline expired before any byte arrived.
    async fn receive_command_deadlined(
        &mut self,
        deadline: Option<std::time::Duration>,
    ) -> Result<Option<(Command, Bytes)>> {
        let Some((seq, mut payload)) =
            read_logical_packet_deadlined(&mut self.stream, deadline, Some(self.seq), MAX_ALLOWED_PACKET).await?
        else {
            return Ok(None);
        };
        self.seq = seq.wrapping_add(1);

        if payload.is_empty() {
            return Err(MySqlError::Protocol("empty command packet".into()));
        }

        let cmd_byte = payload.get_u8();
        let command = Command::from_u8(cmd_byte).ok_or(MySqlError::Unsupported(cmd_byte))?;

        debug!("Received {:?}", command);
        Ok(Some((command, payload)))
    }

    async fn dispatch_command(&mut self, cmd: Command, payload: Bytes) -> Result<()> {
        match cmd {
            Command::ComQuit => {
                return Err(MySqlError::ConnectionClosed);
            }
            Command::ComPing => {
                self.send_ok(0, 0).await?;
            }
            Command::ComInitDb => {
                self.handle_init_db(payload).await?;
            }
            Command::ComQuery => {
                self.handle_com_query(payload).await?;
            }
            Command::ComStmtPrepare => {
                self.handle_stmt_prepare(payload).await?;
            }
            Command::ComStmtExecute => {
                self.handle_stmt_execute(payload).await?;
            }
            Command::ComStmtSendLongData => {
                self.handle_stmt_send_long_data(payload)?;
            }
            Command::ComStmtClose => {
                self.handle_stmt_close(payload);
            }
            Command::ComStmtReset => {
                self.handle_stmt_reset(payload).await?;
            }
            Command::ComSetOption => {
                self.handle_set_option(payload).await?;
            }
            Command::ComResetConnection => {
                // HDB-008: COM_RESET_CONNECTION must also end the ENGINE
                // transaction, not only the handler's flags; sprinter
                // 6bc4a4040eb7: and go back to the branch the connection was
                // opened on. It also forgets every session variable, user
                // variable and prepared statement (`reset_session_state`).
                self.reset_session_state();
                self.send_ok(0, 0).await?;
            }
            Command::ComChangeUser => {
                self.handle_change_user(payload).await?;
            }
            Command::ComStatistics => {
                // Return a simple statistics string (no packet framing
                // beyond the normal packet header).
                let stats = format!(
                    "Uptime: 0  Threads: 1  Questions: 0  Slow queries: 0  \
                     Opens: 0  Flush tables: 0  Open tables: 0  \
                     Queries per second avg: 0.000"
                );
                self.write_pkt(stats.as_bytes()).await?;
            }
            _ => {
                warn!("Unsupported MySQL command: {:?}", cmd);
                self.send_error(1047, "08S01", &format!("Unsupported command: {:?}", cmd))
                    .await?;
            }
        }
        Ok(())
    }

    // ------------------------------------------------------------------
    // COM_INIT_DB
    // ------------------------------------------------------------------

    async fn handle_init_db(&mut self, payload: Bytes) -> Result<()> {
        let db_name = String::from_utf8_lossy(&payload).to_string();
        debug!("COM_INIT_DB: {}", db_name);
        self.switch_database(&db_name).await
    }

    fn active_schema_name(&self) -> Option<String> {
        self.database.session_current_schema(self.session_id).ok().flatten()
    }

    fn resolve_catalog_table_key(&self, table_name: &str) -> String {
        if !table_name.contains('.') {
            if let Some(schema) = self.active_schema_name() {
                if !schema.eq_ignore_ascii_case("public") {
                    return format!("{}.{}", schema.to_ascii_lowercase(), table_name.to_ascii_lowercase());
                }
            }
        }
        table_name.to_string()
    }

    /// Switch the active database / schema for both `COM_INIT_DB` and SQL `USE <db>`.
    async fn switch_database(&mut self, db_name: &str) -> Result<()> {
        let db_name = db_name.trim();
        let is_default_db = db_name.eq_ignore_ascii_case("heliosdb") || db_name.eq_ignore_ascii_case("public");
        let (matched_schema, db_exists) = if is_default_db {
            (Some("public".to_string()), true)
        } else {
            let catalog = self.database.storage.catalog();
            let exact_schema = catalog.schema_exists(db_name).unwrap_or(false);
            let lower = db_name.to_ascii_lowercase();
            let lower_schema = !exact_schema && lower != db_name && catalog.schema_exists(&lower).unwrap_or(false);
            let schema_name = if exact_schema {
                Some(db_name.to_string())
            } else if lower_schema {
                Some(lower)
            } else {
                None
            };
            let de = schema_name.is_none() && catalog.database_exists(db_name).unwrap_or(false);
            (schema_name, de)
        };

        if !is_default_db && matched_schema.is_none() && !db_exists {
            return self
                .send_error(1049, "42000", &format!("Unknown database '{db_name}'"))
                .await;
        }

        let _ = self.database.set_session_database_name(self.session_id, db_name);
        self.current_database = Some(db_name.to_string());
        self.bind_current_database_tenant().await?;

        if is_default_db {
            let _ = self
                .database
                .set_session_search_path(self.session_id, vec!["public".to_string()]);
        } else {
            let schema_ident = matched_schema.unwrap_or_else(|| db_name.to_ascii_lowercase());
            if db_exists {
                let create_schema = format!("CREATE SCHEMA IF NOT EXISTS {}", quote_sql_ident(&schema_ident));
                let _ = self.database.execute_for_session(self.session_id, &create_schema);
            }
            let _ = self
                .database
                .set_session_search_path(self.session_id, vec![schema_ident]);
        }
        self.send_ok(0, 0).await
    }

    // ------------------------------------------------------------------
    // COM_QUERY  —  the core handler
    // ------------------------------------------------------------------

    /// The session value a function stands for.
    fn session_fn_value(&self, kind: SessionFn) -> Value {
        match kind {
            SessionFn::FoundRows => Value::Int8(self.found_rows as i64),
            SessionFn::LastInsertId => Value::Int8(self.last_insert_id as i64),
            SessionFn::Version => Value::String(SERVER_VERSION.to_string()),
            SessionFn::ConnectionId => Value::Int8(i64::from(self.connection_id)),
        }
    }

    /// Replace each call (byte ranges found in the code-only view) by the
    /// session value as a SQL literal.
    fn substitute_session_calls(&self, sql: &str, calls: &[(usize, usize, SessionFn)]) -> String {
        let mut out = String::with_capacity(sql.len());
        let mut cursor = 0usize;
        for &(start, end, kind) in calls {
            let Some(before) = sql.get(cursor..start) else {
                continue;
            };
            out.push_str(before);
            match kind {
                SessionFn::FoundRows => out.push_str(&self.found_rows.to_string()),
                SessionFn::LastInsertId => out.push_str(&self.last_insert_id.to_string()),
                SessionFn::ConnectionId => out.push_str(&self.connection_id.to_string()),
                SessionFn::Version => {
                    out.push('\'');
                    out.push_str(&SERVER_VERSION.replace('\'', "''"));
                    out.push('\'');
                }
            }
            cursor = end;
        }
        out.push_str(sql.get(cursor..).unwrap_or(""));
        out
    }

    async fn handle_com_query(&mut self, payload: Bytes) -> Result<()> {
        // Strip trailing null bytes (some MySQL clients send NUL-terminated strings)
        let raw_bytes = payload.as_ref();
        let trimmed_bytes = raw_bytes.strip_suffix(&[0]).unwrap_or(raw_bytes);
        let raw_sql = super::translator::decode_wire_sql_bytes(trimmed_bytes);

        // A packet may hold several statements: each one is run and answered
        // by itself, every answer but the last flagged
        // SERVER_MORE_RESULTS_EXISTS, and the first error ends the batch
        // (`super::batch`). A client that did not negotiate
        // CLIENT_MULTI_STATEMENTS may send one statement only, as in MySQL.
        let raw_pieces = super::batch::split_statements(&raw_sql);
        let statements: Vec<std::borrow::Cow<'_, str>> = if raw_pieces.len() >= 2
            && raw_pieces.iter().any(|s| {
                super::translator::skip_leading_comments(s)
                    .trim_start()
                    .get(..6)
                    .is_some_and(|kw| kw.eq_ignore_ascii_case("CREATE"))
            }) {
            crate::sql::trigger_syntax::rejoin_inline_triggers_mysql(raw_pieces.into_iter().map(str::to_owned).collect())
                .into_iter()
                .map(std::borrow::Cow::Owned)
                .collect()
        } else {
            raw_pieces.into_iter().map(std::borrow::Cow::Borrowed).collect()
        };
        let Some(last) = statements.len().checked_sub(1) else {
            return self.send_ok(0, 0).await;
        };
        if last > 0 && !self.capabilities.has(CapabilityFlags::CLIENT_MULTI_STATEMENTS) {
            return self
                .send_error(
                    1064,
                    "42000",
                    "You have an error in your SQL syntax: this connection did not ask for multiple statements \
                     (CLIENT_MULTI_STATEMENTS), so one query may hold one statement only",
                )
                .await;
        }
        for (index, statement) in statements.iter().enumerate() {
            self.more_results = index < last;
            self.last_was_error = false;
            let outcome = self.run_statement(statement.as_ref()).await;
            if outcome.is_err() || self.last_was_error {
                self.more_results = false;
                return outcome;
            }
        }
        self.more_results = false;
        Ok(())
    }

    /// Run one statement of a `COM_QUERY`, auditing synchronous & selected classes.
    async fn run_statement(&mut self, raw_statement: &str) -> Result<()> {
        let raw_sql = super::batch::versioned_set(raw_statement).unwrap_or(raw_statement);
        let raw_trimmed = super::translator::skip_leading_comments(raw_sql).trim();
        let is_kill = super::kill::parse_kill(raw_trimmed).is_some();
        let translated = super::translator::translate(raw_sql);
        let audit_sql = if super::accounts::parse_account_statement(raw_trimmed).is_some() {
            raw_trimmed.to_string()
        } else {
            super::translator::skip_leading_comments(&translated).trim().to_string()
        };
        let class = if is_kill {
            None
        } else {
            crate::audit::sink::recorded_class(&audit_sql)
        };
        if let Err(e) = crate::audit::sink::preflight(class) {
            return self.send_error(1105, "58030", &e.to_string()).await;
        }
        self.last_error_state.clear();
        self.last_row_count = 0;
        let result = self.run_statement_unaudited(raw_statement).await;
        if class.is_some() {
            let outcome = match &result {
                Err(_) => "error".to_string(),
                Ok(()) if self.last_was_error && !self.last_error_state.is_empty() => self.last_error_state.clone(),
                Ok(()) if self.last_was_error => "error".to_string(),
                Ok(()) => "ok".to_string(),
            };
            if let Err(e) =
                crate::audit::sink::record_statement(&self.audit_context(), &audit_sql, &outcome, self.last_row_count)
            {
                tracing::error!("audit log: MySQL statement not recorded: {e}");
            }
        }
        result
    }

    async fn run_statement_unaudited(&mut self, raw_statement: &str) -> Result<()> {
        self.execute_mysql_statement(raw_statement, None, &[], None, false)
            .await
    }

    async fn execute_mysql_statement(
        &mut self,
        raw_statement: &str,
        translated_override: Option<&str>,
        params: &[Value],
        calc_found_rows_override: Option<bool>,
        binary: bool,
    ) -> Result<()> {
        self.questions = self.questions.wrapping_add(1);
        // The statement log of a conformance run: `RUST_LOG=mysql_statements=debug`.
        if tracing::enabled!(target: "mysql_statements", tracing::Level::DEBUG) {
            tracing::debug!(
                target: "mysql_statements",
                "[{}] query: {}",
                self.connection_id,
                super::batch::one_line(raw_statement)
            );
        }
        // `/*!40101 SET ... */`: MySQL runs it, and so does this listener.
        let raw_sql = super::batch::versioned_set(raw_statement).unwrap_or(raw_statement);
        let raw_trimmed = super::translator::skip_leading_comments(raw_sql).trim();
        let calc_found_rows =
            calc_found_rows_override.unwrap_or_else(|| compat_rewrite::has_sql_calc_found_rows(raw_trimmed));

        // Apply MySQL-to-PostgreSQL SQL translation (or reuse prepared translation).
        let translated_owned;
        let sql = if let Some(override_sql) = translated_override {
            override_sql
        } else {
            translated_owned = super::translator::translate(raw_sql);
            translated_owned.as_str()
        };
        self.statement_verb = crate::privileges::mysql::statement_verb(sql);

        // Always log CREATE TABLE translation at INFO level for diagnostics
        if translated_override.is_none() {
            let is_create = raw_sql.to_ascii_uppercase().contains("CREATE TABLE");
            if is_create {
                info!("MySQL DDL in:  {}", raw_sql.chars().take(200).collect::<String>());
                info!("MySQL DDL out: {}", sql.chars().take(200).collect::<String>());
            } else if sql != raw_sql {
                debug!("MySQL→PG: {}", sql.chars().take(200).collect::<String>());
            }
        }
        // v01.1: classify (and run) from the first keyword, past any leading
        // comment, so `/* c */ SELECT 2` returns its result set.
        let sql_no_hash = strip_mysql_hash_comments(sql);
        let trimmed = super::translator::skip_leading_comments(sql_no_hash.as_ref()).trim();
        if trimmed.is_empty() {
            return self.send_ok(0, 0).await;
        }

        // A `SET` that names one of this listener's own variables
        // (`transaction_isolation`, `autocommit`, ...) is its to answer, also
        // where the engine has a parameter of the same name.
        let mysql_set = session::set_names_listener_variable(raw_trimmed);

        // sprinter f4f5d450e816: `SET` / `SET LOCAL` / `RESET application_name`
        // lands on this session.
        if !mysql_set
            && (starts_with_icase(trimmed, "SET ") || starts_with_icase(trimmed, "RESET "))
            && EmbeddedDatabase::is_application_name_statement(trimmed)
        {
            return match self
                .database
                .try_handle_session_application_name(self.session_id, trimmed)
            {
                Ok(_) => self.send_ok(0, 0).await,
                Err(e) => self.send_error(1064, "42000", &e.to_string()).await,
            };
        }

        // sprinter a3077a3f68d8: a USER-SETTABLE engine parameter
        // (`statement_timeout`, `work_mem`, `bulk_load_mode`, the planner
        // switches) lands on THIS session.
        if !mysql_set
            && (starts_with_icase(trimmed, "SET ") || starts_with_icase(trimmed, "RESET "))
            && EmbeddedDatabase::is_session_guc_statement(trimmed)
        {
            return match self.database.try_handle_session_guc(self.session_id, trimmed) {
                Ok(_) => self.send_ok(0, 0).await,
                Err(e) => self.send_statement_error_for(&e).await,
            };
        }

        // sprinter 6bc4a4040eb7 (B1): `USE BRANCH x` / `USE DATABASE BRANCH x`
        // and `SET` / `RESET` / `SHOW heliosdb.branch` bind (or report) THIS
        // connection's branch — the same per-session binding the PostgreSQL wire
        // uses.
        if EmbeddedDatabase::is_branch_binding_statement(trimmed) {
            // Off the async worker: `MERGE BRANCH x ABORT` can wait for the
            // statements on the branch.
            let session_id = self.session_id;
            let answered = crate::runtime_offload::offload_statement(|| {
                self.database.try_handle_session_branch_statement(session_id, trimmed)
            });
            return match answered {
                Ok(Some((rows, schema))) if !schema.columns.is_empty() => {
                    let cols: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
                    self.send_result_set_with_mode(Some(&schema), &cols, &rows, binary).await
                }
                Ok(_) => self.send_ok(0, 0).await,
                Err(e) => self.send_error(1049, "42000", &e.to_string()).await,
            };
        }

        // Privileges and server-control statements (`SET ROLE`, `SET SESSION
        // AUTHORIZATION`, `SET NODE ALIAS`) go to the engine before MySQL
        // session-variable handling.
        if starts_with_icase(trimmed, "SET ")
            && (crate::privileges::statement::is_access_statement(trimmed) || is_set_node_alias(trimmed))
        {
            return self.execute_dml(trimmed).await;
        }

        // ---- SET: session variables, user variables, transaction
        // characteristics, SET PASSWORD. Read from the statement as the client
        // wrote it: every assignment takes effect, is stored with a documented
        // "no effect", or is refused (`handler/session.rs`). ----
        if super::vars::strip_keyword(raw_trimmed, "SET").is_some() {
            return self.handle_set(raw_trimmed).await;
        }

        // ---- KILL [CONNECTION | QUERY] id ----
        if let Some(parsed) = super::kill::parse_kill(raw_trimmed) {
            return match parsed {
                Ok((target, id)) => self.handle_kill(target, id).await,
                Err(e) => self.send_var_error(&e).await,
            };
        }

        // ---- CREATE USER / ALTER USER / DROP USER: the server's roles ----
        if let Some(parsed) = super::accounts::parse_account_statement(raw_trimmed) {
            return match parsed.and_then(|statement| self.run_account_statement(statement)) {
                Ok(()) => self.send_ok(0, 0).await,
                Err(e) => self.send_var_error(&e).await,
            };
        }

        // ---- SHOW commands ----
        if starts_with_word_icase(trimmed, "SHOW") {
            return self.handle_show(trimmed, params, binary).await;
        }

        // ---- DESCRIBE / DESC ----
        if starts_with_word_icase(trimmed, "DESCRIBE") || starts_with_word_icase(trimmed, "DESC") {
            return self.handle_describe(trimmed, params, binary).await;
        }

        // ---- Transaction control ----
        let view = super::translator::code_view(trimmed);
        if let Some(classified) = session::classify_txn(&view) {
            return match classified {
                Ok(statement) => self.handle_txn_statement(statement).await,
                Err(e) => self.send_var_error(&e).await,
            };
        }

        // ---- Session functions: FOUND_ROWS() / LAST_INSERT_ID() / VERSION() ----
        // Answered from the session only when the WHOLE statement is that one
        // call. Anywhere else (an INSERT value, a WHERE, a literal that merely
        // mentions the name) the statement runs; calls in its code are replaced
        // by the session value first, and calls in literals are left alone.
        let calls = find_session_calls(&view);
        let substituted;
        let (trimmed, view) = if calls.is_empty() {
            (trimmed, view)
        } else {
            if let Some((kind, column)) = exact_session_select(trimmed, &view, &calls) {
                let value = self.session_fn_value(kind);
                self.found_rows = 1;
                self.last_row_count = 1;
                return self
                    .send_result_set_with_mode(None, &[column], &[Tuple::new(vec![value])], binary)
                    .await;
            }
            substituted = self.substitute_session_calls(trimmed, &calls);
            let t = substituted.trim();
            (t, super::translator::code_view(t))
        };

        // Extract `@var` output slots before `resolve_variables` substitutes literals into `CALL`.
        let call_uvar_slots = if is_call_keyword(trimmed) {
            extract_call_uvar_slots(trimmed)
        } else {
            Vec::new()
        };

        // ---- System variables (@@name) and user variables (@name) ----
        // Must run BEFORE `try_extract_last_insert_id_arg` so `LAST_INSERT_ID(@x)`
        // resolves `@x` before evaluating the argument expression.
        let resolved;
        let (trimmed, view) = if view.contains('@') {
            match self.resolve_variables(trimmed, binary).await? {
                Ok(None) => return Ok(()),
                Ok(Some(text)) => {
                    resolved = text;
                    let t = resolved.trim();
                    (t, super::translator::code_view(t))
                }
                Err(e) => return self.send_var_error(&e).await,
            }
        } else {
            (trimmed, view)
        };

        // `SELECT LAST_INSERT_ID(expr)` evaluates `<expr>`, stores it as the
        // session's `last_insert_id`, and returns it as a 1-row result set.
        if let Some((inner_sql, alias)) = compat_rewrite::try_extract_last_insert_id_arg(trimmed, &view) {
            let eval_sql = format!("SELECT ({inner_sql}) AS {}", quote_sql_ident(&alias));
            let query_res = if params.is_empty() {
                self.database.query_with_schema_for_session(self.session_id, &eval_sql)
            } else {
                self.database
                    .query_params_with_schema_for_session(self.session_id, &eval_sql, params)
            };
            match query_res {
                Ok((rows, schema)) => {
                    let val = rows
                        .first()
                        .and_then(|r| r.values.first())
                        .cloned()
                        .unwrap_or(Value::Int8(0));
                    let new_id = match &val {
                        Value::Int2(n) => (*n).max(0) as u64,
                        Value::Int4(n) => (*n).max(0) as u64,
                        Value::Int8(n) => (*n).max(0) as u64,
                        Value::Numeric(s) | Value::String(s) => s.trim().parse::<u64>().unwrap_or(0),
                        _ => 0,
                    };
                    self.last_insert_id = new_id;
                    self.found_rows = 1;
                    self.last_row_count = 1;
                    return self
                        .send_result_set_with_mode(Some(&schema), &[alias], &[Tuple::new(vec![val])], binary)
                        .await;
                }
                Err(e) => return self.send_statement_error(&e.to_string()).await,
            }
        }

        // ---- USE database — SQL-level database switch ----
        if starts_with_icase(trimmed, "USE ") {
            let db_arg = trimmed
                .get(4..)
                .unwrap_or("")
                .trim()
                .trim_end_matches(';')
                .trim()
                .trim_matches(|c| c == '"' || c == '`');
            if db_arg.is_empty() {
                return self.send_error(1049, "42000", "Unknown database ''").await;
            }
            return self.switch_database(db_arg).await;
        }

        // A write in a READ ONLY transaction, an unkeyed UPDATE or DELETE
        // under sql_safe_updates.
        if let Some(refusal) = self.statement_refusal(&view) {
            return self.send_var_error(&refusal).await;
        }

        // ---- INFORMATION_SCHEMA queries — intercept before SQL parser ----
        if view_reads_information_schema(trimmed, &view) {
            let limit = self.select_row_limit(&view);
            return self
                .handle_information_schema(trimmed, params, limit, calc_found_rows, binary)
                .await;
        }

        // Spec R5.1: MySQL commits the open transaction before a statement that defines
        // data, which then runs by itself, so nothing is left open after it.
        let defines_data = causes_implicit_commit(trimmed);
        if defines_data {
            self.implicit_commit()?;
        }

        // ---- SELECT / EXPLAIN / CALL / DML / DDL — delegate to EmbeddedDatabase ----
        let is_explain = is_explain_statement(trimmed);
        let is_select = is_row_returning_statement(trimmed);

        // `autocommit = 0`: this statement opens the transaction it runs in,
        // unless it is one MySQL runs by itself.
        if !defines_data {
            if let Err(e) = self.ensure_implicit_transaction() {
                return self.send_statement_error_for(&e).await;
            }
        }
        if !self.in_transaction {
            // `SET TRANSACTION ...` named the next transaction: under
            // autocommit that is this statement.
            self.next_txn_isolation = None;
            self.next_txn_read_only = None;
        }

        if is_explain {
            self.handle_explain(trimmed, params, binary).await
        } else if is_select {
            let limit = self.select_row_limit(&view);
            self.run_mysql_select(trimmed, params, limit, calc_found_rows, binary)
                .await
        } else if is_call_keyword(trimmed) {
            if binary {
                self.execute_prepared_mysql_call(trimmed, params, &call_uvar_slots)
                    .await
            } else {
                self.execute_mysql_call(trimmed, &call_uvar_slots).await
            }
        } else if params.is_empty() {
            // ON DUPLICATE KEY UPDATE is now translated to ON CONFLICT DO UPDATE
            // by the MySQL translator and handled natively by the planner/executor.
            self.execute_dml(trimmed).await
        } else {
            self.execute_dml_with_params(trimmed, params).await
        }
    }

    // ------------------------------------------------------------------
    // Transaction helpers
    // ------------------------------------------------------------------

    /// HDB-008: re-synchronise this connection's transaction state with the
    /// ENGINE after a failed `COMMIT` / `ROLLBACK`.
    ///
    /// The engine can END a transaction and still return an error — a `COMMIT`
    /// of an aborted block rolls back and reports
    /// `commit_of_failed_transaction`. Returning that error without clearing
    /// `in_transaction` WEDGED the connection permanently: `ROLLBACK` then
    /// failed with "no active transaction to rollback", the next `BEGIN` was a
    /// no-op because `in_transaction` was still `true` (so NO engine
    /// transaction was opened), and every following statement silently
    /// autocommitted while `SERVER_STATUS_IN_TRANS` told the client it was in
    /// a transaction. Ask the engine instead of guessing.
    fn sync_transaction_state_after_error(&mut self) {
        if !self.database.session_in_transaction(self.session_id) {
            self.note_transaction_ended();
        }
    }

    /// HDB-008: report a STATEMENT error on the MySQL wire, keeping MySQL's
    /// statement-level transaction semantics.
    ///
    /// The engine aborts the whole transaction on any statement error
    /// (PostgreSQL's `25P02` contract, which the embedded API, the REPL and
    /// the PostgreSQL wire all keep). MySQL does not: InnoDB rolls back only
    /// the failed statement, and `BEGIN; bad; good; COMMIT;` commits `good`.
    /// WordPress, PHP and every MySQL driver are written against that, so this
    /// listener clears the engine's mark once it has reported the error.
    ///
    /// Keeping the block open is only safe together with
    /// [`Self::statement_savepoint`] (sprinter 5b70b7ac5513): the callers that
    /// run a statement take an implicit per-statement savepoint first and roll
    /// back to it before they get here, so the rows a half-finished statement
    /// staged are gone by the time the transaction is un-aborted. Un-aborting
    /// WITHOUT that rollback is the data-integrity hole the item was filed for —
    /// a multi-row `INSERT` that violates a constraint on its third row left
    /// rows one and two in the write set, and the next `COMMIT` persisted them.
    async fn send_statement_error(&mut self, msg: &str) -> Result<()> {
        self.send_statement_error_with_sqlstate(msg, None).await
    }

    async fn send_statement_error_for(&mut self, err: &crate::Error) -> Result<()> {
        let msg = err.to_string();
        self.send_statement_error_with_sqlstate(&msg, err.raised_sqlstate())
            .await
    }

    async fn send_statement_error_with_sqlstate(&mut self, msg: &str, sqlstate: Option<&str>) -> Result<()> {
        if self.in_transaction {
            let _ = self.database.clear_session_transaction_failure(self.session_id);
            // The engine may have ended the transaction with the error (a
            // deadlock victim, a serialization failure): the status flags of
            // the next answer must say so.
            self.sync_transaction_state_after_error();
        }
        if let Some((code, state, text)) = self.database.take_session_mysql_shard_error(self.session_id) {
            return self.send_error(code, state, &text).await;
        }
        // A privilege refusal is reported in MySQL's own code and wording; the
        // administrator refusal (`crate::admin`) keeps its own text, which
        // names the admin session it needs.
        let user = self.username.clone().unwrap_or_default();
        let admin_refusal = msg.contains(crate::admin::ADMIN_REQUIRED_MARKER);
        if let Some((code, state, text)) = (!admin_refusal)
            .then(|| crate::privileges::mysql::translate(msg, &user, &self.statement_verb))
            .flatten()
        {
            return self.send_error(code, state, &text).await;
        }
        let (code, state) = map_error_code_with_sqlstate(msg, sqlstate);
        self.send_error(code, state, msg).await
    }

    /// sprinter 5b70b7ac5513: the implicit savepoint to take BEFORE running one
    /// statement, so a statement that fails half-way can be undone whole.
    ///
    /// `None` outside an explicit transaction, which is the common case and
    /// costs nothing: an autocommit statement is its own unit and the engine
    /// already unwinds it.
    ///
    /// MySQL's statement-level semantics are the reason this listener needs it
    /// and the PostgreSQL one does not — see
    /// [`EmbeddedDatabase::statement_savepoint_for_session`].
    fn statement_savepoint(&self) -> Option<crate::ImplicitStatementSavepoint> {
        if !self.in_transaction {
            return None;
        }
        self.database.statement_savepoint_for_session(self.session_id)
    }

    /// Undo whatever the statement staged before it failed. Paired with
    /// [`Self::statement_savepoint`]; a no-op when that returned `None`.
    fn rollback_failed_statement(&self, savepoint: Option<crate::ImplicitStatementSavepoint>) {
        if let Some(savepoint) = savepoint {
            self.database
                .rollback_statement_for_session(self.session_id, &savepoint);
        }
    }

    // ------------------------------------------------------------------
    // SELECT execution
    // ------------------------------------------------------------------

    async fn execute_query(&mut self, sql: &str) -> Result<()> {
        self.execute_query_limited_with_calc(sql, None, false).await
    }

    /// Run a query and send at most `limit` of its rows (`sql_select_limit`).
    async fn execute_query_limited(&mut self, sql: &str, limit: Option<usize>) -> Result<()> {
        self.execute_query_limited_with_calc(sql, limit, false).await
    }

    async fn execute_query_limited_with_calc(
        &mut self,
        sql: &str,
        limit: Option<usize>,
        calc_found_rows: bool,
    ) -> Result<()> {
        self.run_mysql_select(sql, &[], limit, calc_found_rows, false).await
    }

    /// Shared SELECT execution path for both text (`COM_QUERY`) and binary
    /// (`COM_STMT_EXECUTE`) queries:
    /// - enforces/rewrites `ONLY_FULL_GROUP_BY`
    /// - rewrites `SELECT DISTINCT ... ORDER BY` non-selected columns
    /// - computes `SQL_CALC_FOUND_ROWS` and updates `self.found_rows`
    /// - preserves client-declared `SELECT *` column casing
    /// - uses `Schema` + row-wide type widening (`infer_column_types`)
    async fn run_mysql_select(
        &mut self,
        sql: &str,
        params: &[Value],
        limit: Option<usize>,
        calc_found_rows: bool,
        binary: bool,
    ) -> Result<()> {
        let active_schema = self.active_schema_name();
        let plan = {
            let catalog = self.database.storage.catalog();
            match compat_rewrite::prepare_select_for_mysql(
                sql,
                self.vars.sql_mode_has("ONLY_FULL_GROUP_BY"),
                calc_found_rows,
                limit.is_some(),
                Some(&catalog),
                active_schema.as_deref(),
            ) {
                Ok(p) => p,
                Err((code, state, msg)) => return self.send_error(code, state, &msg).await,
            }
        };

        let query_res = if params.is_empty() {
            self.database.query_with_schema_for_session(self.session_id, &plan.sql)
        } else {
            self.database
                .query_params_with_schema_for_session(self.session_id, &plan.sql, params)
        };
        let (mut rows, schema) = match query_res {
            Ok(pair) => pair,
            Err(e) => return self.send_statement_error_for(&e).await,
        };

        if let Some(dedupe_len) = plan.distinct_dedupe_len {
            let mut seen = std::collections::HashSet::new();
            rows.retain(|row| seen.insert(dedupe_key_for_row(row, dedupe_len)));
            let total_distinct = rows.len() as u64;
            if let Some(off) = plan
                .saved_offset
                .as_ref()
                .and_then(|e| eval_limit_offset_expr(e, params))
            {
                if off < rows.len() {
                    rows.drain(..off);
                } else {
                    rows.clear();
                }
            }
            if let Some(lim) = plan
                .saved_limit
                .as_ref()
                .and_then(|e| eval_limit_offset_expr(e, params))
            {
                rows.truncate(lim);
            }
            if let Some(session_lim) = limit {
                rows.truncate(session_lim);
            }
            self.found_rows = if calc_found_rows {
                total_distinct
            } else {
                rows.len() as u64
            };
        } else {
            if let Some(session_lim) = limit {
                rows.truncate(session_lim);
            }
            if calc_found_rows {
                if let Some(ref count_sql) = plan.count_sql {
                    let count_res = if params.is_empty() {
                        self.database.query_with_schema_for_session(self.session_id, count_sql)
                    } else {
                        self.database
                            .query_params_with_schema_for_session(self.session_id, count_sql, params)
                    };
                    match count_res {
                        Ok((crows, _)) => {
                            let total = crows
                                .first()
                                .and_then(|r| r.values.first())
                                .map(value_as_i64)
                                .unwrap_or(rows.len() as i64)
                                .max(0) as u64;
                            self.found_rows = total;
                        }
                        Err(_) => {
                            if self.in_transaction {
                                let _ = self.database.clear_session_transaction_failure(self.session_id);
                            }
                            self.found_rows = rows.len() as u64;
                        }
                    }
                } else {
                    self.found_rows = rows.len() as u64;
                }
            } else {
                self.found_rows = rows.len() as u64;
            }
        }

        // Strip trailing hidden `__hdb_ob_*` columns added for GROUP BY / DISTINCT ORDER BY.
        let mut visible_len = schema.columns.len().saturating_sub(plan.strip_ob_cols);
        while visible_len > 0
            && schema
                .columns
                .get(visible_len - 1)
                .is_some_and(|c| c.name.starts_with(compat_rewrite::HIDDEN_ORDER_PREFIX))
        {
            visible_len -= 1;
        }
        let trimmed_schema = if visible_len < schema.columns.len() {
            for row in &mut rows {
                row.values.truncate(visible_len);
            }
            crate::Schema {
                columns: schema.columns.get(..visible_len).unwrap_or(&[]).to_vec(),
            }
        } else {
            (*schema).clone()
        };

        let instance_id = self.database.storage.instance_id();
        let columns: Vec<String> = trimmed_schema
            .columns
            .iter()
            .map(|c| {
                if plan.has_wildcards {
                    if let Some(tbl) = c.source_table_name.as_deref().or(c.source_table.as_deref()) {
                        if let Some(declared) = compat_rewrite::declared_column_name(instance_id, tbl, &c.name) {
                            return declared;
                        }
                    }
                    for tbl in &plan.from_tables {
                        if let Some(declared) = compat_rewrite::declared_column_name(instance_id, tbl, &c.name) {
                            return declared;
                        }
                    }
                }
                c.name.clone()
            })
            .collect();

        self.last_row_count = rows.len() as u64;
        self.send_result_set_with_mode(Some(&trimmed_schema), &columns, &rows, binary)
            .await
    }

    async fn execute_dml_with_params(&mut self, trimmed: &str, params: &[Value]) -> Result<()> {
        if let Some(scoped) = self.scoped_state() {
            scoped.reset_statement_first_lastval();
        }
        let savepoint = self.statement_savepoint();
        let outcome: std::result::Result<u64, crate::Error> =
            if let Some(result) = self.try_multi_table_delete(trimmed, params) {
                result.map_err(|msg| {
                    if msg.contains("54001") || msg.contains("maximum nesting depth") {
                        crate::Error::sql_state("54001", msg)
                    } else {
                        crate::Error::query_execution(msg)
                    }
                })
            } else if let Some(result) = self.try_replace_into(trimmed, params) {
                result.map_err(|msg| {
                    if msg.contains("54001") || msg.contains("maximum nesting depth") {
                        crate::Error::sql_state("54001", msg)
                    } else {
                        crate::Error::query_execution(msg)
                    }
                })
            } else if let Some(result) = self.try_update_changed_rows(trimmed, params) {
                result.map_err(crate::Error::query_execution)
            } else {
                self.database
                    .execute_params_for_session(self.session_id, trimmed, params)
            };
        match outcome {
            Ok(affected) => {
                if starts_with_icase(trimmed, "CREATE")
                    || starts_with_icase(trimmed, "ALTER")
                    || starts_with_icase(trimmed, "DROP")
                {
                    let instance_id = self.database.storage.instance_id();
                    let schema_prefix = self.active_schema_name();
                    compat_rewrite::record_table_column_case_from_ddl(
                        instance_id,
                        schema_prefix.as_deref(),
                        trimmed,
                    );
                }
                let mut insert_id = 0u64;
                if let Some(scoped) = self.scoped_state() {
                    if let Some(id) = scoped.take_statement_first_lastval() {
                        if affected > 0 && id > 0 {
                            insert_id = id as u64;
                            self.last_insert_id = insert_id;
                        }
                    }
                }
                self.last_row_count = affected;
                self.send_ok(affected, insert_id).await
            }
            Err(e) => {
                if let Some(scoped) = self.scoped_state() {
                    scoped.reset_statement_first_lastval();
                }
                self.rollback_failed_statement(savepoint);
                self.send_statement_error_for(&e).await
            }
        }
    }

    // ------------------------------------------------------------------
    // DML / DDL execution
    // ------------------------------------------------------------------

    async fn execute_dml(&mut self, sql: &str) -> Result<()> {
        // Split semicolon-separated statements (e.g. multi-table DELETE translation)
        // but respect single-quoted strings — semicolons inside serialized PHP data
        // like 'a:1:{s:13:"administrator";b:1;}' must NOT split.
        let statements = split_sql_respecting_quotes(sql);

        let mut total_affected: u64 = 0;
        let mut last_insert_id: u64 = 0;

        for stmt in &statements {
            if let Some(scoped) = self.scoped_state() {
                scoped.reset_statement_first_lastval();
            }

            // sprinter 5b70b7ac5513: one implicit savepoint per STATEMENT — the
            // loop matters, because `split_sql_respecting_quotes` above can hand
            // this arm several statements and MySQL's unit of rollback is the
            // statement, not the batch. Rows an earlier statement of the same
            // batch committed to the write set stay staged, exactly as MySQL
            // leaves them.
            let savepoint = self.statement_savepoint();
            match self.execute_statement(stmt) {
                Ok(affected) => {
                    let trimmed = stmt.trim_start();
                    if starts_with_icase(trimmed, "CREATE")
                        || starts_with_icase(trimmed, "ALTER")
                        || starts_with_icase(trimmed, "DROP")
                    {
                        let instance_id = self.database.storage.instance_id();
                        let schema_prefix = self.active_schema_name();
                        compat_rewrite::record_table_column_case_from_ddl(
                            instance_id,
                            schema_prefix.as_deref(),
                            stmt,
                        );
                    }
                    total_affected += if defines_data_without_rows(stmt) { 0 } else { affected };
                    if let Some(scoped) = self.scoped_state() {
                        if let Some(id) = scoped.take_statement_first_lastval() {
                            if affected > 0 && id > 0 {
                                last_insert_id = id as u64;
                            }
                        }
                    }
                }
                Err(e) => {
                    if let Some(scoped) = self.scoped_state() {
                        scoped.reset_statement_first_lastval();
                    }
                    // Discard the rows this statement staged BEFORE
                    // `send_statement_error` un-aborts the transaction — the
                    // order is the fix: un-aborting first would leave them
                    // committable.
                    self.rollback_failed_statement(savepoint);
                    return self.send_statement_error_for(&e).await;
                }
            }
        }

        if last_insert_id > 0 {
            self.last_insert_id = last_insert_id;
        }
        self.last_row_count = total_affected;
        self.send_ok(total_affected, last_insert_id).await
    }

    /// Execute a MySQL `CALL proc(...)`, syncing session `@user_vars`, writing back
    /// `OUT`/`INOUT` `@user_var` slots, and streaming any unbound `SELECT` result sets
    /// followed by a final `OK` packet.
    async fn execute_mysql_call(&mut self, sql: &str, uvar_slots: &[(usize, String)]) -> Result<()> {
        let savepoint = self.statement_savepoint();
        let (exec_res, result_sets, updated_uvars, call_outs) = {
            crate::sql::procedural::host_channel::seed_mysql_user_vars(self.vars.export_user_vars());
            let _guard = crate::sql::procedural::host_channel::enable_call_result_sets();
            let res = self.execute_statement(sql);
            let sets = crate::sql::procedural::host_channel::take_call_result_sets();
            let uvars = crate::sql::procedural::host_channel::drain_mysql_user_vars();
            let outs = crate::sql::procedural::host_channel::take_call_outs();
            (res, sets, uvars, outs)
        };

        let affected = match exec_res {
            Ok(affected) => affected,
            Err(e) => {
                self.rollback_failed_statement(savepoint);
                return self.send_statement_error_for(&e).await;
            }
        };

        for (k, v) in updated_uvars {
            self.vars.set_user(&k, v);
        }
        for (param_idx, val) in call_outs {
            if let Some((_, var_name)) = uvar_slots.iter().find(|(idx, _)| *idx == param_idx) {
                self.vars.set_user(var_name, val);
            }
        }

        for (columns, value_rows) in result_sets {
            let tuples: Vec<Tuple> = value_rows.into_iter().map(Tuple::new).collect();
            self.last_row_count = tuples.len() as u64;
            self.more_results = true;
            if let Err(err) = self.send_result_set(&columns, &tuples).await {
                self.more_results = false;
                return Err(err);
            }
        }
        self.more_results = false;
        self.send_ok(affected, 0).await
    }

    // sprinter 5b70b7ac5513: `handle_upsert_dml` and its four exclusive helpers
    // (`build_upsert_update`, `extract_insert_columns_values`,
    // `find_matching_close_paren`, `split_sql_values`) were REMOVED here as dead
    // code — a caller census over src/, tests/, benches/, examples/, bindings/
    // and tools/ found the entry point defined once and called nowhere, with the
    // four helpers reachable only from it.
    //
    // It was the legacy MySQL upsert emulation: run the translator-stripped
    // plain INSERT, string-match the error text for "duplicate key", and rebuild
    // an UPDATE out of the original SQL. `ON DUPLICATE KEY UPDATE` is now
    // translated to `ON CONFLICT DO UPDATE` (`super::translator`) and executed
    // natively, so `handle_com_query` routes an upsert to `execute_dml` like any
    // other DML. The crate-level `#![allow(dead_code)]` is why the compiler never
    // said so.
    //
    // It was also the only DML path in this file that bypassed
    // `send_statement_error`, so reviving it as written would have skipped both
    // the HDB-008 handling and the per-statement savepoint added by this item.

    // ------------------------------------------------------------------
    // Multi-table DELETE
    // ------------------------------------------------------------------

    /// Run one statement of `execute_dml`: multi-table `DELETE`, `REPLACE INTO`,
    /// or single-table `UPDATE` (changed-rows when `CLIENT_FOUND_ROWS` is unset)
    /// may be handled/rewritten here; everything else goes straight to the engine.
    fn execute_statement(&self, stmt: &str) -> std::result::Result<u64, crate::Error> {
        if let Some(result) = self.try_multi_table_delete(stmt, &[]) {
            return result.map_err(|msg| {
                if msg.contains("54001") || msg.contains("maximum nesting depth") {
                    crate::Error::sql_state("54001", msg)
                } else {
                    crate::Error::query_execution(msg)
                }
            });
        }
        if let Some(result) = self.try_replace_into(stmt, &[]) {
            return result.map_err(|msg| {
                if msg.contains("54001") || msg.contains("maximum nesting depth") {
                    crate::Error::sql_state("54001", msg)
                } else {
                    crate::Error::query_execution(msg)
                }
            });
        }
        if let Some(result) = self.try_update_changed_rows(stmt, &[]) {
            return result.map_err(crate::Error::query_execution);
        }
        self.database.execute_for_session(self.session_id, stmt)
    }

    /// MySQL's multi-table `DELETE`, in both spellings:
    ///
    /// * `DELETE t1[, t2] FROM <table references> [WHERE ...]`
    /// * `DELETE FROM t1[, t2] USING <table references> [WHERE ...]`
    ///
    /// The target rows of EVERY named table are decided once, by one `SELECT`
    /// over the join and the `WHERE`, before any row is deleted; only then are
    /// the rows removed, table by table, by primary key. The earlier rewrite
    /// emitted one `DELETE` per table, so the second ran after the first had
    /// removed the join partners it depended on and deleted the wrong set.
    ///
    /// Returns `None` when `stmt` is not a multi-table `DELETE` (it then runs
    /// unchanged). The caller's statement savepoint covers the whole statement.
    fn try_multi_table_delete(&self, stmt: &str, params: &[Value]) -> Option<std::result::Result<u64, String>> {
        use sqlparser::ast::{FromTable, Statement, TableFactor, TableWithJoins};

        let trimmed = stmt.trim_start();
        if !starts_with_icase(trimmed, "DELETE") {
            return None;
        }
        let after = trimmed.get("DELETE".len()..)?.trim_start();
        // `DELETE FROM t ...` is the single-table form unless a USING list
        // follows; look for the keyword in the code view only.
        if starts_with_icase(after, "FROM") && !super::translator::code_view(trimmed).contains("USING") {
            return None;
        }
        let parsed = match crate::sql::parser::parse_sql_checked(&crate::sql::pg_dialect::PgDialect, stmt) {
            Ok(s) => s,
            Err(e) if e.raised_sqlstate() == Some("54001") => return Some(Err(format!("54001: {e}"))),
            Err(_) => return None,
        };
        let [Statement::Delete(delete)] = parsed.as_slice() else {
            return None;
        };
        let from_list: &Vec<TableWithJoins> = match &delete.from {
            FromTable::WithFromKeyword(list) | FromTable::WithoutKeyword(list) => list,
        };
        // (target name, table references)
        let (target_names, refs): (Vec<String>, &[TableWithJoins]) = if !delete.tables.is_empty() {
            let names = delete
                .tables
                .iter()
                .filter_map(|n| n.0.last().map(|i| i.value.to_lowercase()))
                .collect();
            (names, from_list.as_slice())
        } else if let (Some(using), true) = (delete.using.as_deref(), from_list.len() > 1) {
            let mut names = Vec::new();
            for item in from_list {
                match &item.relation {
                    TableFactor::Table { name, .. } if item.joins.is_empty() => {
                        names.extend(name.0.last().map(|i| i.value.to_lowercase()));
                    }
                    _ => return Some(Err("Multi-table DELETE: every target must be a plain table".to_string())),
                }
            }
            (names, using)
        } else {
            return None;
        };
        if delete.returning.is_some() || !delete.order_by.is_empty() || delete.limit.is_some() {
            return Some(Err(
                "Incorrect usage of DELETE and ORDER BY / LIMIT / RETURNING: not allowed with a multi-table DELETE"
                    .to_string(),
            ));
        }
        Some(self.run_multi_table_delete(&target_names, refs, delete.selection.as_ref(), params))
    }

    fn run_multi_table_delete(
        &self,
        target_names: &[String],
        refs: &[sqlparser::ast::TableWithJoins],
        selection: Option<&sqlparser::ast::Expr>,
        params: &[Value],
    ) -> std::result::Result<u64, String> {
        use sqlparser::ast::TableFactor;

        // Every plain table the references name: (match key, SQL qualifier, table).
        let mut relations: Vec<(String, String, String)> = Vec::new();
        for item in refs {
            let factors = std::iter::once(&item.relation).chain(item.joins.iter().map(|j| &j.relation));
            for factor in factors {
                if let TableFactor::Table { name, alias, .. } = factor {
                    let Some(last) = name.0.last() else { continue };
                    let table = if last.quote_style.is_some() {
                        last.value.clone()
                    } else {
                        last.value.to_lowercase()
                    };
                    let (key, qualifier) = match alias {
                        Some(a) => (a.name.value.to_lowercase(), a.name.to_string()),
                        None => (last.value.to_lowercase(), last.to_string()),
                    };
                    relations.push((key, qualifier, table));
                }
            }
        }

        // One entry per distinct named target: (qualifier, table, key columns).
        let catalog = self.database.storage.catalog();
        let mut targets: Vec<(String, String, Vec<String>)> = Vec::new();
        for name in target_names {
            let Some((_, qualifier, table)) = relations.iter().find(|(key, _, _)| key == name) else {
                return Err(format!("Unknown table '{name}' in MULTI DELETE"));
            };
            if targets.iter().any(|(q, _, _)| q == qualifier) {
                continue;
            }
            let pk = catalog.primary_key_columns(table).map_err(|e| e.to_string())?;
            if pk.is_empty() {
                return Err(format!(
                    "Multi-table DELETE needs a primary key on '{table}' to name the rows it removes"
                ));
            }
            targets.push((qualifier.clone(), table.clone(), pk));
        }

        // ONE statement decides the rows of every target.
        let quote = |col: &str| format!("\"{}\"", col.replace('"', "\"\""));
        let select_list: Vec<String> = targets
            .iter()
            .flat_map(|(qualifier, _, pk)| pk.iter().map(move |c| format!("{qualifier}.{}", quote(c))))
            .collect();
        let from_clause: Vec<String> = refs.iter().map(ToString::to_string).collect();
        let mut select = format!("SELECT {} FROM {}", select_list.join(", "), from_clause.join(", "));
        if let Some(expr) = selection {
            select.push_str(&format!(" WHERE {expr}"));
        }
        let rows = if params.is_empty() {
            self.database
                .query_with_columns_for_session(self.session_id, &select)
                .map(|(rows, _)| rows)
        } else {
            self.database
                .query_params_with_columns_for_session(self.session_id, &select, params)
                .map(|(rows, _)| rows)
        }
        .map_err(|e| e.to_string())?;

        // Distinct key tuples per table (two aliases of one table merge).
        let mut keys: Vec<(String, Vec<String>, Vec<Vec<String>>)> = Vec::new();
        let mut offset = 0usize;
        for (_, table, pk) in &targets {
            let slot = match keys.iter().position(|(t, _, _)| t == table) {
                Some(i) => i,
                None => {
                    keys.push((table.clone(), pk.clone(), Vec::new()));
                    keys.len() - 1
                }
            };
            for row in &rows {
                let Some(cells) = row.values.get(offset..offset + pk.len()) else {
                    continue;
                };
                if cells.iter().any(|v| matches!(v, Value::Null)) {
                    continue; // an outer-join row without a partner
                }
                let literals: Vec<String> = cells
                    .iter()
                    .map(crate::sql::interpolate::value_to_sql_literal)
                    .collect();
                if let Some((_, _, list)) = keys.get_mut(slot) {
                    if !list.contains(&literals) {
                        list.push(literals);
                    }
                }
            }
            offset += pk.len();
        }

        // Only now delete.
        let mut affected = 0u64;
        for (table, pk, list) in &keys {
            for chunk in list.chunks(200) {
                let predicate = if let [only] = pk.as_slice() {
                    let items: Vec<&str> = chunk.iter().filter_map(|k| k.first().map(String::as_str)).collect();
                    format!("{} IN ({})", quote(only), items.join(", "))
                } else {
                    chunk
                        .iter()
                        .map(|k| {
                            let parts: Vec<String> = pk
                                .iter()
                                .zip(k)
                                .map(|(c, lit)| format!("{} = {lit}", quote(c)))
                                .collect();
                            format!("({})", parts.join(" AND "))
                        })
                        .collect::<Vec<_>>()
                        .join(" OR ")
                };
                let sql = format!("DELETE FROM {} WHERE {predicate}", quote(table));
                affected += self
                    .database
                    .execute_for_session(self.session_id, &sql)
                    .map_err(|e| e.to_string())?;
            }
        }
        Ok(affected)
    }

    /// Atomic MySQL `REPLACE [LOW_PRIORITY|DELAYED] [INTO] ...` (translated to
    /// `INSERT OR REPLACE INTO ...`):
    /// deletes every existing row conflicting on PRIMARY KEY or any non-NULL
    /// UNIQUE constraint / unique index, then inserts the new row(s) with
    /// omitted columns reset to defaults/`NULL`, returning `deleted + inserted`.
    fn try_replace_into(&self, stmt: &str, params: &[Value]) -> Option<std::result::Result<u64, String>> {
        use sqlparser::ast::{Expr, SetExpr, Statement};

        let trimmed = stmt.trim_start();
        if !starts_with_icase(trimmed, "INSERT") {
            return None;
        }
        let view = super::translator::code_view(trimmed);
        if !view.contains("REPLACE") {
            return None;
        }
        let mut parsed = match crate::sql::parser::parse_sql_checked(&sqlparser::dialect::PostgreSqlDialect {}, stmt) {
            Ok(s) => s,
            Err(e) if e.raised_sqlstate() == Some("54001") => return Some(Err(format!("54001: {e}"))),
            Err(_) => return None,
        };
        let [Statement::Insert(ref mut insert)] = parsed.as_mut_slice() else {
            return None;
        };
        if !matches!(insert.or, Some(sqlparser::ast::SqliteOnConflict::Replace)) {
            return None;
        }

        let raw_table_name = insert
            .table_name
            .0
            .iter()
            .map(|i| {
                if i.quote_style.is_some() {
                    i.value.clone()
                } else {
                    i.value.to_ascii_lowercase()
                }
            })
            .collect::<Vec<_>>()
            .join(".");
        let table_name = self.resolve_catalog_table_key(&raw_table_name);
        let bare_table_lower = insert
            .table_name
            .0
            .last()
            .map(|i| i.value.to_ascii_lowercase())
            .unwrap_or_else(|| table_name.to_ascii_lowercase());

        let (schema, unique_key_sets) = {
            let catalog = self.database.storage.catalog();
            let schema = match catalog.get_table_schema(&table_name) {
                Ok(s) => s,
                Err(e) => return Some(Err(e.to_string())),
            };
            let mut key_sets: Vec<Vec<String>> = Vec::new();
            let mut push_unique_set = |cols: Vec<String>| {
                if cols.is_empty() {
                    return;
                }
                let norm: Vec<String> = cols.iter().map(|c| c.to_ascii_lowercase()).collect();
                if !key_sets
                    .iter()
                    .any(|existing| existing.iter().map(|c| c.to_ascii_lowercase()).collect::<Vec<_>>() == norm)
                {
                    key_sets.push(cols);
                }
            };

            let pk_cols: Vec<String> = schema
                .columns
                .iter()
                .filter(|c| c.primary_key)
                .map(|c| c.name.clone())
                .collect();
            push_unique_set(pk_cols);

            for col in &schema.columns {
                if col.unique && !col.primary_key {
                    push_unique_set(vec![col.name.clone()]);
                }
            }

            if let Ok(constraints) = catalog.load_table_constraints(&table_name) {
                for uc in constraints.unique_constraints {
                    push_unique_set(uc.columns);
                }
            }

            if let Ok(defs) = catalog.list_index_definitions() {
                for (_idx_name, def) in defs {
                    let def_bare = def.table_name.rsplit('.').next().unwrap_or(&def.table_name);
                    if !(def.table_name.eq_ignore_ascii_case(&table_name)
                        || (!table_name.contains('.') && def_bare.eq_ignore_ascii_case(&bare_table_lower)))
                    {
                        continue;
                    }
                    let shape =
                        crate::storage::index_form::IndexShape::of(&def.column_name, def.index_type.as_deref(), &def.options);
                    if shape.unique && !shape.expression && shape.predicate.is_none() {
                        push_unique_set(shape.parts);
                    }
                }
            }

            (schema, key_sets)
        };

        // No PK / UNIQUE constraints: rewrite to plain INSERT without OR REPLACE.
        if unique_key_sets.is_empty() {
            insert.or = None;
            let plain_sql = insert.to_string();
            return Some(
                if params.is_empty() {
                    self.database.execute_for_session(self.session_id, &plain_sql)
                } else {
                    self.database
                        .execute_params_for_session(self.session_id, &plain_sql, params)
                }
                .map_err(|e| e.to_string()),
            );
        }

        let target_cols: Vec<String> = if insert.columns.is_empty() {
            schema.columns.iter().map(|c| c.name.clone()).collect()
        } else {
            insert.columns.iter().map(|c| c.value.clone()).collect()
        };

        // Materialize candidate rows (cols_for_row, values_for_row) inside the
        // session before modifying the table.
        let mut candidate_rows: Vec<(Vec<String>, Vec<Value>)> = match insert.source.as_deref() {
            None => vec![(Vec::new(), Vec::new())],
            Some(query) => {
                let is_plain_values = matches!(&*query.body, SetExpr::Values(_))
                    && query.with.is_none()
                    && query.order_by.is_none()
                    && query.limit.is_none()
                    && query.offset.is_none();
                if is_plain_values {
                    let SetExpr::Values(ref values) = *query.body else {
                        unreachable!();
                    };
                    let mut out = Vec::with_capacity(values.rows.len());
                    for exprs in &values.rows {
                        if exprs.len() != target_cols.len() {
                            return Some(Err(format!(
                                "Column count doesn't match value count ({} vs {})",
                                target_cols.len(),
                                exprs.len()
                            )));
                        }
                        let mut row_cols = Vec::new();
                        let mut select_exprs = Vec::new();
                        for (col, expr) in target_cols.iter().zip(exprs.iter()) {
                            if matches!(expr, Expr::Identifier(id) if id.value.eq_ignore_ascii_case("DEFAULT")) {
                                continue;
                            }
                            row_cols.push(col.clone());
                            select_exprs.push(expr.to_string());
                        }
                        if select_exprs.is_empty() {
                            out.push((Vec::new(), Vec::new()));
                        } else {
                            let eval_sql = format!("SELECT {}", select_exprs.join(", "));
                            let res = if params.is_empty() {
                                self.database.query_with_schema_for_session(self.session_id, &eval_sql)
                            } else {
                                self.database
                                    .query_params_with_schema_for_session(self.session_id, &eval_sql, params)
                            };
                            let (rows, _) = match res {
                                Ok(r) => r,
                                Err(e) => return Some(Err(e.to_string())),
                            };
                            let Some(first_row) = rows.into_iter().next() else {
                                return Some(Err("Failed to evaluate REPLACE INTO VALUES expression".to_string()));
                            };
                            out.push((row_cols, first_row.values));
                        }
                    }
                    out
                } else {
                    let q_sql = query.to_string();
                    let res = if params.is_empty() {
                        self.database.query_with_schema_for_session(self.session_id, &q_sql)
                    } else {
                        self.database
                            .query_params_with_schema_for_session(self.session_id, &q_sql, params)
                    };
                    let (rows, _) = match res {
                        Ok(r) => r,
                        Err(e) => return Some(Err(e.to_string())),
                    };
                    let mut out = Vec::with_capacity(rows.len());
                    for row in rows {
                        if row.values.len() != target_cols.len() {
                            return Some(Err(format!(
                                "Column count doesn't match value count ({} vs {})",
                                target_cols.len(),
                                row.values.len()
                            )));
                        }
                        out.push((target_cols.clone(), row.values));
                    }
                    out
                }
            }
        };

        // Materialize non-NULL defaults for any omitted / DEFAULT PK or UNIQUE columns
        // so the conflict DELETE removes existing rows colliding on default keys.
        let unique_key_cols: std::collections::HashSet<String> = unique_key_sets
            .iter()
            .flat_map(|cols| cols.iter().map(|c| c.to_ascii_lowercase()))
            .collect();
        if !unique_key_cols.is_empty() {
            let evaluator = crate::sql::Evaluator::new(Arc::new(crate::Schema { columns: vec![] }));
            let empty_tuple = Tuple::new(vec![]);
            for (row_cols, row_vals) in &mut candidate_rows {
                for col in &schema.columns {
                    let col_lower = col.name.to_ascii_lowercase();
                    if !unique_key_cols.contains(&col_lower)
                        || row_cols.iter().any(|c| c.eq_ignore_ascii_case(&col.name))
                    {
                        continue;
                    }
                    let Some(ref json) = col.default_expr else {
                        continue;
                    };
                    let Ok(default_logical) = serde_json::from_str::<crate::sql::LogicalExpr>(json) else {
                        continue;
                    };
                    if let Ok(mut val) = evaluator.evaluate(&default_logical, &empty_tuple) {
                        if val.data_type() != col.data_type {
                            if let Ok(casted) = evaluator.cast_value(val.clone(), &col.data_type) {
                                val = casted;
                            }
                        }
                        if !matches!(val, Value::Null) {
                            row_cols.push(col.name.clone());
                            row_vals.push(val);
                        }
                    }
                }
            }
        }

        let started_txn = if !self.in_transaction {
            if let Err(e) = self.database.begin_transaction_for_session(self.session_id) {
                return Some(Err(e.to_string()));
            }
            true
        } else {
            false
        };

        let quoted_table = quote_table_ref(&table_name);
        let outcome = (|| -> std::result::Result<u64, String> {
            let mut total_affected = 0u64;
            for (row_cols, row_vals) in candidate_rows {
                let mut disjuncts = Vec::new();
                let mut del_params: Vec<Value> = Vec::new();

                for key_cols in &unique_key_sets {
                    let mut conjuncts = Vec::new();
                    let mut key_vals = Vec::new();
                    let mut complete_non_null = true;
                    for kc in key_cols {
                        let found = row_cols
                            .iter()
                            .zip(row_vals.iter())
                            .find(|(c, _)| c.eq_ignore_ascii_case(kc));
                        match found {
                            Some((_, val)) if !matches!(val, Value::Null) => {
                                key_vals.push((kc.as_str(), val.clone()));
                            }
                            _ => {
                                complete_non_null = false;
                                break;
                            }
                        }
                    }
                    if complete_non_null && !key_vals.is_empty() {
                        for (col, val) in key_vals {
                            del_params.push(val);
                            conjuncts.push(format!("{} = ${}", quote_sql_ident(col), del_params.len()));
                        }
                        if conjuncts.len() == 1 {
                            if let Some(only) = conjuncts.into_iter().next() {
                                disjuncts.push(only);
                            }
                        } else {
                            disjuncts.push(format!("({})", conjuncts.join(" AND ")));
                        }
                    }
                }

                if !disjuncts.is_empty() {
                    let del_sql = format!("DELETE FROM {quoted_table} WHERE {}", disjuncts.join(" OR "));
                    total_affected += self
                        .database
                        .execute_params_for_session(self.session_id, &del_sql, &del_params)
                        .map_err(|e| e.to_string())?;
                }

                let ins_sql = if row_cols.is_empty() {
                    format!("INSERT INTO {quoted_table} DEFAULT VALUES")
                } else {
                    let cols_sql = row_cols.iter().map(|c| quote_sql_ident(c)).collect::<Vec<_>>().join(", ");
                    let placeholders = (1..=row_vals.len())
                        .map(|i| format!("${i}"))
                        .collect::<Vec<_>>()
                        .join(", ");
                    format!("INSERT INTO {quoted_table} ({cols_sql}) VALUES ({placeholders})")
                };
                total_affected += self
                    .database
                    .execute_params_for_session(self.session_id, &ins_sql, &row_vals)
                    .map_err(|e| e.to_string())?;
            }
            Ok(total_affected)
        })();

        match outcome {
            Ok(affected) => {
                if started_txn {
                    if let Err(e) = self.database.commit_transaction_for_session(self.session_id) {
                        return Some(Err(e.to_string()));
                    }
                }
                Some(Ok(affected))
            }
            Err(e) => {
                if started_txn {
                    let _ = self.database.rollback_transaction_for_session(self.session_id);
                }
                Some(Err(e))
            }
        }
    }

    /// When `CLIENT_FOUND_ROWS` is unset, MySQL reports **changed** rows rather
    /// than matched rows on `UPDATE`. Rewrites triggerless single-table `UPDATE`
    /// with `IS DISTINCT FROM`, or falls back to a before/after PK snapshot when
    /// triggers or multi-table/self-dependent assignments are present.
    fn try_update_changed_rows(&self, stmt: &str, params: &[Value]) -> Option<std::result::Result<u64, String>> {
        if self.capabilities.has(CapabilityFlags::CLIENT_FOUND_ROWS) || !starts_with_icase(stmt.trim_start(), "UPDATE") {
            return None;
        }
        let active_schema = self.active_schema_name();
        let has_triggers = self
            .database
            .storage
            .catalog()
            .load_all_triggers()
            .is_ok_and(|ts| {
                ts.iter().any(|t| {
                    t.events
                        .iter()
                        .any(|ev| matches!(ev, crate::sql::logical_plan::TriggerEvent::Update(_)))
                })
            });

        let plan = compat_rewrite::plan_update_changed_rows(stmt, has_triggers, active_schema.as_deref())?;
        match plan {
            compat_rewrite::UpdateChangedPlan::ZeroRows => Some(Ok(0)),
            compat_rewrite::UpdateChangedPlan::RewrittenSql(rewritten) => Some(
                if params.is_empty() {
                    self.database.execute_for_session(self.session_id, &rewritten)
                } else {
                    self.database
                        .execute_params_for_session(self.session_id, &rewritten, params)
                }
                .map_err(|e| e.to_string()),
            ),
            compat_rewrite::UpdateChangedPlan::SnapshotByPk {
                table_name,
                table_alias,
                joins_sql,
                from_sql,
                selection,
            } => {
                let resolved_table = self.resolve_catalog_table_key(&table_name);
                let (all_cols, pk_cols) = {
                    let catalog = self.database.storage.catalog();
                    let schema = catalog.get_table_schema(&resolved_table).ok()?;
                    let pk = catalog.primary_key_columns(&resolved_table).ok()?;
                    if pk.is_empty() {
                        return None;
                    }
                    let cols: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
                    (cols, pk)
                };
                let pk_indices: Vec<usize> = pk_cols
                    .iter()
                    .filter_map(|pk| all_cols.iter().position(|c| c.eq_ignore_ascii_case(pk)))
                    .collect();
                if pk_indices.len() != pk_cols.len() {
                    return None;
                }

                let started_txn = if !self.in_transaction {
                    if let Err(e) = self.database.begin_transaction_for_session(self.session_id) {
                        return Some(Err(e.to_string()));
                    }
                    true
                } else {
                    false
                };

                let quoted_table = quote_table_ref(&resolved_table);
                let col_list = all_cols.iter().map(|c| quote_sql_ident(c)).collect::<Vec<_>>().join(", ");
                let bare_table = resolved_table.rsplit('.').next().unwrap_or(&resolved_table);
                let snap_col_list = all_cols
                    .iter()
                    .map(|c| {
                        let qc = quote_sql_ident(c);
                        if let Some(ref al) = table_alias {
                            format!("{}.{qc}", quote_sql_ident(al))
                        } else if from_sql.is_some() || joins_sql.is_some() {
                            format!("{}.{qc}", quote_sql_ident(bare_table))
                        } else {
                            qc
                        }
                    })
                    .collect::<Vec<_>>()
                    .join(", ");
                let mut from_clause = quoted_table.clone();
                if let Some(ref al) = table_alias {
                    from_clause.push_str(&format!(" AS {}", quote_sql_ident(al)));
                }
                if let Some(ref js) = joins_sql {
                    from_clause.push(' ');
                    from_clause.push_str(js);
                }
                if let Some(ref fs) = from_sql {
                    from_clause.push_str(", ");
                    from_clause.push_str(fs);
                }
                let outcome = (|| -> std::result::Result<u64, String> {
                    let snap_sql = match selection {
                        Some(ref pred) => format!("SELECT {snap_col_list} FROM {from_clause} WHERE {pred}"),
                        None => format!("SELECT {snap_col_list} FROM {from_clause}"),
                    };
                    let (before_rows, _) = if params.is_empty() {
                        self.database.query_with_schema_for_session(self.session_id, &snap_sql)
                    } else {
                        self.database
                            .query_params_with_schema_for_session(self.session_id, &snap_sql, params)
                    }
                    .map_err(|e| e.to_string())?;

                    if params.is_empty() {
                        self.database.execute_for_session(self.session_id, stmt)
                    } else {
                        self.database.execute_params_for_session(self.session_id, stmt, params)
                    }
                    .map_err(|e| e.to_string())?;

                    if before_rows.is_empty() {
                        return Ok(0);
                    }

                    let mut pk_disjuncts = Vec::with_capacity(before_rows.len());
                    let mut pk_params: Vec<Value> = Vec::with_capacity(before_rows.len() * pk_indices.len());
                    for row in &before_rows {
                        let mut parts = Vec::with_capacity(pk_indices.len());
                        for (col_name, &idx) in pk_cols.iter().zip(pk_indices.iter()) {
                            let val = row.values.get(idx).cloned().unwrap_or(Value::Null);
                            pk_params.push(val);
                            parts.push(format!("{} = ${}", quote_sql_ident(col_name), pk_params.len()));
                        }
                        if parts.len() == 1 {
                            if let Some(only) = parts.into_iter().next() {
                                pk_disjuncts.push(only);
                            }
                        } else {
                            pk_disjuncts.push(format!("({})", parts.join(" AND ")));
                        }
                    }

                    let after_sql = format!("SELECT {col_list} FROM {quoted_table} WHERE {}", pk_disjuncts.join(" OR "));
                    let (after_rows, _) = self
                        .database
                        .query_params_with_schema_for_session(self.session_id, &after_sql, &pk_params)
                        .map_err(|e| e.to_string())?;

                    let row_pk_key = |row: &Tuple| -> Vec<String> {
                        pk_indices
                            .iter()
                            .map(|&idx| {
                                row.values
                                    .get(idx)
                                    .map(|v| format!("{v:?}"))
                                    .unwrap_or_else(|| "NULL".to_string())
                            })
                            .collect()
                    };
                    let after_map: HashMap<Vec<String>, &[Value]> = after_rows
                        .iter()
                        .map(|r| (row_pk_key(r), r.values.as_slice()))
                        .collect();

                    let mut seen_pks = std::collections::HashSet::new();
                    let mut changed = 0u64;
                    for b in &before_rows {
                        let key = row_pk_key(b);
                        if !seen_pks.insert(key.clone()) {
                            continue;
                        }
                        if after_map.get(&key).is_some_and(|after_vals| *after_vals != b.values.as_slice()) {
                            changed += 1;
                        }
                    }
                    Ok(changed)
                })();

                match outcome {
                    Ok(changed) => {
                        if started_txn {
                            if let Err(e) = self.database.commit_transaction_for_session(self.session_id) {
                                return Some(Err(e.to_string()));
                            }
                        }
                        Some(Ok(changed))
                    }
                    Err(e) => {
                        if started_txn {
                            let _ = self.database.rollback_transaction_for_session(self.session_id);
                        }
                        Some(Err(e))
                    }
                }
            }
        }
    }

    // ------------------------------------------------------------------
    // SHOW command handling
    // ------------------------------------------------------------------

    async fn handle_show(&mut self, trimmed: &str, params: &[Value], binary: bool) -> Result<()> {
        use admin::ShowKind;
        let initial_kind = admin::classify_show(trimmed);
        if matches!(initial_kind, ShowKind::Engine) {
            return self.run_mysql_select(trimmed, params, None, false, binary).await;
        }
        let substituted_sql;
        let sql = if params.is_empty() {
            trimmed
        } else {
            substituted_sql = substitute_dollar_params(trimmed, params);
            substituted_sql.as_str()
        };
        // Classified by its leading keywords, never by a word that merely
        // appears in it (`SHOW COLUMNS FROM my_tables` is about columns).
        let kind = admin::classify_show(sql);
        match &kind {
            ShowKind::Databases => return self.show_databases(sql, binary).await,
            ShowKind::TableStatus => return self.handle_show_table_status(sql, binary).await,
            ShowKind::Tables => {
                let explicit_db = extract_show_target_db(sql);
                let target_schema = explicit_db
                    .clone()
                    .or_else(|| self.active_schema_name())
                    .unwrap_or_else(|| "public".to_string());
                let display_db = explicit_db
                    .as_deref()
                    .or(self.current_database.as_deref())
                    .filter(|d| !d.is_empty())
                    .unwrap_or("heliosdb")
                    .to_string();
                let mut tables: Vec<String> = {
                    let _temp_ns = self.temp_namespace_guard();
                    self.database
                        .storage
                        .catalog()
                        .list_tables_qualified()
                        .unwrap_or_default()
                        .into_iter()
                        .filter(|(sch, _)| sch.eq_ignore_ascii_case(&target_schema))
                        .map(|(_, tbl)| tbl)
                        .collect()
                };
                // SHOW TABLES LIKE 'pattern' — apply LIKE filter
                if let Some(like_pattern) = extract_like_pattern(sql) {
                    tables.retain(|t| sql_like_match(t, &like_pattern));
                }
                let col_header = format!("Tables_in_{display_db}");
                let refs: Vec<&str> = tables.iter().map(String::as_str).collect();
                return self.show_single_column(&col_header, &refs, binary).await;
            }
            ShowKind::Index => return self.handle_show_index(sql, binary).await,
            ShowKind::Columns => return self.handle_show_columns(sql, binary).await,
            ShowKind::CreateTable => return self.handle_show_create_table(sql, binary).await,
            ShowKind::Variables { global, filter } => return self.show_variables(*global, filter, binary).await,
            ShowKind::Status { filter } => return self.show_status(filter, binary).await,
            ShowKind::Warnings | ShowKind::Errors => {
                // No warnings or errors are queued for a session.
                return self.show_three_columns("Level", "Code", "Message", &[], binary).await;
            }
            ShowKind::Collation => return self.handle_show_collation(binary).await,
            ShowKind::CharacterSet => return self.handle_show_character_set(binary).await,
            ShowKind::Engines => return self.handle_show_engines(binary).await,
            ShowKind::Processlist { full } => return self.show_processlist(*full, binary).await,
            ShowKind::Plugins => return self.handle_show_plugins(binary).await,
            ShowKind::Privileges => return self.handle_show_privileges(binary).await,
            ShowKind::Replication => {
                // Empty answer: this server has no binary log or replica state
                // of MySQL's kind to report.
                return self.send_ok(0, 0).await;
            }
            ShowKind::Engine => {
                // One of the engine's own (`SHOW BRANCHES`, `SHOW TOPOLOGY`,
                // `SHOW <parameter>`): the engine runs it, and one it does not
                // know is its error, not an empty OK.
                return self.run_mysql_select(sql, params, None, false, binary).await;
            }
            ShowKind::Grants => {}
        }

        {
            let user = self.username.clone().unwrap_or_else(|| "root".to_string());
            let lines = {
                let catalog = self.database.storage.catalog();
                let mut acls = catalog.list_acls_for_grantee(&user)?;
                if user != "public" {
                    acls.extend(catalog.list_acls_for_grantee("public")?);
                }
                crate::sql::acl_views::mysql_show_grants_lines(&user, &acls)
            };
            let refs: Vec<&str> = lines.iter().map(|s| s.as_str()).collect();
            self.show_single_column(&format!("Grants for {}@%", user), &refs, binary)
                .await
        }
    }

    /// SHOW ENGINES — 6 columns (Engine, Support, Comment, Transactions, XA, Savepoints).
    async fn handle_show_engines(&mut self, binary: bool) -> Result<()> {
        let cols = vec![
            "Engine".to_string(),
            "Support".to_string(),
            "Comment".to_string(),
            "Transactions".to_string(),
            "XA".to_string(),
            "Savepoints".to_string(),
        ];
        let row = |e: &str, s: &str, c: &str, t: &str, x: &str, sv: &str| {
            Tuple::new(vec![
                Value::String(e.into()),
                Value::String(s.into()),
                Value::String(c.into()),
                Value::String(t.into()),
                Value::String(x.into()),
                Value::String(sv.into()),
            ])
        };
        let rows = vec![
            row(
                "HeliosDB",
                "DEFAULT",
                "HeliosDB Nano RocksDB-backed LSM engine",
                "YES",
                "NO",
                "YES",
            ),
            row(
                "InnoDB",
                "YES",
                "Alias of HeliosDB (for client compatibility)",
                "YES",
                "NO",
                "YES",
            ),
            row(
                "MEMORY",
                "YES",
                "In-memory tables (via CREATE TABLE ... ENGINE=MEMORY)",
                "NO",
                "NO",
                "NO",
            ),
            row(
                "MyISAM",
                "YES",
                "Alias of HeliosDB (for client compatibility)",
                "NO",
                "NO",
                "NO",
            ),
        ];
        self.send_result_set_with_mode(None, &cols, &rows, binary).await
    }

    /// SHOW CHARACTER SET — 4 columns.
    async fn handle_show_character_set(&mut self, binary: bool) -> Result<()> {
        let cols = vec![
            "Charset".to_string(),
            "Description".to_string(),
            "Default collation".to_string(),
            "Maxlen".to_string(),
        ];
        let row = |c: &str, d: &str, dc: &str, m: i64| {
            Tuple::new(vec![
                Value::String(c.into()),
                Value::String(d.into()),
                Value::String(dc.into()),
                Value::Int8(m),
            ])
        };
        let rows = vec![
            row("utf8mb4", "UTF-8 Unicode", "utf8mb4_general_ci", 4),
            row("utf8mb3", "UTF-8 Unicode (legacy)", "utf8mb3_general_ci", 3),
            row("utf8", "UTF-8 Unicode", "utf8_general_ci", 3),
            row("latin1", "cp1252 West European", "latin1_swedish_ci", 1),
            row("ascii", "US ASCII", "ascii_general_ci", 1),
            row("binary", "Binary pseudo charset", "binary", 1),
        ];
        self.send_result_set_with_mode(None, &cols, &rows, binary).await
    }

    /// SHOW COLLATION — 6 columns.
    async fn handle_show_collation(&mut self, binary: bool) -> Result<()> {
        let cols = vec![
            "Collation".to_string(),
            "Charset".to_string(),
            "Id".to_string(),
            "Default".to_string(),
            "Compiled".to_string(),
            "Sortlen".to_string(),
        ];
        let row = |coll: &str, cs: &str, id: i64, d: &str| {
            Tuple::new(vec![
                Value::String(coll.into()),
                Value::String(cs.into()),
                Value::Int8(id),
                Value::String(d.into()),
                Value::String("Yes".into()),
                Value::Int8(1),
            ])
        };
        let rows = vec![
            row("utf8mb4_general_ci", "utf8mb4", 45, "Yes"),
            row("utf8mb4_unicode_ci", "utf8mb4", 224, ""),
            row("utf8mb4_bin", "utf8mb4", 46, ""),
            row("utf8_general_ci", "utf8", 33, "Yes"),
            row("latin1_swedish_ci", "latin1", 8, "Yes"),
            row("ascii_general_ci", "ascii", 11, "Yes"),
            row("binary", "binary", 63, "Yes"),
        ];
        self.send_result_set_with_mode(None, &cols, &rows, binary).await
    }

    /// SHOW PLUGINS — minimal empty-ish set (Name, Status, Type, Library, License).
    async fn handle_show_plugins(&mut self, binary: bool) -> Result<()> {
        let cols = vec![
            "Name".to_string(),
            "Status".to_string(),
            "Type".to_string(),
            "Library".to_string(),
            "License".to_string(),
        ];
        let rows = vec![Tuple::new(vec![
            Value::String("mysql_native_password".into()),
            Value::String("ACTIVE".into()),
            Value::String("AUTHENTICATION".into()),
            Value::Null,
            Value::String("Apache-2.0".into()),
        ])];
        self.send_result_set_with_mode(None, &cols, &rows, binary).await
    }

    /// SHOW PRIVILEGES — minimal set.
    async fn handle_show_privileges(&mut self, binary: bool) -> Result<()> {
        let cols = vec!["Privilege".to_string(), "Context".to_string(), "Comment".to_string()];
        let row = |p: &str, c: &str, d: &str| {
            Tuple::new(vec![
                Value::String(p.into()),
                Value::String(c.into()),
                Value::String(d.into()),
            ])
        };
        let rows = vec![
            row("ALL", "Server Admin", "All privileges (trust auth on local socket)"),
            row("SELECT", "Tables", "Read data"),
            row("INSERT", "Tables", "Insert rows"),
            row("UPDATE", "Tables", "Update rows"),
            row("DELETE", "Tables", "Delete rows"),
            row("CREATE", "Databases,Tables", "Create schemas and tables"),
            row("DROP", "Databases,Tables", "Drop schemas and tables"),
        ];
        self.send_result_set_with_mode(None, &cols, &rows, binary).await
    }

    async fn handle_show_columns(&mut self, sql: &str, binary: bool) -> Result<()> {
        let upper = sql.to_uppercase();
        let is_full = upper.contains("FULL");

        // Extract table name from "SHOW [FULL] COLUMNS FROM <table>"
        let table_name = upper.find("FROM ").and_then(|pos| {
            let rest = sql.get(pos + 5..)?;
            let name = rest.trim().trim_end_matches(';').trim();
            let name = name.trim_matches('`').trim_matches('"');
            Some(name.to_string())
        });

        let table_name = match table_name {
            Some(t) => t,
            None => return self.send_ok(0, 0).await,
        };

        let resolved_table = self.resolve_catalog_table_key(&table_name);
        let instance_id = self.database.storage.instance_id();

        // Read schema from catalog directly for complete metadata
        let schema = match self.database.storage.catalog().get_table_schema(&resolved_table) {
            Ok(s) => s,
            Err(_) => {
                return self
                    .send_error(1146, "42S02", &format!("Table '{}' doesn't exist", table_name))
                    .await;
            }
        };

        if is_full {
            // SHOW FULL COLUMNS: Field, Type, Collation, Null, Key, Default, Extra, Privileges, Comment
            let cols = vec![
                "Field".to_string(),
                "Type".to_string(),
                "Collation".to_string(),
                "Null".to_string(),
                "Key".to_string(),
                "Default".to_string(),
                "Extra".to_string(),
                "Privileges".to_string(),
                "Comment".to_string(),
            ];
            let rows: Vec<Tuple> = schema
                .columns
                .iter()
                .map(|c| {
                    let field_name = compat_rewrite::declared_column_name(instance_id, &resolved_table, &c.name)
                        .unwrap_or_else(|| c.name.clone());
                    let type_str = datatype_to_mysql(&c.data_type);
                    let null_str = if c.nullable { "YES" } else { "NO" };
                    let key_str = if c.primary_key {
                        "PRI"
                    } else if c.unique {
                        "UNI"
                    } else {
                        ""
                    };
                    let auto_increment = is_auto_increment(&schema, c);
                    let default_str = c.default_expr.as_deref().filter(|_| !auto_increment).unwrap_or("NULL");
                    let extra = if auto_increment { "auto_increment" } else { "" };
                    Tuple::new(vec![
                        Value::String(field_name),
                        Value::String(type_str),
                        Value::String("utf8mb4_unicode_ci".to_string()),
                        Value::String(null_str.to_string()),
                        Value::String(key_str.to_string()),
                        Value::String(default_str.to_string()),
                        Value::String(extra.to_string()),
                        Value::String("select,insert,update,references".to_string()),
                        Value::String(String::new()),
                    ])
                })
                .collect();
            self.send_result_set_with_mode(None, &cols, &rows, binary).await
        } else {
            // SHOW COLUMNS: Field, Type, Null, Key, Default, Extra
            let cols = vec![
                "Field".to_string(),
                "Type".to_string(),
                "Null".to_string(),
                "Key".to_string(),
                "Default".to_string(),
                "Extra".to_string(),
            ];
            let rows: Vec<Tuple> = schema
                .columns
                .iter()
                .map(|c| {
                    let field_name = compat_rewrite::declared_column_name(instance_id, &resolved_table, &c.name)
                        .unwrap_or_else(|| c.name.clone());
                    let type_str = datatype_to_mysql(&c.data_type);
                    let null_str = if c.nullable { "YES" } else { "NO" };
                    let key_str = if c.primary_key {
                        "PRI"
                    } else if c.unique {
                        "UNI"
                    } else {
                        ""
                    };
                    let auto_increment = is_auto_increment(&schema, c);
                    let default_str = c.default_expr.as_deref().filter(|_| !auto_increment).unwrap_or("NULL");
                    let extra = if auto_increment { "auto_increment" } else { "" };
                    Tuple::new(vec![
                        Value::String(field_name),
                        Value::String(type_str),
                        Value::String(null_str.to_string()),
                        Value::String(key_str.to_string()),
                        Value::String(default_str.to_string()),
                        Value::String(extra.to_string()),
                    ])
                })
                .collect();
            self.send_result_set_with_mode(None, &cols, &rows, binary).await
        }
    }

    async fn handle_show_create_table(&mut self, sql: &str, binary: bool) -> Result<()> {
        let table_name = sql.to_uppercase().find("TABLE ").and_then(|pos| {
            let after_kw = sql.get(pos + 6..)?;
            let name = after_kw.trim().trim_end_matches(';').trim();
            let name = name.trim_matches('`').trim_matches('"');
            Some(name.to_string())
        });

        let table_name = match table_name {
            Some(t) => t,
            None => return self.send_ok(0, 0).await,
        };

        let ddl = self.generate_create_table_ddl(&table_name);
        let cols = vec!["Table".to_string(), "Create Table".to_string()];
        let row = Tuple::new(vec![Value::String(table_name), Value::String(ddl)]);
        self.send_result_set_with_mode(None, &cols, &[row], binary).await
    }

    /// Generate MySQL-compatible CREATE TABLE DDL from the catalog schema.
    fn generate_create_table_ddl(&self, table_name: &str) -> String {
        let resolved_table = self.resolve_catalog_table_key(table_name);
        let instance_id = self.database.storage.instance_id();
        let schema = match self.database.storage.catalog().get_table_schema(&resolved_table) {
            Ok(s) => s,
            Err(_) => {
                return format!(
                    "CREATE TABLE `{}` (\n  /* schema not available */\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
                    table_name
                );
            }
        };

        let mut col_defs = Vec::new();
        let mut pk_cols = Vec::new();

        for col in &schema.columns {
            let col_display = compat_rewrite::declared_column_name(instance_id, &resolved_table, &col.name)
                .unwrap_or_else(|| col.name.clone());
            let mysql_type = datatype_to_mysql(&col.data_type);
            let nullable = if col.nullable { "" } else { " NOT NULL" };
            let default = if crate::serial_columns::sequence_in_default(col.default_expr.as_deref()).is_some() {
                " AUTO_INCREMENT".to_string()
            } else {
                col.default_expr
                    .as_ref()
                    .map_or(String::new(), |d| format!(" DEFAULT {}", d))
            };
            col_defs.push(format!("  `{}` {}{}{}", col_display, mysql_type, nullable, default));
            if col.primary_key {
                pk_cols.push(format!("`{}`", col_display));
            }
        }

        if !pk_cols.is_empty() {
            col_defs.push(format!("  PRIMARY KEY ({})", pk_cols.join(",")));
        }

        // Add UNIQUE constraints
        for col in &schema.columns {
            if col.unique && !col.primary_key {
                let col_display = compat_rewrite::declared_column_name(instance_id, &resolved_table, &col.name)
                    .unwrap_or_else(|| col.name.clone());
                col_defs.push(format!("  UNIQUE KEY `idx_{}_unique` (`{}`)", col_display, col_display));
            }
        }

        let display_table = table_name.rsplit('.').next().unwrap_or(table_name);
        format!(
            "CREATE TABLE `{}` (\n{}\n) ENGINE=InnoDB DEFAULT CHARSET=utf8mb4",
            display_table,
            col_defs.join(",\n")
        )
    }

    /// Handle SHOW INDEX FROM / SHOW INDEXES FROM / SHOW KEYS FROM.
    ///
    /// Returns MySQL-compatible index metadata columns, including primary keys,
    /// column/table UNIQUE constraints, and secondary indexes registered via
    /// `CREATE [UNIQUE] INDEX` or `ALTER TABLE ... ADD [UNIQUE] KEY|INDEX`.
    async fn handle_show_index(&mut self, sql: &str, binary: bool) -> Result<()> {
        let table_name = sql.to_uppercase().find("FROM ").and_then(|pos| {
            let rest = sql.get(pos + 5..)?;
            // Take only the first token (table name), stripping backticks,
            // semicolons, and ignoring any trailing FROM db / WHERE clause.
            let name = rest.trim();
            let name = name
                .split_once(|c: char| c.is_whitespace() || c == ';')
                .map_or(name, |(first, _)| first);
            let name = name.trim_matches('`').trim_matches('"');
            if name.is_empty() {
                return None;
            }
            Some(name.to_string())
        });

        let table_name = match table_name {
            Some(t) => t,
            None => return self.send_ok(0, 0).await,
        };
        let resolved_table = self.resolve_catalog_table_key(&table_name);
        let display_table = table_name.rsplit('.').next().unwrap_or(&table_name).to_string();
        let instance_id = self.database.storage.instance_id();
        tracing::debug!("handle_show_index: resolved table_name = '{}'", resolved_table);

        let cols = vec![
            "Table".to_string(),
            "Non_unique".to_string(),
            "Key_name".to_string(),
            "Seq_in_index".to_string(),
            "Column_name".to_string(),
            "Collation".to_string(),
            "Cardinality".to_string(),
            "Sub_part".to_string(),
            "Packed".to_string(),
            "Null".to_string(),
            "Index_type".to_string(),
            "Comment".to_string(),
            "Index_comment".to_string(),
        ];

        let mut rows: Vec<Tuple> = Vec::new();
        let mut seen_key_cols: std::collections::HashSet<(String, String)> = std::collections::HashSet::new();

        // Try to read primary key and constraint info from catalog
        if let Ok(schema) = self.database.storage.catalog().get_table_schema(&resolved_table) {
            let mut seq = 1i64;
            for col in &schema.columns {
                if col.primary_key {
                    let col_display = compat_rewrite::declared_column_name(instance_id, &resolved_table, &col.name)
                        .unwrap_or_else(|| col.name.clone());
                    seen_key_cols.insert(("PRIMARY".to_string(), col.name.to_ascii_lowercase()));
                    rows.push(Tuple::new(vec![
                        Value::String(display_table.clone()), // Table
                        Value::String("0".to_string()),       // Non_unique (0 = unique)
                        Value::String("PRIMARY".to_string()), // Key_name
                        Value::String(seq.to_string()),       // Seq_in_index
                        Value::String(col_display),           // Column_name
                        Value::String("A".to_string()),       // Collation
                        Value::String("0".to_string()),       // Cardinality
                        Value::Null,                          // Sub_part
                        Value::Null,                          // Packed
                        Value::String(String::new()),         // Null
                        Value::String("BTREE".to_string()),   // Index_type
                        Value::String(String::new()),         // Comment
                        Value::String(String::new()),         // Index_comment
                    ]));
                    seq += 1;
                }
            }

            // Also add UNIQUE indexes from column-level unique flags
            let mut unique_seq = 1i64;
            let mut seen_unique_cols: std::collections::HashSet<String> = std::collections::HashSet::new();
            for col in &schema.columns {
                if col.unique && !col.primary_key {
                    let col_display = compat_rewrite::declared_column_name(instance_id, &resolved_table, &col.name)
                        .unwrap_or_else(|| col.name.clone());
                    let key_name = format!("idx_{}_unique", col.name);
                    seen_unique_cols.insert(col.name.to_uppercase());
                    seen_key_cols.insert((key_name.to_ascii_lowercase(), col.name.to_ascii_lowercase()));
                    rows.push(Tuple::new(vec![
                        Value::String(display_table.clone()),
                        Value::String("0".to_string()),
                        Value::String(key_name),
                        Value::String(unique_seq.to_string()),
                        Value::String(col_display),
                        Value::String("A".to_string()),
                        Value::String("0".to_string()),
                        Value::Null,
                        Value::Null,
                        if col.nullable {
                            Value::String("YES".to_string())
                        } else {
                            Value::String(String::new())
                        },
                        Value::String("BTREE".to_string()),
                        Value::String(String::new()),
                        Value::String(String::new()),
                    ]));
                    unique_seq += 1;
                }
            }

            // Add UNIQUE indexes from table-level constraints (multi-column or
            // any not already covered by column-level flags above).
            if let Ok(constraints) = self.database.storage.catalog().load_table_constraints(&resolved_table) {
                for uc in &constraints.unique_constraints {
                    if uc.is_primary_key {
                        continue; // already emitted in the PK section
                    }
                    // Skip single-column constraints already covered above
                    if uc.columns.len() == 1 {
                        if let Some(first) = uc.columns.first() {
                            if seen_unique_cols.contains(&first.to_uppercase()) {
                                continue;
                            }
                        }
                    }
                    let key_name = uc.name.clone();
                    for (idx, col_name) in uc.columns.iter().enumerate() {
                        let col_display = compat_rewrite::declared_column_name(instance_id, &resolved_table, col_name)
                            .unwrap_or_else(|| col_name.clone());
                        let nullable = schema
                            .columns
                            .iter()
                            .find(|c| c.name.eq_ignore_ascii_case(col_name))
                            .is_some_and(|c| c.nullable);
                        seen_key_cols.insert((key_name.to_ascii_lowercase(), col_name.to_ascii_lowercase()));
                        rows.push(Tuple::new(vec![
                            Value::String(display_table.clone()),
                            Value::String("0".to_string()),
                            Value::String(key_name.clone()),
                            Value::String((idx as i64 + 1).to_string()),
                            Value::String(col_display),
                            Value::String("A".to_string()),
                            Value::String("0".to_string()),
                            Value::Null,
                            Value::Null,
                            if nullable {
                                Value::String("YES".to_string())
                            } else {
                                Value::String(String::new())
                            },
                            Value::String("BTREE".to_string()),
                            Value::String(String::new()),
                            Value::String(String::new()),
                        ]));
                    }
                }
            }

            // Add persisted secondary indexes (`CREATE [UNIQUE] INDEX` / `ALTER TABLE ... ADD KEY`).
            if let Ok(index_defs) = self.database.storage.catalog().list_index_definitions() {
                for (index_name, def) in index_defs {
                    let def_bare = def.table_name.rsplit('.').next().unwrap_or(&def.table_name);
                    if !(def.table_name.eq_ignore_ascii_case(&resolved_table)
                        || (!resolved_table.contains('.') && def_bare.eq_ignore_ascii_case(&display_table)))
                    {
                        continue;
                    }
                    let shape =
                        crate::storage::index_form::IndexShape::of(&def.column_name, def.index_type.as_deref(), &def.options);
                    let non_unique = if shape.unique { "0" } else { "1" };
                    let index_type = if shape.method.eq_ignore_ascii_case("hash") {
                        "HASH"
                    } else if shape.method.eq_ignore_ascii_case("gin") || shape.method.eq_ignore_ascii_case("fulltext") {
                        "FULLTEXT"
                    } else if shape.method.eq_ignore_ascii_case("gist") || shape.method.eq_ignore_ascii_case("spatial") {
                        "SPATIAL"
                    } else {
                        "BTREE"
                    };
                    for (idx, part) in shape.parts.iter().enumerate() {
                        if !seen_key_cols.insert((index_name.to_ascii_lowercase(), part.to_ascii_lowercase())) {
                            continue;
                        }
                        let col_display = compat_rewrite::declared_column_name(instance_id, &resolved_table, part)
                            .unwrap_or_else(|| part.clone());
                        let nullable = schema
                            .columns
                            .iter()
                            .find(|c| c.name.eq_ignore_ascii_case(part))
                            .is_some_and(|c| c.nullable);
                        rows.push(Tuple::new(vec![
                            Value::String(display_table.clone()),
                            Value::String(non_unique.to_string()),
                            Value::String(index_name.clone()),
                            Value::String((idx as i64 + 1).to_string()),
                            Value::String(col_display),
                            Value::String("A".to_string()),
                            Value::String("0".to_string()),
                            Value::Null,
                            Value::Null,
                            if nullable {
                                Value::String("YES".to_string())
                            } else {
                                Value::String(String::new())
                            },
                            Value::String(index_type.to_string()),
                            Value::String(String::new()),
                            Value::String(String::new()),
                        ]));
                    }
                }
            }
        }

        self.send_result_set_with_mode(None, &cols, &rows, binary).await
    }
    // ------------------------------------------------------------------

    // ------------------------------------------------------------------
    // INFORMATION_SCHEMA queries
    // ------------------------------------------------------------------

    /// Handle queries against `information_schema.tables` and
    /// `information_schema.columns`.
    ///
    /// These are routed through the PG catalog handler which already
    /// supports both views.  If the catalog handler doesn't recognize
    /// the query, we fall back to the normal SQL path.
    async fn handle_information_schema(
        &mut self,
        sql: &str,
        params: &[Value],
        limit: Option<usize>,
        calc_found_rows: bool,
        binary: bool,
    ) -> Result<()> {
        use crate::protocol::postgres::catalog::PgCatalog;

        let catalog = PgCatalog::with_database(Arc::clone(&self.database));
        // sprinter 1703dba8e82d: the PG interceptor lists tables without
        // entering any engine funnel; publish this connection's temp namespace
        // around the SYNCHRONOUS call (the guard is `!Send`). Sprinter
        // ccebc95977f1: off the async worker (`runtime_offload`) when the
        // interceptor may answer it.
        let intercepted = if params.is_empty() && PgCatalog::may_intercept(sql) {
            crate::runtime_offload::offload_statement(|| {
                let _temp_ns = self.temp_namespace_guard();
                catalog.handle_query(sql)
            })
        } else {
            Ok(None)
        };
        match intercepted {
            Ok(Some((schema, mut rows))) => {
                if let Some(lim) = limit {
                    rows.truncate(lim);
                }
                self.found_rows = rows.len() as u64;
                self.last_row_count = rows.len() as u64;
                let col_names: Vec<String> = schema.columns.iter().map(|c| c.name.clone()).collect();
                self.send_result_set_with_mode(Some(&schema), &col_names, &rows, binary)
                    .await
            }
            Ok(None) => {
                // Catalog handler didn't recognize it — try normal SQL
                self.run_mysql_select(sql, params, limit, calc_found_rows, binary).await
            }
            Err(e) => {
                // Catalog handler errored — try normal SQL as fallback
                debug!("information_schema catalog handler error: {}, falling back to SQL", e);
                self.run_mysql_select(sql, params, limit, calc_found_rows, binary).await
            }
        }
    }

    // ------------------------------------------------------------------
    // SHOW TABLE STATUS
    // ------------------------------------------------------------------

    /// Handle `SHOW TABLE STATUS` — returns table metadata in MySQL format.
    async fn handle_show_table_status(&mut self, sql: &str, binary: bool) -> Result<()> {
        // sprinter 1703dba8e82d: see `handle_show` — the namespace must come
        // from the `SessionId` on this path.
        let explicit_db = extract_show_target_db(sql);
        let target_schema = explicit_db
            .or_else(|| self.active_schema_name())
            .unwrap_or_else(|| "public".to_string());
        let tables: Vec<String> = {
            let _temp_ns = self.temp_namespace_guard();
            self.database
                .storage
                .catalog()
                .list_tables_qualified()
                .unwrap_or_default()
                .into_iter()
                .filter(|(sch, _)| sch.eq_ignore_ascii_case(&target_schema))
                .map(|(_, tbl)| tbl)
                .collect()
        };

        let like_pattern = extract_like_pattern(sql);

        let cols = vec![
            "Name".to_string(),
            "Engine".to_string(),
            "Version".to_string(),
            "Row_format".to_string(),
            "Rows".to_string(),
            "Avg_row_length".to_string(),
            "Data_length".to_string(),
            "Max_data_length".to_string(),
            "Index_length".to_string(),
            "Data_free".to_string(),
            "Auto_increment".to_string(),
            "Create_time".to_string(),
            "Update_time".to_string(),
            "Check_time".to_string(),
            "Collation".to_string(),
            "Checksum".to_string(),
            "Create_options".to_string(),
            "Comment".to_string(),
        ];

        let mut rows: Vec<Tuple> = Vec::new();
        for table in &tables {
            // Apply LIKE filter if present
            if let Some(ref pat) = like_pattern {
                if !sql_like_match(table, pat) {
                    continue;
                }
            }

            rows.push(Tuple::new(vec![
                Value::String(table.clone()),                    // Name
                Value::String("InnoDB".to_string()),             // Engine
                Value::String("10".to_string()),                 // Version
                Value::String("Dynamic".to_string()),            // Row_format
                Value::Int8(0),                                  // Rows (estimate)
                Value::Int8(0),                                  // Avg_row_length
                Value::Int8(0),                                  // Data_length
                Value::Int8(0),                                  // Max_data_length
                Value::Int8(0),                                  // Index_length
                Value::Int8(0),                                  // Data_free
                Value::Null,                                     // Auto_increment
                Value::Null,                                     // Create_time
                Value::Null,                                     // Update_time
                Value::Null,                                     // Check_time
                Value::String("utf8mb4_general_ci".to_string()), // Collation
                Value::Null,                                     // Checksum
                Value::String(String::new()),                    // Create_options
                Value::String(String::new()),                    // Comment
            ]));
        }

        self.send_result_set_with_mode(None, &cols, &rows, binary).await
    }

    /// Handle `EXPLAIN <stmt>` or `EXPLAIN <table>`.
    async fn handle_explain(&mut self, sql: &str, params: &[Value], binary: bool) -> Result<()> {
        let rest = sql
            .trim_start()
            .get("EXPLAIN".len()..)
            .unwrap_or("")
            .trim();
        let first_word = rest
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .next()
            .unwrap_or("");
        const EXPLAIN_NON_TABLE_KEYWORDS: &[&str] = &[
            "SELECT", "WITH", "VALUES", "TABLE", "INSERT", "UPDATE", "DELETE", "REPLACE",
            "CREATE", "DROP", "ALTER", "ANALYZE", "ANALYSE", "VERBOSE", "COSTS", "SETTINGS",
            "BUFFERS", "WAL", "TIMING", "SUMMARY", "FORMAT", "STORAGE", "AI", "WHY_NOT",
            "EXTENDED", "PARTITIONS",
        ];
        let is_table_describe = !rest.is_empty()
            && !rest.starts_with('(')
            && !EXPLAIN_NON_TABLE_KEYWORDS
                .iter()
                .any(|kw| first_word.eq_ignore_ascii_case(kw));
        if is_table_describe {
            return self.handle_describe(&format!("DESCRIBE {rest}"), params, binary).await;
        }
        self.run_mysql_select(sql, params, None, false, binary).await
    }

    /// Handle `DESCRIBE / DESC table_name` — or `DESCRIBE <statement>` as `EXPLAIN`.
    async fn handle_describe(&mut self, sql: &str, params: &[Value], binary: bool) -> Result<()> {
        let rest = if starts_with_word_icase(sql, "DESCRIBE") {
            sql.trim_start().get("DESCRIBE".len()..)
        } else {
            sql.trim_start().get("DESC".len()..)
        };

        let rest = rest.unwrap_or("").trim();
        if rest.is_empty() {
            return self.send_ok(0, 0).await;
        }
        let first_word = rest
            .split(|c: char| !c.is_ascii_alphanumeric() && c != '_')
            .next()
            .unwrap_or("");
        const DESCRIBE_STMT_KEYWORDS: &[&str] = &[
            "SELECT", "WITH", "VALUES", "TABLE", "INSERT", "UPDATE", "DELETE", "REPLACE",
            "ANALYZE", "ANALYSE", "VERBOSE", "FORMAT",
        ];
        if rest.starts_with('(')
            || DESCRIBE_STMT_KEYWORDS
                .iter()
                .any(|kw| first_word.eq_ignore_ascii_case(kw))
        {
            let explain_sql = format!("EXPLAIN {rest}");
            return self.run_mysql_select(&explain_sql, params, None, false, binary).await;
        }

        let table_name = rest
            .trim_end_matches(';')
            .trim()
            .trim_matches('`')
            .trim_matches('"')
            .to_string();
        if table_name.is_empty() {
            return self.send_ok(0, 0).await;
        }

        let cols = vec![
            "Field".to_string(),
            "Type".to_string(),
            "Null".to_string(),
            "Key".to_string(),
            "Default".to_string(),
            "Extra".to_string(),
        ];

        let mut rows: Vec<Tuple> = Vec::new();

        let resolved_table = self.resolve_catalog_table_key(&table_name);
        let instance_id = self.database.storage.instance_id();

        if let Ok(schema) = self.database.storage.catalog().get_table_schema(&resolved_table) {
            for col in &schema.columns {
                let field_name = compat_rewrite::declared_column_name(instance_id, &resolved_table, &col.name)
                    .unwrap_or_else(|| col.name.clone());
                let mysql_type = datatype_to_mysql(&col.data_type);
                let null_str = if col.nullable { "YES" } else { "NO" };
                let key_str = if col.primary_key {
                    "PRI"
                } else if col.unique {
                    "UNI"
                } else {
                    ""
                };
                let default_val = col.default_expr.clone().unwrap_or_default();

                rows.push(Tuple::new(vec![
                    Value::String(field_name),
                    Value::String(mysql_type),
                    Value::String(null_str.to_string()),
                    Value::String(key_str.to_string()),
                    if default_val.is_empty() {
                        Value::Null
                    } else {
                        Value::String(default_val)
                    },
                    Value::String(String::new()),
                ]));
            }
        } else {
            let msg = format!("Table '{}' doesn't exist", table_name);
            return self.send_error(1146, "42S02", &msg).await;
        }

        self.send_result_set_with_mode(None, &cols, &rows, binary).await
    }

    /// Convenience: single-column result set.
    async fn show_single_column(&mut self, col_name: &str, values: &[&str], binary: bool) -> Result<()> {
        let cols = vec![col_name.to_string()];
        let rows: Vec<Tuple> = values
            .iter()
            .map(|v| Tuple::new(vec![Value::String((*v).to_string())]))
            .collect();
        self.send_result_set_with_mode(None, &cols, &rows, binary).await
    }

    /// Convenience: three-column result set (e.g. SHOW WARNINGS).
    async fn show_three_columns(
        &mut self,
        c1: &str,
        c2: &str,
        c3: &str,
        rows: &[(String, String, String)],
        binary: bool,
    ) -> Result<()> {
        let cols = vec![c1.to_string(), c2.to_string(), c3.to_string()];
        let tuples: Vec<Tuple> = rows
            .iter()
            .map(|(a, b, c)| {
                Tuple::new(vec![
                    Value::String(a.clone()),
                    Value::String(b.clone()),
                    Value::String(c.clone()),
                ])
            })
            .collect();
        self.send_result_set_with_mode(None, &cols, &tuples, binary).await
    }

    // ------------------------------------------------------------------
    // COM_STMT_PREPARE / EXECUTE / CLOSE
    // ------------------------------------------------------------------

    async fn handle_stmt_prepare(&mut self, payload: Bytes) -> Result<()> {
        // A client that prepares without closing (or a hostile one) must not
        // grow this map unboundedly. Erroring mirrors MySQL's
        // max_prepared_stmt_count (ER_MAX_PREPARED_STMT_COUNT_REACHED) and is
        // honest where silent LRU eviction would invalidate a statement id the
        // client still holds.
        const MAX_PREPARED_STATEMENTS_PER_CONN: usize = 1024;
        if self.prepared_statements.len() >= MAX_PREPARED_STATEMENTS_PER_CONN {
            return self
                .send_error(
                    1461,
                    "42000",
                    &format!(
                        "Can't create more than {} prepared statements on one connection (close statements with COM_STMT_CLOSE)",
                        MAX_PREPARED_STATEMENTS_PER_CONN
                    ),
                )
                .await;
        }

        let raw_sql = super::translator::decode_wire_sql_bytes(&payload);
        debug!("COM_STMT_PREPARE: {}", raw_sql);
        let calc_found_rows = compat_rewrite::has_sql_calc_found_rows(&raw_sql);
        let sql = super::translator::translate(&raw_sql);

        let stmt_id = self.next_stmt_id;
        self.next_stmt_id += 1;

        // Quote-aware placeholder scan: `?` inside string literals or quoted
        // identifiers must not count as a parameter (and the `$N` rewrite
        // must skip it).
        let (param_sql, num_params) = convert_qmark_placeholders(&sql);

        self.prepared_statements.insert(
            stmt_id,
            PreparedStatement {
                id: stmt_id,
                raw_sql,
                sql,
                param_sql,
                num_params,
                param_types: Vec::new(),
                long_data: HashMap::new(),
                calc_found_rows,
            },
        );

        // COM_STMT_PREPARE_OK response
        let mut resp = BytesMut::new();
        resp.put_u8(0x00); // status OK
        resp.put_u32_le(stmt_id);
        resp.put_u16_le(0); // num_columns (determined at execute time)
        resp.put_u16_le(num_params);
        resp.put_u8(0x00); // filler
        resp.put_u16_le(0); // warning count
        self.write_pkt(&resp).await?;

        // Send param column definitions (all as VARCHAR for now)
        for i in 0..num_params {
            self.send_column_def(&format!("?{}", i), ColumnType::VarString).await?;
        }

        if num_params > 0 && !self.capabilities.has(CapabilityFlags::CLIENT_DEPRECATE_EOF) {
            self.send_eof().await?;
        }

        Ok(())
    }

    async fn handle_stmt_execute(&mut self, mut payload: Bytes) -> Result<()> {
        if payload.remaining() < 9 {
            return Err(MySqlError::Protocol("COM_STMT_EXECUTE too short".into()));
        }

        let stmt_id = payload.get_u32_le();
        let _flags = payload.get_u8();
        let _iteration_count = payload.get_u32_le();

        let stmt = self
            .prepared_statements
            .get(&stmt_id)
            .ok_or(MySqlError::StatementNotFound(stmt_id))?
            .clone();
        let mut long_data = if let Some(entry) = self.prepared_statements.get_mut(&stmt_id) {
            std::mem::take(&mut entry.long_data)
        } else {
            HashMap::new()
        };

        debug!("COM_STMT_EXECUTE: id={} sql={}", stmt_id, stmt.sql);

        // ---- Binary-protocol parameter section (C6 / R5.W4) ----
        // Layout (when num_params > 0):
        //   NULL bitmap   : (num_params + 7) / 8 bytes, bit i = param i NULL
        //   new-params    : 1 byte; 1 = type pairs follow, 0 = reuse previous
        //   [type pairs]  : num_params × (type u8, flags u8 — 0x80 = unsigned)
        //   values        : binary-encoded, non-NULL params only, in order
        let num_params = stmt.num_params as usize;
        let params: Vec<Value> = if num_params > 0 {
            let bitmap_len = num_params.div_ceil(8);
            if payload.remaining() < bitmap_len + 1 {
                return Err(MySqlError::Protocol(
                    "COM_STMT_EXECUTE truncated before NULL bitmap".into(),
                ));
            }
            let null_bitmap = payload.copy_to_bytes(bitmap_len);
            let new_params_bound = payload.get_u8();

            let types: Vec<(u8, bool)> = if new_params_bound == 1 {
                if payload.remaining() < num_params * 2 {
                    return Err(MySqlError::Protocol(
                        "COM_STMT_EXECUTE truncated in parameter type pairs".into(),
                    ));
                }
                let mut types = Vec::with_capacity(num_params);
                for _ in 0..num_params {
                    let ty = payload.get_u8();
                    let flags = payload.get_u8();
                    types.push((ty, flags & 0x80 != 0));
                }
                // Persist for subsequent executes (new-params-bound = 0)
                if let Some(entry) = self.prepared_statements.get_mut(&stmt_id) {
                    entry.param_types = types.clone();
                }
                types
            } else {
                if stmt.param_types.len() != num_params {
                    return Err(MySqlError::Protocol(
                        "COM_STMT_EXECUTE: new-params-bound = 0 but no parameter types are cached".into(),
                    ));
                }
                stmt.param_types.clone()
            };

            let mut params = Vec::with_capacity(num_params);
            for (i, &(ty, unsigned)) in types.iter().enumerate() {
                let null_byte = null_bitmap.get(i / 8).copied().unwrap_or(0);
                if null_byte & (1 << (i % 8)) != 0 {
                    params.push(Value::Null);
                } else if let Some(bytes) = long_data.remove(&(i as u16)) {
                    const TYPE_TINY_BLOB: u8 = 0xf9;
                    const TYPE_MEDIUM_BLOB: u8 = 0xfa;
                    const TYPE_LONG_BLOB: u8 = 0xfb;
                    const TYPE_BLOB: u8 = 0xfc;
                    let val = if matches!(
                        ty,
                        TYPE_BLOB | TYPE_TINY_BLOB | TYPE_MEDIUM_BLOB | TYPE_LONG_BLOB
                    ) {
                        Value::Bytes(bytes)
                    } else {
                        match String::from_utf8(bytes) {
                            Ok(s) => Value::String(s),
                            Err(e) => Value::Bytes(e.into_bytes()),
                        }
                    };
                    params.push(val);
                } else {
                    params.push(decode_binary_param(&mut payload, ty, unsigned)?);
                }
            }
            params
        } else {
            Vec::new()
        };

        self.execute_mysql_statement(&stmt.raw_sql, Some(&stmt.param_sql), &params, Some(stmt.calc_found_rows), true)
            .await
    }

    async fn execute_prepared_mysql_call(
        &mut self,
        sql: &str,
        params: &[Value],
        uvar_slots: &[(usize, String)],
    ) -> Result<()> {
        let savepoint = self.statement_savepoint();
        let (exec_res, result_sets, updated_uvars, call_outs) = {
            crate::sql::procedural::host_channel::seed_mysql_user_vars(self.vars.export_user_vars());
            let _guard = crate::sql::procedural::host_channel::enable_call_result_sets();
            let res = self
                .database
                .execute_params_for_session(self.session_id, sql, params)
                .map_err(|e| e.to_string());
            let sets = crate::sql::procedural::host_channel::take_call_result_sets();
            let uvars = crate::sql::procedural::host_channel::drain_mysql_user_vars();
            let outs = crate::sql::procedural::host_channel::take_call_outs();
            (res, sets, uvars, outs)
        };

        let affected = match exec_res {
            Ok(affected) => affected,
            Err(e) => {
                self.rollback_failed_statement(savepoint);
                return self.send_statement_error(&e).await;
            }
        };

        for (k, v) in updated_uvars {
            self.vars.set_user(&k, v);
        }
        for (param_idx, val) in &call_outs {
            if let Some((_, var_name)) = uvar_slots.iter().find(|(idx, _)| *idx == *param_idx) {
                self.vars.set_user(var_name, val.clone());
            }
        }

        for (columns, value_rows) in result_sets {
            let tuples: Vec<Tuple> = value_rows.into_iter().map(Tuple::new).collect();
            self.last_row_count = tuples.len() as u64;
            self.more_results = true;
            if let Err(err) = self.send_binary_result_set(&columns, &tuples).await {
                self.more_results = false;
                return Err(err);
            }
        }

        let placeholder_outs: Vec<(usize, Value)> = call_outs
            .into_iter()
            .filter(|(idx, _)| !uvar_slots.iter().any(|(u_idx, _)| *u_idx == *idx))
            .collect();

        if !placeholder_outs.is_empty() {
            let proc_name = sql
                .trim_start()
                .get(4..)
                .unwrap_or("")
                .trim_start()
                .split('(')
                .next()
                .unwrap_or("")
                .trim()
                .trim_matches('"')
                .trim_matches('`');
            let proc_def = if proc_name.is_empty() {
                None
            } else {
                self.database.function_registry.get_procedure(proc_name)
            };

            let mut out_cols = Vec::with_capacity(placeholder_outs.len());
            let mut out_vals = Vec::with_capacity(placeholder_outs.len());
            let mut schema_cols = Vec::with_capacity(placeholder_outs.len());
            for (param_idx, val) in placeholder_outs {
                let param_meta = proc_def.as_ref().and_then(|p| p.params.get(param_idx));
                let col_name = param_meta
                    .map(|p| p.name.clone())
                    .unwrap_or_else(|| format!("out_{param_idx}"));
                let data_type = param_meta
                    .map(|p| p.data_type.clone())
                    .unwrap_or(crate::DataType::Text);
                out_cols.push(col_name.clone());
                out_vals.push(val);
                schema_cols.push(crate::Column::new(col_name, data_type));
            }
            let out_schema = crate::Schema::new(schema_cols);
            self.last_row_count = 1;
            self.more_results = true;
            self.ps_out_params = true;
            let out_res = self
                .send_binary_result_set_with_schema(Some(&out_schema), &out_cols, &[Tuple::new(out_vals)])
                .await;
            self.ps_out_params = false;
            if let Err(err) = out_res {
                self.more_results = false;
                return Err(err);
            }
        }

        self.more_results = false;
        self.send_ok(affected, 0).await
    }

    fn handle_stmt_send_long_data(&mut self, mut payload: Bytes) -> Result<()> {
        if payload.remaining() < 6 {
            return Err(MySqlError::Protocol("COM_STMT_SEND_LONG_DATA too short".into()));
        }
        let stmt_id = payload.get_u32_le();
        let param_id = payload.get_u16_le();
        let entry = self
            .prepared_statements
            .get_mut(&stmt_id)
            .ok_or(MySqlError::StatementNotFound(stmt_id))?;
        if param_id >= entry.num_params {
            return Err(MySqlError::Protocol(format!(
                "COM_STMT_SEND_LONG_DATA param_id {param_id} out of range (num_params={})",
                entry.num_params
            )));
        }
        let chunk = payload.chunk();
        let buf = entry.long_data.entry(param_id).or_default();
        if buf.len().saturating_add(chunk.len()) > MAX_ALLOWED_PACKET {
            return Err(MySqlError::PacketTooLarge(self.seq.wrapping_sub(1)));
        }
        buf.extend_from_slice(chunk);
        Ok(())
    }

    async fn handle_stmt_reset(&mut self, mut payload: Bytes) -> Result<()> {
        if payload.remaining() < 4 {
            return Err(MySqlError::Protocol("COM_STMT_RESET too short".into()));
        }
        let stmt_id = payload.get_u32_le();
        let Some(entry) = self.prepared_statements.get_mut(&stmt_id) else {
            return self
                .send_error(
                    1243,
                    "HY000",
                    &format!("Unknown prepared statement handler ({stmt_id}) given to COM_STMT_RESET"),
                )
                .await;
        };
        entry.long_data.clear();
        self.send_ok(0, 0).await
    }

    async fn handle_set_option(&mut self, mut payload: Bytes) -> Result<()> {
        if payload.remaining() < 2 {
            return Err(MySqlError::Protocol("COM_SET_OPTION too short".into()));
        }
        let opt = payload.get_u16_le();
        match opt {
            0 => {
                self.capabilities.set(CapabilityFlags::CLIENT_MULTI_STATEMENTS);
                self.send_eof().await
            }
            1 => {
                self.capabilities.clear(CapabilityFlags::CLIENT_MULTI_STATEMENTS);
                self.send_eof().await
            }
            other => {
                self.send_error(1064, "42000", &format!("Unsupported COM_SET_OPTION value: {other}"))
                    .await
            }
        }
    }

    fn handle_stmt_close(&mut self, mut payload: Bytes) {
        if payload.remaining() >= 4 {
            let stmt_id = payload.get_u32_le();
            self.prepared_statements.remove(&stmt_id);
            debug!("COM_STMT_CLOSE: id={}", stmt_id);
        }
        // No response for COM_STMT_CLOSE
    }

    // ------------------------------------------------------------------
    // Result set encoding
    // ------------------------------------------------------------------

    /// Encode and send a full result set (column defs + rows + EOF) in text or binary mode.
    async fn send_result_set(&mut self, columns: &[String], rows: &[Tuple]) -> Result<()> {
        self.send_result_set_with_mode(None, columns, rows, false).await
    }

    async fn send_result_set_with_schema(
        &mut self,
        schema: Option<&crate::Schema>,
        columns: &[String],
        rows: &[Tuple],
    ) -> Result<()> {
        self.send_result_set_with_mode(schema, columns, rows, false).await
    }

    /// Encode and send a full **binary-protocol** result set
    /// (COM_STMT_EXECUTE responses must use binary row encoding — text rows
    /// after a prepared execute corrupt libmysqlclient / Connector family
    /// decoders).
    async fn send_binary_result_set(&mut self, columns: &[String], rows: &[Tuple]) -> Result<()> {
        self.send_result_set_with_mode(None, columns, rows, true).await
    }

    async fn send_binary_result_set_with_schema(
        &mut self,
        schema: Option<&crate::Schema>,
        columns: &[String],
        rows: &[Tuple],
    ) -> Result<()> {
        self.send_result_set_with_mode(schema, columns, rows, true).await
    }

    async fn send_result_set_with_mode(
        &mut self,
        schema: Option<&crate::Schema>,
        columns: &[String],
        rows: &[Tuple],
        binary: bool,
    ) -> Result<()> {
        let ncols = columns.len();
        // Spec R5.2: before the first byte of the result set.
        if let Some(refused) = Self::refuse_mismatched_rows(ncols, rows) {
            return self.send_statement_error_for(&refused).await;
        }

        // 1. Column count
        {
            let mut buf = BytesMut::new();
            write_lenenc_int(&mut buf, ncols as u64);
            self.write_pkt(&buf).await?;
        }

        // 2. Column definitions (type widening across all rows + schema fallback)
        let col_types = infer_column_types(schema, rows, ncols);
        for (col_name, col_type) in columns.iter().zip(col_types.iter()) {
            self.send_column_def(col_name, *col_type).await?;
        }

        // 3. EOF after column defs (unless CLIENT_DEPRECATE_EOF)
        if !self.capabilities.has(CapabilityFlags::CLIENT_DEPRECATE_EOF) {
            self.send_eof().await?;
        }

        // 4. Row data (binary or text protocol)
        for row in rows {
            if binary {
                self.send_binary_result_row(row, &col_types).await?;
            } else {
                self.send_text_result_row(row).await?;
            }
        }

        // 5. Closing EOF / OK
        self.send_result_end().await
    }

    /// Spec R5.2: the refusal of a row whose field count differs from the column
    /// definitions it would be sent under, if `rows` holds one: an error to the
    /// client, never a text row it cannot parse or a binary row reporting a NULL
    /// that was not there.
    fn refuse_mismatched_rows(ncols: usize, rows: &[Tuple]) -> Option<crate::Error> {
        rows.iter()
            .find(|row| row.values.len() != ncols)
            .map(|row| crate::storage::row_shape::refuse_mismatched_row(row.values.len(), ncols))
    }

    /// Send a single column definition packet.
    async fn send_column_def(&mut self, name: &str, col_type: ColumnType) -> Result<()> {
        let mut p = BytesMut::new();

        write_lenenc_str(&mut p, "def"); // catalog
        write_lenenc_str(&mut p, ""); // schema
        write_lenenc_str(&mut p, ""); // virtual table
        write_lenenc_str(&mut p, ""); // physical table
        write_lenenc_str(&mut p, name); // virtual column name
        write_lenenc_str(&mut p, name); // physical column name

        // Fixed-length fields (0x0c = 12 bytes follow)
        let (charset, flags) = if col_type == ColumnType::Blob {
            (u16::from(BINARY_CHARSET), 0x0080u16) // BINARY_FLAG
        } else {
            (u16::from(UTF8MB4_GENERAL_CI), 0u16)
        };
        write_lenenc_int(&mut p, 0x0c);
        p.put_u16_le(charset); // charset
        p.put_u32_le(255); // column length
        p.put_u8(col_type as u8); // type
        p.put_u16_le(flags); // flags
        p.put_u8(0); // decimals
        p.put_u16_le(0); // filler

        self.write_pkt(&p).await
    }

    /// Encode one row of text-protocol data.
    async fn send_text_result_row(&mut self, row: &Tuple) -> Result<()> {
        let mut p = BytesMut::new();
        for val in &row.values {
            match val {
                Value::Null => {
                    p.put_u8(0xFB); // NULL marker
                }
                Value::Bytes(b) => {
                    write_lenenc_bytes(&mut p, b);
                }
                _ => {
                    let s = value_to_mysql_string(val);
                    write_lenenc_str(&mut p, &s);
                }
            }
        }
        self.write_pkt(&p).await
    }

    /// Encode one binary-protocol result row:
    /// `0x00` header, NULL bitmap (offset 2), then non-NULL values encoded
    /// per the column type advertised in the column definitions.
    // SAFETY: bitmap indices are bounded by the pre-sized bitmap region.
    #[allow(clippy::indexing_slicing)]
    async fn send_binary_result_row(&mut self, row: &Tuple, col_types: &[ColumnType]) -> Result<()> {
        let ncols = col_types.len();
        let mut p = BytesMut::new();
        p.put_u8(0x00); // binary row header

        // NULL bitmap with bit offset 2 (protocol-mandated for result rows)
        let bitmap_len = (ncols + 7 + 2) / 8;
        let bitmap_start = p.len();
        p.resize(bitmap_start + bitmap_len, 0);

        for (i, col_type) in col_types.iter().enumerate() {
            let val = row.values.get(i).unwrap_or(&Value::Null);
            if matches!(val, Value::Null) {
                let pos = i + 2;
                p[bitmap_start + pos / 8] |= 1 << (pos % 8);
            } else {
                put_binary_value(&mut p, *col_type, val);
            }
        }

        self.write_pkt(&p).await
    }

    // ------------------------------------------------------------------
    // OK / ERR / EOF packets
    // ------------------------------------------------------------------

    /// The status flags of the answer being written: the session's, plus
    /// SERVER_MORE_RESULTS_EXISTS when another statement of the same query
    /// is still to be answered.
    fn answer_status(&self) -> u16 {
        let mut flags = self.status_flags;
        if self.more_results {
            flags.set(StatusFlags::SERVER_MORE_RESULTS_EXISTS);
        }
        if self.ps_out_params {
            flags.set(StatusFlags::SERVER_PS_OUT_PARAMS);
        }
        flags.as_u16()
    }

    async fn send_ok(&mut self, affected_rows: u64, last_insert_id: u64) -> Result<()> {
        self.send_ok_with_header(0x00, affected_rows, last_insert_id).await
    }

    async fn send_ok_with_header(&mut self, header: u8, affected_rows: u64, last_insert_id: u64) -> Result<()> {
        let mut p = BytesMut::new();
        p.put_u8(header);
        write_lenenc_int(&mut p, affected_rows);
        write_lenenc_int(&mut p, last_insert_id);

        if self.capabilities.has(CapabilityFlags::CLIENT_PROTOCOL_41) {
            p.put_u16_le(self.answer_status());
            p.put_u16_le(0); // warnings
        }

        self.write_pkt(&p).await
    }

    /// The end of a result set's rows: an EOF packet, or for a client that
    /// negotiated CLIENT_DEPRECATE_EOF the OK packet that replaces it, which
    /// carries the EOF header (0xFE) so that it cannot be read as a row.
    async fn send_result_end(&mut self) -> Result<()> {
        if self.capabilities.has(CapabilityFlags::CLIENT_DEPRECATE_EOF) {
            self.send_ok_with_header(0xFE, 0, 0).await
        } else {
            self.send_eof().await
        }
    }

    async fn send_error(&mut self, code: u16, state: &str, msg: &str) -> Result<()> {
        // An error is the last answer of its query, whatever was to follow.
        self.last_was_error = true;
        self.last_error_state = state.to_string();
        if tracing::enabled!(target: "mysql_statements", tracing::Level::DEBUG) {
            tracing::debug!(
                target: "mysql_statements",
                "[{}] error {code}: {}",
                self.connection_id,
                super::batch::one_line(msg)
            );
        }
        let mut p = BytesMut::new();
        p.put_u8(0xFF); // ERR header
        p.put_u16_le(code);

        if self.capabilities.has(CapabilityFlags::CLIENT_PROTOCOL_41) {
            p.put_u8(b'#');
            // SQL state is always 5 bytes — pad or truncate.
            let state_bytes = state.as_bytes();
            #[allow(clippy::indexing_slicing)]
            for i in 0..5 {
                p.put_u8(if i < state_bytes.len() { state_bytes[i] } else { b' ' });
            }
        }

        p.put_slice(msg.as_bytes());
        self.write_pkt(&p).await
    }

    async fn send_eof(&mut self) -> Result<()> {
        let mut p = BytesMut::new();
        p.put_u8(0xFE); // EOF header

        if self.capabilities.has(CapabilityFlags::CLIENT_PROTOCOL_41) {
            p.put_u16_le(0); // warnings
            p.put_u16_le(self.answer_status());
        }

        self.write_pkt(&p).await
    }
}

fn quote_table_ref(name: &str) -> String {
    if name.contains('.') {
        name.split('.').map(quote_sql_ident).collect::<Vec<_>>().join(".")
    } else {
        quote_sql_ident(name)
    }
}

fn dedupe_key_for_row(row: &Tuple, prefix_len: usize) -> Vec<String> {
    row.values
        .get(..prefix_len)
        .unwrap_or(&row.values)
        .iter()
        .map(|val| match val {
            Value::Null => "N".to_string(),
            Value::Boolean(b) => format!("B:{b}"),
            Value::Int2(i) => format!("I:{i}"),
            Value::Int4(i) => format!("I:{i}"),
            Value::Int8(i) => format!("I:{i}"),
            Value::Float4(f) => format!("F:{}", f64::from(*f).to_bits()),
            Value::Float8(f) => format!("F:{}", f.to_bits()),
            Value::Numeric(s) => format!("D:{s}"),
            Value::String(s) => format!("S:{s}"),
            Value::Bytes(b) => format!("X:{}", hex::encode(b)),
            other => format!("O:{other:?}"),
        })
        .collect()
}

fn eval_limit_offset_expr(expr: &sqlparser::ast::Expr, params: &[Value]) -> Option<usize> {
    match expr {
        sqlparser::ast::Expr::Nested(inner) => eval_limit_offset_expr(inner, params),
        sqlparser::ast::Expr::Value(sqlparser::ast::Value::Number(s, _)) => s.parse::<usize>().ok(),
        sqlparser::ast::Expr::Value(sqlparser::ast::Value::Placeholder(p)) => {
            let idx = p.strip_prefix('$')?.parse::<usize>().ok()?.checked_sub(1)?;
            let val = params.get(idx)?;
            usize::try_from(value_as_i64(val)).ok()
        }
        _ => None,
    }
}

fn extract_show_target_db(sql: &str) -> Option<String> {
    let view = super::translator::code_view(sql);
    let bytes = view.as_bytes();
    let pos = view.find("TABLES")?;
    let after_tables = view.get(pos + 6..)?;
    let trimmed_after = after_tables.trim_start();
    let ws1 = after_tables.len() - trimmed_after.len();
    let kw_len = if trimmed_after.starts_with("FROM")
        && trimmed_after
            .as_bytes()
            .get(4)
            .is_some_and(|b| b.is_ascii_whitespace())
    {
        4
    } else if trimmed_after.starts_with("IN")
        && trimmed_after
            .as_bytes()
            .get(2)
            .is_some_and(|b| b.is_ascii_whitespace())
    {
        2
    } else {
        return None;
    };
    let after_kw = trimmed_after.get(kw_len..)?;
    let ws2 = after_kw.len() - after_kw.trim_start().len();
    let db_offset = pos + 6 + ws1 + kw_len + ws2;
    let raw_tail = sql.get(db_offset..)?;
    let _ = bytes;
    let token = raw_tail
        .split(|c: char| c.is_ascii_whitespace() || c == ';')
        .next()
        .unwrap_or("")
        .trim_matches(|c| c == '"' || c == '`');
    if token.is_empty() {
        None
    } else {
        Some(token.to_string())
    }
}

fn is_call_keyword(sql: &str) -> bool {
    let trimmed = sql.trim_start();
    starts_with_icase(trimmed, "CALL")
        && trimmed
            .as_bytes()
            .get(4)
            .is_none_or(|b| b.is_ascii_whitespace() || *b == b'(' || *b == b';')
}

/// Extract `(arg_index, user_var_name)` for any bare `@var` argument in `CALL proc(...)`
/// before session user-variable substitution replaces `@var` with its value.
fn extract_call_uvar_slots(sql: &str) -> Vec<(usize, String)> {
    let trimmed = sql.trim_start();
    let Some(open_rel) = trimmed.find('(') else {
        return Vec::new();
    };
    let bytes = trimmed.as_bytes();
    let mut i = open_rel + 1;
    let mut depth = 1usize;
    let mut close_idx = None;
    while i < bytes.len() {
        let b = *bytes.get(i).unwrap_or(&0);
        if matches!(b, b'\'' | b'"' | b'`') {
            let q = b;
            i += 1;
            while i < bytes.len() {
                if bytes.get(i) == Some(&b'\\') && q == b'\'' {
                    i += 2;
                    continue;
                }
                if bytes.get(i) == Some(&q) {
                    if bytes.get(i + 1) == Some(&q) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth -= 1;
            if depth == 0 {
                close_idx = Some(i);
                break;
            }
        }
        i += 1;
    }
    let Some(end) = close_idx else {
        return Vec::new();
    };
    let inner = trimmed.get(open_rel + 1..end).unwrap_or("");
    let mut slots = Vec::new();
    for (idx, part) in split_top_level_call_args(inner).into_iter().enumerate() {
        let arg = part.trim();
        if let Some(after_at) = arg.strip_prefix('@') {
            if after_at.starts_with('@') {
                continue;
            }
            let name = match after_at.as_bytes().first().copied() {
                Some(q @ (b'`' | b'"' | b'\'')) => after_at
                    .strip_prefix(char::from(q))
                    .and_then(|s| s.strip_suffix(char::from(q)))
                    .map(str::to_string),
                _ if !after_at.is_empty() && after_at.bytes().all(|b| b.is_ascii_alphanumeric() || b == b'_') => {
                    Some(after_at.to_string())
                }
                _ => None,
            };
            if let Some(var_name) = name {
                slots.push((idx, var_name));
            }
        }
    }
    slots
}

fn split_top_level_call_args(inner: &str) -> Vec<&str> {
    if inner.trim().is_empty() {
        return Vec::new();
    }
    let bytes = inner.as_bytes();
    let mut out = Vec::new();
    let mut depth = 0usize;
    let mut start = 0usize;
    let mut i = 0usize;
    while i < bytes.len() {
        let b = *bytes.get(i).unwrap_or(&0);
        if matches!(b, b'\'' | b'"' | b'`') {
            let q = b;
            i += 1;
            while i < bytes.len() {
                if bytes.get(i) == Some(&b'\\') && q == b'\'' {
                    i += 2;
                    continue;
                }
                if bytes.get(i) == Some(&q) {
                    if bytes.get(i + 1) == Some(&q) {
                        i += 2;
                        continue;
                    }
                    i += 1;
                    break;
                }
                i += 1;
            }
            continue;
        }
        if b == b'(' {
            depth += 1;
        } else if b == b')' {
            depth = depth.saturating_sub(1);
        } else if depth == 0 && b == b',' {
            out.push(inner.get(start..i).unwrap_or(""));
            start = i + 1;
        }
        i += 1;
    }
    out.push(inner.get(start..).unwrap_or(""));
    out
}

// ============================================================================
// Value → MySQL text-protocol string
// ============================================================================

/// Convert a Nano `Value` to its MySQL text representation.
///
/// MySQL text protocol sends everything as length-encoded strings (except
/// NULL which uses the 0xFB sentinel).  This is analogous to the PG
/// handler's `send_data_row_direct`.
/// Best-effort signed-integer view of a value (binary row encoding).
fn value_as_i64(v: &Value) -> i64 {
    match v {
        Value::Boolean(b) => i64::from(*b),
        Value::Int2(i) => i64::from(*i),
        Value::Int4(i) => i64::from(*i),
        Value::Int8(i) => *i,
        Value::Float4(f) => *f as i64,
        Value::Float8(f) => *f as i64,
        Value::Numeric(s) | Value::String(s) => s.parse::<i64>().unwrap_or(0),
        Value::DictRef { dict_id } => i64::from(*dict_id),
        _ => 0,
    }
}

/// Best-effort float view of a value (binary row encoding).
fn value_as_f64(v: &Value) -> f64 {
    match v {
        Value::Boolean(b) => f64::from(*b),
        Value::Int2(i) => f64::from(*i),
        Value::Int4(i) => f64::from(*i),
        Value::Int8(i) => *i as f64,
        Value::Float4(f) => f64::from(*f),
        Value::Float8(f) => *f,
        Value::Numeric(s) | Value::String(s) => s.parse::<f64>().unwrap_or(0.0),
        _ => 0.0,
    }
}

/// Encode one non-NULL value for a binary-protocol result row, following the
/// column type advertised in the column definition packet (clients decode
/// strictly by that type, so the encoding here must match it byte-for-byte).
fn put_binary_value(p: &mut BytesMut, col_type: ColumnType, val: &Value) {
    match col_type {
        ColumnType::Tiny => p.put_i8(value_as_i64(val) as i8),
        ColumnType::Short | ColumnType::Year => p.put_i16_le(value_as_i64(val) as i16),
        ColumnType::Long | ColumnType::Int24 => p.put_i32_le(value_as_i64(val) as i32),
        ColumnType::LongLong => p.put_i64_le(value_as_i64(val)),
        ColumnType::Float => p.put_f32_le(value_as_f64(val) as f32),
        ColumnType::Double => p.put_f64_le(value_as_f64(val)),
        ColumnType::Date => {
            // length 4: year u16le, month u8, day u8
            if let Value::Date(d) = val {
                use chrono::Datelike;
                p.put_u8(4);
                p.put_u16_le(d.year() as u16);
                p.put_u8(d.month() as u8);
                p.put_u8(d.day() as u8);
            } else {
                p.put_u8(0); // zero-date for non-date values in a DATE column
            }
        }
        ColumnType::Timestamp | ColumnType::DateTime => {
            use chrono::{Datelike, Timelike};
            match val {
                Value::Timestamp(ts) => {
                    let ndt = ts.naive_utc();
                    let micros = (ndt.nanosecond() % 1_000_000_000) / 1000;
                    p.put_u8(if micros > 0 { 11 } else { 7 });
                    p.put_u16_le(ndt.year() as u16);
                    p.put_u8(ndt.month() as u8);
                    p.put_u8(ndt.day() as u8);
                    p.put_u8(ndt.hour() as u8);
                    p.put_u8(ndt.minute() as u8);
                    p.put_u8(ndt.second() as u8);
                    if micros > 0 {
                        p.put_u32_le(micros);
                    }
                }
                Value::Date(d) => {
                    p.put_u8(7);
                    p.put_u16_le(d.year() as u16);
                    p.put_u8(d.month() as u8);
                    p.put_u8(d.day() as u8);
                    p.put_u8(0);
                    p.put_u8(0);
                    p.put_u8(0);
                }
                _ => {
                    p.put_u8(0);
                }
            }
        }
        ColumnType::Time => {
            if let Value::Time(t) = val {
                use chrono::Timelike;
                let micros = (t.nanosecond() % 1_000_000_000) / 1000;
                p.put_u8(if micros > 0 { 12 } else { 8 });
                p.put_u8(0); // not negative
                p.put_u32_le(0); // days
                p.put_u8(t.hour() as u8);
                p.put_u8(t.minute() as u8);
                p.put_u8(t.second() as u8);
                if micros > 0 {
                    p.put_u32_le(micros);
                }
            } else {
                p.put_u8(0);
            }
        }
        // Everything else (VarString / String / Blob / NewDecimal / Json /
        // Bit / VarChar / Decimal / Null) travels as a length-encoded string
        // (or raw length-encoded bytes for Value::Bytes).
        _ => {
            if let Value::Bytes(b) = val {
                write_lenenc_bytes(p, b);
            } else {
                let s = value_to_mysql_string(val);
                write_lenenc_str(p, &s);
            }
        }
    }
}

pub(crate) fn value_to_mysql_string(v: &Value) -> String {
    match v {
        Value::Null => String::new(), // Should not be called for NULL (handled above)
        Value::Boolean(b) => if *b { "1" } else { "0" }.to_string(),
        Value::Int2(i) => i.to_string(),
        Value::Int4(i) => i.to_string(),
        Value::Int8(i) => i.to_string(),
        Value::Float4(f) => f.to_string(),
        Value::Float8(f) => f.to_string(),
        Value::Numeric(n) => n.clone(),
        Value::String(s) => s.clone(),
        Value::Bytes(b) => format!("0x{}", hex::encode(b)),
        Value::Uuid(u) => u.to_string(),
        Value::Timestamp(ts) => ts.format("%Y-%m-%d %H:%M:%S").to_string(),
        Value::Date(d) => d.format("%Y-%m-%d").to_string(),
        Value::Time(t) => t.format("%H:%M:%S").to_string(),
        Value::Interval(micros) => {
            let total_secs = micros / 1_000_000;
            let days = total_secs / 86400;
            let hours = (total_secs % 86400) / 3600;
            let mins = (total_secs % 3600) / 60;
            let secs = total_secs % 60;
            if days > 0 {
                format!("{} days {:02}:{:02}:{:02}", days, hours, mins, secs)
            } else {
                format!("{:02}:{:02}:{:02}", hours, mins, secs)
            }
        }
        Value::Json(j) => j.clone(),
        Value::Array(arr) => {
            let inner: Vec<String> = arr.iter().map(value_to_mysql_string).collect();
            format!("[{}]", inner.join(","))
        }
        Value::Vector(vec) => {
            let inner: Vec<String> = vec.iter().map(|f| f.to_string()).collect();
            format!("[{}]", inner.join(","))
        }
        Value::DictRef { dict_id } => dict_id.to_string(),
        Value::CasRef { hash } => hex::encode(hash),
        Value::ColumnarRef => "<columnar>".to_string(),
        Value::PgScalar(s) => s.0.to_pg_text(),
    }
}

// ============================================================================
// MySQL error code mapping
// ============================================================================

pub(super) fn map_error_code_with_sqlstate(err_msg: &str, sqlstate: Option<&str>) -> (u16, &'static str) {
    let mapped = map_error_code(err_msg);
    if mapped != (1105, "HY000") {
        return mapped;
    }
    match sqlstate {
        Some("55006") => (1205, "55006"),
        Some("42703") => (1054, "42S22"),
        Some("53200" | "54000") => (1041, "HY000"),
        Some("54001") => (1436, "HY000"),
        Some("22023") => (1210, "HY000"),
        Some("42601" | "42804") => (1064, "42000"),
        Some("42809") => (1505, "HY000"),
        Some("0A000") => (1235, "0A000"),
        Some("40001") => (1213, "40001"),
        Some("57014") => (1317, "70100"),
        Some("2BP01") => (3730, "HY000"),
        Some("55000") => (1105, "55000"),
        Some("42P17") => (1480, "HY000"),
        _ => mapped,
    }
}

/// Map an error message to the appropriate MySQL error code and SQL state.
pub(super) fn map_error_code(err_msg: &str) -> (u16, &'static str) {
    // A trigger's SIGNAL / RAISE (ER_SIGNAL_EXCEPTION with its SQLSTATE), and
    // the trigger forms and write routes that are refused.
    if let Some(state) = crate::sql::trigger_exec::sqlstate_for_message(err_msg) {
        return (if state == "0A000" { 1235 } else { 1644 }, state);
    }
    if err_msg.contains(crate::session::scoped::ADMIN_SHUTDOWN_MESSAGE) {
        return (1053, "57P01"); // ER_SERVER_SHUTDOWN / admin_shutdown
    }
    if err_msg.contains(crate::session::role_limits::CONFIGURATION_LIMIT_EXCEEDED_MARKER) {
        return (1203, "53400"); // ER_TOO_MANY_USER_CONNECTIONS / configuration_limit_exceeded
    }
    if err_msg.contains("audit log is not writable") {
        return (1105, "58030");
    }
    if err_msg.contains(crate::error::APPLIED_PUBLICATION_FAILURE_MARKER) {
        return (1105, "HY000"); // applied rows: system error, before nested causes
    }
    let lower = err_msg.to_lowercase();
    // GH#29 (c7, n4): the refusals that are 0A000 feature_not_supported on
    // the PostgreSQL wire are ER_NOT_SUPPORTED_YET here — MySQL spells that
    // SQLSTATE 0A000 too. Anchored on the emitter's own const (marker-const
    // discipline) and checked FIRST, so no wording arm below can claim it.
    // Without this the identical statement reported 1105 / HY000 "unknown
    // error" on the MySQL listener.
    if err_msg.contains(crate::sql::scope::CORRELATED_JOIN_SUBQUERY_UNSUPPORTED) {
        return (1235, "0A000"); // ER_NOT_SUPPORTED_YET
    }
    // Batch C (sprinter e143ae12ea2d): same rule for a statement KIND the
    // planner has no arm for. Both wires read the one marker const so they
    // cannot disagree about which refusals are "not implemented" (0A000)
    // rather than "the server is broken" (1105 / HY000, which is what this
    // reported before).
    if err_msg.contains(crate::error::UNSUPPORTED_STATEMENT_KIND_MARKER) {
        return (1235, "0A000"); // ER_NOT_SUPPORTED_YET
    }
    // The refusals and violations of partitioning carry their own markers.
    if let Some(code) = crate::sql::partition::mysql_error_for_message(err_msg) {
        return code;
    }
    // sprinter 6bc4a4040eb7 (B4): a table name a row's key cannot hold, and an anchor
    // whose rows cannot be read.
    if err_msg.contains(crate::error::TABLE_NAME_HOLDS_COLON_MARKER) {
        return (1103, "42000"); // ER_WRONG_TABLE_NAME
    }
    if err_msg.contains(crate::error::BRANCH_ANCHOR_UNREADABLE_MARKER) {
        return (1235, "0A000"); // ER_NOT_SUPPORTED_YET
    }
    // sprinter 6bc4a4040eb7 (B2/B3): a statement refused on a branch (a
    // main-only write path, or a schema statement the branch catalog does not
    // scope) is 0A000 on the PostgreSQL wire; the same here.
    if err_msg.contains(crate::error::BRANCH_WRITE_UNSUPPORTED_MARKER)
        || err_msg.contains(crate::error::BRANCH_STATEMENT_UNSUPPORTED_MARKER)
        // Spec R5.2: a row its column definitions cannot describe, and a schema
        // statement the transaction's own staged rows cannot follow.
        || err_msg.contains(crate::error::ROW_DESCRIPTION_MISMATCH_MARKER)
        || err_msg.contains(crate::error::DDL_OVER_STAGED_ROWS_MARKER)
        || err_msg.contains(crate::error::ROWS_OF_RENAMED_TABLE_MARKER)
    {
        return (1235, "0A000"); // ER_NOT_SUPPORTED_YET
    }
    // Spec R5.1: a table's writer lock not obtained in time, 55P03 on the PostgreSQL
    // wire: MySQL's own for it is ER_LOCK_WAIT_TIMEOUT. Checked early: the message names
    // the table and the statement holding it, which are free text.
    if err_msg.contains(crate::error::TABLE_LOCK_TIMEOUT_MARKER)
        || err_msg.contains(crate::error::ROW_LOCK_TIMEOUT_MARKER)
    {
        return (1205, "HY000"); // ER_LOCK_WAIT_TIMEOUT
    }
    // sprinter d03de7fc3b22: a spent tenant resource quota. MySQL's own code for
    // "this account has exceeded a resource limit" is ER_USER_LIMIT_REACHED;
    // both wires read the ONE marker const the emitters own, so they cannot
    // disagree about which refusals are "out of budget" rather than "the server
    // is broken" (1105 / HY000, which is what this reported before). Checked
    // early, like the two markers above, because the message names the tenant
    // and a tenant id is free text.
    if lower.contains(crate::TENANT_QUOTA_EXCEEDED_MARKER) {
        return (1226, "42000"); // ER_USER_LIMIT_REACHED
    }
    // sprinter f32ba64c00a7: a NULL in a PRIMARY KEY column whose declared type
    // the row-id allocator cannot produce. MySQL's own code for a NULL in a NOT
    // NULL column is ER_BAD_NULL_ERROR. Anchored on the same const the
    // PostgreSQL wire keys 23502 on, and checked BEFORE the wording arms: the
    // message says "constraint", which the `foreign key || constraint` arm
    // below would otherwise claim as 1452 ER_NO_REFERENCED_ROW_2 — telling the
    // client a FOREIGN KEY failed when no foreign key is involved.
    if err_msg.contains(crate::error::NOT_NULL_VIOLATION_MARKER) {
        return (1048, "23000"); // ER_BAD_NULL_ERROR
    }
    // sprinter 37a5968e7698: a savepoint name not established in the CURRENT
    // transaction. MySQL's own error for it is ER_SP_DOES_NOT_EXIST
    // (`SAVEPOINT x does not exist`); the PostgreSQL wire reports 3B001 for the
    // same refusal. Anchored on the ONE emitter's marker consts
    // (`EmbeddedDatabase::savepoint_not_found`), and checked BEFORE the wording
    // arms below — the message ends in "does not exist", which the generic
    // not-found arm would otherwise report as ER_NO_SUCH_TABLE, telling a client
    // its TABLE is missing when the savepoint is.
    if crate::EmbeddedDatabase::is_savepoint_not_found(err_msg) {
        return (1305, "42000"); // ER_SP_DOES_NOT_EXIST
    }
    // HDB-008: the engine's aborted-transaction refusals — the 25P02 statement
    // refusal and the embedded COMMIT refusal — share this prefix (the two
    // consts in `src/error.rs`). MySQL has no dedicated error number for
    // PostgreSQL's aborted-transaction-block state, so the generic number is
    // kept and only the SQLSTATE is corrected: 25000 invalid_transaction_state
    // instead of HY000 "unknown error", which is what the message text fell
    // through to before. `contains`, not `starts_with`: this function is handed
    // the Display form (`Transaction error: …`), as its own unit tests show.
    // Checked before the wording arms below so none of them can claim it.
    // A statement ended by `KILL QUERY` (or a cancel request of the other
    // wire), and one that ran past the session's statement timeout
    // (`max_execution_time`): MySQL's own errors for both.
    if lower.contains("canceling statement due to user request") {
        return (1317, "70100"); // ER_QUERY_INTERRUPTED
    }
    if lower.contains("canceling statement due to statement timeout") {
        return (3024, "HY000"); // ER_QUERY_TIMEOUT
    }
    // A table, role, or function that another object depends on cannot be
    // dropped (PostgreSQL 2BP01): MySQL's error is ER_FK_CANNOT_DROP_PARENT,
    // not the row-level 1452 (`constraint` arm) or 1105/HY000.
    if lower.contains("cannot be dropped because some objects depend") {
        return (3730, "HY000"); // ER_FK_CANNOT_DROP_PARENT
    }
    if lower.contains("current transaction is aborted") {
        return (1105, "25000"); // ER_UNKNOWN_ERROR number, invalid-transaction-state SQLSTATE
    }
    if err_msg.contains(crate::error::CANNOT_RUN_IN_TRANSACTION_BLOCK_MARKER) {
        return (1568, "25001");
    }
    if err_msg.contains(crate::error::READ_ONLY_SQL_TRANSACTION_MARKER) {
        return (1792, "25006");
    }
    if lower.contains("another placement command is already running")
        || lower.contains("rebalance partitions is already running")
    {
        return (1205, "55006");
    }
    if lower.contains(crate::graph::community::REBALANCE_MEMORY_LIMIT_MARKER) {
        return (1041, "HY000"); // ER_OUT_OF_RESOURCES
    }
    if lower.contains("partitions must be between 2 and 1024")
        || lower.contains("unknown partition tier")
        || lower.contains("unknown precision")
    {
        return (1210, "HY000"); // ER_WRONG_ARGUMENTS
    }
    if lower.contains("edge weight column") || lower.contains("must match entity column") {
        return (1064, "42000");
    }
    if lower.starts_with("sql parse error:") {
        return (1064, "42000"); // ER_PARSE_ERROR
    }
    if lower.contains("could not serialize access")
        || lower.contains("serialization failure")
        || lower.contains("deadlock")
    {
        // ER_LOCK_DEADLOCK — clients retry the transaction. Covers both the
        // R0.2 first-committer-wins conflict, read/write serializable conflicts,
        // and the LockManager victim path ("Deadlock detected for
        // transaction N", storage/lock_manager.rs). MySQL reports SQLSTATE
        // 40001 for deadlocks (no 40P01 in MySQL).
        (1213, "40001")
    } else if lower.contains("no primary key for referenced table")
        || lower.contains("for foreign key disagree")
        || lower.contains("no unique constraint matching given keys")
    {
        // GH#27: DDL-time foreign-key defaulting / arity / uniqueness rejection
        // (`EmbeddedDatabase::validate_fk_reference`). MySQL reports
        // ER_CANNOT_ADD_FOREIGN for a foreign key it cannot create; without
        // this arm the arity text hit the `foreign key` arm below and reported
        // the DML code 1452 for a DDL error, and the uniqueness text hit 1062.
        (1215, "HY000") // ER_CANNOT_ADD_FOREIGN
    } else if lower.contains("duplicate") || lower.contains("unique") || lower.contains("already exists") {
        (1062, "23000") // ER_DUP_ENTRY
    } else if lower.contains("unknown column")
        || (lower.contains("column")
            && !lower.contains("table ")
            && (lower.contains("not found")
                || lower.contains("does not exist")
                || lower.contains("doesn't exist")))
        || lower.contains("cannot determine edge columns")
    {
        (1054, "42S22") // ER_BAD_FIELD_ERROR
    } else if lower.contains("constraint \"") && lower.contains("does not exist") {
        (1091, "42000") // ER_CANT_DROP_FIELD_OR_KEY
    } else if lower.contains("does not exist") || lower.contains("not found") || lower.contains("doesn't exist") {
        (1146, "42S02") // ER_NO_SUCH_TABLE
    } else if lower.contains("syntax") || lower.contains("parse") {
        (1064, "42000") // ER_PARSE_ERROR
    } else if lower.contains("access denied") {
        (1045, "28000") // ER_ACCESS_DENIED
    } else if lower.contains("foreign key") || lower.contains("constraint") {
        (1452, "23000") // ER_NO_REFERENCED_ROW_2
    } else if lower.contains("null") && lower.contains("not null") {
        (1048, "23000") // ER_BAD_NULL_ERROR
    } else {
        (1105, "HY000") // ER_UNKNOWN_ERROR
    }
}

// ============================================================================
// SQL LIKE pattern matching
// ============================================================================

/// Match a value against a SQL LIKE pattern: the shared matcher (v01.7),
/// with MySQL's default backslash escape, so `SHOW TABLES LIKE 'wp\_%'`
/// matches `wp_posts` and not `wpxposts`. Case-sensitive, as before.
fn sql_like_match(value: &str, pattern: &str) -> bool {
    crate::sql::like_match::like_match(value, pattern, Some('\\'), false).unwrap_or(false)
}

/// Extract the LIKE pattern from a SQL statement (e.g. `SHOW TABLES LIKE 'wp_%'`).
fn extract_like_pattern(sql: &str) -> Option<String> {
    let upper = sql.to_uppercase();
    let pos = upper.find("LIKE ")?;
    let rest = sql.get(pos + 5..)?.trim();
    // Pattern is typically quoted with single quotes
    if rest.starts_with('\'') {
        let end = rest.get(1..)?.find('\'')?;
        rest.get(1..end + 1).map(String::from)
    } else {
        // Unquoted — take until whitespace or semicolon
        let end = rest.find(|c: char| c.is_whitespace() || c == ';').unwrap_or(rest.len());
        rest.get(..end).map(String::from)
    }
}

// ============================================================================
// DataType → MySQL type string
// ============================================================================

/// Is this column numbered when an INSERT leaves it out: the one integer key column
/// of the table, or one with a sequence of its own?
fn is_auto_increment(schema: &crate::Schema, column: &crate::Column) -> bool {
    crate::serial_columns::row_counter_column(schema).is_some_and(|key| key.name == column.name)
        || crate::serial_columns::sequence_in_default(column.default_expr.as_deref()).is_some()
}

/// Convert a Nano `DataType` to MySQL-compatible type string for DDL output.
fn datatype_to_mysql(dt: &crate::DataType) -> String {
    match dt {
        crate::DataType::Boolean => "tinyint(1)".to_string(),
        crate::DataType::Int2 => "smallint".to_string(),
        crate::DataType::Int4 => "int".to_string(),
        crate::DataType::Int8 => "bigint".to_string(),
        crate::DataType::Float4 => "float".to_string(),
        crate::DataType::Float8 => "double".to_string(),
        crate::DataType::Numeric => "decimal(65,30)".to_string(),
        crate::DataType::Varchar(Some(n)) => format!("varchar({})", n),
        crate::DataType::Varchar(None) => "varchar(255)".to_string(),
        crate::DataType::Text => "longtext".to_string(),
        crate::DataType::Char(n) => format!("char({})", n),
        crate::DataType::Bytea => "longblob".to_string(),
        crate::DataType::Date => "date".to_string(),
        crate::DataType::Time => "time".to_string(),
        crate::DataType::Timestamp | crate::DataType::Timestamptz => "datetime".to_string(),
        crate::DataType::Interval => "varchar(64)".to_string(),
        crate::DataType::Uuid => "char(36)".to_string(),
        crate::DataType::Json | crate::DataType::Jsonb => "json".to_string(),
        crate::DataType::Array(_) => "json".to_string(),
        // HDB-002: MySQL has no tsvector/tsquery. `text` is the honest DDL
        // spelling — `json` would tell a MySQL client the column holds valid
        // JSON, which is true of the storage but not of the input the type
        // accepts.
        crate::DataType::TsVector | crate::DataType::TsQuery => "text".to_string(),
        _ => "varchar(255)".to_string(),
    }
}

// ============================================================================
// Authentication helpers (kept for future use / client-side testing)
// ============================================================================

/// Compute `caching_sha2_password` auth response.
///
/// `SHA256(password) XOR SHA256(SHA256(SHA256(password)) + nonce)`
pub fn compute_caching_sha2_auth(password: &str, nonce: &[u8]) -> Vec<u8> {
    let stage1 = Sha256::digest(password.as_bytes());
    let stage2 = Sha256::digest(stage1);
    let mut h = Sha256::new();
    h.update(stage2);
    h.update(nonce);
    let stage3 = h.finalize();
    stage1.iter().zip(stage3.iter()).map(|(a, b)| a ^ b).collect()
}

/// Compute `mysql_native_password` auth response (SHA256 approximation).
///
/// Note: the real `mysql_native_password` uses SHA1.  We use SHA256 here
/// because Nano does not depend on the `sha1` crate.  This is sufficient for
/// trust-mode authentication; a full credential-checking implementation
/// should add `sha1` to `Cargo.toml`.
pub fn compute_native_auth(password: &str, nonce: &[u8]) -> Vec<u8> {
    // SHA256-based stand-in (same XOR structure, different hash)
    let stage1 = Sha256::digest(password.as_bytes());
    let stage2 = Sha256::digest(stage1);
    let mut h = Sha256::new();
    h.update(stage2);
    h.update(nonce);
    let stage3 = h.finalize();
    stage1.iter().zip(stage3.iter()).map(|(a, b)| a ^ b).collect()
}

// ============================================================================
// Public convenience API
// ============================================================================

/// Accept and fully handle one MySQL client connection.
///
/// This is the top-level entry point — spawn one task per accepted socket.
///
/// ```rust,no_run
/// use heliosdb_nano::protocol::mysql::handler;
/// use heliosdb_nano::EmbeddedDatabase;
/// use std::sync::Arc;
/// use tokio::net::TcpListener;
///
/// # async fn run() -> Result<(), Box<dyn std::error::Error>> {
/// let db = Arc::new(EmbeddedDatabase::new_in_memory()?);
/// let listener = TcpListener::bind("127.0.0.1:3306").await?;
/// let mut conn_id = 0u32;
/// loop {
///     let (stream, _) = listener.accept().await?;
///     let db = db.clone();
///     conn_id += 1;
///     let id = conn_id;
///     tokio::spawn(async move {
///         if let Err(e) = handler::handle_mysql_connection(db, stream, id).await {
///             eprintln!("MySQL error: {}", e);
///         }
///     });
/// }
/// # }
/// ```
pub async fn handle_mysql_connection(
    database: Arc<EmbeddedDatabase>,
    stream: TcpStream,
    connection_id: u32,
) -> Result<()> {
    MySqlHandler::handle_connection(database, stream, connection_id).await
}

/// GH#28: [`handle_mysql_connection`] under the listener's connection-lifetime
/// policy (`authentication_timeout`, idle timeouts).
pub async fn handle_mysql_connection_with_timeouts(
    database: Arc<EmbeddedDatabase>,
    stream: TcpStream,
    connection_id: u32,
    timeouts: ConnectionTimeouts,
) -> Result<()> {
    MySqlHandler::handle_connection_with_timeouts(database, stream, connection_id, timeouts).await
}

/// Accept and fully handle one MySQL client connection over a Unix domain
/// socket — used for local / embedded deployments such as WordPress + PHP
/// mysqli talking to `/var/run/mysqld/mysqld.sock`.
#[cfg(unix)]
pub async fn handle_mysql_connection_unix(
    database: Arc<EmbeddedDatabase>,
    stream: UnixStream,
    connection_id: u32,
) -> Result<()> {
    MySqlHandler::handle_connection(database, stream, connection_id).await
}

/// GH#28: [`handle_mysql_connection_unix`] under the listener's
/// connection-lifetime policy.
#[cfg(unix)]
pub async fn handle_mysql_connection_unix_with_timeouts(
    database: Arc<EmbeddedDatabase>,
    stream: UnixStream,
    connection_id: u32,
    timeouts: ConnectionTimeouts,
) -> Result<()> {
    MySqlHandler::handle_connection_with_timeouts(database, stream, connection_id, timeouts).await
}

/// [`handle_mysql_connection_unix_with_timeouts`] for a listener that asks for
/// a password (`auth`; `None` is `trust`). The Unix socket is a local
/// transport: the password may travel on it as it is, as over TLS.
#[cfg(unix)]
pub async fn handle_mysql_connection_unix_with_auth(
    database: Arc<EmbeddedDatabase>,
    stream: UnixStream,
    connection_id: u32,
    timeouts: ConnectionTimeouts,
    auth: Option<Arc<super::auth::MysqlAuth>>,
) -> Result<()> {
    MySqlHandler::handle_connection_with_auth(database, stream, connection_id, timeouts, auth, true).await
}

// ============================================================================
// Tests
// ============================================================================

#[cfg(test)]
mod tests {
    use super::*;

    /// Spec R5.2: a row of another width than its column definitions is refused
    /// before the first byte of the result set, with the row-description marker
    /// the error map reads, and counted.
    #[test]
    fn a_row_its_columns_cannot_describe_is_refused() {
        let fits = Tuple::new(vec![Value::Int4(1), Value::Null]);
        let narrow = Tuple::new(vec![Value::Int4(1)]);
        type Handler = MySqlHandler<tokio::io::DuplexStream>;
        assert!(Handler::refuse_mismatched_rows(2, std::slice::from_ref(&fits)).is_none());
        let before = crate::storage::data_row_arity_refusals();
        let refused = Handler::refuse_mismatched_rows(2, &[fits, narrow]).expect("refused");
        assert!(crate::storage::data_row_arity_refusals() > before);
        let message = refused.to_string();
        assert!(
            message.contains(crate::error::ROW_DESCRIPTION_MISMATCH_MARKER),
            "{message}"
        );
        assert_eq!(map_error_code(&message), (1235, "0A000"));
    }

    #[test]
    fn test_capability_flags_default() {
        let caps = CapabilityFlags::server_default(false);
        assert!(caps.has(CapabilityFlags::CLIENT_PROTOCOL_41));
        assert!(caps.has(CapabilityFlags::CLIENT_SECURE_CONNECTION));
        assert!(!caps.has(CapabilityFlags::CLIENT_SSL));
    }

    #[test]
    fn test_capability_flags_set() {
        let mut caps = CapabilityFlags::server_default(true);
        caps.set(CapabilityFlags::CLIENT_SSL);
        assert!(caps.has(CapabilityFlags::CLIENT_SSL));
    }

    #[test]
    fn test_capability_flags_server_default_has_tls() {
        // `has_tls = true` ORs in CLIENT_SSL; `false` never advertises it —
        // a listener without TLS configured must not offer the bit.
        assert!(CapabilityFlags::server_default(true).has(CapabilityFlags::CLIENT_SSL));
        assert!(!CapabilityFlags::server_default(false).has(CapabilityFlags::CLIENT_SSL));
    }

    /// HDB security fix: `have_ssl` / `have_openssl` must report `YES` only
    /// when TLS is actually configured on this server instance, `NO`
    /// otherwise — never an unconditional `YES`.
    #[tokio::test]
    async fn test_have_ssl_value_reflects_tls_configuration() {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("in-memory db"));
        let (client, server) = tokio::io::duplex(4096);
        drop(client);

        let handler_no_tls = MySqlHandler::new(Arc::clone(&db), server, 1);
        assert_eq!(handler_no_tls.have_ssl_value(), "NO");

        let (_client2, server2) = tokio::io::duplex(4096);
        let handler_tls = MySqlHandler::new_pre_negotiated(
            db,
            server2,
            2,
            0,
            [0u8; 20],
            CapabilityFlags::server_default(true),
            UTF8MB4_GENERAL_CI,
            StatusFlags::default_flags(),
            "mysql_native_password".to_string(),
            true,
            Some("X25519MLKEM768".to_string()),
        );
        assert_eq!(handler_tls.have_ssl_value(), "YES");
        assert_eq!(handler_tls.ssl_kx_group_value(), "X25519MLKEM768");
    }

    #[test]
    fn test_lenenc_int_roundtrip_small() {
        let mut buf = BytesMut::new();
        write_lenenc_int(&mut buf, 42);
        let mut read = buf.freeze();
        assert_eq!(read_lenenc_int(&mut read).expect("read"), 42);
    }

    #[test]
    fn test_lenenc_int_roundtrip_medium() {
        let mut buf = BytesMut::new();
        write_lenenc_int(&mut buf, 1000);
        let mut read = buf.freeze();
        assert_eq!(read_lenenc_int(&mut read).expect("read"), 1000);
    }

    #[test]
    fn test_lenenc_int_roundtrip_large() {
        let mut buf = BytesMut::new();
        write_lenenc_int(&mut buf, 100_000);
        let mut read = buf.freeze();
        assert_eq!(read_lenenc_int(&mut read).expect("read"), 100_000);
    }

    #[test]
    fn test_lenenc_int_roundtrip_u64() {
        let mut buf = BytesMut::new();
        write_lenenc_int(&mut buf, u64::MAX);
        let mut read = buf.freeze();
        assert_eq!(read_lenenc_int(&mut read).expect("read"), u64::MAX);
    }

    #[test]
    fn test_lenenc_string_roundtrip() {
        let mut buf = BytesMut::new();
        write_lenenc_str(&mut buf, "hello");
        let mut read = buf.freeze();
        assert_eq!(read_lenenc_str(&mut read).expect("read"), "hello");
    }

    #[test]
    fn test_value_to_mysql_string() {
        assert_eq!(value_to_mysql_string(&Value::Boolean(true)), "1");
        assert_eq!(value_to_mysql_string(&Value::Boolean(false)), "0");
        assert_eq!(value_to_mysql_string(&Value::Int4(42)), "42");
        assert_eq!(value_to_mysql_string(&Value::String("abc".into())), "abc");
    }

    #[test]
    fn test_status_flags_clear() {
        let mut sf = StatusFlags::default_flags();
        sf.set(StatusFlags::SERVER_STATUS_IN_TRANS);
        assert!(sf.has(StatusFlags::SERVER_STATUS_IN_TRANS));
        sf.clear(StatusFlags::SERVER_STATUS_IN_TRANS);
        assert!(!sf.has(StatusFlags::SERVER_STATUS_IN_TRANS));
    }

    #[test]
    fn test_command_from_u8() {
        assert_eq!(Command::from_u8(0x03), Some(Command::ComQuery));
        assert_eq!(Command::from_u8(0x01), Some(Command::ComQuit));
        assert_eq!(Command::from_u8(0xFF), None);
    }

    #[test]
    fn test_starts_with_icase() {
        assert!(starts_with_icase("SELECT * FROM t", "SELECT"));
        assert!(starts_with_icase("select * FROM t", "SELECT"));
        assert!(!starts_with_icase("INS", "INSERT"));
    }

    #[test]
    fn applied_publication_errors_do_not_inherit_nested_retry_or_constraint_codes() {
        use crate::Error;
        for cause in [
            Error::write_group_too_large(1024, 64),
            Error::transaction("serialization failure: persistent row image changed during graph publication"),
            Error::constraint_violation("duplicate key after derived publication"),
        ] {
            let applied = Error::applied_publication_failure(cause);
            assert_eq!(map_error_code(&applied.to_string()), (1105, "HY000"));
        }
    }

    #[test]
    fn test_map_error_code_duplicate() {
        let (code, state) = map_error_code("duplicate key value violates unique constraint");
        assert_eq!(code, 1062);
        assert_eq!(state, "23000");
    }

    /// GH#29 (c7, n4): the refusal the PostgreSQL classifier maps to 0A000
    /// must not degrade to 1105 / HY000 "unknown error" on the MySQL wire.
    #[test]
    fn test_map_error_code_correlated_join_subquery_is_not_supported_yet() {
        let (code, state) = map_error_code(
            "Query execution error: correlated subquery in JOIN ... ON is not supported; \
             rewrite it as a join or a subquery in WHERE",
        );
        assert_eq!(code, 1235, "ER_NOT_SUPPORTED_YET");
        assert_eq!(state, "0A000");
    }

    #[test]
    fn test_map_error_code_serialization_failure() {
        // R0.2 first-committer-wins conflict text (storage/transaction.rs).
        let (code, state) = map_error_code(
            "Transaction error: serialization failure: write-write conflict on key 'k' \
             (committed at ts 9, transaction snapshot ts 7); retry the transaction",
        );
        assert_eq!(code, 1213);
        assert_eq!(state, "40001");
    }

    #[test]
    fn test_map_error_code_deadlock() {
        // LockManager victim wording (storage/lock_manager.rs:226).
        let (code, state) = map_error_code("Transaction error: Deadlock: Deadlock detected for transaction 7");
        assert_eq!(code, 1213);
        assert_eq!(state, "40001");
    }

    /// GH#27: DDL-time foreign-key defaulting / arity rejections are
    /// ER_CANNOT_ADD_FOREIGN (1215), not the DML code 1452 or 1105 unknown.
    #[test]
    fn test_map_error_code_cannot_add_foreign_key() {
        for msg in [
            "there is no primary key for referenced table \"parent\"",
            "number of referencing and referenced columns for foreign key disagree",
            "there is no unique constraint matching given keys for referenced table \"parent\"",
        ] {
            let (code, state) = map_error_code(msg);
            assert_eq!(code, 1215, "{msg}");
            assert_eq!(state, "HY000", "{msg}");
        }
    }

    #[test]
    fn test_map_error_code_cant_drop_missing_constraint() {
        let (code, state) = map_error_code("constraint \"fk_x\" of relation \"c\" does not exist");
        assert_eq!(code, 1091);
        assert_eq!(state, "42000");
    }

    #[test]
    fn test_map_error_code_not_found() {
        let (code, state) = map_error_code("Table 'users' does not exist");
        assert_eq!(code, 1146);
        assert_eq!(state, "42S02");
    }

    #[test]
    fn test_map_error_code_bad_field() {
        let (code, state) = map_error_code("unknown column 'foo'");
        assert_eq!(code, 1054);
        assert_eq!(state, "42S22");
    }

    #[test]
    fn test_map_error_code_syntax() {
        let (code, state) = map_error_code("syntax error at or near 'WHERE'");
        assert_eq!(code, 1064);
        assert_eq!(state, "42000");
    }

    #[test]
    fn test_map_error_code_unknown() {
        let (code, state) = map_error_code("something went wrong");
        assert_eq!(code, 1105);
        assert_eq!(state, "HY000");
    }

    #[test]
    fn test_sql_like_match_percent_wildcard() {
        assert!(sql_like_match("wp_users", "wp_%"));
        assert!(sql_like_match("wp_posts", "wp_%"));
        assert!(!sql_like_match("users", "wp_%"));
    }

    #[test]
    fn test_sql_like_match_underscore_wildcard() {
        assert!(sql_like_match("ab", "a_"));
        assert!(!sql_like_match("abc", "a_"));
    }

    /// v01.7: the backslash escape is honoured (shared matcher).
    #[test]
    fn test_sql_like_match_backslash_escape() {
        assert!(sql_like_match("wp_posts", "wp\\_%"));
        assert!(!sql_like_match("wpxposts", "wp\\_%"));
        assert!(sql_like_match("a\nb", "a%b"));
    }

    #[test]
    fn test_sql_like_match_exact() {
        assert!(sql_like_match("users", "users"));
        assert!(!sql_like_match("users", "posts"));
    }

    #[test]
    fn test_sql_like_match_both_wildcards() {
        assert!(sql_like_match("wp_options", "%options"));
        assert!(sql_like_match("my_options", "%options"));
        assert!(!sql_like_match("my_posts", "%options"));
    }

    #[test]
    fn test_extract_like_pattern_quoted() {
        let pat = extract_like_pattern("SHOW TABLES LIKE 'wp_%'");
        assert_eq!(pat, Some("wp_%".to_string()));
    }

    #[test]
    fn test_extract_like_pattern_none() {
        let pat = extract_like_pattern("SHOW TABLES");
        assert_eq!(pat, None);
    }

    #[test]
    fn test_extract_like_pattern_unquoted() {
        let pat = extract_like_pattern("SHOW TABLES LIKE wp_%");
        assert_eq!(pat, Some("wp_%".to_string()));
    }

    #[test]
    fn test_datatype_to_mysql_coverage() {
        assert_eq!(datatype_to_mysql(&crate::DataType::Boolean), "tinyint(1)");
        assert_eq!(datatype_to_mysql(&crate::DataType::Int4), "int");
        assert_eq!(datatype_to_mysql(&crate::DataType::Int8), "bigint");
        assert_eq!(datatype_to_mysql(&crate::DataType::Text), "longtext");
        assert_eq!(datatype_to_mysql(&crate::DataType::Varchar(Some(100))), "varchar(100)");
        assert_eq!(datatype_to_mysql(&crate::DataType::Varchar(None)), "varchar(255)");
        assert_eq!(datatype_to_mysql(&crate::DataType::Json), "json");
        assert_eq!(datatype_to_mysql(&crate::DataType::Uuid), "char(36)");
        assert_eq!(datatype_to_mysql(&crate::DataType::Bytea), "longblob");
        assert_eq!(datatype_to_mysql(&crate::DataType::Timestamp), "datetime");
    }

    // ---- GH#28 (candidate 2): first byte disarms the MySQL idle deadline ----

    /// A packet whose first byte arrives inside the budget but whose remainder
    /// trickles in well AFTER the budget must be read whole — the idle
    /// deadline bounds only the wait for the first byte.
    #[tokio::test]
    #[allow(clippy::unwrap_used, clippy::expect_used)]
    async fn gh28_c2_mysql_partially_received_packet_survives_the_idle_deadline() {
        let (mut server, mut client) = tokio::io::duplex(1024);
        let budget = std::time::Duration::from_millis(100);
        let writer = tokio::spawn(async move {
            // Header byte 0 (length low byte) arrives immediately …
            client.write_all(&[5u8]).await.unwrap();
            // … the rest of the header and the payload only after 3x budget.
            tokio::time::sleep(budget * 3).await;
            client.write_all(&[0u8, 0u8, 7u8]).await.unwrap();
            tokio::time::sleep(budget * 2).await;
            client.write_all(b"hello").await.unwrap();
            client
        });
        let got = read_packet_deadlined(&mut server, Some(budget))
            .await
            .expect("no I/O error")
            .expect("the packet must not be killed once its first byte has arrived");
        assert_eq!(got.0, 7, "sequence id");
        assert_eq!(got.1.as_ref(), b"hello");
        let _client = writer.await.unwrap();
    }

    /// A peer that sends NOTHING is closed at the budget (`Ok(None)`), and a
    /// disabled deadline (`None`) never expires.
    #[tokio::test]
    #[allow(clippy::unwrap_used, clippy::expect_used)]
    async fn gh28_c2_mysql_silent_peer_expires_at_the_budget_only_when_armed() {
        let (mut server, client) = tokio::io::duplex(1024);
        let budget = std::time::Duration::from_millis(100);
        let started = tokio::time::Instant::now();
        let got = read_packet_deadlined(&mut server, Some(budget))
            .await
            .expect("no I/O error");
        assert!(got.is_none(), "a silent peer must expire");
        assert!(started.elapsed() >= budget, "expired early: {:?}", started.elapsed());

        // Unarmed: still waiting well past the budget (the read is pending).
        let unarmed = tokio::time::timeout(budget * 3, read_packet_deadlined(&mut server, None)).await;
        assert!(unarmed.is_err(), "an unarmed wait must not expire on its own");
        drop(client);
    }

    #[test]
    fn mysql_server_version_tracks_package_version() {
        assert!(SERVER_VERSION.starts_with("8.0.35-HeliosDB-Nano-"));
        assert!(SERVER_VERSION.ends_with(env!("CARGO_PKG_VERSION")));
        assert!(!SERVER_VERSION.contains("4.42.2"));
    }

    #[tokio::test]
    #[allow(clippy::unwrap_used, clippy::expect_used)]
    async fn http2_multi_packet_reassembly_and_split_round_trip() {
        // Test payload >= 0xFFFFFF (exact boundary and continuation)
        let big = vec![0xABu8; MAX_PACKET_PAYLOAD + 17];
        let (mut a, mut b) = tokio::io::duplex(64 * 1024);
        let big_clone = big.clone();
        let writer = tokio::spawn(async move {
            let next_seq = write_packet_seq(&mut a, 3, &big_clone).await.unwrap();
            assert_eq!(next_seq, 5);
        });
        let (last_seq, got) = read_logical_packet_deadlined(&mut b, None, Some(3), MAX_ALLOWED_PACKET)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(last_seq, 4);
        assert_eq!(got.len(), big.len());
        assert_eq!(got.as_ref(), big.as_slice());
        writer.await.unwrap();
    }

    #[tokio::test]
    #[allow(clippy::unwrap_used, clippy::expect_used)]
    async fn http2_exact_16mb_zero_length_terminator_and_overflow_rejection() {
        let exact = vec![0x42u8; MAX_PACKET_PAYLOAD];
        let (mut a, mut b) = tokio::io::duplex(64 * 1024);
        let exact_clone = exact.clone();
        let writer = tokio::spawn(async move {
            let next_seq = write_packet_seq(&mut a, 0, &exact_clone).await.unwrap();
            assert_eq!(next_seq, 2);
        });
        let (last_seq, got) = read_logical_packet_deadlined(&mut b, None, Some(0), MAX_ALLOWED_PACKET)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(last_seq, 1);
        assert_eq!(got.len(), MAX_PACKET_PAYLOAD);
        writer.await.unwrap();

        // Overflow returns PacketTooLarge with last sequence id
        let (mut a2, mut b2) = tokio::io::duplex(1024);
        tokio::spawn(async move {
            // Send 1 packet claiming 20 bytes while max_packet_size = 10
            a2.write_all(&[20, 0, 0, 0]).await.unwrap();
            a2.write_all(&[0u8; 20]).await.unwrap();
        });
        let err = read_logical_packet_deadlined(&mut b2, None, Some(0), 10)
            .await
            .unwrap_err();
        assert!(matches!(err, MySqlError::PacketTooLarge(0)));
    }

    #[test]
    fn http9_widen_and_infer_column_types_with_schema_fallback() {
        let schema = crate::Schema {
            columns: vec![
                crate::Column::new("id", crate::DataType::Int8),
                crate::Column::new("amt", crate::DataType::Numeric),
                crate::Column::new("payload", crate::DataType::Bytea),
                crate::Column::new("dt", crate::DataType::Timestamp),
            ],
        };
        // Empty rows fall back to schema DataTypes
        assert_eq!(
            infer_column_types(Some(&schema), &[], 4),
            vec![
                ColumnType::LongLong,
                ColumnType::NewDecimal,
                ColumnType::Blob,
                ColumnType::Timestamp
            ]
        );
        // Mixed Int2 + Int8 widens to LongLong; Date + Timestamp widens to Timestamp
        let rows = vec![
            Tuple::new(vec![
                Value::Null,
                Value::Int4(1),
                Value::Null,
                Value::Date(chrono::NaiveDate::from_ymd_opt(2025, 1, 2).unwrap()),
            ]),
            Tuple::new(vec![
                Value::Int2(5),
                Value::Numeric("2.50".into()),
                Value::Bytes(vec![1, 2]),
                Value::Timestamp(chrono::Utc::now()),
            ]),
        ];
        assert_eq!(
            infer_column_types(Some(&schema), &rows, 4),
            vec![
                ColumnType::Short,
                ColumnType::NewDecimal,
                ColumnType::Blob,
                ColumnType::Timestamp
            ]
        );
    }

    #[test]
    fn http14_split_sql_respecting_quotes_handles_double_minus_one() {
        let stmts = split_sql_respecting_quotes("SELECT 1--1; SELECT 2");
        assert_eq!(stmts, vec!["SELECT 1--1", "SELECT 2"]);
        let commented = split_sql_respecting_quotes("SELECT 1 -- ; still a comment\n; SELECT 2");
        assert_eq!(commented, vec!["SELECT 1 -- ; still a comment", "SELECT 2"]);
    }
}
