//! `NSHRD001` CRC32-framed async TCP protocol, shared-secret token loader,
//! and optional TLS transport (`designs/shard-node.md` §12.1).

use std::path::Path;

use serde::{Deserialize, Serialize};
use subtle::ConstantTimeEq;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use uuid::Uuid;

use super::apply::ShardedTableWireSpec;
use super::records::MoveState;
use crate::{Error, Result, Value};

/// 8-byte wire magic of the online slot-range move protocol.
pub const NSHRD_MAGIC: [u8; 8] = *b"NSHRD001";

/// Maximum single frame payload size (64 MiB).
pub const MAX_NSHRD_FRAME_BYTES: usize = 64 * 1024 * 1024;

/// Frame type discriminator byte carried in every `NSHRD001` header.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[repr(u8)]
pub enum FrameKind {
    Auth = 1,
    AuthOk = 2,
    Hello = 3,
    HelloOk = 4,
    Refuse = 5,
    SchemaRequest = 6,
    Schema = 7,
    CopyOpen = 8,
    Rows = 9,
    CopyEnd = 10,
    DeltaPoll = 11,
    Delta = 12,
    VerifyRequest = 13,
    VerifyOk = 14,
    Prepared = 15,
    Committed = 16,
    Done = 17,
    DoneAck = 18,
    Abort = 19,
    AbortAck = 20,
    MoveStatus = 21,
    MoveStatusOk = 22,
    Heartbeat = 23,
    HeartbeatAck = 24,
}

impl FrameKind {
    pub const fn from_u8(b: u8) -> Option<Self> {
        Some(match b {
            1 => Self::Auth,
            2 => Self::AuthOk,
            3 => Self::Hello,
            4 => Self::HelloOk,
            5 => Self::Refuse,
            6 => Self::SchemaRequest,
            7 => Self::Schema,
            8 => Self::CopyOpen,
            9 => Self::Rows,
            10 => Self::CopyEnd,
            11 => Self::DeltaPoll,
            12 => Self::Delta,
            13 => Self::VerifyRequest,
            14 => Self::VerifyOk,
            15 => Self::Prepared,
            16 => Self::Committed,
            17 => Self::Done,
            18 => Self::DoneAck,
            19 => Self::Abort,
            20 => Self::AbortAck,
            21 => Self::MoveStatus,
            22 => Self::MoveStatusOk,
            23 => Self::Heartbeat,
            24 => Self::HeartbeatAck,
            _ => return None,
        })
    }
}

/// Request frames sent by the target (`IMPORT`) to the source (`move_listen`).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MoveRequest {
    Auth {
        token: Vec<u8>,
    },
    Hello {
        cluster_id: String,
        shard_id: String,
        node_id: String,
        role: String,
        epoch: u64,
        map_version: u64,
        capabilities: Vec<String>,
        move_id: Uuid,
        first_slot: u16,
        last_slot: u16,
        resume: bool,
    },
    SchemaRequest {
        move_id: Uuid,
    },
    CopyOpen {
        move_id: Uuid,
        table: String,
        after_row_id: u64,
        max_rows: u32,
    },
    DeltaPoll {
        move_id: Uuid,
        ack_through: u64,
        max_entries: u32,
    },
    VerifyRequest {
        move_id: Uuid,
    },
    Prepared {
        move_id: Uuid,
    },
    Done {
        move_id: Uuid,
    },
    Abort {
        move_id: Uuid,
        reason: String,
    },
    MoveStatus {
        move_id: Uuid,
    },
    Heartbeat,
}

impl MoveRequest {
    pub const fn kind(&self) -> FrameKind {
        match self {
            Self::Auth { .. } => FrameKind::Auth,
            Self::Hello { .. } => FrameKind::Hello,
            Self::SchemaRequest { .. } => FrameKind::SchemaRequest,
            Self::CopyOpen { .. } => FrameKind::CopyOpen,
            Self::DeltaPoll { .. } => FrameKind::DeltaPoll,
            Self::VerifyRequest { .. } => FrameKind::VerifyRequest,
            Self::Prepared { .. } => FrameKind::Prepared,
            Self::Done { .. } => FrameKind::Done,
            Self::Abort { .. } => FrameKind::Abort,
            Self::MoveStatus { .. } => FrameKind::MoveStatus,
            Self::Heartbeat => FrameKind::Heartbeat,
        }
    }
}

/// Response frames sent by the source (`move_listen`) back to the target.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub enum MoveResponse {
    AuthOk,
    HelloOk {
        cluster_id: String,
        shard_id: String,
        node_id: String,
        epoch: u64,
        map_version: u64,
        move_id: Uuid,
        source_state: MoveState,
    },
    Refuse {
        code: String,
        text: String,
    },
    Schema {
        tables: Vec<ShardedTableWireSpec>,
    },
    Rows {
        table: String,
        rows: Vec<(u64, Vec<u8>)>,
        last_row_id: u64,
    },
    CopyEnd {
        table: String,
    },
    Delta {
        /// `(root_table, bincode_tuple)`
        upserts: Vec<(String, Vec<u8>)>,
        /// `(root_table, pk_values)`
        deletes: Vec<(String, Vec<Value>)>,
        through: u64,
        source_position: u64,
        pending: u64,
        is_final: bool,
        handover_position: Option<u64>,
        target_map_version: Option<u64>,
        require_verify: bool,
    },
    VerifyOk {
        /// `(root_table, row_count, pk_xor_xxh64)`
        digests: Vec<(String, u64, u64)>,
    },
    Committed {
        move_id: Uuid,
        shard_map_version: u64,
        handover_position: u64,
    },
    DoneAck,
    AbortAck,
    MoveStatusOk {
        found: bool,
        state: Option<MoveState>,
        shard_map_version: Option<u64>,
        handover_position: Option<u64>,
        abort_reason: Option<String>,
    },
    HeartbeatAck {
        source_position: u64,
    },
}

impl MoveResponse {
    pub const fn kind(&self) -> FrameKind {
        match self {
            Self::AuthOk => FrameKind::AuthOk,
            Self::HelloOk { .. } => FrameKind::HelloOk,
            Self::Refuse { .. } => FrameKind::Refuse,
            Self::Schema { .. } => FrameKind::Schema,
            Self::Rows { .. } => FrameKind::Rows,
            Self::CopyEnd { .. } => FrameKind::CopyEnd,
            Self::Delta { .. } => FrameKind::Delta,
            Self::VerifyOk { .. } => FrameKind::VerifyOk,
            Self::Committed { .. } => FrameKind::Committed,
            Self::DoneAck => FrameKind::DoneAck,
            Self::AbortAck => FrameKind::AbortAck,
            Self::MoveStatusOk { .. } => FrameKind::MoveStatusOk,
            Self::HeartbeatAck { .. } => FrameKind::HeartbeatAck,
        }
    }
}

fn compute_frame_crc(kind: FrameKind, payload: &[u8]) -> u32 {
    let mut hasher = crc32fast::Hasher::new();
    hasher.update(&[kind as u8]);
    hasher.update(payload);
    hasher.finalize()
}

/// Write a CRC32-framed `NSHRD001` message:
/// `MAGIC (8B) | kind (1B) | len_be (4B) | crc32_be (4B) | bincode_payload (len)`.
pub async fn write_frame<W, M>(stream: &mut W, kind: FrameKind, msg: &M) -> Result<()>
where
    W: AsyncWrite + Unpin,
    M: Serialize,
{
    let payload = bincode::serialize(msg).map_err(|e| Error::storage(format!("NSHRD001 frame encode error: {e}")))?;
    if payload.len() > MAX_NSHRD_FRAME_BYTES {
        return Err(Error::storage(format!(
            "NSHRD001 frame payload {} bytes exceeds {} ceiling",
            payload.len(),
            MAX_NSHRD_FRAME_BYTES
        )));
    }
    let crc = compute_frame_crc(kind, &payload);
    let len_bytes = (payload.len() as u32).to_be_bytes();
    let crc_bytes = crc.to_be_bytes();
    let mut header = Vec::with_capacity(17);
    header.extend_from_slice(&NSHRD_MAGIC);
    header.push(kind as u8);
    header.extend_from_slice(&len_bytes);
    header.extend_from_slice(&crc_bytes);

    stream
        .write_all(&header)
        .await
        .map_err(|e| Error::io(format!("NSHRD001 header write failed: {e}")))?;
    stream
        .write_all(&payload)
        .await
        .map_err(|e| Error::io(format!("NSHRD001 payload write failed: {e}")))?;
    stream
        .flush()
        .await
        .map_err(|e| Error::io(format!("NSHRD001 flush failed: {e}")))?;
    Ok(())
}

/// Read and CRC32-verify one `NSHRD001` frame (`None` on clean EOF before a frame header).
pub async fn read_raw_frame<R>(stream: &mut R) -> Result<Option<(FrameKind, Vec<u8>)>>
where
    R: AsyncRead + Unpin,
{
    let mut header = [0u8; 17];
    match stream.read_exact(&mut header).await {
        Ok(_) => {}
        Err(e) if e.kind() == std::io::ErrorKind::UnexpectedEof => return Ok(None),
        Err(e) => return Err(Error::io(format!("NSHRD001 header read failed: {e}"))),
    }

    if header.get(..8) != Some(NSHRD_MAGIC.as_slice()) {
        return Err(Error::storage("invalid NSHRD001 protocol magic"));
    }
    let kind_byte = header.get(8).copied().unwrap_or(0);
    let kind = FrameKind::from_u8(kind_byte)
        .ok_or_else(|| Error::storage(format!("unknown NSHRD001 frame kind {kind_byte}")))?;
    let len_slice: [u8; 4] = header
        .get(9..13)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::storage("short NSHRD001 length header"))?;
    let crc_slice: [u8; 4] = header
        .get(13..17)
        .and_then(|s| s.try_into().ok())
        .ok_or_else(|| Error::storage("short NSHRD001 crc header"))?;
    let len = u32::from_be_bytes(len_slice) as usize;
    let expected_crc = u32::from_be_bytes(crc_slice);
    if len > MAX_NSHRD_FRAME_BYTES {
        return Err(Error::storage(format!(
            "NSHRD001 incoming frame length {len} exceeds {MAX_NSHRD_FRAME_BYTES}"
        )));
    }

    let mut payload = vec![0u8; len];
    stream
        .read_exact(&mut payload)
        .await
        .map_err(|e| Error::io(format!("NSHRD001 payload read failed: {e}")))?;
    let actual_crc = compute_frame_crc(kind, &payload);
    if actual_crc != expected_crc {
        return Err(Error::storage(format!(
            "NSHRD001 frame CRC32 mismatch (expected {expected_crc:#010x}, got {actual_crc:#010x})"
        )));
    }
    Ok(Some((kind, payload)))
}

pub async fn read_request<R: AsyncRead + Unpin>(stream: &mut R) -> Result<Option<MoveRequest>> {
    let Some((_kind, payload)) = read_raw_frame(stream).await? else {
        return Ok(None);
    };
    let req: MoveRequest =
        bincode::deserialize(&payload).map_err(|e| Error::storage(format!("NSHRD001 request decode error: {e}")))?;
    Ok(Some(req))
}

pub async fn read_response<R: AsyncRead + Unpin>(stream: &mut R) -> Result<MoveResponse> {
    let Some((_kind, payload)) = read_raw_frame(stream).await? else {
        return Err(Error::io("NSHRD001 connection closed unexpectedly by source"));
    };
    bincode::deserialize(&payload).map_err(|e| Error::storage(format!("NSHRD001 response decode error: {e}")))
}

/// Read an owner-only 32-byte `move_token_file` (`0600` on Unix, matching `replication/token.rs`).
pub fn read_move_token(path: &Path) -> Result<[u8; 32]> {
    #[cfg(unix)]
    {
        use std::io::Read;
        use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
        let mut file = std::fs::OpenOptions::new()
            .read(true)
            .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK | libc::O_CLOEXEC)
            .open(path)
            .map_err(|e| Error::config(format!("cannot open shard move_token_file {}: {e}", path.display())))?;
        let metadata = file.metadata().map_err(|e| Error::io(e.to_string()))?;
        // SAFETY: geteuid takes no pointers and has no preconditions.
        let uid = unsafe { libc::geteuid() };
        if !metadata.is_file()
            || metadata.uid() != uid
            || metadata.mode() & 0o077 != 0
            || metadata.nlink() != 1
            || metadata.len() != 32
        {
            return Err(Error::config(
                "shard move_token_file must be an owned, nonsymlink, single-link regular file, mode 0600 or stricter, containing exactly 32 raw bytes",
            ));
        }
        let mut bytes = [0u8; 32];
        file.read_exact(&mut bytes).map_err(|e| Error::io(e.to_string()))?;
        let mut extra = [0u8; 1];
        if file.read(&mut extra).map_err(|e| Error::io(e.to_string()))? != 0 {
            return Err(Error::config("shard move_token_file changed size while reading"));
        }
        if bytes.iter().all(|&b| b == 0) {
            return Err(Error::config("shard move_token_file must not be all zeroes"));
        }
        Ok(bytes)
    }
    #[cfg(not(unix))]
    {
        let _ = path;
        Err(Error::config(
            "shard move_token_file validation currently requires Unix",
        ))
    }
}

/// Constant-time token verification.
pub fn verify_move_token(expected: Option<&[u8; 32]>, presented: &[u8]) -> bool {
    match expected {
        Some(secret) => presented.len() == 32 && bool::from(secret.ct_eq(presented)),
        None => presented.is_empty(),
    }
}
