//! Two-level envelope key hierarchy (KEK wrapping DEKs), collision-free counter nonces,
//! invocation/rotation-due tracking, and chunked authenticated backup stream encryption.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce as AesNonce};
use parking_lot::Mutex;
use serde::{Deserialize, Serialize};
use zeroize::Zeroizing;

use super::{derive_key_from_password, DecryptAttempt, EncryptionKey, Nonce, MIN_CIPHERTEXT_LEN};
use crate::{Error, Result};

/// Envelope frame magic (`b"HENV"`) followed by `u16` little-endian `key_id` and a standard
/// 12-byte nonce + AES-256-GCM ciphertext + 16-byte authentication tag.
pub const ENVELOPE_MAGIC: &[u8; 4] = b"HENV";

/// Header size of a tagged envelope frame (`4` magic + `2` `key_id`).
pub const ENVELOPE_HEADER_LEN: usize = 6;

/// Minimum byte length of a tagged envelope frame (`6` header + `12` nonce + `16` tag).
pub const MIN_ENVELOPE_LEN: usize = ENVELOPE_HEADER_LEN + MIN_CIPHERTEXT_LEN;

/// Sealed backup stream header magic (`8` bytes).
pub const BACKUP_STREAM_MAGIC: &[u8; 8] = b"HBAK0001";

/// Default chunk size (`64 KiB`) for streaming authenticated backup encryption.
pub const BACKUP_CHUNK_SIZE: usize = 64 * 1024;

/// NIST SP 800-38D §8.3 single-key invocation reference bound (`2^32`).
pub const GCM_INVOCATION_BOUND: u64 = 1u64 << 32;

/// Default warning fraction (`0.75` of `2^32`) before emitting a key-rotation due warning.
pub const DEFAULT_INVOCATION_WARN_FRACTION: f64 = 0.75;

/// Collision-free 96-bit nonce generator (`8-byte CSPRNG prefix || 4-byte counter`).
///
/// Rotates the 8-byte random prefix automatically before the 32-bit counter wraps, ensuring
/// two calls in the same process can never emit an identical 96-bit nonce while keeping total
/// `u64` invocation accounting exact.
pub struct CounterNonceGenerator {
    prefix_state: Mutex<([u8; 8], u64)>,
    total_invocations: AtomicU64,
    warned_invocation_limit: AtomicBool,
}

impl CounterNonceGenerator {
    /// Create a new generator with a fresh CSPRNG 8-byte prefix and `initial_invocations`.
    pub fn new(initial_invocations: u64) -> Self {
        let prefix: [u8; 8] = rand::random();
        Self {
            prefix_state: Mutex::new((prefix, 0)),
            total_invocations: AtomicU64::new(initial_invocations),
            warned_invocation_limit: AtomicBool::new(false),
        }
    }

    /// Issue the next collision-free 12-byte nonce and return `(nonce, cumulative_invocations)`.
    pub fn next_nonce(&self) -> (Nonce, u64) {
        let mut guard = self.prefix_state.lock();
        if guard.1 >= 0xFFFF_FF00 {
            guard.0 = rand::random();
            guard.1 = 0;
        }
        let seq = guard.1 as u32;
        guard.1 = guard.1.saturating_add(1);
        let prefix = guard.0;
        drop(guard);

        let mut nonce = [0u8; 12];
        nonce[..8].copy_from_slice(&prefix);
        nonce[8..12].copy_from_slice(&seq.to_be_bytes());
        let total = self.total_invocations.fetch_add(1, Ordering::Relaxed).saturating_add(1);
        (nonce, total)
    }

    /// Total encryption invocations recorded for this key.
    pub fn invocations(&self) -> u64 {
        self.total_invocations.load(Ordering::Relaxed)
    }

    /// Seed invocation count from persisted metadata on reopen.
    pub fn set_invocations(&self, count: u64) {
        self.total_invocations.store(count, Ordering::Relaxed);
    }

    /// Mark warning emitted once when `invocations >= threshold`, returning `true` on first trip.
    pub fn check_and_latch_warning(&self, threshold: u64) -> bool {
        if self.invocations() >= threshold {
            !self.warned_invocation_limit.swap(true, Ordering::Relaxed)
        } else {
            false
        }
    }
}

/// Lifecycle state of a data encryption key (DEK) in the envelope keyring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DataKeyState {
    /// Used for all new writes and decryption.
    Active,
    /// Draining via background re-encryption; used for decrypting existing frames only.
    Retiring,
    /// All frames migrated; kept, wrapped like the others, for the backups made while it was active.
    Retired,
}

impl DataKeyState {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Active => "active",
            Self::Retiring => "retiring",
            Self::Retired => "retired",
        }
    }
}

/// Persisted KEK-wrapped data key descriptor stored inside [`EnvelopeManifest`].
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct WrappedDataKeyRecord {
    pub key_id: u16,
    pub state: DataKeyState,
    /// `encrypt(kek, &dek)`; `None` for a key that a release up to 5.5.0 retired, which erased it.
    pub wrapped_key: Option<Vec<u8>>,
    /// Short SHA-256 fingerprint of the plaintext DEK (never the key itself).
    pub fingerprint: String,
    /// Unix timestamp (seconds) when this DEK was created.
    pub created_at_secs: u64,
    /// Unix timestamp (seconds) when this DEK was retired, if retired.
    pub retired_at_secs: Option<u64>,
    /// Cumulative encryption invocations accrued under this DEK.
    pub invocations: u64,
}

/// Durable envelope manifest stored unsealed at `meta:tde_envelope` (every DEK inside is
/// individually AEAD-wrapped under the operator's KEK).
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct EnvelopeManifest {
    pub format_version: u32,
    pub active_key_id: u16,
    pub kek_fingerprint: String,
    pub kek_rotated_at_secs: Option<u64>,
    /// Optional KDF salt if the KEK is password-derived.
    pub kek_salt: Option<Vec<u8>>,
    pub keys: Vec<WrappedDataKeyRecord>,
    /// Resume cursor for background `ROTATE DATA KEY` re-encryption (`None` when idle/complete).
    pub reencrypt_cursor: Option<Vec<u8>>,
    pub reencrypt_values_done: u64,
    pub reencrypt_values_total: u64,
}

/// Read-only status row for `hdb_encryption_status` and `/metrics`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct EncryptionKeyStatus {
    pub key_id: u16,
    pub state: String,
    pub fingerprint: String,
    pub created_at_secs: u64,
    pub retired_at_secs: Option<u64>,
    pub invocations: u64,
    pub values_on_disk: u64,
    pub reencrypt_percent: u8,
    pub rotation_due: bool,
    pub kek_fingerprint: String,
}

/// Runtime decrypted DEK slot.
pub struct RuntimeDataKey {
    pub key_id: u16,
    pub state: DataKeyState,
    pub key: Option<Zeroizing<EncryptionKey>>,
    pub fingerprint: String,
    pub created_at_secs: u64,
    pub retired_at_secs: Option<u64>,
    pub nonces: CounterNonceGenerator,
}

/// Encrypt plaintext with an explicit 12-byte nonce (`nonce(12) || ciphertext || tag(16)`).
pub fn encrypt_with_nonce(key: &EncryptionKey, nonce_bytes: &Nonce, plaintext: &[u8]) -> Result<Vec<u8>> {
    let cipher = Aes256Gcm::new(key.into());
    let nonce = AesNonce::from_slice(nonce_bytes);
    let ciphertext = cipher
        .encrypt(nonce, plaintext)
        .map_err(|e| Error::encryption(format!("Encryption failed: {e}")))?;
    let mut out = Vec::with_capacity(12 + ciphertext.len());
    out.extend_from_slice(nonce_bytes);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

/// Encrypt plaintext into a tagged envelope frame (`b"HENV" || key_id_le16 || nonce(12) || ct || tag(16)`).
pub fn encrypt_envelope_frame(
    key_id: u16,
    key: &EncryptionKey,
    nonce_bytes: &Nonce,
    plaintext: &[u8],
) -> Result<Vec<u8>> {
    let cipher = Aes256Gcm::new(key.into());
    let nonce = AesNonce::from_slice(nonce_bytes);
    let mut aad = [0u8; ENVELOPE_HEADER_LEN];
    aad[..4].copy_from_slice(ENVELOPE_MAGIC);
    aad[4..6].copy_from_slice(&key_id.to_le_bytes());
    let ciphertext = cipher
        .encrypt(
            nonce,
            Payload {
                msg: plaintext,
                aad: &aad,
            },
        )
        .map_err(|e| Error::encryption(format!("Envelope encryption failed: {e}")))?;
    let mut out = Vec::with_capacity(ENVELOPE_HEADER_LEN + 12 + ciphertext.len());
    out.extend_from_slice(&aad);
    out.extend_from_slice(nonce_bytes);
    out.extend_from_slice(&ciphertext);
    Ok(out)
}

/// Parse `(key_id, payload_after_header)` if `raw` begins with `ENVELOPE_MAGIC` and is at least
/// `MIN_ENVELOPE_LEN` bytes long.
#[inline]
pub fn split_envelope_frame(raw: &[u8]) -> Option<(u16, &[u8], &[u8])> {
    if raw.len() < MIN_ENVELOPE_LEN || raw.get(..4) != Some(ENVELOPE_MAGIC.as_slice()) {
        return None;
    }
    let id_bytes = raw.get(4..6)?;
    let key_id = u16::from_le_bytes([*id_bytes.first()?, *id_bytes.get(1)?]);
    let aad = raw.get(..ENVELOPE_HEADER_LEN)?;
    let inner = raw.get(ENVELOPE_HEADER_LEN..)?;
    Some((key_id, aad, inner))
}

/// Attempt authenticated decryption of a tagged envelope frame under `key` (binding the 6-byte
/// `HENV || key_id` header as AEAD AAD so `key_id` cannot be malleated).
#[must_use]
pub fn try_decrypt_envelope_inner(key: &EncryptionKey, aad: &[u8], inner: &[u8]) -> DecryptAttempt {
    if inner.len() < MIN_CIPHERTEXT_LEN {
        return DecryptAttempt::Unauthenticated;
    }
    let (Some(nonce_bytes), Some(ciphertext)) = (inner.get(..12), inner.get(12..)) else {
        return DecryptAttempt::Unauthenticated;
    };
    let cipher = Aes256Gcm::new(key.into());
    let nonce = AesNonce::from_slice(nonce_bytes);
    match cipher.decrypt(nonce, Payload { msg: ciphertext, aad }) {
        Ok(pt) => DecryptAttempt::Authenticated(pt),
        Err(_) => DecryptAttempt::Unauthenticated,
    }
}

/// Compute a 16-hex-char SHA-256 fingerprint of a 256-bit key for status/audit views.
pub fn key_fingerprint(key: &EncryptionKey) -> String {
    use sha2::{Digest, Sha256};
    let mut hasher = Sha256::new();
    hasher.update(key);
    let digest = hasher.finalize();
    hex::encode(digest.get(..8).unwrap_or(&digest))
}

/// Wrap a 32-byte DEK under `kek` with domain-separated AAD (`"heliosdb-dek-wrap-v1" || key_id`).
pub fn wrap_dek(kek: &EncryptionKey, key_id: u16, dek: &EncryptionKey) -> Result<Vec<u8>> {
    let cipher = Aes256Gcm::new(kek.into());
    let nonce_bytes: Nonce = rand::random();
    let nonce = AesNonce::from_slice(&nonce_bytes);
    let mut aad = Vec::with_capacity(24);
    aad.extend_from_slice(b"heliosdb-dek-wrap-v1:");
    aad.extend_from_slice(&key_id.to_le_bytes());
    let ct = cipher
        .encrypt(
            nonce,
            Payload {
                msg: dek.as_slice(),
                aad: &aad,
            },
        )
        .map_err(|e| Error::encryption(format!("Failed to wrap data key {key_id}: {e}")))?;
    let mut out = Vec::with_capacity(12 + ct.len());
    out.extend_from_slice(&nonce_bytes);
    out.extend_from_slice(&ct);
    Ok(out)
}

/// Unwrap a 32-byte DEK under `kek`.
pub fn unwrap_dek(kek: &EncryptionKey, key_id: u16, wrapped: &[u8]) -> Result<EncryptionKey> {
    if wrapped.len() != 12 + 32 + 16 {
        return Err(Error::encryption(format!(
            "Invalid wrapped data key length for key_id {key_id}: {}",
            wrapped.len()
        )));
    }
    let (Some(nonce_bytes), Some(ct)) = (wrapped.get(..12), wrapped.get(12..)) else {
        return Err(Error::encryption("Invalid wrapped data key buffer"));
    };
    let cipher = Aes256Gcm::new(kek.into());
    let nonce = AesNonce::from_slice(nonce_bytes);
    let mut aad = Vec::with_capacity(24);
    aad.extend_from_slice(b"heliosdb-dek-wrap-v1:");
    aad.extend_from_slice(&key_id.to_le_bytes());
    let pt = cipher
        .decrypt(nonce, Payload { msg: ct, aad: &aad })
        .map_err(|_| Error::encryption(format!("Key-encryption key failed to unwrap data key {key_id}")))?;
    let mut dek = [0u8; 32];
    let slice = pt
        .get(..32)
        .ok_or_else(|| Error::encryption("Unwrapped data key shorter than 32 bytes"))?;
    dek.copy_from_slice(slice);
    Ok(dek)
}

/// Derive a dedicated 256-bit backup stream key from a DEK (never reusing raw DEK bytes across domains).
pub fn derive_backup_key_from_dek(dek: &EncryptionKey, salt: &[u8; 16]) -> EncryptionKey {
    let mut hasher = blake3::Hasher::new_derive_key("heliosdb-nano 5.0 backup stream key v1");
    hasher.update(dek);
    hasher.update(salt);
    *hasher.finalize().as_bytes()
}

/// Seal an arbitrary backup payload into chunked authenticated `HBAK0001` format using `dek` (with
/// `key_id` recorded in the header) or a passphrase (`key_id = u16::MAX`, Argon2id-derived key).
/// A database's own backups are sealed by [`super::BackupKeyring::seal`].
pub fn seal_backup_stream(
    plaintext: &[u8],
    dek: Option<(u16, &EncryptionKey)>,
    passphrase: Option<&str>,
) -> Result<Vec<u8>> {
    let salt: [u8; 16] = rand::random();
    let (mode_tag, key_id, stream_key): (u8, u16, Zeroizing<EncryptionKey>) = match (dek, passphrase) {
        (_, Some(pw)) => {
            let derived = derive_key_from_password(pw, &salt)?;
            (2u8, u16::MAX, Zeroizing::new(derived))
        }
        (Some((id, k)), None) => (1u8, id, Zeroizing::new(derive_backup_key_from_dek(k, &salt))),
        (None, None) => {
            return Err(Error::encryption(
                "Encrypted backup requires either an active database key or a backup passphrase",
            ));
        }
    };

    let mut out = Vec::with_capacity(plaintext.len() + 128);
    // Header (27 bytes): magic(8) || mode(1) || key_id(2 LE) || salt(16)
    out.extend_from_slice(BACKUP_STREAM_MAGIC);
    out.push(mode_tag);
    out.extend_from_slice(&key_id.to_le_bytes());
    out.extend_from_slice(&salt);
    seal_chunks(&stream_key, mode_tag, key_id, plaintext, out)
}

/// Append the chunks of `plaintext` and the terminal tag to the header in `out`.
pub(super) fn seal_chunks(
    stream_key: &EncryptionKey,
    mode_tag: u8,
    key_id: u16,
    plaintext: &[u8],
    mut out: Vec<u8>,
) -> Result<Vec<u8>> {
    let cipher = Aes256Gcm::new(stream_key.into());
    let nonces = CounterNonceGenerator::new(0);
    let mut chunk_index = 0u64;
    for chunk in plaintext.chunks(BACKUP_CHUNK_SIZE) {
        let (nonce_bytes, _) = nonces.next_nonce();
        let nonce = AesNonce::from_slice(&nonce_bytes);
        let mut aad = [0u8; 19];
        aad[..8].copy_from_slice(BACKUP_STREAM_MAGIC);
        aad[8] = mode_tag;
        aad[9..11].copy_from_slice(&key_id.to_le_bytes());
        aad[11..19].copy_from_slice(&chunk_index.to_be_bytes());
        let ct = cipher
            .encrypt(nonce, Payload { msg: chunk, aad: &aad })
            .map_err(|e| Error::encryption(format!("Backup chunk encryption failed: {e}")))?;
        let ct_len = u32::try_from(ct.len()).map_err(|_| Error::encryption("Backup chunk too large"))?;
        out.extend_from_slice(&ct_len.to_le_bytes());
        out.extend_from_slice(&nonce_bytes);
        out.extend_from_slice(&ct);
        chunk_index = chunk_index.saturating_add(1);
    }

    // Authenticated terminal 0-byte chunk (`ct_len == 16`) prevents silent tail truncation.
    let (eof_nonce, _) = nonces.next_nonce();
    let mut eof_aad = [0u8; 19];
    eof_aad[..8].copy_from_slice(BACKUP_STREAM_MAGIC);
    eof_aad[8] = mode_tag;
    eof_aad[9..11].copy_from_slice(&key_id.to_le_bytes());
    eof_aad[11..19].copy_from_slice(&u64::MAX.to_be_bytes());
    let eof_tag = cipher
        .encrypt(
            AesNonce::from_slice(&eof_nonce),
            Payload {
                msg: b"",
                aad: &eof_aad,
            },
        )
        .map_err(|e| Error::encryption(format!("Backup EOF tag encryption failed: {e}")))?;
    out.extend_from_slice(&0u32.to_le_bytes());
    out.extend_from_slice(&eof_nonce);
    out.extend_from_slice(&eof_tag);
    Ok(out)
}

/// True when `bytes` starts with `BACKUP_STREAM_MAGIC`.
#[inline]
pub fn is_sealed_backup_stream(bytes: &[u8]) -> bool {
    bytes.get(..8) == Some(BACKUP_STREAM_MAGIC.as_slice())
}

/// Open and authenticate a chunked `HBAK0001` backup stream.
pub fn open_backup_stream<'a>(
    sealed: &[u8],
    lookup_dek: impl Fn(u16) -> Option<EncryptionKey> + 'a,
    passphrase: Option<&str>,
) -> Result<Vec<u8>> {
    if sealed.len() < 27 || !is_sealed_backup_stream(sealed) {
        return Err(Error::encryption(
            "Not a valid sealed backup stream (missing HBAK0001 header)",
        ));
    }
    let mode_tag = *sealed
        .get(8)
        .ok_or_else(|| Error::encryption("Truncated sealed backup header"))?;
    let key_id_bytes = sealed
        .get(9..11)
        .ok_or_else(|| Error::encryption("Truncated sealed backup key_id"))?;
    let key_id = u16::from_le_bytes([*key_id_bytes.first().unwrap_or(&0), *key_id_bytes.get(1).unwrap_or(&0)]);
    let mut salt = [0u8; 16];
    let salt_slice = sealed
        .get(11..27)
        .ok_or_else(|| Error::encryption("Truncated sealed backup salt"))?;
    salt.copy_from_slice(salt_slice);

    let stream_key: Zeroizing<EncryptionKey> = match mode_tag {
        1 => {
            let dek = lookup_dek(key_id).ok_or_else(|| {
                Error::encryption(format!(
                    "Encrypted backup requires database data key id {key_id}, which is not available in the keyring"
                ))
            })?;
            Zeroizing::new(derive_backup_key_from_dek(&dek, &salt))
        }
        2 => {
            let pw = passphrase.ok_or_else(|| {
                Error::encryption("Encrypted backup is passphrase-sealed; supply a passphrase to verify or restore")
            })?;
            Zeroizing::new(derive_key_from_password(pw, &salt)?)
        }
        super::backup_keys::MODE_WRAPPED_KEY => {
            return Err(Error::encryption(
                "Encrypted backup is sealed under a key-encryption key, not a passphrase; open it with that key",
            ));
        }
        other => {
            return Err(Error::encryption(format!("Unsupported sealed backup key mode {other}")));
        }
    };
    open_chunks(sealed, 27, &stream_key, mode_tag, key_id)
}

/// Open the chunks that follow the first `pos` bytes of `sealed`, its header.
pub(super) fn open_chunks(
    sealed: &[u8],
    mut pos: usize,
    stream_key: &EncryptionKey,
    mode_tag: u8,
    key_id: u16,
) -> Result<Vec<u8>> {
    let cipher = Aes256Gcm::new(stream_key.into());
    let mut chunk_index = 0u64;
    let mut out = Vec::new();
    let mut saw_eof = false;

    while pos < sealed.len() {
        let len_slice = sealed
            .get(pos..pos + 4)
            .ok_or_else(|| Error::encryption("Sealed backup truncated at chunk length"))?;
        let ct_len = u32::from_le_bytes([
            *len_slice.first().unwrap_or(&0),
            *len_slice.get(1).unwrap_or(&0),
            *len_slice.get(2).unwrap_or(&0),
            *len_slice.get(3).unwrap_or(&0),
        ]) as usize;
        pos += 4;

        if ct_len == 0 {
            let nonce_slice = sealed
                .get(pos..pos + 12)
                .ok_or_else(|| Error::encryption("Sealed backup truncated at EOF nonce"))?;
            let tag_slice = sealed
                .get(pos + 12..pos + 28)
                .ok_or_else(|| Error::encryption("Sealed backup truncated at EOF authentication tag"))?;
            pos += 28;
            let mut eof_aad = [0u8; 19];
            eof_aad[..8].copy_from_slice(BACKUP_STREAM_MAGIC);
            eof_aad[8] = mode_tag;
            eof_aad[9..11].copy_from_slice(&key_id.to_le_bytes());
            eof_aad[11..19].copy_from_slice(&u64::MAX.to_be_bytes());
            cipher
                .decrypt(
                    AesNonce::from_slice(nonce_slice),
                    Payload {
                        msg: tag_slice,
                        aad: &eof_aad,
                    },
                )
                .map_err(|_| Error::encryption("Sealed backup EOF authentication failed (corrupted or wrong key)"))?;
            if pos != sealed.len() {
                return Err(Error::encryption(
                    "Sealed backup contains trailing unauthenticated bytes after EOF",
                ));
            }
            saw_eof = true;
            break;
        }

        let nonce_slice = sealed
            .get(pos..pos + 12)
            .ok_or_else(|| Error::encryption(format!("Sealed backup truncated in chunk {chunk_index} nonce")))?;
        pos += 12;
        let ct_slice = sealed
            .get(pos..pos + ct_len)
            .ok_or_else(|| Error::encryption(format!("Sealed backup truncated in chunk {chunk_index} payload")))?;
        pos += ct_len;

        let mut aad = [0u8; 19];
        aad[..8].copy_from_slice(BACKUP_STREAM_MAGIC);
        aad[8] = mode_tag;
        aad[9..11].copy_from_slice(&key_id.to_le_bytes());
        aad[11..19].copy_from_slice(&chunk_index.to_be_bytes());
        let pt = cipher
            .decrypt(
                AesNonce::from_slice(nonce_slice),
                Payload {
                    msg: ct_slice,
                    aad: &aad,
                },
            )
            .map_err(|_| {
                Error::encryption(format!(
                    "Sealed backup authentication failed at chunk {chunk_index} (corrupted file or wrong key)"
                ))
            })?;
        out.extend_from_slice(&pt);
        chunk_index = chunk_index.saturating_add(1);
    }

    if !saw_eof {
        return Err(Error::encryption(
            "Sealed backup truncated before terminal authentication tag",
        ));
    }
    Ok(out)
}

/// Build runtime DEK map from an [`EnvelopeManifest`] and the operator's `kek`.
pub fn unlock_manifest(kek: &EncryptionKey, manifest: &EnvelopeManifest) -> Result<BTreeMap<u16, RuntimeDataKey>> {
    let actual_fp = key_fingerprint(kek);
    if !manifest.kek_fingerprint.is_empty() && manifest.kek_fingerprint != actual_fp {
        return Err(Error::encryption(format!(
            "Configured key-encryption key (fingerprint {}) does not match database envelope manifest ({})",
            actual_fp, manifest.kek_fingerprint
        )));
    }
    let mut out = BTreeMap::new();
    for rec in &manifest.keys {
        let unlocked = match (&rec.state, &rec.wrapped_key) {
            (_, Some(wrapped)) => Some(Zeroizing::new(unwrap_dek(kek, rec.key_id, wrapped)?)),
            (DataKeyState::Retired, None) => None,
            (_, None) => {
                return Err(Error::encryption(format!(
                    "Active/retiring data key {} is missing wrapped key bytes in manifest",
                    rec.key_id
                )));
            }
        };
        out.insert(
            rec.key_id,
            RuntimeDataKey {
                key_id: rec.key_id,
                state: rec.state,
                key: unlocked,
                fingerprint: rec.fingerprint.clone(),
                created_at_secs: rec.created_at_secs,
                retired_at_secs: rec.retired_at_secs,
                nonces: CounterNonceGenerator::new(rec.invocations),
            },
        );
    }
    if !out.contains_key(&manifest.active_key_id) {
        return Err(Error::encryption(format!(
            "Envelope manifest active_key_id {} is absent from unlocked key set",
            manifest.active_key_id
        )));
    }
    Ok(out)
}

/// Alias for [`is_sealed_backup_stream`] used by dump verification.
#[inline]
pub fn is_encrypted_backup_file(bytes: &[u8]) -> bool {
    is_sealed_backup_stream(bytes)
}

/// Seal a readable stream into `HBAK0001` format using a 256-bit DEK (`key_id = 0` for standalone stream).
pub fn encrypt_backup_stream_with_key(
    reader: &mut impl std::io::Read,
    writer: &mut impl std::io::Write,
    dek: &EncryptionKey,
) -> Result<()> {
    let mut plain = Vec::new();
    reader
        .read_to_end(&mut plain)
        .map_err(|e| Error::encryption(format!("Backup stream read failed: {e}")))?;
    let sealed = seal_backup_stream(&plain, Some((0, dek)), None)?;
    writer
        .write_all(&sealed)
        .map_err(|e| Error::encryption(format!("Backup stream write failed: {e}")))
}

/// Seal a readable stream into `HBAK0001` format using an Argon2id-derived passphrase key.
pub fn encrypt_backup_stream_with_passphrase(
    reader: &mut impl std::io::Read,
    writer: &mut impl std::io::Write,
    passphrase: &[u8],
) -> Result<()> {
    let pw = std::str::from_utf8(passphrase).map_err(|_| Error::encryption("Backup passphrase must be valid UTF-8"))?;
    let mut plain = Vec::new();
    reader
        .read_to_end(&mut plain)
        .map_err(|e| Error::encryption(format!("Backup stream read failed: {e}")))?;
    let sealed = seal_backup_stream(&plain, None, Some(pw))?;
    writer
        .write_all(&sealed)
        .map_err(|e| Error::encryption(format!("Backup stream write failed: {e}")))
}

/// Decrypt and authenticate a `HBAK0001` stream using `dek`.
pub fn decrypt_backup_stream_with_key(
    reader: &mut impl std::io::Read,
    writer: &mut impl std::io::Write,
    dek: &EncryptionKey,
) -> Result<()> {
    let mut sealed = Vec::new();
    reader
        .read_to_end(&mut sealed)
        .map_err(|e| Error::encryption(format!("Encrypted backup read failed: {e}")))?;
    let plain = open_backup_stream(&sealed, |_| Some(*dek), None)?;
    writer
        .write_all(&plain)
        .map_err(|e| Error::encryption(format!("Decrypted backup write failed: {e}")))
}

/// Decrypt and authenticate a `HBAK0001` stream using `passphrase`.
pub fn decrypt_backup_stream_with_passphrase(
    reader: &mut impl std::io::Read,
    writer: &mut impl std::io::Write,
    passphrase: &[u8],
) -> Result<()> {
    let pw = std::str::from_utf8(passphrase).map_err(|_| Error::encryption("Backup passphrase must be valid UTF-8"))?;
    let mut sealed = Vec::new();
    reader
        .read_to_end(&mut sealed)
        .map_err(|e| Error::encryption(format!("Encrypted backup read failed: {e}")))?;
    let plain = open_backup_stream(&sealed, |_| None, Some(pw))?;
    writer
        .write_all(&plain)
        .map_err(|e| Error::encryption(format!("Decrypted backup write failed: {e}")))
}
