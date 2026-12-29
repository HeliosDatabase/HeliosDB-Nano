//! Encryption key management
//!
//! Provides secure key lifecycle management including:
//! - Loading keys from various sources (environment, file, password)
//! - Secure in-memory key storage (zeroed on drop)
//! - Key derivation from passwords
//! - Key rotation support (planned for phase 2; refused while it would strand a
//!   physical standby, spec R1 §3 — [`KeyRotationStanding`])

use crate::config::KeySource;
use crate::crypto::envelope::{
    encrypt_envelope_frame, encrypt_with_nonce, key_fingerprint, split_envelope_frame, try_decrypt_envelope_inner,
    unlock_manifest, wrap_dek, CounterNonceGenerator, DataKeyState, EncryptionKeyStatus, EnvelopeManifest,
    RuntimeDataKey, WrappedDataKeyRecord, DEFAULT_INVOCATION_WARN_FRACTION, GCM_INVOCATION_BOUND,
};
use crate::crypto::{derive_key_from_password, try_decrypt, BackupKeyring, DecryptAttempt, EncryptionKey};
use crate::{Error, Result};
use parking_lot::{Mutex, RwLock};
use std::collections::BTreeMap;
use std::path::Path;
use zeroize::Zeroizing;

/// Key rotation metadata
#[derive(Debug, Clone)]
pub struct KeyRotationMetadata {
    /// Timestamp of rotation
    pub rotated_at: String,
    /// Previous key ID (hash of old key)
    pub previous_key_id: String,
    /// Current key ID (hash of new key)
    pub current_key_id: String,
    /// Status (pending, completed, failed)
    pub status: String,
}

/// Spec R1 §3 (plan `PHYSICAL_STANDBY_REPLICATION.md` §D5): where the
/// dataset a key seals stands in physical replication — what
/// [`KeyManager::rotate`] must know before it may change the key.
///
/// A physical standby applies its primary's write groups verbatim, sealed
/// values included, so it holds the primary's dataset key; it could follow a
/// primary that re-keys only by holding both keys while the rewritten values
/// arrive, and no standby can (there is no such capability on the wire).
/// Rotating the key therefore strands every standby of the dataset, and a
/// standby's own key is its primary's, never rotated on its own. Built only
/// by the store whose key it is (`StorageEngine::rotate_encryption_key`,
/// from its open mode and the census of the replication source serving it)
/// — its constructors are the crate's, so no caller can claim a dataset is
/// unreplicated.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KeyRotationStanding {
    kind: Standing,
}

#[derive(Clone, Debug, PartialEq, Eq)]
enum Standing {
    /// No physical standby holds this key: rotation is not refused here.
    Unreplicated,
    /// This dataset IS a physical standby: its key is its primary's.
    PhysicalStandby,
    /// A primary with these standbys registered (attached sessions).
    PrimaryWithStandbys(Vec<String>),
    /// A primary serving its replication port with no standby attached right
    /// now: one that is away holds the key all the same.
    PrimaryServingReplication,
}

/// What every refusal says to do instead.
const ROTATION_PROCEDURE: &str = "rotate the key on a primary that serves no physical standby (stop its \
     standbys; start it with --physical-replication=false), then rebuild each standby from it, configured with the \
     new key (`heliosdb-nano recover --from-primary --full --replace`)";

impl KeyRotationStanding {
    pub(crate) fn unreplicated() -> Self {
        Self {
            kind: Standing::Unreplicated,
        }
    }

    pub(crate) fn physical_standby() -> Self {
        Self {
            kind: Standing::PhysicalStandby,
        }
    }

    /// A primary and the standbys it has registered, as the operator reads
    /// them (node id, address, state). An empty list still refuses: the
    /// primary serves its replication port.
    pub(crate) fn primary_with_standbys(standbys: Vec<String>) -> Self {
        if standbys.is_empty() {
            return Self::primary_serving_replication();
        }
        Self {
            kind: Standing::PrimaryWithStandbys(standbys),
        }
    }

    pub(crate) fn primary_serving_replication() -> Self {
        Self {
            kind: Standing::PrimaryServingReplication,
        }
    }

    /// Why rotating the key now would strand a physical standby, naming what
    /// to do instead; `None` when it would strand none.
    pub fn refusal(&self) -> Option<String> {
        match &self.kind {
            Standing::Unreplicated => None,
            Standing::PhysicalStandby => Some(format!(
                "encryption key rotation refused: this dataset is a physical standby; its key is its primary's (it \
                 applies the primary's sealed values verbatim), so it is never rotated here: {ROTATION_PROCEDURE}"
            )),
            Standing::PrimaryWithStandbys(standbys) => Some(format!(
                "encryption key rotation refused: this primary serves {} physical standby(s) — {} — which hold its \
                 current key and apply its sealed values verbatim; a rotated key would strand them (no standby can \
                 hold two keys): {ROTATION_PROCEDURE}",
                standbys.len(),
                standbys.join("; ")
            )),
            Standing::PrimaryServingReplication => Some(format!(
                "encryption key rotation refused: this primary serves its replication port, so physical standbys \
                 — attached now or away — may hold its current key, and a rotated key would strand them: \
                 {ROTATION_PROCEDURE}"
            )),
        }
    }

    /// Data-key rotation (`ALTER SYSTEM ROTATE DATA KEY`) wraps the new DEK under the
    /// shared KEK inside `meta:tde:envelope`, which travels in the physical replication
    /// stream so standbys follow automatically. Only a standby itself refuses rotating locally.
    pub fn refusal_for_data_key(&self) -> Option<String> {
        match &self.kind {
            Standing::PhysicalStandby => self.refusal(),
            _ => None,
        }
    }
}

/// Interior-mutable envelope keyring state for KEK/DEK hierarchy and online rotation.
struct EnvelopeRuntime {
    kek: Zeroizing<EncryptionKey>,
    kek_rotated_at_secs: Option<u64>,
    kek_salt: Option<Vec<u8>>,
    active_key_id: u16,
    envelope_enabled: bool,
    keys: BTreeMap<u16, RuntimeDataKey>,
    reencrypt_cursor: Option<Vec<u8>>,
    reencrypt_values_done: u64,
    reencrypt_values_total: u64,
    rotation_interval_days: u64,
    warn_fraction: f64,
}

impl EnvelopeRuntime {
    fn new_initial(initial_key: EncryptionKey) -> Self {
        let now = now_unix_secs();
        let fp = key_fingerprint(&initial_key);
        let mut keys = BTreeMap::new();
        keys.insert(
            0,
            RuntimeDataKey {
                key_id: 0,
                state: DataKeyState::Active,
                key: Some(Zeroizing::new(initial_key)),
                fingerprint: fp,
                created_at_secs: now,
                retired_at_secs: None,
                nonces: CounterNonceGenerator::new(0),
            },
        );
        Self {
            kek: Zeroizing::new(initial_key),
            kek_rotated_at_secs: None,
            kek_salt: None,
            active_key_id: 0,
            envelope_enabled: false,
            keys,
            reencrypt_cursor: None,
            reencrypt_values_done: 0,
            reencrypt_values_total: 0,
            rotation_interval_days: 90,
            warn_fraction: DEFAULT_INVOCATION_WARN_FRACTION,
        }
    }

    fn export_manifest(&self) -> Result<EnvelopeManifest> {
        self.export_manifest_under(&self.kek, self.kek_rotated_at_secs)
    }

    /// The manifest with every data key wrapped under `kek`.
    fn export_manifest_under(&self, kek: &EncryptionKey, rotated_at: Option<u64>) -> Result<EnvelopeManifest> {
        let mut recs = Vec::with_capacity(self.keys.len());
        for (&id, rt) in &self.keys {
            let wrapped = match (&rt.state, &rt.key) {
                (_, Some(dek)) => Some(wrap_dek(kek, id, dek)?),
                (DataKeyState::Retired, None) => None,
                (_, None) => {
                    return Err(Error::encryption(format!(
                        "Cannot export envelope manifest: non-retired key_id {id} has no key material"
                    )));
                }
            };
            recs.push(WrappedDataKeyRecord {
                key_id: id,
                state: rt.state,
                wrapped_key: wrapped,
                fingerprint: rt.fingerprint.clone(),
                created_at_secs: rt.created_at_secs,
                retired_at_secs: rt.retired_at_secs,
                invocations: rt.nonces.invocations(),
            });
        }
        Ok(EnvelopeManifest {
            format_version: 1,
            active_key_id: self.active_key_id,
            kek_fingerprint: key_fingerprint(kek),
            kek_rotated_at_secs: rotated_at,
            kek_salt: self.kek_salt.clone(),
            keys: recs,
            reencrypt_cursor: self.reencrypt_cursor.clone(),
            reencrypt_values_done: self.reencrypt_values_done,
            reencrypt_values_total: self.reencrypt_values_total,
        })
    }
}

fn now_unix_secs() -> u64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| d.as_secs())
        .unwrap_or(0)
}

/// Key manager for secure encryption key handling
pub struct KeyManager {
    /// Active encryption key (zeroed on drop)
    key: Zeroizing<EncryptionKey>,
    /// Previous key (for decrypting legacy data during rotation)
    previous_key: Option<Zeroizing<EncryptionKey>>,
    /// Key source for auditing
    source: KeySource,
    /// Rotation metadata
    rotation_metadata: Option<KeyRotationMetadata>,
    /// Envelope keyring (KEK + versioned DEKs + collision-free counter nonces)
    envelope: RwLock<EnvelopeRuntime>,
    /// Held from the export of a changed manifest until it is stored, so that no older one follows it.
    storing: Mutex<()>,
}

impl KeyManager {
    /// Create a new key manager from a key source
    pub fn from_source(source: &KeySource) -> Result<Self> {
        let key = Self::load_key_from_source(source)?;

        Ok(Self {
            key: Zeroizing::new(key),
            previous_key: None,
            source: source.clone(),
            rotation_metadata: None,
            envelope: RwLock::new(EnvelopeRuntime::new_initial(key)),
            storing: Mutex::new(()),
        })
    }

    /// The manager of a database whose configured key is `key`.
    pub(crate) fn from_key(key: &EncryptionKey) -> Self {
        Self {
            key: Zeroizing::new(*key),
            previous_key: None,
            source: KeySource::Environment("current key".to_string()),
            rotation_metadata: None,
            envelope: RwLock::new(EnvelopeRuntime::new_initial(*key)),
            storing: Mutex::new(()),
        }
    }

    /// Load a raw 256-bit key from any `KeySource` (used by `ALTER SYSTEM ROTATE KEY ENCRYPTION KEY`).
    pub fn resolve_key_source(source: &KeySource) -> Result<EncryptionKey> {
        Self::load_key_from_source(source)
    }

    /// Load key from the configured source
    fn load_key_from_source(source: &KeySource) -> Result<EncryptionKey> {
        match source {
            KeySource::Environment(var_name) => Self::load_from_env(var_name),
            KeySource::File(path) => Self::load_from_file(path),
            KeySource::Kms { provider, key_id } => {
                // KMS integration planned for future
                Err(Error::encryption(format!(
                    "KMS provider '{}' not yet supported (key_id: {})",
                    provider, key_id
                )))
            }
        }
    }

    /// Load key from environment variable
    fn load_from_env(var_name: &str) -> Result<EncryptionKey> {
        let key_str = std::env::var(var_name).map_err(|_| {
            Error::encryption(format!(
                "Environment variable '{}' not found. \
                Set it with a 64-character hex string (32 bytes).",
                var_name
            ))
        })?;

        Self::parse_hex_key(&key_str)
    }

    /// Load key from file
    fn load_from_file(path: &Path) -> Result<EncryptionKey> {
        let key_bytes = std::fs::read(path)
            .map_err(|e| Error::encryption(format!("Failed to read key file '{}': {}", path.display(), e)))?;

        // Support both raw binary (32 bytes) and hex-encoded files
        if key_bytes.len() == 32 {
            let mut key = [0u8; 32];
            key.copy_from_slice(&key_bytes);
            Ok(key)
        } else {
            // Try to parse as hex string
            let key_str = String::from_utf8(key_bytes)
                .map_err(|_| Error::encryption("Key file must contain either 32 raw bytes or 64 hex characters"))?;
            Self::parse_hex_key(key_str.trim())
        }
    }

    /// Parse a hex-encoded key string
    fn parse_hex_key(hex_str: &str) -> Result<EncryptionKey> {
        let hex_str = hex_str.trim();

        if hex_str.len() != 64 {
            return Err(Error::encryption(format!(
                "Hex key must be 64 characters (32 bytes), got {}",
                hex_str.len()
            )));
        }

        let mut key = [0u8; 32];
        for (i, chunk) in hex_str.as_bytes().chunks(2).enumerate() {
            let hex_byte = std::str::from_utf8(chunk).map_err(|_| Error::encryption("Invalid hex string"))?;
            let dest = key
                .get_mut(i)
                .ok_or_else(|| Error::encryption("Key index out of bounds"))?;
            *dest = u8::from_str_radix(hex_byte, 16)
                .map_err(|_| Error::encryption(format!("Invalid hex byte: {}", hex_byte)))?;
        }

        Ok(key)
    }

    /// Create key manager from password with salt
    pub fn from_password(password: &str, salt: &[u8]) -> Result<Self> {
        if salt.len() < 16 {
            return Err(Error::encryption("Salt must be at least 16 bytes"));
        }

        let key = derive_key_from_password(password, salt)?;
        let mut rt = EnvelopeRuntime::new_initial(key);
        rt.kek_salt = Some(salt.to_vec());

        Ok(Self {
            key: Zeroizing::new(key),
            previous_key: None,
            source: KeySource::Environment("password-derived".to_string()),
            rotation_metadata: None,
            envelope: RwLock::new(rt),
            storing: Mutex::new(()),
        })
    }

    /// Get a reference to the encryption key
    pub fn key(&self) -> &EncryptionKey {
        &self.key
    }

    /// Configure rotation warning interval (days) and invocation warning fraction (`0.0..=1.0`).
    pub fn set_rotation_policy(&self, rotation_interval_days: u64, warn_fraction: f64) {
        let mut guard = self.envelope.write();
        guard.rotation_interval_days = rotation_interval_days;
        guard.warn_fraction = warn_fraction.clamp(0.01, 1.0);
    }

    /// Active DEK `(key_id, key_bytes)` for sealing values and deriving backup keys.
    pub fn active_data_key(&self) -> Result<(u16, EncryptionKey)> {
        let guard = self.envelope.read();
        let active_id = guard.active_key_id;
        let dek = guard
            .keys
            .get(&active_id)
            .and_then(|rt| rt.key.as_ref().map(|z| **z))
            .ok_or_else(|| Error::encryption(format!("Active data key {active_id} is unavailable")))?;
        Ok((active_id, dek))
    }

    /// Look up any unlocked DEK by `key_id` (used when opening sealed backups).
    pub fn data_key_by_id(&self, key_id: u16) -> Option<EncryptionKey> {
        let guard = self.envelope.read();
        guard
            .keys
            .get(&key_id)
            .and_then(|rt| rt.key.as_ref().map(|z| **z))
            .or_else(|| (key_id == 0).then_some(*self.key))
    }

    /// The key-encryption key in use now, which a rotation may have changed since the start.
    pub(crate) fn kek(&self) -> Zeroizing<EncryptionKey> {
        self.envelope.read().kek.clone()
    }

    /// The keys this database's backups are sealed with, and backups are opened with here.
    pub fn backup_keyring(&self) -> BackupKeyring {
        let guard = self.envelope.read();
        let mut data_keys: Vec<_> = guard.keys.values().rev().filter_map(|rt| rt.key.clone()).collect();
        let erased = guard.keys.len().saturating_sub(data_keys.len());
        // The data key before the first rotation, also when a release up to 5.5.0 has erased it since.
        data_keys.push(self.key.clone());
        BackupKeyring::new(guard.kek.clone(), data_keys, erased)
    }

    /// Seal `plaintext` using the active DEK and collision-free `CounterNonceGenerator`.
    ///
    /// When `active_key_id == 0` and no envelope rotation has been performed yet, emits a
    /// standard 4.42.0-compatible frame (`nonce(12) || ct || tag(16)`) with a collision-free
    /// nonce; once envelope DEKs (`key_id >= 1` or `envelope_enabled`) are active, emits a
    /// tagged `HENV || key_id || nonce(12) || ct || tag(16)` frame.
    pub fn seal_value(&self, plaintext: &[u8]) -> Result<Vec<u8>> {
        let guard = self.envelope.read();
        let active_id = guard.active_key_id;
        let envelope_enabled = guard.envelope_enabled || active_id > 0;
        let warn_threshold = ((GCM_INVOCATION_BOUND as f64) * guard.warn_fraction) as u64;
        let Some(rt) = guard.keys.get(&active_id) else {
            return Err(Error::encryption(format!("Active data key {active_id} missing")));
        };
        let Some(dek) = rt.key.as_ref() else {
            return Err(Error::encryption(format!("Active data key {active_id} is retired")));
        };
        let dek_copy: EncryptionKey = **dek;
        let (nonce, invocations) = rt.nonces.next_nonce();
        let warn_now = rt.nonces.check_and_latch_warning(warn_threshold.max(1));
        let fp = rt.fingerprint.clone();
        drop(guard);

        if warn_now {
            tracing::warn!(
                key_id = active_id,
                key_fingerprint = %fp,
                invocations,
                warn_threshold,
                "Data encryption key is approaching its AEAD invocation warning threshold; manual rotation recommended (`ALTER SYSTEM ROTATE DATA KEY`)"
            );
        }

        if envelope_enabled {
            encrypt_envelope_frame(active_id, &dek_copy, &nonce, plaintext)
        } else {
            encrypt_with_nonce(&dek_copy, &nonce, plaintext)
        }
    }

    /// Attempt to open `raw` against either a tagged `HENV` frame (`key_id` lookup) or a
    /// legacy untagged `key_id = 0` / `previous_key` frame.
    #[must_use]
    pub fn try_open_value(&self, raw: &[u8]) -> DecryptAttempt {
        if let Some((key_id, aad, inner)) = split_envelope_frame(raw) {
            let dek_opt = {
                let guard = self.envelope.read();
                guard.keys.get(&key_id).and_then(|rt| rt.key.as_ref().map(|z| **z))
            };
            if let Some(dek) = dek_opt {
                return try_decrypt_envelope_inner(&dek, aad, inner);
            }
            return DecryptAttempt::Unauthenticated;
        }

        let key0_opt = {
            let guard = self.envelope.read();
            guard.keys.get(&0).and_then(|rt| rt.key.as_ref().map(|z| **z))
        };
        if let Some(k0) = key0_opt {
            if let DecryptAttempt::Authenticated(pt) = try_decrypt(&k0, raw) {
                return DecryptAttempt::Authenticated(pt);
            }
        }
        if let DecryptAttempt::Authenticated(pt) = try_decrypt(&self.key, raw) {
            return DecryptAttempt::Authenticated(pt);
        }
        if let Some(prev) = &self.previous_key {
            if let DecryptAttempt::Authenticated(pt) = try_decrypt(prev, raw) {
                return DecryptAttempt::Authenticated(pt);
            }
        }
        DecryptAttempt::Unauthenticated
    }

    /// True if `raw` is already sealed under the currently active envelope DEK (`active_key_id`).
    #[inline]
    pub fn is_sealed_with_active_key(&self, raw: &[u8]) -> bool {
        let active_id = self.envelope.read().active_key_id;
        match split_envelope_frame(raw) {
            Some((id, _, _)) => id == active_id,
            None => false,
        }
    }

    /// Inspect which `key_id` sealed `raw`, if `raw` is a valid ciphertext under any known key.
    pub fn classify_frame_key_id(&self, raw: &[u8]) -> Option<u16> {
        if let Some((key_id, aad, inner)) = split_envelope_frame(raw) {
            let dek_opt = {
                let guard = self.envelope.read();
                guard.keys.get(&key_id).and_then(|rt| rt.key.as_ref().map(|z| **z))
            };
            if let Some(dek) = dek_opt {
                if matches!(
                    try_decrypt_envelope_inner(&dek, aad, inner),
                    DecryptAttempt::Authenticated(_)
                ) {
                    return Some(key_id);
                }
            }
            return None;
        }
        let key0_opt = {
            let guard = self.envelope.read();
            guard.keys.get(&0).and_then(|rt| rt.key.as_ref().map(|z| **z))
        };
        if let Some(k0) = key0_opt {
            if matches!(try_decrypt(&k0, raw), DecryptAttempt::Authenticated(_)) {
                return Some(0);
            }
        }
        None
    }

    /// Load and unlock a persisted [`EnvelopeManifest`] at database open.
    pub fn load_envelope_manifest(&self, manifest: EnvelopeManifest) -> Result<()> {
        let mut guard = self.envelope.write();
        let unlocked = unlock_manifest(&guard.kek, &manifest)?;
        guard.active_key_id = manifest.active_key_id;
        guard.kek_rotated_at_secs = manifest.kek_rotated_at_secs;
        if manifest.kek_salt.is_some() {
            guard.kek_salt = manifest.kek_salt;
        }
        guard.envelope_enabled = true;
        guard.keys = unlocked;
        guard.reencrypt_cursor = manifest.reencrypt_cursor;
        guard.reencrypt_values_done = manifest.reencrypt_values_done;
        guard.reencrypt_values_total = manifest.reencrypt_values_total;
        Ok(())
    }

    /// Export the current [`EnvelopeManifest`] wrapped under the active KEK.
    pub fn export_envelope_manifest(&self) -> Result<EnvelopeManifest> {
        self.envelope.read().export_manifest()
    }

    /// Currently active DEK identifier (`0` before first `ROTATE DATA KEY`).
    pub fn active_key_id(&self) -> u16 {
        self.envelope.read().active_key_id
    }

    /// Fingerprint of the active KEK.
    pub fn kek_fingerprint(&self) -> String {
        key_fingerprint(&self.envelope.read().kek)
    }

    /// True once envelope DEK wrapping is active (`active_key_id > 0` or KEK rotated).
    pub fn envelope_enabled(&self) -> bool {
        let g = self.envelope.read();
        g.envelope_enabled || g.active_key_id > 0
    }

    /// Invocation threshold at which `rotation_due` latches for a DEK.
    pub fn invocation_warn_threshold(&self) -> u64 {
        let g = self.envelope.read();
        (((GCM_INVOCATION_BOUND as f64) * g.warn_fraction) as u64).max(1)
    }

    /// Re-wrap all DEKs (including `key_id = 0` legacy key) under `new_kek` atomically without
    /// rewriting any row on disk (`ALTER SYSTEM ROTATE KEY ENCRYPTION KEY`).
    pub fn rotate_kek(
        &self,
        expected_from: Option<&EncryptionKey>,
        new_kek: EncryptionKey,
        standing: &KeyRotationStanding,
    ) -> Result<EnvelopeManifest> {
        self.rotate_kek_stored(expected_from, new_kek, standing, |_| Ok(()))
    }

    /// [`Self::rotate_kek`], where `store` makes the new manifest durable: the new key is in use only once
    /// it has, and a failure leaves the old one.
    pub(crate) fn rotate_kek_stored(
        &self,
        expected_from: Option<&EncryptionKey>,
        new_kek: EncryptionKey,
        standing: &KeyRotationStanding,
        store: impl FnOnce(&EnvelopeManifest) -> Result<()>,
    ) -> Result<EnvelopeManifest> {
        if let Some(reason) = standing.refusal() {
            return Err(Error::encryption(reason));
        }
        let new_kek = Zeroizing::new(new_kek);
        let rotated_at = Some(now_unix_secs());
        let _storing = self.storing.lock();
        let manifest = {
            let guard = self.envelope.read();
            if expected_from.is_some_and(|expected| *guard.kek != *expected) {
                return Err(Error::encryption(
                    "ROTATE KEY ENCRYPTION KEY FROM source does not match the active key-encryption key",
                ));
            }
            guard.export_manifest_under(&new_kek, rotated_at)?
        };
        store(&manifest)?;
        let mut guard = self.envelope.write();
        guard.kek = new_kek;
        guard.kek_rotated_at_secs = rotated_at;
        guard.envelope_enabled = true;
        Ok(manifest)
    }

    /// Mint and activate a new random 256-bit DEK (`ALTER SYSTEM ROTATE DATA KEY`), transitioning
    /// prior active DEKs to `Retiring` and resetting the resumable background re-encryption cursor.
    pub fn rotate_data_key(&self, standing: &KeyRotationStanding) -> Result<(u16, EnvelopeManifest)> {
        self.rotate_data_key_stored(standing, |_| Ok(()))
    }

    /// [`Self::rotate_data_key`], where `store` makes the new manifest durable: nothing is sealed under the
    /// new key before it has, and a failure leaves the old one active.
    pub(crate) fn rotate_data_key_stored(
        &self,
        standing: &KeyRotationStanding,
        store: impl FnOnce(&EnvelopeManifest) -> Result<()>,
    ) -> Result<(u16, EnvelopeManifest)> {
        if let Some(reason) = standing.refusal_for_data_key() {
            return Err(Error::encryption(reason));
        }
        let new_dek: Zeroizing<EncryptionKey> = Zeroizing::new(rand::random());
        let now = now_unix_secs();
        let fp = key_fingerprint(&new_dek);
        let _storing = self.storing.lock();
        let (next_id, manifest) = {
            let guard = self.envelope.read();
            let next_id = guard
                .keys
                .keys()
                .copied()
                .max()
                .unwrap_or(0)
                .checked_add(1)
                .ok_or_else(|| Error::encryption("Maximum data key ID (65535) reached"))?;
            let mut manifest = guard.export_manifest()?;
            for rec in &mut manifest.keys {
                if rec.state == DataKeyState::Active {
                    rec.state = DataKeyState::Retiring;
                }
            }
            manifest.keys.push(WrappedDataKeyRecord {
                key_id: next_id,
                state: DataKeyState::Active,
                wrapped_key: Some(wrap_dek(&guard.kek, next_id, &new_dek)?),
                fingerprint: fp.clone(),
                created_at_secs: now,
                retired_at_secs: None,
                invocations: 0,
            });
            manifest.active_key_id = next_id;
            manifest.reencrypt_cursor = Some(Vec::new());
            manifest.reencrypt_values_done = 0;
            manifest.reencrypt_values_total = 0;
            (next_id, manifest)
        };
        store(&manifest)?;
        let mut guard = self.envelope.write();
        for rt in guard.keys.values_mut() {
            if rt.state == DataKeyState::Active {
                rt.state = DataKeyState::Retiring;
            }
        }
        guard.keys.insert(
            next_id,
            RuntimeDataKey {
                key_id: next_id,
                state: DataKeyState::Active,
                key: Some(new_dek),
                fingerprint: fp,
                created_at_secs: now,
                retired_at_secs: None,
                nonces: CounterNonceGenerator::new(0),
            },
        );
        guard.active_key_id = next_id;
        guard.envelope_enabled = true;
        guard.reencrypt_cursor = Some(Vec::new());
        guard.reencrypt_values_done = 0;
        guard.reencrypt_values_total = 0;
        Ok((next_id, manifest))
    }

    /// Update resumable re-encryption progress and retire any `Retiring` DEK with 0 remaining
    /// values on disk once a full pass completes (`cursor == None`).
    pub fn update_reencrypt_progress(
        &self,
        cursor: Option<Vec<u8>>,
        done: u64,
        total: u64,
        on_disk_counts: Option<&BTreeMap<u16, u64>>,
    ) -> Result<EnvelopeManifest> {
        self.update_reencrypt_progress_stored(cursor, done, total, on_disk_counts, |_| Ok(()))
    }

    /// [`Self::update_reencrypt_progress`], where `store` makes the manifest durable.
    pub(crate) fn update_reencrypt_progress_stored(
        &self,
        cursor: Option<Vec<u8>>,
        done: u64,
        total: u64,
        on_disk_counts: Option<&BTreeMap<u16, u64>>,
        store: impl FnOnce(&EnvelopeManifest) -> Result<()>,
    ) -> Result<EnvelopeManifest> {
        let _storing = self.storing.lock();
        let mut guard = self.envelope.write();
        guard.reencrypt_cursor = cursor.clone();
        guard.reencrypt_values_done = done;
        guard.reencrypt_values_total = total;
        if cursor.is_none() {
            if let Some(counts) = on_disk_counts {
                let now = now_unix_secs();
                for (&id, rt) in &mut guard.keys {
                    if rt.state == DataKeyState::Retiring && counts.get(&id).copied().unwrap_or(0) == 0 {
                        // The key stays: backups of releases up to 5.5.0 are sealed under it.
                        rt.state = DataKeyState::Retired;
                        rt.retired_at_secs = Some(now);
                    }
                }
            }
        }
        let manifest = guard.export_manifest()?;
        drop(guard);
        store(&manifest)?;
        Ok(manifest)
    }

    /// Read current resumable re-encryption cursor (`Some(cursor)` while re-encryption is active).
    pub fn reencrypt_cursor(&self) -> Option<Vec<u8>> {
        self.envelope.read().reencrypt_cursor.clone()
    }

    /// Snapshot status rows for `hdb_encryption_status` and Prometheus `/metrics`.
    pub fn encryption_status(&self, on_disk_counts: &BTreeMap<u16, u64>) -> Vec<EncryptionKeyStatus> {
        let guard = self.envelope.read();
        let now = now_unix_secs();
        let kek_fp = key_fingerprint(&guard.kek);
        let warn_invocations = ((GCM_INVOCATION_BOUND as f64) * guard.warn_fraction) as u64;
        let max_age_secs = guard.rotation_interval_days.saturating_mul(86_400);
        let pct = if guard.reencrypt_cursor.is_none() {
            100u8
        } else {
            guard
                .reencrypt_values_done
                .saturating_mul(100)
                .checked_div(guard.reencrypt_values_total)
                .map_or(0u8, |v| v.min(99) as u8)
        };

        guard
            .keys
            .values()
            .map(|rt| {
                let inv = rt.nonces.invocations();
                let age_due = max_age_secs > 0 && now.saturating_sub(rt.created_at_secs) >= max_age_secs;
                let inv_due = inv >= warn_invocations.max(1);
                EncryptionKeyStatus {
                    key_id: rt.key_id,
                    state: rt.state.as_str().to_string(),
                    fingerprint: rt.fingerprint.clone(),
                    created_at_secs: rt.created_at_secs,
                    retired_at_secs: rt.retired_at_secs,
                    invocations: inv,
                    values_on_disk: on_disk_counts.get(&rt.key_id).copied().unwrap_or(0),
                    reencrypt_percent: pct,
                    rotation_due: rt.state == DataKeyState::Active && (age_due || inv_due),
                    kek_fingerprint: kek_fp.clone(),
                }
            })
            .collect()
    }

    /// Get the key source (for auditing)
    pub fn source(&self) -> &KeySource {
        &self.source
    }

    /// Generate a new random key (for key rotation or initial setup)
    pub fn generate_random() -> Self {
        let key: EncryptionKey = rand::random();

        Self {
            key: Zeroizing::new(key),
            previous_key: None,
            source: KeySource::Environment("generated".to_string()),
            rotation_metadata: None,
            envelope: RwLock::new(EnvelopeRuntime::new_initial(key)),
            storing: Mutex::new(()),
        }
    }

    /// Export key as hex string (use carefully!)
    pub fn export_as_hex(&self) -> String {
        hex::encode(&self.key)
    }

    /// Rotate to a new key
    ///
    /// This performs the following:
    /// 1. Stores current key as previous key (for legacy data decryption)
    /// 2. Sets the new key as active
    /// 3. Records rotation metadata with timestamp
    ///
    /// Note: The actual data re-encryption must be handled by the caller
    /// (requires iterating through all data and re-encrypting with new key)
    ///
    /// Spec R1 §3 (plan §D5): crate-private — a store's key is rotated only
    /// through `StorageEngine::rotate_encryption_key`, which computes the
    /// store's own [`KeyRotationStanding`] (and refuses while nothing
    /// re-encrypts the sealed values, so nothing calls this yet). It fails
    /// closed on that standing too, and nothing changes when it refuses.
    #[cfg_attr(not(test), allow(dead_code))]
    pub(crate) fn rotate(&mut self, new_key: EncryptionKey, standing: &KeyRotationStanding) -> Result<()> {
        use chrono::Utc;

        if let Some(reason) = standing.refusal() {
            return Err(Error::encryption(reason));
        }

        // Generate key IDs (SHA256 hashes of keys)
        let old_key_id = Self::compute_key_id(&self.key);
        let new_key_id = Self::compute_key_id(&new_key);

        // Store current key as backup for legacy data decryption
        self.previous_key = Some(self.key.clone());

        // Activate new key
        self.key = Zeroizing::new(new_key);

        // Record rotation metadata
        self.rotation_metadata = Some(KeyRotationMetadata {
            rotated_at: Utc::now().to_rfc3339(),
            previous_key_id: old_key_id,
            current_key_id: new_key_id,
            status: "completed".to_string(),
        });

        Ok(())
    }

    /// Compute a key ID (hash) for audit purposes
    fn compute_key_id(key: &EncryptionKey) -> String {
        use sha2::{Digest, Sha256};

        let mut hasher = Sha256::new();
        hasher.update(key);
        let result = hasher.finalize();

        hex::encode(result.get(0..8).unwrap_or(&result)) // Use first 64 bits for ID
    }

    /// Get previous key for legacy data decryption during rotation
    pub fn previous_key(&self) -> Option<&EncryptionKey> {
        self.previous_key.as_ref().map(|k| &**k)
    }

    /// Get rotation metadata
    pub fn rotation_metadata(&self) -> Option<&KeyRotationMetadata> {
        self.rotation_metadata.as_ref()
    }
}

// Ensure key is zeroed when dropped
impl Drop for KeyManager {
    fn drop(&mut self) {
        // Zeroizing handles zeroing automatically
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn test_generate_random_key() {
        let km = KeyManager::generate_random();
        assert_eq!(km.key().len(), 32);
    }

    #[test]
    fn test_from_password() {
        let password = "test_password_123";
        let salt = b"random_salt_1234";

        let km = KeyManager::from_password(password, salt).expect("Failed to create key manager from password");

        assert_eq!(km.key().len(), 32);
    }

    #[test]
    fn test_parse_hex_key() {
        let hex_key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        let key = KeyManager::parse_hex_key(hex_key).expect("Failed to parse hex key");

        assert_eq!(key.len(), 32);
        assert_eq!(key[0], 0x01);
        assert_eq!(key[1], 0x23);
    }

    #[test]
    fn test_export_as_hex() {
        let km = KeyManager::generate_random();
        let hex = km.export_as_hex();

        assert_eq!(hex.len(), 64);

        // Verify it's valid hex
        let _parsed = KeyManager::parse_hex_key(&hex).expect("Failed to parse exported hex");
    }

    /// Spec R1 §3: rotation is refused on a physical standby, on a primary
    /// with standbys registered (naming them) and on a primary serving its
    /// replication port; the key is unchanged by a refusal. An unreplicated
    /// dataset rotates as before.
    #[test]
    fn rotation_is_refused_while_it_would_strand_a_physical_standby() {
        let new_key: EncryptionKey = [7; 32];
        for (standing, needle) in [
            (KeyRotationStanding::physical_standby(), "is a physical standby"),
            (
                KeyRotationStanding::primary_with_standbys(vec![
                    "node a at 10.0.0.2:41000 (streaming)".to_string(),
                    "node b at 10.0.0.3:41000 (bootstrapping)".to_string(),
                ]),
                "serves 2 physical standby(s) — node a at 10.0.0.2:41000 (streaming); node b",
            ),
            (
                KeyRotationStanding::primary_with_standbys(Vec::new()),
                "serves its replication port",
            ),
            (
                KeyRotationStanding::primary_serving_replication(),
                "serves its replication port",
            ),
        ] {
            let mut km = KeyManager::generate_random();
            let before = *km.key();
            let error = km.rotate(new_key, &standing).unwrap_err().to_string();
            assert!(error.contains(needle), "{error}");
            assert!(error.contains("recover --from-primary --full --replace"), "{error}");
            assert_eq!(*km.key(), before, "a refused rotation changes nothing");
            assert!(km.previous_key().is_none());
            assert!(km.rotation_metadata().is_none());
        }
        let mut km = KeyManager::generate_random();
        let before = *km.key();
        assert!(KeyRotationStanding::unreplicated().refusal().is_none());
        km.rotate(new_key, &KeyRotationStanding::unreplicated()).unwrap();
        assert_eq!(*km.key(), new_key);
        assert_eq!(km.previous_key(), Some(&before));
    }

    /// A rotation whose manifest cannot be stored changes no key in use.
    #[test]
    fn a_rotation_that_is_not_stored_changes_nothing() {
        let km = KeyManager::from_key(&[1; 32]);
        let standing = KeyRotationStanding::unreplicated();
        let full = |_: &EnvelopeManifest| Err(Error::storage("disk full"));
        let before = (km.kek_fingerprint(), km.active_data_key().unwrap());
        km.rotate_kek_stored(None, [2; 32], &standing, full).unwrap_err();
        km.rotate_data_key_stored(&standing, full).unwrap_err();
        assert_eq!((km.kek_fingerprint(), km.active_data_key().unwrap()), before);
        assert!(!km.envelope_enabled());
        assert!(km.reencrypt_cursor().is_none());

        // Stored, both are in use, and the manifest opens with the new key.
        km.rotate_kek_stored(None, [2; 32], &standing, |_| Ok(())).unwrap();
        let (id, manifest) = km.rotate_data_key_stored(&standing, |_| Ok(())).unwrap();
        assert_eq!((id, km.active_key_id()), (1, 1));
        let reopened = KeyManager::from_key(&[2; 32]);
        reopened.load_envelope_manifest(manifest).unwrap();
        assert_eq!(reopened.active_data_key().unwrap(), km.active_data_key().unwrap());
        assert_eq!(reopened.data_key_by_id(0), Some([1; 32]));
    }

    /// A data key without values left is retired, and still in the manifest for older backups.
    #[test]
    fn a_retired_data_key_stays_in_the_keyring() {
        let km = KeyManager::from_key(&[1; 32]);
        let standing = KeyRotationStanding::unreplicated();
        km.rotate_data_key(&standing).unwrap();
        let (_, first) = km.active_data_key().unwrap();
        km.rotate_data_key(&standing).unwrap();
        let manifest = km
            .update_reencrypt_progress(None, 0, 0, Some(&BTreeMap::new()))
            .unwrap();
        let states: Vec<_> = manifest.keys.iter().map(|key| key.state).collect();
        assert_eq!(
            states,
            [DataKeyState::Retired, DataKeyState::Retired, DataKeyState::Active]
        );
        let reopened = KeyManager::from_key(&[1; 32]);
        reopened.load_envelope_manifest(manifest).unwrap();
        assert_eq!(reopened.data_key_by_id(1), Some(first));
    }

    #[test]
    fn test_load_from_env() {
        let hex_key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        std::env::set_var("TEST_HELIOSDB_KEY", hex_key);

        let key = KeyManager::load_from_env("TEST_HELIOSDB_KEY").expect("Failed to load key from env");

        assert_eq!(key.len(), 32);

        std::env::remove_var("TEST_HELIOSDB_KEY");
    }

    #[test]
    fn test_key_manager_from_env_source() {
        let hex_key = "0123456789abcdef0123456789abcdef0123456789abcdef0123456789abcdef";
        std::env::set_var("TEST_HELIOSDB_KEY_2", hex_key);

        let source = KeySource::Environment("TEST_HELIOSDB_KEY_2".to_string());
        let km = KeyManager::from_source(&source).expect("Failed to create key manager from source");

        assert_eq!(km.key().len(), 32);

        std::env::remove_var("TEST_HELIOSDB_KEY_2");
    }
}
