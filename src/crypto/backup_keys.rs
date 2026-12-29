//! The keys of backups and archived log segments.
//!
//! Each carries a random key of its own, wrapped under the key-encryption key that was configured
//! when it was made, with that key's fingerprint. That one key opens it, whatever has happened to
//! the database's data keys since. A backup carries its key a second time, wrapped under the active
//! data key: the database it was made from opens it also after its key-encryption key was rotated.
//!
//! Releases up to 5.5.0 sealed a backup under the active data key itself, which after a rotation
//! exists only in the keyring of the source directory. [`BackupKeyring`] opens those too.

use aes_gcm::aead::{Aead, KeyInit, Payload};
use aes_gcm::{Aes256Gcm, Nonce as AesNonce};
use zeroize::Zeroizing;

use super::envelope::{
    derive_backup_key_from_dek, is_sealed_backup_stream, key_fingerprint, open_chunks, seal_chunks,
    try_decrypt_envelope_inner, BACKUP_CHUNK_SIZE, BACKUP_STREAM_MAGIC,
};
use super::{DecryptAttempt, EncryptionKey, Nonce};
use crate::{Error, Result};

/// Header mode: sealed under a data key (releases up to 5.5.0).
const MODE_DATA_KEY: u8 = 1;
/// Header mode: sealed under a passphrase.
const MODE_PASSPHRASE: u8 = 2;
/// Header mode: sealed under a key of its own. Older releases refuse it as "Unsupported sealed backup key mode 3".
pub(super) const MODE_WRAPPED_KEY: u8 = 3;
/// Version of a [`MODE_WRAPPED_KEY`] header, in the two bytes that hold a key id in the other modes.
const HEADER_VERSION: u16 = 1;

/// `magic(8) || mode(1) || key id or version(2)`
const PREFIX_LEN: usize = 11;
const SALT_LEN: usize = 16;
const FINGERPRINT_LEN: usize = 16;
/// `fingerprint of the key-encryption key(16, hex) || nonce(12) || key(32) || tag(16)`
pub(crate) const WRAPPED_KEY_LEN: usize = FINGERPRINT_LEN + 12 + 32 + 16;
/// A [`MODE_WRAPPED_KEY`] header: the key wrapped under the key-encryption key, then under the data key.
const HEADER_LEN: usize = PREFIX_LEN + 2 * WRAPPED_KEY_LEN;
/// Enough of a sealed backup for [`BackupKeyring::first_chunk`].
pub(crate) const HEAD_LEN: usize = HEADER_LEN + 4 + 12 + BACKUP_CHUNK_SIZE + 16;

const BACKUP_KEY_DOMAIN: &[u8] = b"heliosdb-backup-key-wrap-v1:";
const BACKUP_DATA_KEY_DOMAIN: &[u8] = b"heliosdb-backup-data-key-wrap-v1:";

/// What seals the chunks of a [`MODE_WRAPPED_KEY`] backup: its key, bound to every byte of the header.
fn chunk_key(key: &EncryptionKey, header: &[u8]) -> Zeroizing<EncryptionKey> {
    let mut hasher = blake3::Hasher::new_derive_key("heliosdb-nano backup chunk key v1");
    hasher.update(key);
    hasher.update(header);
    Zeroizing::new(*hasher.finalize().as_bytes())
}

/// A new random key, and that key wrapped under `kek`. `domain` separates the uses of `kek`;
/// `context` is what else the wrapping authenticates.
pub(crate) fn wrap_new_key(
    kek: &EncryptionKey,
    domain: &[u8],
    context: &[u8],
) -> Result<(Zeroizing<EncryptionKey>, Vec<u8>)> {
    let key: Zeroizing<EncryptionKey> = Zeroizing::new(rand::random());
    let wrapped = wrap_key(kek, domain, context, &key)?;
    Ok((key, wrapped))
}

fn wrap_key(kek: &EncryptionKey, domain: &[u8], context: &[u8], key: &EncryptionKey) -> Result<Vec<u8>> {
    let mut wrapped = key_fingerprint(kek).into_bytes();
    let aad = [domain, context, &wrapped].concat();
    let nonce: Nonce = rand::random();
    let sealed = Aes256Gcm::new(kek.into())
        .encrypt(
            AesNonce::from_slice(&nonce),
            Payload {
                msg: key.as_slice(),
                aad: &aad,
            },
        )
        .map_err(|e| Error::encryption(format!("Failed to wrap a backup key: {e}")))?;
    wrapped.extend_from_slice(&nonce);
    wrapped.extend_from_slice(&sealed);
    Ok(wrapped)
}

/// Unwrap what [`wrap_new_key`] wrapped. `what` names it in the error, which gives the fingerprints of
/// the key it needs and of `kek`.
pub(crate) fn unwrap_key(
    kek: &EncryptionKey,
    domain: &[u8],
    context: &[u8],
    wrapped: &[u8],
    what: &str,
) -> Result<Zeroizing<EncryptionKey>> {
    let (fingerprint, sealed) = wrapped.split_at(FINGERPRINT_LEN.min(wrapped.len()));
    let aad = [domain, context, fingerprint].concat();
    if let DecryptAttempt::Authenticated(plain) = try_decrypt_envelope_inner(kek, &aad, sealed) {
        let plain = Zeroizing::new(plain);
        if let Ok(key) = EncryptionKey::try_from(plain.as_slice()) {
            return Ok(Zeroizing::new(key));
        }
    }
    let configured = key_fingerprint(kek);
    let needed = std::str::from_utf8(fingerprint).unwrap_or_default();
    if needed.len() == FINGERPRINT_LEN && needed.bytes().all(|b| b.is_ascii_hexdigit()) && needed != configured {
        return Err(Error::encryption(format!(
            "{what} needs the key-encryption key with fingerprint {needed}; the configured one is {configured}"
        )));
    }
    Err(Error::encryption(format!(
        "{what} is damaged: the key in its header does not open with the key-encryption key with fingerprint \
         {configured}"
    )))
}

/// The keys a database seals its backups with, and opens backups with.
#[derive(Clone)]
pub struct BackupKeyring {
    /// Wraps the key of every new backup.
    kek: Zeroizing<EncryptionKey>,
    /// The active data key first. What a backup of a release up to 5.5.0 may be sealed under.
    data_keys: Vec<Zeroizing<EncryptionKey>>,
    /// Data keys that a release up to 5.5.0 retired, of which only the record is left.
    erased: usize,
    has_source: bool,
}

impl std::fmt::Debug for BackupKeyring {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(
            f,
            "BackupKeyring({}, {} data keys)",
            self.fingerprint(),
            self.data_keys.len()
        )
    }
}

impl BackupKeyring {
    /// The keyring of one key: an explicit one, or the configured key of a database that never rotated.
    pub fn from_key(key: EncryptionKey) -> Self {
        Self::new(Zeroizing::new(key), Vec::new(), 0)
    }

    pub(super) fn new(
        kek: Zeroizing<EncryptionKey>,
        mut data_keys: Vec<Zeroizing<EncryptionKey>>,
        erased: usize,
    ) -> Self {
        // Before its first rotation a database's only data key is the configured key itself.
        data_keys.push(kek.clone());
        Self {
            kek,
            data_keys,
            erased,
            has_source: false,
        }
    }

    /// Also open backups with the data keys of the directory they were made from.
    #[must_use]
    pub fn with_data_keys_of(mut self, source: &Self) -> Self {
        self.data_keys.extend(source.data_keys.iter().cloned());
        self.erased = self.erased.saturating_add(source.erased);
        self.has_source = true;
        self
    }

    /// Fingerprint of the key-encryption key, as `hdb_encryption_status` shows it.
    pub fn fingerprint(&self) -> String {
        key_fingerprint(&self.kek)
    }

    /// Seal a backup under a new key of its own.
    pub fn seal(&self, plaintext: &[u8]) -> Result<Vec<u8>> {
        let mut out = Vec::with_capacity(plaintext.len().saturating_add(HEAD_LEN));
        out.extend_from_slice(BACKUP_STREAM_MAGIC);
        out.push(MODE_WRAPPED_KEY);
        out.extend_from_slice(&HEADER_VERSION.to_le_bytes());
        let (key, wrapped) = wrap_new_key(&self.kek, BACKUP_KEY_DOMAIN, &out)?;
        let data_key = self.data_keys.first().unwrap_or(&self.kek);
        let by_data_key = wrap_key(data_key, BACKUP_DATA_KEY_DOMAIN, &out, &key)?;
        out.extend_from_slice(&wrapped);
        out.extend_from_slice(&by_data_key);
        seal_chunks(&chunk_key(&key, &out), MODE_WRAPPED_KEY, HEADER_VERSION, plaintext, out)
    }

    /// Open and authenticate a whole sealed backup.
    pub fn open(&self, sealed: &[u8]) -> Result<Vec<u8>> {
        let head = self.read_head(sealed)?;
        open_chunks(sealed, head.len, &head.key, head.mode, head.slot)
    }

    /// Whether this keyring opens the backup that begins with `head` ([`HEAD_LEN`] bytes, or all of it):
    /// its first 64 KiB in the clear.
    pub fn first_chunk(&self, head: &[u8]) -> Result<Vec<u8>> {
        let parsed = self.read_head(head)?;
        parsed.first_chunk(head).ok_or_else(|| {
            Error::encryption("the backup is damaged: its first chunk does not open with the key in its header")
        })
    }

    fn read_head(&self, sealed: &[u8]) -> Result<Head> {
        let truncated = || Error::encryption("not a sealed backup, or its header is truncated");
        let (Some(prefix), true) = (sealed.get(..PREFIX_LEN), is_sealed_backup_stream(sealed)) else {
            return Err(truncated());
        };
        let &[.., mode, low, high] = prefix else {
            return Err(truncated());
        };
        let slot = u16::from_le_bytes([low, high]);
        match mode {
            MODE_WRAPPED_KEY if slot == HEADER_VERSION => {
                let header = sealed.get(..HEADER_LEN).ok_or_else(truncated)?;
                let (_, wrapped) = header.split_at(PREFIX_LEN);
                let (by_kek, by_data_key) = wrapped.split_at(WRAPPED_KEY_LEN);
                let key =
                    unwrap_key(&self.kek, BACKUP_KEY_DOMAIN, prefix, by_kek, "this backup").or_else(|refused| {
                        self.data_keys
                            .iter()
                            .find_map(|key| {
                                unwrap_key(key, BACKUP_DATA_KEY_DOMAIN, prefix, by_data_key, "this backup").ok()
                            })
                            .ok_or(refused)
                    })?;
                Ok(Head {
                    key: chunk_key(&key, header),
                    mode,
                    slot,
                    len: HEADER_LEN,
                })
            }
            MODE_DATA_KEY => {
                let len = PREFIX_LEN + SALT_LEN;
                let salt = sealed.get(PREFIX_LEN..len).ok_or_else(truncated)?;
                let salt = <[u8; SALT_LEN]>::try_from(salt).map_err(|_| truncated())?;
                self.data_keys
                    .iter()
                    .map(|data_key| Head {
                        key: Zeroizing::new(derive_backup_key_from_dek(data_key, &salt)),
                        mode,
                        slot,
                        len,
                    })
                    .find(|head| head.first_chunk(sealed).is_some())
                    .ok_or_else(|| self.no_data_key())
            }
            MODE_PASSPHRASE => Err(Error::encryption(
                "this backup is sealed with a passphrase, which was not given",
            )),
            _ => Err(Error::encryption(format!(
                "this backup has key mode {mode}, version {slot}, which this release does not know: use the release \
                 that made it, or a newer one"
            ))),
        }
    }

    fn no_data_key(&self) -> Error {
        let missing = if self.has_source {
            format!(
                "The keyring of the source directory does not hold it either ({} retired data key(s) no longer \
                 exist)",
                self.erased
            )
        } else {
            "If it was made after a key rotation, its data key is in the keyring of the directory it was made from, \
             which was not given (`--source-data-dir`)"
                .to_string()
        };
        Error::encryption(format!(
            "this backup of a release up to 5.5.0 is sealed under a data key that the configured key (fingerprint {}) \
             does not provide. {missing}. If it was made before the first rotation, it needs the key configured then. \
             A damaged file is refused in the same way",
            self.fingerprint()
        ))
    }
}

/// A sealed backup's header, and the key its chunks open with.
struct Head {
    key: Zeroizing<EncryptionKey>,
    mode: u8,
    slot: u16,
    len: usize,
}

impl Head {
    /// The first chunk opened, or nothing for a backup that holds none; `None` when it does not open.
    fn first_chunk(&self, sealed: &[u8]) -> Option<Vec<u8>> {
        let chunks = sealed.get(self.len..)?;
        let (size, rest) = chunks.split_first_chunk::<4>()?;
        let size = u32::from_le_bytes(*size) as usize;
        // The end of the stream has size 0, an empty plaintext and its own index.
        let (size, index) = if size == 0 { (16, u64::MAX) } else { (size, 0) };
        let mut aad = sealed.get(..PREFIX_LEN)?.to_vec();
        aad.extend_from_slice(&index.to_be_bytes());
        match try_decrypt_envelope_inner(&self.key, &aad, rest.get(..size.checked_add(12)?)?) {
            DecryptAttempt::Authenticated(plain) => Some(plain),
            DecryptAttempt::Unauthenticated => None,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::indexing_slicing)]
mod tests {
    use super::*;
    use crate::crypto::envelope::{encrypt_backup_stream_with_key, seal_backup_stream};

    #[test]
    fn a_backup_opens_with_its_key_encryption_key_alone_and_names_it_otherwise() {
        let old = BackupKeyring::from_key([1; 32]);
        let new = BackupKeyring::from_key([2; 32]);
        for plain in [Vec::new(), vec![7; 100], vec![8; 3 * BACKUP_CHUNK_SIZE + 5]] {
            let sealed = old.seal(&plain).unwrap();
            assert_eq!(old.open(&sealed).unwrap(), plain);
            let head = &sealed[..sealed.len().min(HEAD_LEN)];
            assert_eq!(
                old.first_chunk(head).unwrap(),
                plain[..plain.len().min(BACKUP_CHUNK_SIZE)]
            );
            let refused = new.first_chunk(head).unwrap_err().to_string();
            assert!(refused.contains(&old.fingerprint()), "{refused}");
            assert!(refused.contains(&new.fingerprint()), "{refused}");
        }
        assert_ne!(
            old.seal(b"x").unwrap()[PREFIX_LEN..HEADER_LEN],
            old.seal(b"x").unwrap()[PREFIX_LEN..HEADER_LEN]
        );
    }

    #[test]
    fn every_altered_header_byte_and_every_cut_is_refused() {
        let keys = BackupKeyring::from_key([3; 32]);
        let sealed = keys.seal(b"rows").unwrap();
        for at in 0..sealed.len() {
            let mut altered = sealed.clone();
            altered[at] ^= 1;
            assert!(keys.open(&altered).is_err(), "byte {at}");
            assert!(keys.open(&sealed[..at]).is_err(), "cut at {at}");
            assert!(
                at >= HEADER_LEN || keys.first_chunk(&altered).is_err(),
                "header byte {at}"
            );
        }
    }

    /// The database a backup was made from opens it with the data key it had then, whatever its
    /// key-encryption key is now; a stranger with neither key does not.
    #[test]
    fn a_backup_opens_with_the_data_key_of_its_database() {
        let ring = |kek: u8, keys: &[u8]| {
            let keys = keys.iter().map(|k| Zeroizing::new([*k; 32])).collect();
            BackupKeyring::new(Zeroizing::new([kek; 32]), keys, 0)
        };
        let sealed = ring(1, &[5, 1]).seal(b"rows").unwrap();
        assert_eq!(ring(3, &[6, 5, 1]).open(&sealed).unwrap(), b"rows");
        let source = ring(3, &[6]).with_data_keys_of(&ring(4, &[5]));
        assert_eq!(source.open(&sealed).unwrap(), b"rows");
        let refused = ring(3, &[6, 1]).open(&sealed).unwrap_err().to_string();
        assert!(refused.contains(&key_fingerprint(&[1; 32])), "{refused}");
        assert!(refused.contains(&key_fingerprint(&[3; 32])), "{refused}");
    }

    #[test]
    fn an_older_backup_opens_with_any_data_key_of_the_ring_or_of_its_source() {
        let mut sealed = Vec::new();
        encrypt_backup_stream_with_key(&mut &b"rows"[..], &mut sealed, &[9; 32]).unwrap();
        let ring = |keys: &[u8]| {
            let keys = keys.iter().map(|k| Zeroizing::new([*k; 32])).collect();
            BackupKeyring::new(Zeroizing::new([1; 32]), keys, 1)
        };
        assert_eq!(ring(&[5, 9, 6]).open(&sealed).unwrap(), b"rows");
        let without = ring(&[5]).open(&sealed).unwrap_err().to_string();
        assert!(without.contains("--source-data-dir"), "{without}");
        let source = ring(&[5]).with_data_keys_of(&ring(&[9]));
        assert_eq!(source.open(&sealed).unwrap(), b"rows");
        let gone = ring(&[5])
            .with_data_keys_of(&ring(&[6]))
            .open(&sealed)
            .unwrap_err()
            .to_string();
        assert!(gone.contains("source directory does not hold it"), "{gone}");
    }

    #[test]
    fn other_modes_and_newer_headers_are_named() {
        let keys = BackupKeyring::from_key([3; 32]);
        let refused = |sealed: &[u8]| keys.open(sealed).unwrap_err().to_string();
        let passphrase = seal_backup_stream(b"rows", None, Some("a passphrase")).unwrap();
        assert!(refused(&passphrase).contains("passphrase"));
        let mut newer = keys.seal(b"rows").unwrap();
        newer[9] = 2;
        assert!(refused(&newer).contains("version 2"));
        newer[8] = 4;
        assert!(refused(&newer).contains("key mode 4"));
    }

    #[test]
    fn the_keyring_never_prints_a_key() {
        let shown = format!("{:?}", BackupKeyring::from_key([0xab; 32]));
        assert!(!shown.contains("abab") && !shown.contains("171"), "{shown}");
    }
}
