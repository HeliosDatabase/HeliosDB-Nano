#![forbid(unsafe_code)]
//! Ed25519 receipt signing (reusing `ring` under `ring-crypto`) and SHA-256 dev mode.

use sha2::{Digest, Sha256};
use subtle::ConstantTimeEq;

use super::core::error::OadsError;
use super::core::spectx::{DataPrManifest, SignMode};
use super::core::traits::OadsReceiptSigner;

#[cfg(feature = "ring-crypto")]
use ring::signature::{Ed25519KeyPair, KeyPair, UnparsedPublicKey, ED25519};

pub struct DprSigner {
    #[cfg(feature = "ring-crypto")]
    keypair: Ed25519KeyPair,
    #[cfg(feature = "ring-crypto")]
    public_key_bytes: Vec<u8>,
    approval_pubkey: Option<Vec<u8>>,
    approval_hmac_key: Option<Vec<u8>>,
}

impl DprSigner {
    /// Load signing key from `HELIOS_SPECTRX_SIGNING_KEY` (hex/base64 PKCS#8) or generate
    /// an ephemeral node Ed25519 keypair. Zero panics on missing/malformed env vars.
    pub fn from_env_or_generate() -> Self {
        let approval_pubkey = std::env::var("HELIOS_SPECTRX_APPROVAL_PUBKEY")
            .ok()
            .and_then(|s| decode_hex_or_b64(&s));
        let approval_hmac_key = std::env::var("HELIOS_SPECTRX_APPROVAL_KEY")
            .ok()
            .filter(|s| !s.is_empty())
            .map(|s| s.into_bytes());

        #[cfg(feature = "ring-crypto")]
        {
            let loaded = std::env::var("HELIOS_SPECTRX_SIGNING_KEY")
                .ok()
                .and_then(|s| decode_hex_or_b64(&s))
                .and_then(|pkcs8| Ed25519KeyPair::from_pkcs8(&pkcs8).ok());
            let keypair = match loaded {
                Some(kp) => kp,
                None => {
                    let rng = ring::rand::SystemRandom::new();
                    let pkcs8 = Ed25519KeyPair::generate_pkcs8(&rng).ok();
                    pkcs8
                        .and_then(|doc| Ed25519KeyPair::from_pkcs8(doc.as_ref()).ok())
                        .unwrap_or_else(fallback_deterministic_keypair)
                }
            };
            let public_key_bytes = keypair.public_key().as_ref().to_vec();
            Self {
                keypair,
                public_key_bytes,
                approval_pubkey,
                approval_hmac_key,
            }
        }
        #[cfg(not(feature = "ring-crypto"))]
        {
            Self {
                approval_pubkey,
                approval_hmac_key,
            }
        }
    }

    /// Hex-encoded Ed25519 public key (empty string when `ring-crypto` is disabled).
    #[must_use]
    pub fn public_key_hex(&self) -> String {
        #[cfg(feature = "ring-crypto")]
        {
            hex::encode(&self.public_key_bytes)
        }
        #[cfg(not(feature = "ring-crypto"))]
        {
            String::new()
        }
    }

    /// Derive a node-scoped HMAC secret for `X-Trust-Envelope` and `DataLease` tokens.
    #[must_use]
    pub fn hmac_secret(&self) -> Vec<u8> {
        if let Some(ref k) = self.approval_hmac_key {
            return k.clone();
        }
        #[cfg(feature = "ring-crypto")]
        {
            let mut h = Sha256::new();
            h.update(b"helios-oads-hmac-v1:");
            h.update(&self.public_key_bytes);
            h.finalize().to_vec()
        }
        #[cfg(not(feature = "ring-crypto"))]
        {
            let mut h = Sha256::new();
            h.update(b"helios-oads-hmac-dev-v1");
            h.finalize().to_vec()
        }
    }

    /// Sign an arbitrary digest string with the node Ed25519 key (used by tests/operators).
    #[cfg(feature = "ring-crypto")]
    #[must_use]
    pub fn sign_approval_token(&self, manifest_sha256: &str) -> String {
        let sig = self.keypair.sign(manifest_sha256.as_bytes());
        hex::encode(sig.as_ref())
    }
}

impl Default for DprSigner {
    fn default() -> Self {
        Self::from_env_or_generate()
    }
}

impl OadsReceiptSigner for DprSigner {
    fn sign_manifest(&self, manifest: &mut DataPrManifest, mode: SignMode) -> Result<(), OadsError> {
        let use_ed25519 = matches!(mode, SignMode::Ed25519) && cfg!(feature = "ring-crypto");
        manifest.signature_alg = if use_ed25519 {
            "ed25519".to_string()
        } else {
            "none".to_string()
        };
        manifest.public_key_hex = None;
        manifest.signature_hex = None;
        manifest.manifest_sha256 = None;
        manifest.digest = None;

        let canonical = manifest.canonical_unsigned_json()?;
        let mut h = Sha256::new();
        h.update(canonical.as_bytes());
        let digest = h.finalize();
        let digest_hex = hex::encode(digest);
        manifest.digest = Some(format!("sha256:{digest_hex}"));
        manifest.manifest_sha256 = Some(digest_hex);

        #[cfg(feature = "ring-crypto")]
        if use_ed25519 {
            let sig = self.keypair.sign(&digest);
            manifest.public_key_hex = Some(hex::encode(&self.public_key_bytes));
            manifest.signature_hex = Some(hex::encode(sig.as_ref()));
        }
        Ok(())
    }

    fn verify_manifest(&self, manifest: &DataPrManifest) -> Result<bool, OadsError> {
        let canonical = manifest.canonical_unsigned_json()?;
        let mut h = Sha256::new();
        h.update(canonical.as_bytes());
        let digest = h.finalize();
        let expected_hex = hex::encode(digest);

        let Some(recorded_hex) = manifest.manifest_sha256.as_deref() else {
            return Ok(false);
        };
        if recorded_hex.as_bytes().ct_eq(expected_hex.as_bytes()).unwrap_u8() != 1 {
            return Ok(false);
        }

        if manifest.signature_alg.eq_ignore_ascii_case("none") {
            return Ok(true);
        }
        if !manifest.signature_alg.eq_ignore_ascii_case("ed25519") {
            return Ok(false);
        }

        #[cfg(feature = "ring-crypto")]
        {
            let (Some(pub_hex), Some(sig_hex)) =
                (manifest.public_key_hex.as_deref(), manifest.signature_hex.as_deref())
            else {
                return Ok(false);
            };
            let (Ok(pub_bytes), Ok(sig_bytes)) = (hex::decode(pub_hex), hex::decode(sig_hex)) else {
                return Ok(false);
            };
            let pk = UnparsedPublicKey::new(&ED25519, pub_bytes);
            Ok(pk.verify(&digest, &sig_bytes).is_ok())
        }
        #[cfg(not(feature = "ring-crypto"))]
        {
            Ok(false)
        }
    }

    fn verify_approval_token(&self, manifest_sha256: &str, token: &str) -> bool {
        let trimmed = token.trim();
        if trimmed.is_empty() || manifest_sha256.is_empty() {
            return false;
        }
        // 1. Check optional HMAC-SHA256 shared approval key (constant-time).
        if let Some(ref key) = self.approval_hmac_key {
            let expected = hmac_sha256_hex(key, manifest_sha256.as_bytes());
            if expected.as_bytes().ct_eq(trimmed.as_bytes()).unwrap_u8() == 1 {
                return true;
            }
        }
        // 2. Check detached Ed25519 signature under configured approval pubkey or node pubkey.
        #[cfg(feature = "ring-crypto")]
        {
            if let Ok(sig_bytes) = hex::decode(trimmed) {
                let pub_slice = self.approval_pubkey.as_deref().unwrap_or(&self.public_key_bytes);
                let pk = UnparsedPublicKey::new(&ED25519, pub_slice);
                if pk.verify(manifest_sha256.as_bytes(), &sig_bytes).is_ok() {
                    return true;
                }
            }
        }
        let _ = &self.approval_pubkey;
        false
    }
}

fn decode_hex_or_b64(raw: &str) -> Option<Vec<u8>> {
    use base64::Engine as _;
    let t = raw.trim();
    if t.is_empty() {
        return None;
    }
    hex::decode(t)
        .ok()
        .or_else(|| base64::engine::general_purpose::STANDARD.decode(t).ok())
}

/// Pure-Rust RFC 2104 HMAC-SHA256 (avoids pulling optional `hmac` crate when feature is off).
fn hmac_sha256_hex(key: &[u8], msg: &[u8]) -> String {
    const BLOCK_SIZE: usize = 64;
    let mut k_block = [0u8; BLOCK_SIZE];
    if key.len() > BLOCK_SIZE {
        let mut h = Sha256::new();
        h.update(key);
        let hashed = h.finalize();
        if let Some(dst) = k_block.get_mut(..hashed.len()) {
            dst.copy_from_slice(&hashed);
        }
    } else if let Some(dst) = k_block.get_mut(..key.len()) {
        dst.copy_from_slice(key);
    }

    let mut ipad = [0x36u8; BLOCK_SIZE];
    let mut opad = [0x5cu8; BLOCK_SIZE];
    for (i, &kb) in k_block.iter().enumerate() {
        if let Some(slot) = ipad.get_mut(i) {
            *slot ^= kb;
        }
        if let Some(slot) = opad.get_mut(i) {
            *slot ^= kb;
        }
    }

    let mut inner = Sha256::new();
    inner.update(ipad);
    inner.update(msg);
    let inner_digest = inner.finalize();

    let mut outer = Sha256::new();
    outer.update(opad);
    outer.update(inner_digest);
    hex::encode(outer.finalize())
}

#[cfg(feature = "ring-crypto")]
fn fallback_deterministic_keypair() -> Ed25519KeyPair {
    // Only reachable if SystemRandom fails; derive a deterministic RFC 8032 seed so no panic occurs.
    let seed = [0x42u8; 32];
    match Ed25519KeyPair::from_seed_unchecked(&seed) {
        Ok(kp) => kp,
        Err(_) => unreachable!("32-byte Ed25519 seed is always valid"),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_manifest() -> DataPrManifest {
        DataPrManifest {
            spec_version: "0.1".into(),
            proposal_id: "p-1".into(),
            proposal_name: "demo".into(),
            branch_name: "spx_1".into(),
            parent_branch: "main".into(),
            base_scn: 1,
            head_scn: 2,
            author: "agent".into(),
            reason: Some("test".into()),
            rows_inserted: 1,
            rows_updated: 0,
            rows_deleted: 0,
            schema_changes: 0,
            affected_tables: vec!["accounts".into()],
            pk_merkle_root: "00".repeat(32),
            guard_verdicts: Vec::new(),
            all_block_guards_passed: true,
            created_at_rfc3339: "2026-12-22T00:00:00Z".into(),
            signature_alg: "ed25519".into(),
            public_key_hex: None,
            signature_hex: None,
            manifest_sha256: None,
            digest: None,
        }
    }

    #[test]
    fn signs_verifies_and_detects_tamper() {
        let signer = DprSigner::from_env_or_generate();
        let mut m = sample_manifest();
        signer.sign_manifest(&mut m, SignMode::Ed25519).ok();
        assert_eq!(signer.verify_manifest(&m).ok(), Some(true));
        m.rows_inserted = 999;
        assert_eq!(signer.verify_manifest(&m).ok(), Some(false));

        let mut dev = sample_manifest();
        signer.sign_manifest(&mut dev, SignMode::None).ok();
        assert_eq!(dev.signature_alg, "none");
        assert_eq!(signer.verify_manifest(&dev).ok(), Some(true));
    }
}
