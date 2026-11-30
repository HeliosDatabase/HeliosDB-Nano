//! SSL/TLS support for PostgreSQL protocol
//!
//! This module implements SSL/TLS encryption for PostgreSQL wire protocol connections.
//! It handles SSL negotiation, TLS handshake, and secure communication.
//!
//! ## PostgreSQL SSL/TLS Protocol Flow
//!
//! 1. Client sends SSLRequest message (code 80877103)
//! 2. Server responds with 'S' (SSL supported) or 'N' (not supported)
//! 3. If 'S', TLS handshake begins using tokio-rustls
//! 4. After TLS handshake, normal startup message follows over encrypted connection
//!
//! ## SSL Modes
//!
//! - `Disable`: SSL connections are disabled
//! - `Allow`: Accept both SSL and non-SSL connections
//! - `Prefer`: Prefer SSL but allow non-SSL fallback
//! - `Require`: Require SSL connections (no fallback)
//! - `VerifyCA`: Require SSL and verify client certificate against CA
//! - `VerifyFull`: Require SSL and verify client certificate with hostname

#![allow(elided_lifetimes_in_paths)]

use crate::{Error, Result};
use rustls::server::WebPkiClientVerifier;
use rustls::{RootCertStore, ServerConfig};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWrite, AsyncWriteExt};
use tokio_rustls::TlsAcceptor;

/// SSL/TLS mode configuration
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SslMode {
    /// SSL connections are disabled
    Disable,
    /// Accept both SSL and non-SSL connections
    Allow,
    /// Prefer SSL but allow non-SSL fallback
    Prefer,
    /// Require SSL connections (no fallback)
    Require,
    /// Require SSL and verify client certificate against CA
    VerifyCA,
    /// Require SSL and verify client certificate with hostname
    VerifyFull,
}

impl Default for SslMode {
    fn default() -> Self {
        SslMode::Allow
    }
}

impl SslMode {
    /// Check if SSL is enabled
    pub fn is_enabled(&self) -> bool {
        !matches!(self, SslMode::Disable)
    }

    /// Check if SSL is required
    pub fn is_required(&self) -> bool {
        matches!(self, SslMode::Require | SslMode::VerifyCA | SslMode::VerifyFull)
    }

    /// Check if client certificate verification is required
    pub fn requires_client_verification(&self) -> bool {
        matches!(self, SslMode::VerifyCA | SslMode::VerifyFull)
    }
}

/// SSL/TLS configuration
#[derive(Debug, Clone)]
pub struct SslConfig {
    /// SSL mode
    pub mode: SslMode,
    /// Path to server certificate (PEM format)
    pub cert_path: PathBuf,
    /// Path to server private key (PEM format)
    pub key_path: PathBuf,
    /// Optional path to CA certificate for client verification
    pub ca_cert_path: Option<PathBuf>,
    /// Offer the `X25519MLKEM768` hybrid post-quantum key-exchange group
    /// (draft-ietf-tls-ecdhe-mlkem) alongside the classical groups. Default
    /// `true` — see [`crate::protocol::tls_provider`].
    pub post_quantum: bool,
}

impl SslConfig {
    /// Create a new SSL configuration
    pub fn new<P: AsRef<Path>>(mode: SslMode, cert_path: P, key_path: P) -> Self {
        Self {
            mode,
            cert_path: cert_path.as_ref().to_path_buf(),
            key_path: key_path.as_ref().to_path_buf(),
            ca_cert_path: None,
            post_quantum: true,
        }
    }

    /// Set CA certificate path for client verification
    pub fn with_ca_cert<P: AsRef<Path>>(mut self, ca_cert_path: P) -> Self {
        self.ca_cert_path = Some(ca_cert_path.as_ref().to_path_buf());
        self
    }

    /// Enable or disable the PQ hybrid key-exchange group.
    pub fn with_post_quantum(mut self, post_quantum: bool) -> Self {
        self.post_quantum = post_quantum;
        self
    }

    /// Create a default SSL configuration for testing (self-signed)
    pub fn default_test() -> Self {
        Self {
            mode: SslMode::Allow,
            cert_path: PathBuf::from("certs/server.crt"),
            key_path: PathBuf::from("certs/server.key"),
            ca_cert_path: None,
            post_quantum: true,
        }
    }

    /// Validate configuration
    pub fn validate(&self) -> Result<()> {
        if !self.mode.is_enabled() {
            return Ok(());
        }

        if !self.cert_path.exists() {
            return Err(Error::io(format!(
                "SSL certificate not found: {}",
                self.cert_path.display()
            )));
        }

        if !self.key_path.exists() {
            return Err(Error::io(format!(
                "SSL private key not found: {}",
                self.key_path.display()
            )));
        }

        if let Some(ref ca_path) = self.ca_cert_path {
            if !ca_path.exists() {
                return Err(Error::io(format!(
                    "SSL CA certificate not found: {}",
                    ca_path.display()
                )));
            }
        } else if self.mode.requires_client_verification() {
            // sprinter 0fd0449e8466, fail closed: `verify-ca` / `verify-full`
            // cannot verify anything without a CA, and silently degrading to
            // "no client authentication" is precisely the bug this change
            // fixes. Refuse the configuration instead of starting a listener
            // that does not do what it says. Mirrors
            // `MysqlSslConfig::validate`'s `require_client_cert` check.
            return Err(Error::io(format!(
                "SSL mode {:?} requires client-certificate verification but no CA certificate \
                 (ca_cert_path) is configured",
                self.mode
            )));
        }

        Ok(())
    }
}

/// PostgreSQL SSLRequest message code
pub const SSL_REQUEST_CODE: i32 = 80877103;

/// PostgreSQL GSSENCRequest message code: answered with `'N'` so clients fall back to TLS/startup.
pub const GSSENC_REQUEST_CODE: i32 = 80877104;

/// PostgreSQL CancelRequest message code: length 16, this, the backend's pid, its key.
pub const CANCEL_REQUEST_CODE: i32 = 80877102;

/// SSL negotiation handler
pub struct SslNegotiator {
    config: SslConfig,
    acceptor: Option<TlsAcceptor>,
}

impl SslNegotiator {
    /// Create a new SSL negotiator
    pub fn new(config: SslConfig) -> Result<Self> {
        // Validate configuration
        config.validate()?;

        // Load TLS configuration if SSL is enabled
        let acceptor = if config.mode.is_enabled() {
            Some(Self::load_tls_config(&config)?)
        } else {
            None
        };

        Ok(Self { config, acceptor })
    }

    /// Load TLS configuration from certificates
    fn load_tls_config(config: &SslConfig) -> Result<TlsAcceptor> {
        let (certs, private_key) =
            crate::protocol::tls_provider::load_cert_and_key(&config.cert_path, &config.key_path, "PostgreSQL TLS")?;

        // Build TLS server configuration, using an explicit PQ-aware
        // CryptoProvider (aws-lc-rs-backed) instead of the implicit
        // process-wide default — see `crate::protocol::tls_provider`.
        let provider = crate::protocol::tls_provider::pq_capable_provider(config.post_quantum);
        let builder = ServerConfig::builder_with_provider(Arc::clone(&provider))
            .with_safe_default_protocol_versions()
            .map_err(|e| Error::io(format!("Failed to select TLS protocol versions: {}", e)))?;

        // sprinter 0fd0449e8466: `verify-ca` / `verify-full` are documented as
        // "require SSL and verify the CLIENT certificate", but this builder
        // called `.with_no_client_auth()` for EVERY mode — so an operator who
        // configured mutual TLS got a server that accepted any client
        // certificate, or none at all, with no error and no log line. The
        // `ca_cert_path` they configured was accepted, stored, and used for
        // nothing.
        //
        // Ported verbatim from the working reference on this same tree,
        // `crate::protocol::mysql::ssl::MysqlSslNegotiator::load_tls_config`:
        // `RootCertStore` from the CA PEM → `WebPkiClientVerifier` →
        // `.with_client_cert_verifier(...)`. `builder_with_provider`, NOT the
        // plain `WebPkiClientVerifier::builder()`: that one reaches for the
        // process-wide default `CryptoProvider`, which this crate deliberately
        // never installs (see `crate::protocol::tls_provider`), and would panic
        // here. `.allow_unauthenticated()` is deliberately NOT used — a client
        // with no certificate at all must be refused by rustls itself.
        //
        // Every other `SslMode` keeps `.with_no_client_auth()` byte-for-byte as
        // before: this changes behaviour ONLY for the two modes that until now
        // did nothing.
        let mut tls_config = if config.mode.requires_client_verification() {
            let ca_path = config.ca_cert_path.as_ref().ok_or_else(|| {
                Error::io(format!(
                    "SSL mode {:?} requires client-certificate verification but no CA certificate \
                     (ca_cert_path) is configured",
                    config.mode
                ))
            })?;
            let mut roots = RootCertStore::empty();
            for cert in crate::protocol::tls_provider::load_ca_certs(ca_path, "PostgreSQL TLS")? {
                roots
                    .add(cert)
                    .map_err(|e| Error::io(format!("Failed to add PostgreSQL TLS CA certificate: {}", e)))?;
            }
            let verifier = WebPkiClientVerifier::builder_with_provider(Arc::new(roots), provider)
                .build()
                .map_err(|e| Error::io(format!("Failed to build PostgreSQL TLS client verifier: {}", e)))?;
            builder
                .with_client_cert_verifier(verifier)
                .with_single_cert(certs, private_key)
                .map_err(|e| Error::io(format!("Failed to build TLS config: {}", e)))?
        } else {
            builder
                .with_no_client_auth()
                .with_single_cert(certs, private_key)
                .map_err(|e| Error::io(format!("Failed to build TLS config: {}", e)))?
        };

        // Enable ALPN for PostgreSQL (optional but good practice)
        tls_config.alpn_protocols = vec![b"postgresql".to_vec()];

        Ok(TlsAcceptor::from(Arc::new(tls_config)))
    }

    /// Check if an SSL request was received
    pub async fn check_ssl_request<S>(&self, stream: &mut S) -> Result<bool>
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        // Read message length
        let mut len_buf = [0u8; 4];
        stream
            .read_exact(&mut len_buf)
            .await
            .map_err(|e| Error::network(format!("Failed to read message length: {}", e)))?;

        let _len = i32::from_be_bytes(len_buf) as usize;

        // Read request code
        let mut code_buf = [0u8; 4];
        stream
            .read_exact(&mut code_buf)
            .await
            .map_err(|e| Error::network(format!("Failed to read request code: {}", e)))?;

        let code = i32::from_be_bytes(code_buf);

        Ok(code == SSL_REQUEST_CODE)
    }

    /// Handle SSL negotiation
    ///
    /// Returns:
    /// - `Ok(true)` if SSL was negotiated and accepted
    /// - `Ok(false)` if SSL was rejected or not requested
    /// - `Err(...)` if an error occurred
    pub async fn negotiate<S>(&self, stream: &mut S, is_ssl_request: bool) -> Result<bool>
    where
        S: AsyncWrite + Unpin,
    {
        if !is_ssl_request {
            return Ok(false);
        }

        match self.config.mode {
            SslMode::Disable => {
                // SSL is disabled, reject request
                tracing::debug!("SSL request received but SSL is disabled");
                stream
                    .write_all(b"N")
                    .await
                    .map_err(|e| Error::network(format!("Failed to send SSL rejection: {}", e)))?;
                stream
                    .flush()
                    .await
                    .map_err(|e| Error::network(format!("Failed to flush stream: {}", e)))?;
                Ok(false)
            }
            SslMode::Allow | SslMode::Prefer | SslMode::Require | SslMode::VerifyCA | SslMode::VerifyFull => {
                // SSL is enabled, accept request
                tracing::debug!("SSL request received, accepting SSL connection");
                stream
                    .write_all(b"S")
                    .await
                    .map_err(|e| Error::network(format!("Failed to send SSL acceptance: {}", e)))?;
                stream
                    .flush()
                    .await
                    .map_err(|e| Error::network(format!("Failed to flush stream: {}", e)))?;
                Ok(true)
            }
        }
    }

    /// Get the TLS acceptor
    pub fn acceptor(&self) -> Option<&TlsAcceptor> {
        self.acceptor.as_ref()
    }

    /// Get SSL configuration
    pub fn config(&self) -> &SslConfig {
        &self.config
    }

    /// Check if SSL is enabled
    pub fn is_enabled(&self) -> bool {
        self.config.mode.is_enabled()
    }

    /// Check if SSL is required
    pub fn is_required(&self) -> bool {
        self.config.mode.is_required()
    }
}

/// Connection wrapper that can be either plain or TLS-encrypted.
///
/// Moved to [`crate::protocol::tls_stream`] so the MySQL TLS support can
/// reuse the identical `Plain(S) | Tls(TlsStream<S>)` dispatch shape;
/// re-exported here for source compatibility.
pub use crate::protocol::tls_stream::SecureConnection;

#[cfg(test)]
#[allow(clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn test_ssl_mode_properties() {
        assert!(!SslMode::Disable.is_enabled());
        assert!(SslMode::Allow.is_enabled());
        assert!(SslMode::Prefer.is_enabled());
        assert!(SslMode::Require.is_enabled());

        assert!(!SslMode::Disable.is_required());
        assert!(!SslMode::Allow.is_required());
        assert!(SslMode::Require.is_required());

        assert!(!SslMode::Allow.requires_client_verification());
        assert!(SslMode::VerifyCA.requires_client_verification());
        assert!(SslMode::VerifyFull.requires_client_verification());
    }

    #[test]
    fn test_ssl_config_creation() {
        let config = SslConfig::new(SslMode::Require, "cert.pem", "key.pem");

        assert_eq!(config.mode, SslMode::Require);
        assert_eq!(config.cert_path, PathBuf::from("cert.pem"));
        assert_eq!(config.key_path, PathBuf::from("key.pem"));
        assert!(config.ca_cert_path.is_none());
    }

    #[test]
    fn test_ssl_config_with_ca() {
        let config = SslConfig::new(SslMode::VerifyCA, "cert.pem", "key.pem").with_ca_cert("ca.pem");

        assert_eq!(config.ca_cert_path, Some(PathBuf::from("ca.pem")));
    }

    #[test]
    fn test_ssl_request_code() {
        assert_eq!(SSL_REQUEST_CODE, 80877103);
    }

    /// sprinter 0fd0449e8466: `verify-ca` / `verify-full` with no
    /// `ca_cert_path` must be REFUSED, not silently degraded to
    /// "no client authentication".
    #[test]
    fn verify_modes_without_a_ca_certificate_are_refused() {
        let dir = tempfile::TempDir::new().expect("temp dir");
        let cert = dir.path().join("server.crt");
        let key = dir.path().join("server.key");
        std::fs::write(&cert, b"").expect("write cert");
        std::fs::write(&key, b"").expect("write key");

        for mode in [SslMode::VerifyCA, SslMode::VerifyFull] {
            let err = SslConfig::new(mode, &cert, &key)
                .validate()
                .expect_err("a verify mode with no CA must not validate");
            assert!(
                err.to_string().contains("ca_cert_path"),
                "error must name the missing setting, got: {err}"
            );
        }

        // Every non-verifying mode is unaffected.
        for mode in [SslMode::Allow, SslMode::Prefer, SslMode::Require] {
            let ok = SslConfig::new(mode, &cert, &key).validate();
            assert!(ok.is_ok(), "non-verifying modes never need a CA: {mode:?}");
        }
    }
}
