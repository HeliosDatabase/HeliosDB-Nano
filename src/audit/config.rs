//! Audit logging configuration

use serde::{Deserialize, Serialize};

/// Audit logging configuration
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct AuditConfig {
    /// Enable audit logging. In a configuration file it is off unless the
    /// `[audit]` section says `enabled = true`; a server with it on appends
    /// the hash-chained file log ([`super::chain`], [`super::sink`]).
    #[serde(default)]
    pub enabled: bool,

    /// Directory of the file log's segments (default `<data dir>/audit`).
    pub log_path: Option<std::path::PathBuf>,

    /// Event classes the file log records (empty = all). Default:
    /// connection, ddl, role, admin.
    pub events: Vec<super::chain::EventClass>,

    /// Record only statements of these roles (empty = every role).
    pub roles: Vec<String>,

    /// Record only the `write` and `read` statements that name one of these
    /// tables (empty = every statement). Records of the other classes are
    /// never filtered by table.
    pub tables: Vec<String>,

    /// What a failed write of the file log does: `refuse` fails the audited
    /// statement, `continue` counts the failure and lets it proceed.
    pub on_error: super::chain::OnError,

    /// Replace string and numeric literals in recorded statements with `?`.
    pub redact_literals: bool,

    /// Include prompt and model response text in audited AI calls (`false` by default).
    #[serde(default)]
    pub log_ai_content: bool,

    /// Rotate a segment at this many bytes.
    pub max_segment_bytes: u64,

    /// Rotate a segment older than this many seconds (0 = never by age).
    pub max_segment_age_secs: u64,

    /// Keep at most this many segments (0 = keep all).
    pub max_segments: usize,

    /// Log DDL operations (CREATE, DROP, ALTER)
    pub log_ddl: bool,

    /// Log DML operations (INSERT, UPDATE, DELETE)
    pub log_dml: bool,

    /// Log SELECT queries (can be very verbose)
    pub log_select: bool,

    /// Log transaction operations (BEGIN, COMMIT, ROLLBACK)
    pub log_transactions: bool,

    /// Log authentication operations
    pub log_auth: bool,

    /// Retention period in days (0 = infinite)
    pub retention_days: u32,

    /// Async buffer size (number of events before flushing)
    pub async_buffer_size: usize,

    /// Enable cryptographic checksums
    pub enable_checksums: bool,

    /// Truncate long queries to this length (0 = no truncation)
    pub max_query_length: usize,

    /// Additional metadata to capture
    pub capture_metadata: MetadataCapture,
}

fn default_file_events() -> Vec<super::chain::EventClass> {
    use super::chain::EventClass;
    vec![
        EventClass::Connection,
        EventClass::Ddl,
        EventClass::Role,
        EventClass::Admin,
    ]
}

impl Default for AuditConfig {
    fn default() -> Self {
        Self {
            enabled: true,
            log_path: None,
            events: default_file_events(),
            roles: Vec::new(),
            tables: Vec::new(),
            on_error: super::chain::OnError::Refuse,
            redact_literals: false,
            log_ai_content: false,
            max_segment_bytes: 64 * 1024 * 1024,
            max_segment_age_secs: 0,
            max_segments: 0,
            log_ddl: true,
            log_dml: true,
            log_select: false, // Too verbose by default
            log_transactions: false,
            log_auth: true,
            retention_days: 90,
            async_buffer_size: 100,
            enable_checksums: true,
            max_query_length: 10000, // 10KB
            capture_metadata: MetadataCapture::default(),
        }
    }
}

impl AuditConfig {
    fn with_enabled(mut self, enabled: bool) -> Self {
        self.enabled = enabled;
        self
    }

    /// The `[audit]` section of a configuration that does not set it: off.
    /// (`Default` keeps `enabled = true` for the in-database `AuditLogger`,
    /// whose callers construct it explicitly.)
    pub fn disabled() -> Self {
        Self::default().with_enabled(false)
    }

    /// The chain writer settings for a server whose data directory is
    /// `data_dir`; `None` when there is neither a `log_path` nor a data
    /// directory to put the log in.
    pub fn chain_config(&self, data_dir: Option<&std::path::Path>) -> Option<super::chain::ChainConfig> {
        let dir = match (&self.log_path, data_dir) {
            (Some(p), _) => p.clone(),
            (None, Some(d)) => d.join("audit"),
            (None, None) => return None,
        };
        let mut cfg = super::chain::ChainConfig::new(dir);
        cfg.max_segment_bytes = self.max_segment_bytes.max(1);
        cfg.max_segment_age =
            (self.max_segment_age_secs > 0).then(|| std::time::Duration::from_secs(self.max_segment_age_secs));
        cfg.max_segments = self.max_segments;
        cfg.on_error = self.on_error;
        cfg.redact_literals = self.redact_literals;
        cfg.events = self.events.clone();
        Some(cfg)
    }
}

impl AuditConfig {
    /// Create a minimal audit configuration (DDL only)
    pub fn minimal() -> Self {
        Self {
            enabled: true,
            log_ddl: true,
            log_dml: false,
            log_select: false,
            log_transactions: false,
            log_auth: false,
            retention_days: 30,
            async_buffer_size: 50,
            enable_checksums: false,
            max_query_length: 5000,
            capture_metadata: MetadataCapture::minimal(),
            ..Self::default()
        }
    }

    /// Create a verbose audit configuration (everything)
    pub fn verbose() -> Self {
        Self {
            enabled: true,
            log_ddl: true,
            log_dml: true,
            log_select: true,
            log_transactions: true,
            log_auth: true,
            retention_days: 365,
            async_buffer_size: 500,
            enable_checksums: true,
            max_query_length: 50000,
            capture_metadata: MetadataCapture::verbose(),
            ..Self::default()
        }
    }

    /// Create a compliance-focused configuration (SOC2, HIPAA, GDPR)
    pub fn compliance() -> Self {
        Self {
            enabled: true,
            log_ddl: true,
            log_dml: true,
            log_select: false, // SELECT typically doesn't need to be audited for compliance
            log_transactions: true,
            log_auth: true,
            retention_days: 2555, // 7 years for some compliance standards
            async_buffer_size: 100,
            enable_checksums: true, // Tamper detection is critical
            max_query_length: 10000,
            capture_metadata: MetadataCapture::compliance(),
            ..Self::default()
        }
    }

    /// Check if a given operation type should be logged
    pub fn should_log(&self, operation: &super::OperationType) -> bool {
        if !self.enabled {
            return false;
        }

        use super::OperationType;
        match operation {
            op if op.is_ddl() => self.log_ddl,
            OperationType::Select => self.log_select,
            op if op.is_dml() => self.log_dml,
            op if op.is_transaction() => self.log_transactions,
            op if op.is_auth() => self.log_auth,
            _ => true, // Log other operations by default
        }
    }

    /// Truncate query if needed
    pub fn truncate_query(&self, query: &str) -> String {
        if self.max_query_length == 0 || query.len() <= self.max_query_length {
            query.to_string()
        } else {
            format!(
                "{}... [truncated {} chars]",
                &query[..self.max_query_length],
                query.len() - self.max_query_length
            )
        }
    }
}

/// Configuration for metadata capture
#[derive(Debug, Clone, Serialize, Deserialize)]
#[serde(default)]
pub struct MetadataCapture {
    /// Capture client IP address
    pub capture_client_ip: bool,

    /// Capture application name
    pub capture_application_name: bool,

    /// Capture database name
    pub capture_database_name: bool,

    /// Capture query execution time
    pub capture_execution_time: bool,

    /// Capture custom fields
    pub capture_custom_fields: bool,
}

impl Default for MetadataCapture {
    fn default() -> Self {
        Self {
            capture_client_ip: true,
            capture_application_name: true,
            capture_database_name: true,
            capture_execution_time: true,
            capture_custom_fields: false,
        }
    }
}

impl MetadataCapture {
    /// Minimal metadata capture
    pub fn minimal() -> Self {
        Self {
            capture_client_ip: false,
            capture_application_name: false,
            capture_database_name: false,
            capture_execution_time: false,
            capture_custom_fields: false,
        }
    }

    /// Verbose metadata capture
    pub fn verbose() -> Self {
        Self {
            capture_client_ip: true,
            capture_application_name: true,
            capture_database_name: true,
            capture_execution_time: true,
            capture_custom_fields: true,
        }
    }

    /// Compliance-focused metadata capture
    pub fn compliance() -> Self {
        Self {
            capture_client_ip: true,
            capture_application_name: true,
            capture_database_name: true,
            capture_execution_time: true,
            capture_custom_fields: false,
        }
    }
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    #[test]
    fn test_default_config() {
        let config = AuditConfig::default();
        assert!(config.enabled);
        assert!(config.log_ddl);
        assert!(config.log_dml);
        assert!(!config.log_select);
    }

    #[test]
    fn test_minimal_config() {
        let config = AuditConfig::minimal();
        assert!(config.log_ddl);
        assert!(!config.log_dml);
        assert!(!config.log_select);
    }

    #[test]
    fn test_verbose_config() {
        let config = AuditConfig::verbose();
        assert!(config.log_ddl);
        assert!(config.log_dml);
        assert!(config.log_select);
    }

    #[test]
    fn test_should_log() {
        let config = AuditConfig::default();
        use super::super::OperationType;

        assert!(config.should_log(&OperationType::CreateTable));
        assert!(config.should_log(&OperationType::Insert));
        assert!(!config.should_log(&OperationType::Select));
    }

    #[test]
    fn test_truncate_query() {
        let config = AuditConfig {
            max_query_length: 10,
            ..Default::default()
        };

        let short = "SELECT *";
        assert_eq!(config.truncate_query(short), short);

        let long = "SELECT * FROM very_long_table_name";
        let truncated = config.truncate_query(long);
        assert!(truncated.contains("truncated"));
        assert!(truncated.len() < long.len() + 50);
    }
}
