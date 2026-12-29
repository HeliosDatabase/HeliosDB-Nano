//! Restore command implementation

use crate::crypto::{BackupKeyring, KeyManager};
use crate::storage::backup::physical_backup_key;
use crate::storage::dump::{DatabaseInterface, DumpEncryptionSecret};
use crate::storage::{DumpCompressionType, DumpManager, RestoreExisting, RestoreOptions, StorageEngine};
use crate::{Config, EmbeddedDatabase, Error, Result};
use colored::Colorize;
use indicatif::{ProgressBar, ProgressStyle};
use std::path::{Path, PathBuf};

/// Restore command
pub struct RestoreCommand {
    /// Input dump file path
    pub input: PathBuf,
    /// Target data directory
    pub target: Option<PathBuf>,
    /// Verify dump integrity
    pub verify: bool,
    /// Connection string (for server mode)
    pub connection: Option<String>,
    /// Verbose output
    pub verbose: bool,
    /// Restore even when the dump's rows violate the constraints it carries
    /// (`--no-validate`), reporting the violations as warnings.
    ///
    /// A database may legitimately hold such rows — a `NOT ENFORCED` or
    /// `LOCK-FREE` constraint never checked them, and
    /// `SET helios.fk_validation = 'audit'` accepts orphans and logs them
    /// instead. Those are session settings and cannot be applied to the fresh
    /// target database a CLI restore opens, so without this switch a backup of
    /// such a database would not be restorable through this command at all.
    pub no_validate: bool,
    /// Config file (`-c/--config`): its `[encryption]` section creates (or
    /// opens) the target directory encrypted at rest.
    pub config: Option<PathBuf>,
    /// Only these tables of the dump (`--tables` / `--table`).
    pub tables: Option<Vec<String>>,
    /// Not these tables of the dump (`--exclude-table`).
    pub exclude_tables: Vec<String>,
    /// Definitions only, no rows.
    pub schema_only: bool,
    /// Rows only, into tables the target already holds.
    pub data_only: bool,
    /// Drop the target's tables the dump recreates first.
    pub clean: bool,
    /// Keep the target's tables the dump would recreate.
    pub if_not_exists: bool,
}

impl RestoreCommand {
    /// Execute the restore command
    pub fn execute(&self) -> Result<()> {
        self.execute_with_source(None)
    }

    /// [`Self::execute`], opening a backup of a release up to 5.5.0 also with the keyring of the
    /// directory it was made from (`--source-data-dir`).
    pub fn execute_with_source(&self, source_data_dir: Option<&Path>) -> Result<()> {
        if self.verbose {
            println!("{}", "HeliosDB Restore Utility".bold());
            println!();
        }

        if self.schema_only && self.data_only {
            return Err(Error::config("--schema-only and --data-only cannot be used together"));
        }
        if self.clean && self.if_not_exists {
            return Err(Error::config("--clean and --if-not-exists cannot be used together"));
        }
        let existing = if self.clean {
            RestoreExisting::Clean
        } else if self.if_not_exists {
            RestoreExisting::IfNotExists
        } else {
            RestoreExisting::Refuse
        };

        // Verify input file exists
        if !self.input.exists() {
            return Err(Error::io(format!("Dump file not found: {}", self.input.display())));
        }

        if source_data_dir.is_some() && (self.connection.is_some() || self.input.is_dir()) {
            return Err(Error::config(
                "--source-data-dir is for a dump file restored offline: a server opens a backup with its own keys, \
                 and a physical backup holds its keyring",
            ));
        }

        if let Some(ref conn) = self.connection {
            return self.execute_remote(conn);
        }

        // Determine target directory
        let target_dir = self
            .target
            .clone()
            .unwrap_or_else(|| PathBuf::from("./heliosdb-data-restored"));

        let config = self.config.as_ref().map(Config::from_file).transpose()?;
        let encrypted = config.as_ref().filter(|config| config.encryption.enabled);

        if self.input.is_dir() {
            // A copy that the configured key does not open is refused before it is copied.
            if let Some(config) = encrypted {
                StorageEngine::backup_keys_of_directory(&self.input, config)?;
            }
            crate::storage::backup::restore_physical_backup_to_dir(&self.input, &target_dir)?;
            println!("Physical checkpoint backup restored to: {}", target_dir.display());
            if let (None, Some(fingerprint)) = (encrypted, physical_backup_key(&self.input)) {
                println!("It opens with the key-encryption key with fingerprint {fingerprint}");
            }
            return Ok(());
        }

        // An empty target knows the configured key only, so whether the backup opens is known before the
        // target exists. An existing one may hold more data keys: it is opened first.
        let source_keys = match source_data_dir {
            Some(dir) => Some(StorageEngine::backup_keys_of_directory(
                dir,
                config.as_ref().unwrap_or(&Config::default()),
            )?),
            None => None,
        };
        let with_source = |keys: BackupKeyring| match &source_keys {
            Some(source) => keys.with_data_keys_of(source),
            None => keys,
        };
        if !target_dir.join("CURRENT").exists() {
            let keys = match encrypted {
                Some(config) => {
                    let key = KeyManager::from_source(&config.encryption.key_source)?;
                    Some(with_source(key.backup_keyring()))
                }
                None => None,
            };
            crate::storage::dump::read_dump_head(&self.input, keys.as_ref())?;
        }

        if self.verbose {
            println!("{} {}", "Input file:".dimmed(), self.input.display());
            println!("{} {}", "Target directory:".dimmed(), target_dir.display());
            println!();
        }

        // Create target directory if it doesn't exist
        if !target_dir.exists() {
            std::fs::create_dir_all(&target_dir)
                .map_err(|e| Error::io(format!("Failed to create target directory: {}", e)))?;
        }

        // Open database
        let mut db = {
            if self.verbose {
                println!("{}", "Opening target database...".dimmed());
            }
            match config {
                Some(mut config) => {
                    config.storage.memory_only = false;
                    config.storage.path = Some(target_dir.clone());
                    EmbeddedDatabase::with_config(config)?
                }
                None => EmbeddedDatabase::new(&target_dir).map_err(crate::cli::name_config_option)?,
            }
        };

        // Create dump manager
        let dump_manager = DumpManager::new(target_dir.clone(), DumpCompressionType::Zstd);

        // Create restore options
        let options = RestoreOptions {
            input_path: self.input.clone(),
            target: Some(target_dir.clone()),
            tables: self.tables.clone(),
            verify: self.verify,
            verbose: self.verbose,
            connection: self.connection.clone(),
            validate_constraints: !self.no_validate,
            exclude_tables: self.exclude_tables.clone(),
            schema_only: self.schema_only,
            data_only: self.data_only,
            existing,
        };

        if self.verbose {
            println!();
            println!("{}", "Restore configuration:".bold());
            println!("  Verify: {}", self.verify);
            println!("  Validate constraints: {}", !self.no_validate);
            println!("  Input: {}", self.input.display());
            println!("  Target: {}", target_dir.display());
            println!();
        }

        // Show progress bar if not verbose
        let mut progress = if !self.verbose {
            let pb = ProgressBar::new_spinner();
            pb.set_style(
                ProgressStyle::default_spinner()
                    .template("{spinner:.green} {msg}")
                    .map_err(|e| Error::io(format!("Failed to set progress style: {}", e)))?,
            );
            pb.set_message("Restoring database...");
            pb.enable_steady_tick(std::time::Duration::from_millis(100));
            Some(pb)
        } else {
            None
        };

        // Perform restore
        let secret = source_keys
            .as_ref()
            .and(db.backup_keys())
            .map(|keys| DumpEncryptionSecret::Keyring(with_source(keys)));
        let report = match dump_manager.restore_with_secret(&options, &mut db, secret.as_ref()) {
            Ok(report) => report,
            Err(e) => {
                if let Some(pb) = progress.take() {
                    pb.abandon_with_message("Restore failed");
                }
                // Only a constraint-validation failure (phase C) leaves a
                // fully restored directory behind: the tables, rows and
                // constraints are all in place and nothing is rolled back. Any
                // other failure (missing file, bad magic, unsupported version,
                // a branch being active, a mid-restore I/O error) happened
                // before or during the load, so the banner would be false —
                // for those the error alone is printed by `main`.
                if matches!(e, crate::Error::ConstraintViolation(_)) {
                    eprintln!();
                    let state = "The target directory contains the restored tables and rows; constraints are \
                                 registered and reject new violations.";
                    eprintln!("{}", state.yellow());
                    eprintln!("  Target: {}", target_dir.display());
                    eprintln!(
                        "Re-run with {} to accept the data as it is; the violations are then reported as warnings.",
                        "--no-validate".bold()
                    );
                }
                return Err(e);
            }
        };

        // Finish progress bar
        if let Some(pb) = progress.take() {
            pb.finish_with_message("Restore completed");
        }

        // Print report
        println!();
        println!("{}", "Restore completed successfully!".green().bold());
        println!();
        println!("{}", "Summary:".bold());
        println!("  Tables: {}", report.tables_restored);
        println!("  Rows: {}", format_number(report.rows_restored));
        // Format-v2 dumps carry the FK / CHECK / UNIQUE records; a v1 dump
        // carries none, so 0 here means "recreate them from your DDL".
        println!("  Constraints: {}", format_number(report.constraints_restored));
        println!("  Duration: {}", format_duration(report.duration_ms));
        if !report.validation_warnings.is_empty() {
            println!();
            println!("{}", "Warnings:".yellow().bold());
            for warning in &report.validation_warnings {
                println!("  - {}", warning);
            }
        }
        println!();
        println!("Database restored to: {}", target_dir.display().to_string().cyan());

        Ok(())
    }

    fn execute_remote(&self, conn: &str) -> Result<()> {
        #[cfg(unix)]
        {
            use crate::admin::client::{locate, AdminClient, AdminLocator};
            use crate::admin::BOOTSTRAP_SUPERUSER;
            use std::io::Read as _;
            use std::time::Duration;

            let trimmed = conn.trim();
            let stripped = trimmed.strip_prefix("unix://").unwrap_or(trimmed);
            let p = std::path::Path::new(stripped);
            let socket_path = if p.is_dir() {
                locate(AdminLocator::DataDir(p))
                    .map_err(|e| Error::config(format!("cannot locate admin socket in '{stripped}': {e}")))?
                    .socket
            } else {
                p.to_path_buf()
            };

            let branch_name = self
                .target
                .as_ref()
                .and_then(|t| t.file_name())
                .and_then(|n| n.to_str())
                .map(|s| s.to_string())
                .unwrap_or_else(|| format!("restored_{}", chrono::Utc::now().timestamp()));

            let mut client =
                AdminClient::connect_with_timeout(&socket_path, BOOTSTRAP_SUPERUSER, Duration::from_secs(300))
                    .map_err(|e| Error::storage(format!("admin socket connection failed: {e}")))?;

            let stage_name = format!("restore-upload-{}.heliodump", uuid::Uuid::new_v4());
            let mut input_file = std::fs::File::open(&self.input)
                .map_err(|e| Error::io(format!("cannot open {}: {e}", self.input.display())))?;
            let mut buf = vec![0u8; 256 * 1024];
            let mut first = true;
            let upload_res = (|| -> Result<()> {
                loop {
                    let n = input_file
                        .read(&mut buf)
                        .map_err(|e| Error::io(format!("read error: {e}")))?;
                    if n == 0 {
                        break;
                    }
                    let hex = encode_hex_bytes(buf.get(..n).unwrap_or_default());
                    let mode = if first { "" } else { " APPEND" };
                    first = false;
                    let sql = format!("BACKUP STREAM WRITE '{}' HEX '{}'{}", stage_name, hex, mode);
                    client
                        .simple_query(&sql)
                        .map_err(|e| Error::storage(format!("backup stream upload failed: {e}")))?;
                }
                let qbranch = branch_name.replace('\'', "''");
                let restore_sql = format!(
                    "RESTORE DATABASE FROM '{}' WITH (as_branch = '{}')",
                    stage_name, qbranch
                );
                client
                    .simple_query(&restore_sql)
                    .map_err(|e| Error::storage(format!("remote RESTORE DATABASE failed: {e}")))?;
                Ok(())
            })();

            let _ = client.simple_query(&format!("BACKUP STREAM DELETE '{}'", stage_name));
            upload_res?;
            println!(
                "{} (restored online into branch '{}')",
                "Online restore completed!".green().bold(),
                branch_name
            );
            Ok(())
        }
        #[cfg(not(unix))]
        {
            let _ = conn;
            Err(Error::config(
                "--connection over the local admin socket requires Unix domain sockets",
            ))
        }
    }
}

#[cfg(unix)]
fn encode_hex_bytes(bytes: &[u8]) -> String {
    use std::fmt::Write as _;
    let mut out = String::with_capacity(bytes.len() * 2);
    for b in bytes {
        let _ = write!(out, "{b:02x}");
    }
    out
}

/// Format number with thousands separators
fn format_number(n: u64) -> String {
    let s = n.to_string();
    let mut result = String::new();
    for (i, c) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            result.push(',');
        }
        result.push(c);
    }
    result.chars().rev().collect()
}

/// Format duration in human-readable form
fn format_duration(ms: u64) -> String {
    if ms >= 60000 {
        format!("{:.1} min", ms as f64 / 60000.0)
    } else if ms >= 1000 {
        format!("{:.1} sec", ms as f64 / 1000.0)
    } else {
        format!("{} ms", ms)
    }
}
