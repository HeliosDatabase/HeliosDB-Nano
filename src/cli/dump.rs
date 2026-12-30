//! Dump command implementation

use crate::storage::{
    DumpCompressionType, DumpManager, DumpMode, DumpOptions, DumpOutputFormat, DumpSqlDialect, SqlDumpOptions,
};
use crate::{Config, EmbeddedDatabase, Error, Result};
use colored::Colorize;
use indicatif::{ProgressBar, ProgressStyle};
use std::path::PathBuf;

/// Dump command
pub struct DumpCommand {
    /// Output file path
    pub output: PathBuf,
    /// Append mode (incremental)
    pub append: bool,
    /// Compression type
    pub compression: String,
    /// Connection string (for server mode)
    pub connection: Option<String>,
    /// Verbose output
    pub verbose: bool,
    /// Data directory (for embedded mode)
    pub data_dir: Option<PathBuf>,
    /// In-memory mode
    pub memory: bool,
    /// Config file (`-c/--config`): its `[encryption]` section opens a data
    /// directory written with encryption at rest.
    pub config: Option<PathBuf>,
    /// v10.13: `binary` (default) or `sql`.
    pub format: String,
    /// v10.13: `nano` (default) or `postgres`; `--format sql` only.
    pub dialect: String,
    /// Only these tables (`--tables` / `--table`), both formats.
    pub tables: Option<Vec<String>>,
    /// Definitions only, no rows, both formats.
    pub schema_only: bool,
    /// Rows only; `--format sql` only (a binary dump always carries the
    /// definitions: restore it with `--data-only` instead).
    pub data_only: bool,
    /// Tables left out (`--exclude-table`), both formats.
    pub exclude_tables: Vec<String>,
}

impl DumpCommand {
    /// v10.13: the output format and SQL options the flags ask for, refused
    /// before the database is opened when they do not fit together.
    fn output_settings(&self) -> Result<(DumpOutputFormat, SqlDumpOptions)> {
        let format = match self.format.to_ascii_lowercase().as_str() {
            "binary" => DumpOutputFormat::Binary,
            "sql" => DumpOutputFormat::Sql,
            other => {
                return Err(Error::config(format!(
                    "unknown --format '{other}': expected binary or sql"
                )))
            }
        };
        let dialect = match self.dialect.to_ascii_lowercase().as_str() {
            "nano" => DumpSqlDialect::Nano,
            "postgres" | "postgresql" => DumpSqlDialect::Postgres,
            other => {
                return Err(Error::config(format!(
                    "unknown --dialect '{other}': expected nano or postgres"
                )))
            }
        };
        if format == DumpOutputFormat::Binary {
            if dialect != DumpSqlDialect::Nano {
                return Err(Error::config("--dialect applies to --format sql only"));
            }
            if self.data_only {
                return Err(Error::config(
                    "--data-only applies to --format sql; a binary dump always carries the definitions, \
                     restore it with --data-only instead",
                ));
            }
            if self.append && (self.tables.is_some() || !self.exclude_tables.is_empty() || self.schema_only) {
                return Err(Error::config(
                    "--append writes the changed tables; --tables, --exclude-table and --schema-only apply to a \
                     full dump",
                ));
            }
        } else if self.append {
            return Err(Error::config("--append applies to --format binary only"));
        }
        if self.schema_only && self.data_only {
            return Err(Error::config("--schema-only and --data-only cannot be used together"));
        }
        Ok((
            format,
            SqlDumpOptions {
                dialect,
                tables: self.tables.clone(),
                schema_only: self.schema_only,
                data_only: self.data_only,
            },
        ))
    }

    fn validate_remote_options(&self, format: DumpOutputFormat) -> Result<()> {
        if self.append {
            return Err(Error::config(
                "--append is not supported with --connection; run `dump --data-dir ... --append` offline or omit --append for a full online logical dump",
            ));
        }
        if format == DumpOutputFormat::Sql {
            return Err(Error::config(
                "--format sql is not supported with --connection; run `dump --data-dir ... --format sql` offline",
            ));
        }
        if self.tables.is_some() {
            return Err(Error::config(
                "--tables is not supported with --connection; run `dump --data-dir ... --tables ...` offline",
            ));
        }
        if !self.exclude_tables.is_empty() {
            return Err(Error::config(
                "--exclude-table is not supported with --connection; run `dump --data-dir ... --exclude-table ...` offline",
            ));
        }
        if self.schema_only {
            return Err(Error::config(
                "--schema-only is not supported with --connection; run `dump --data-dir ... --schema-only` offline",
            ));
        }
        if self.data_only {
            return Err(Error::config(
                "--data-only is not supported with --connection; run `dump --data-dir ... --format sql --data-only` offline",
            ));
        }
        Ok(())
    }
}

impl DumpCommand {
    /// Execute the dump command
    pub fn execute(&self) -> Result<()> {
        if self.verbose {
            println!("{}", "HeliosDB Dump Utility".bold());
            println!();
        }

        // Parse compression type
        let compression = DumpCompressionType::from_str(&self.compression)?;
        let (format, sql) = self.output_settings()?;

        // Determine data directory
        let data_dir = if self.memory {
            return Err(Error::config(
                "Cannot dump from in-memory database without data directory".to_string(),
            ));
        } else if let Some(ref data_dir) = self.data_dir {
            if self.verbose {
                println!("{} {}", "Database directory:".dimmed(), data_dir.display());
            }
            data_dir.clone()
        } else if let Some(ref conn) = self.connection {
            self.validate_remote_options(format)?;
            return self.execute_remote(conn);
        } else {
            return Err(Error::config(
                "Either --data-dir or --connection must be specified".to_string(),
            ));
        };

        // Open database for reading
        let db = match self.config {
            Some(ref path) => {
                let mut config = Config::from_file(path)?;
                config.storage.memory_only = false;
                config.storage.path = Some(data_dir.clone());
                EmbeddedDatabase::with_config(config)?
            }
            None => EmbeddedDatabase::new(&data_dir).map_err(crate::cli::name_config_option)?,
        };

        // Create dump manager
        let dump_manager = DumpManager::new(data_dir, compression);

        // Determine dump mode
        let mode = if self.append {
            DumpMode::Incremental
        } else {
            DumpMode::Full
        };

        // Create dump options
        let options = DumpOptions {
            output_path: self.output.clone(),
            mode,
            compression,
            append: self.append,
            tables: self.tables.clone(),
            verbose: self.verbose,
            connection: self.connection.clone(),
            format,
            sql,
            exclude_tables: self.exclude_tables.clone(),
        };

        if self.verbose {
            println!();
            println!("{}", "Dump configuration:".bold());
            println!("  Mode: {}", if self.append { "Incremental" } else { "Full" });
            println!("  Compression: {:?}", compression);
            println!("  Output: {}", self.output.display());
            println!();
        }

        // Show progress bar if not verbose
        let progress = if !self.verbose {
            let pb = ProgressBar::new_spinner();
            pb.set_style(
                ProgressStyle::default_spinner()
                    .template("{spinner:.green} {msg}")
                    .map_err(|e| Error::io(format!("Failed to set progress style: {}", e)))?,
            );
            pb.set_message("Dumping database...");
            pb.enable_steady_tick(std::time::Duration::from_millis(100));
            Some(pb)
        } else {
            None
        };

        // Perform dump
        let report = dump_manager.dump(&options, &db)?;

        // Finish progress bar
        if let Some(pb) = progress {
            pb.finish_with_message("Dump completed");
        }

        // Print report
        println!();
        println!("{}", "Dump completed successfully!".green().bold());
        println!();
        println!("{}", "Summary:".bold());
        println!("  Dump ID: {}", report.dump_id);
        println!("  Tables: {}", report.tables_dumped);
        println!("  Rows: {}", format_number(report.rows_dumped));
        println!("  Size (compressed): {}", format_bytes(report.bytes_written));
        println!("  Size (uncompressed): {}", format_bytes(report.bytes_uncompressed));
        println!("  Compression ratio: {:.1}%", report.compression_ratio * 100.0);
        println!("  Duration: {}", format_duration(report.duration_ms));
        println!();
        println!("Dump file: {}", self.output.display().to_string().cyan());

        Ok(())
    }

    fn execute_remote(&self, conn: &str) -> Result<()> {
        #[cfg(unix)]
        {
            use crate::admin::client::{locate, AdminClient, AdminLocator};
            use crate::admin::BOOTSTRAP_SUPERUSER;
            use std::io::Write as _;
            use std::time::Duration;

            let socket_path = resolve_admin_socket_path(conn)?;
            if !socket_path.exists() {
                let endpoint = locate(AdminLocator::DataDir(std::path::Path::new(conn)))
                    .map_err(|e| Error::config(format!("cannot locate admin socket for '{conn}': {e}")))?;
                if !endpoint.listening {
                    return Err(Error::config(format!(
                        "no running server is listening on admin socket {}",
                        endpoint.socket.display()
                    )));
                }
                return self.stream_dump_from_socket(&endpoint.socket);
            }
            let _ = (AdminClient::connect, BOOTSTRAP_SUPERUSER, Duration::from_secs(1));
            let _ = std::io::stdout().flush();
            self.stream_dump_from_socket(&socket_path)
        }
        #[cfg(not(unix))]
        {
            let _ = conn;
            Err(Error::config(
                "--connection over the local admin socket requires Unix domain sockets",
            ))
        }
    }

    #[cfg(unix)]
    fn stream_dump_from_socket(&self, socket_path: &std::path::Path) -> Result<()> {
        use crate::admin::client::AdminClient;
        use crate::admin::BOOTSTRAP_SUPERUSER;
        use std::io::Write as _;
        use std::time::Duration;

        let mut client = AdminClient::connect_with_timeout(socket_path, BOOTSTRAP_SUPERUSER, Duration::from_secs(300))
            .map_err(|e| Error::storage(format!("admin socket connection failed: {e}")))?;
        let stage_name = format!("stream-{}.heliodump", uuid::Uuid::new_v4());
        let comp = self.compression.replace('\'', "''");
        let backup_sql = format!(
            "BACKUP DATABASE TO '{}' WITH (format = 'logical', compression = '{}')",
            stage_name, comp
        );
        client
            .simple_query(&backup_sql)
            .map_err(|e| Error::storage(format!("remote BACKUP DATABASE failed: {e}")))?;

        let stream_res = (|| -> Result<u64> {
            if let Some(parent) = self.output.parent().filter(|p| !p.as_os_str().is_empty()) {
                std::fs::create_dir_all(parent)
                    .map_err(|e| Error::io(format!("cannot create output directory: {e}")))?;
            }
            let mut out = std::fs::File::create(&self.output)
                .map_err(|e| Error::io(format!("cannot create {}: {e}", self.output.display())))?;
            let mut offset = 0u64;
            let chunk_limit = 512 * 1024usize;
            loop {
                let q = format!(
                    "BACKUP STREAM READ '{}' OFFSET {} LIMIT {}",
                    stage_name, offset, chunk_limit
                );
                let rows = client
                    .simple_query(&q)
                    .map_err(|e| Error::storage(format!("backup stream read failed: {e}")))?;
                let hex = rows.first("chunk_hex").unwrap_or("");
                if hex.is_empty() {
                    break;
                }
                let bytes = decode_hex_bytes(hex)?;
                let len = bytes.len() as u64;
                out.write_all(&bytes)
                    .map_err(|e| Error::io(format!("write failed: {e}")))?;
                offset += len;
                if (len as usize) < chunk_limit {
                    break;
                }
            }
            out.flush().map_err(|e| Error::io(format!("flush failed: {e}")))?;
            Ok(offset)
        })();

        let _ = client.simple_query(&format!("BACKUP STREAM DELETE '{}'", stage_name));
        let total_bytes = stream_res?;
        println!(
            "{} ({} bytes streamed to {})",
            "Online dump completed!".green().bold(),
            total_bytes,
            self.output.display()
        );
        Ok(())
    }
}

#[cfg(unix)]
fn resolve_admin_socket_path(conn: &str) -> Result<std::path::PathBuf> {
    let trimmed = conn.trim();
    let stripped = trimmed.strip_prefix("unix://").unwrap_or(trimmed);
    let path = std::path::Path::new(stripped);
    if path.is_dir() {
        let ep = crate::admin::client::locate(crate::admin::client::AdminLocator::DataDir(path))
            .map_err(|e| Error::config(format!("cannot locate admin socket in '{stripped}': {e}")))?;
        return Ok(ep.socket);
    }
    Ok(path.to_path_buf())
}

#[cfg(unix)]
fn decode_hex_bytes(hex: &str) -> Result<Vec<u8>> {
    let mut out = Vec::with_capacity(hex.len() / 2);
    let mut i = 0usize;
    while i + 2 <= hex.len() {
        let s = hex.get(i..i + 2).unwrap_or("00");
        let b = u8::from_str_radix(s, 16).map_err(|_| Error::storage("invalid hex in backup stream"))?;
        out.push(b);
        i += 2;
    }
    Ok(out)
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

/// Format bytes in human-readable form
fn format_bytes(bytes: u64) -> String {
    const KB: u64 = 1024;
    const MB: u64 = KB * 1024;
    const GB: u64 = MB * 1024;

    if bytes >= GB {
        format!("{:.2} GB", bytes as f64 / GB as f64)
    } else if bytes >= MB {
        format!("{:.2} MB", bytes as f64 / MB as f64)
    } else if bytes >= KB {
        format!("{:.2} KB", bytes as f64 / KB as f64)
    } else {
        format!("{} bytes", bytes)
    }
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

/// `heliosdb-nano dump verify <FILE>`: check a binary dump's recorded checksum
/// and every section without restoring it.
pub fn verify_dump_file(path: &std::path::Path) -> Result<()> {
    verify_dump_file_with_config(path, None, None)
}

/// [`verify_dump_file`], opening a sealed dump with the key `config` names and, for one of a release up to
/// 5.5.0, with the keyring of the directory it was made from.
pub fn verify_dump_file_with_config(
    path: &std::path::Path,
    config: Option<&std::path::Path>,
    source_data_dir: Option<&std::path::Path>,
) -> Result<()> {
    let config = config.map(Config::from_file).transpose()?.unwrap_or_default();
    let mut keys = if config.encryption.enabled {
        Some(crate::crypto::KeyManager::from_source(&config.encryption.key_source)?.backup_keyring())
    } else {
        None
    };
    if let Some(dir) = source_data_dir {
        let source = crate::storage::StorageEngine::backup_keys_of_directory(dir, &config)?;
        keys = keys.map(|keys| keys.with_data_keys_of(&source));
    }
    let secret = keys.map(crate::storage::dump::DumpEncryptionSecret::Keyring);
    let tables = crate::storage::dump::verify_dump_file_with_secret(path, secret.as_ref())?.tables;
    println!(
        "{} {} ({} tables: {})",
        "OK".green(),
        path.display(),
        tables.len(),
        tables.join(", ")
    );
    Ok(())
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used)]
mod tests {
    use super::*;

    fn remote_cmd() -> DumpCommand {
        DumpCommand {
            output: PathBuf::from("out.heliodump"),
            append: false,
            compression: "zstd".to_string(),
            connection: Some("/tmp/nonexistent.sock".to_string()),
            verbose: false,
            data_dir: None,
            memory: false,
            config: None,
            format: "binary".to_string(),
            dialect: "nano".to_string(),
            tables: None,
            schema_only: false,
            data_only: false,
            exclude_tables: Vec::new(),
        }
    }

    #[test]
    fn remote_dump_rejects_unsupported_flags_explicitly() {
        let mut c = remote_cmd();
        c.append = true;
        assert!(c.execute().unwrap_err().to_string().contains("--append"));

        let mut c = remote_cmd();
        c.format = "sql".to_string();
        assert!(c.execute().unwrap_err().to_string().contains("--format sql"));

        let mut c = remote_cmd();
        c.format = "sql".to_string();
        c.dialect = "postgres".to_string();
        assert!(c.execute().unwrap_err().to_string().contains("--format sql"));

        let mut c = remote_cmd();
        c.tables = Some(vec!["t1".to_string()]);
        assert!(c.execute().unwrap_err().to_string().contains("--tables"));

        let mut c = remote_cmd();
        c.exclude_tables = vec!["t1".to_string()];
        assert!(c.execute().unwrap_err().to_string().contains("--exclude-table"));

        let mut c = remote_cmd();
        c.schema_only = true;
        assert!(c.execute().unwrap_err().to_string().contains("--schema-only"));

        let mut c = remote_cmd();
        c.data_only = true;
        assert!(c.execute().unwrap_err().to_string().contains("--data-only"));
    }

    #[test]
    fn dump_command_append_persists_dirty_tables_across_invocations() {
        let db_dir = tempfile::tempdir().unwrap();
        let dump_dir = tempfile::tempdir().unwrap();
        let full_path = dump_dir.path().join("full.heliodump");
        let inc_path = dump_dir.path().join("inc.heliodump");

        {
            let db = EmbeddedDatabase::new(db_dir.path()).unwrap();
            db.execute("CREATE TABLE keep_tbl (id INT PRIMARY KEY)").unwrap();
            db.execute("INSERT INTO keep_tbl VALUES (1)").unwrap();
            db.execute("CREATE TABLE mod_tbl (id INT PRIMARY KEY, v TEXT)").unwrap();
            db.execute("INSERT INTO mod_tbl VALUES (1, 'a')").unwrap();
        }

        let base_cmd = |output: PathBuf, append: bool| DumpCommand {
            output,
            append,
            compression: "zstd".to_string(),
            connection: None,
            verbose: false,
            data_dir: Some(db_dir.path().to_path_buf()),
            memory: false,
            config: None,
            format: "binary".to_string(),
            dialect: "nano".to_string(),
            tables: None,
            schema_only: false,
            data_only: false,
            exclude_tables: Vec::new(),
        };

        base_cmd(full_path.clone(), false).execute().unwrap();

        {
            let db = EmbeddedDatabase::new(db_dir.path()).unwrap();
            db.execute("INSERT INTO mod_tbl VALUES (2, 'b')").unwrap();
        }

        base_cmd(inc_path.clone(), true).execute().unwrap();
        let layout = crate::storage::dump::verify_dump_file(&inc_path).unwrap();
        assert_eq!(layout.tables, vec!["mod_tbl"]);

        let err = base_cmd(inc_path, true).execute().unwrap_err().to_string();
        assert!(
            err.contains("No dirty tables to dump"),
            "second append with no writes should report no dirty tables: {err}"
        );
    }
}
