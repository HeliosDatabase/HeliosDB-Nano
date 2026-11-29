//! Restore command implementation

use crate::storage::{DumpCompressionType, DumpManager, RestoreExisting, RestoreOptions};
use crate::{Config, EmbeddedDatabase, Error, Result};
use colored::Colorize;
use indicatif::{ProgressBar, ProgressStyle};
use std::path::PathBuf;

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

        // Determine target directory
        let target_dir = self
            .target
            .clone()
            .unwrap_or_else(|| PathBuf::from("./heliosdb-data-restored"));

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
        let mut db = if let Some(ref _conn) = self.connection {
            return Err(Error::config(
                "Server mode restore not yet implemented. Use --target for embedded mode.".to_string(),
            ));
        } else {
            if self.verbose {
                println!("{}", "Opening target database...".dimmed());
            }
            match self.config {
                Some(ref path) => {
                    let mut config = Config::from_file(path)?;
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
        let report = match dump_manager.restore(&options, &mut db) {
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
