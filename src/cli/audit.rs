//! Offline audit chain verification (`heliosdb-nano audit verify`).

use std::path::{Path, PathBuf};

use crate::audit::chain::{verify, VerifyReport};
use crate::{Config, Error, Result};

/// Resolve the audit segment directory from CLI flags or a positional
/// `<path-or-data-dir>` argument.
pub fn resolve_audit_log_dir(
    positional: Option<PathBuf>,
    dir: Option<PathBuf>,
    data_dir: Option<PathBuf>,
    config_path: Option<&Path>,
) -> Result<PathBuf> {
    let config = config_path.map(Config::from_file).transpose()?;
    if let Some(explicit_dir) = dir {
        return Ok(explicit_dir);
    }
    if let Some(pos) = positional {
        if pos.is_file() {
            if let Some(parent) = pos.parent() {
                return Ok(parent.to_path_buf());
            }
        }
        let nested = pos.join("audit");
        if nested.is_dir() {
            return Ok(nested);
        }
        return Ok(pos);
    }
    if let Some(cfg_dir) = config.as_ref().and_then(|c| c.audit.log_path.clone()) {
        return Ok(cfg_dir);
    }
    if let Some(dd) = data_dir {
        return Ok(dd.join("audit"));
    }
    if let Some(sp) = config.as_ref().and_then(|c| c.storage.path.clone()) {
        return Ok(sp.join("audit"));
    }
    Err(Error::config(
        "audit verify: give <path-or-data-dir>, --dir, --data-dir or --config",
    ))
}

/// Verify the audit log hash chain at `dir`, printing human or JSON output and
/// returning the process exit code (`0` on intact chain, `2` on tamper or gap).
pub fn run_audit_verify(dir: &Path, from: Option<u64>, to: Option<u64>, json: bool) -> Result<i32> {
    let report = verify(dir, from, to).map_err(|e| Error::io(format!("{}: {e}", dir.display())))?;
    let code = match &report {
        VerifyReport::Ok { records } => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "ok": true,
                        "dir": dir.display().to_string(),
                        "records": records,
                    })
                );
            } else {
                println!("audit log {}: chain verifies ({records} records)", dir.display());
            }
            0
        }
        VerifyReport::Broken { segment, line, reason } => {
            if json {
                println!(
                    "{}",
                    serde_json::json!({
                        "ok": false,
                        "dir": dir.display().to_string(),
                        "segment": segment,
                        "line": line,
                        "reason": reason,
                    })
                );
            } else {
                println!("audit log {}: BROKEN at {segment} line {line}: {reason}", dir.display());
            }
            2
        }
    };
    Ok(code)
}
