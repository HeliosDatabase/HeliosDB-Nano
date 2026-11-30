//! Structured shard redirect, fencing, and reference-table errors (`HD001`, `HD002`, `HD003`).
//!
//! Uses [`crate::Error::Raised`] so PostgreSQL (`ErrorResponse` fields `C`, `M`, `D`, `H`, `t`),
//! MySQL (`5901`/`5902`/`5903` + SQLSTATE `HD001`..`HD003`), REST (`421`/`409` JSON), and the
//! embedded Rust API share one structured representation.

use crate::Error;

/// SQLSTATE for slot ownership / wrong-shard / handover freeze refusals.
pub const SQLSTATE_WRONG_SHARD: &str = "HD001";

/// SQLSTATE for session pin (`expected_shard_map_version` / `expected_authority_epoch`) mismatches.
pub const SQLSTATE_PIN_MISMATCH: &str = "HD002";

/// SQLSTATE for unguarded reference-table writes or version drift (`hdb_reference_expect`).
pub const SQLSTATE_REFERENCE_WRITE: &str = "HD003";

/// MySQL error code for `HD001`.
pub const MYSQL_ERRNO_WRONG_SHARD: u16 = 5901;

/// MySQL error code for `HD002`.
pub const MYSQL_ERRNO_PIN_MISMATCH: u16 = 5902;

/// MySQL error code for `HD003`.
pub const MYSQL_ERRNO_REFERENCE_WRITE: u16 = 5903;

/// Reason token for an `HD001` slot refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SlotRefusalReason {
    NotOwned,
    Handover,
    Importing,
    MapUnset,
    MapUnconfirmed,
}

impl SlotRefusalReason {
    /// Machine-friendly token carried in `HINT`.
    pub const fn token(self) -> &'static str {
        match self {
            Self::NotOwned => "not_owned",
            Self::Handover => "handover",
            Self::Importing => "importing",
            Self::MapUnset => "map_unset",
            Self::MapUnconfirmed => "map_unconfirmed",
        }
    }

    /// Human-readable description carried in `MESSAGE`.
    pub const fn description(self) -> &'static str {
        match self {
            Self::NotOwned => "is not owned by this node",
            Self::Handover => "is frozen during range handover",
            Self::Importing => "is currently importing onto this node",
            Self::MapUnset => "cannot be served because the shard map is not set",
            Self::MapUnconfirmed => "cannot be served because the restored shard map is unconfirmed",
        }
    }
}

/// Build an `HD001` wrong-shard / slot refusal error.
///
/// `DETAIL` strictly follows `slot=<n> shard_map_version=<n>` (unsigned decimal ASCII,
/// single-space separated); `owner_shard_id` and `reason` travel in `HINT` and `MESSAGE`.
pub fn shard_slot_refused(
    table: Option<&str>,
    slot: u16,
    shard_map_version: u64,
    reason: SlotRefusalReason,
    owner_shard_id: Option<&str>,
) -> Error {
    let message = match table {
        Some(tbl) => format!("slot {slot} of table \"{tbl}\" {}", reason.description()),
        None => format!("slot {slot} {}", reason.description()),
    };
    let detail = format!("slot={slot} shard_map_version={shard_map_version}");
    let hint = match owner_shard_id.filter(|s| !s.is_empty()) {
        Some(owner) => format!(
            "Refresh shard map and route slot {slot} to owner_shard_id={owner} (reason={}).",
            reason.token()
        ),
        None => format!(
            "Refresh shard map from cluster coordinator and retry on owning shard (reason={}).",
            reason.token()
        ),
    };
    let err = Error::Raised {
        sqlstate: SQLSTATE_WRONG_SHARD.to_string(),
        message,
        detail: Some(detail),
        hint: Some(hint),
    };
    stash_for_mysql_wire(&err);
    err
}

/// Build an `HD002` session-pin / epoch mismatch error.
///
/// `DETAIL` strictly follows `shard_map_version=<n> authority_epoch=<n>`.
pub fn shard_pin_mismatch(
    expected_map_version: Option<u64>,
    expected_epoch: Option<u64>,
    actual_map_version: u64,
    actual_epoch: u64,
) -> Error {
    let exp_v = expected_map_version.map_or_else(|| "any".to_string(), |v| v.to_string());
    let exp_e = expected_epoch.map_or_else(|| "any".to_string(), |e| e.to_string());
    let message = format!(
        "session expects shard map version {exp_v} and authority epoch {exp_e}; \
         this node has {actual_map_version} and {actual_epoch}"
    );
    let detail = format!("shard_map_version={actual_map_version} authority_epoch={actual_epoch}");
    let hint =
        "Update hdb.expected_shard_map_version / hdb.expected_authority_epoch or reconnect through router.".to_string();
    let err = Error::Raised {
        sqlstate: SQLSTATE_PIN_MISMATCH.to_string(),
        message,
        detail: Some(detail),
        hint: Some(hint),
    };
    stash_for_mysql_wire(&err);
    err
}

/// Build an `HD003` reference-table direct-write refusal error.
///
/// `DETAIL` strictly follows `reference_version=<n>`.
pub fn reference_write_refused(table: &str, reference_version: u64) -> Error {
    let err = Error::Raised {
        sqlstate: SQLSTATE_REFERENCE_WRITE.to_string(),
        message: format!(
            "write to reference table \"{table}\" is refused on a sharded node unless \
             hdb.reference_broadcast is enabled"
        ),
        detail: Some(format!("reference_version={reference_version}")),
        hint: Some("Issue SET LOCAL hdb.reference_broadcast = on from a superuser broadcast session.".to_string()),
    };
    stash_for_mysql_wire(&err);
    err
}

/// Build an `HD003` reference-table version expectation mismatch error (`hdb_reference_expect`).
pub fn reference_version_mismatch(table: &str, expected: u64, actual: u64) -> Error {
    let err = Error::Raised {
        sqlstate: SQLSTATE_REFERENCE_WRITE.to_string(),
        message: format!("reference table \"{table}\" content version mismatch (expected {expected}, actual {actual})"),
        detail: Some(format!("reference_version={actual}")),
        hint: Some("Resynchronize reference table data across shards before broadcasting.".to_string()),
    };
    stash_for_mysql_wire(&err);
    err
}

/// Build an `HD003` reference-table digest expectation mismatch error (`hdb_reference_expect`).
pub fn reference_digest_mismatch(table: &str, expected: &str, actual: &str, reference_version: u64) -> Error {
    let err = Error::Raised {
        sqlstate: SQLSTATE_REFERENCE_WRITE.to_string(),
        message: format!("reference table \"{table}\" digest mismatch (expected {expected}, actual {actual})"),
        detail: Some(format!("reference_version={reference_version}")),
        hint: Some("Resynchronize reference table data across shards before broadcasting.".to_string()),
    };
    stash_for_mysql_wire(&err);
    err
}

/// Record `err` on the active MySQL session if running on a MySQL wire connection,
/// preserving `sqlstate` and `detail` across `Error::to_string()`.
pub(crate) fn stash_for_mysql_wire(err: &Error) {
    if let Some(scoped) = crate::session_scoped_state_tls() {
        if scoped.is_mysql_wire() {
            if let Some(mapped) = mysql_shard_error(err) {
                scoped.record_mysql_shard_error(mapped);
            }
        }
    }
}

/// Parse space-separated `key=value` pairs from a shard error's `DETAIL` string.
pub fn parse_detail_pairs(detail: &str) -> Vec<(String, String)> {
    detail
        .split(' ')
        .filter_map(|token| {
            let (k, v) = token.split_once('=')?;
            if k.is_empty() || v.is_empty() {
                None
            } else {
                Some((k.to_string(), v.to_string()))
            }
        })
        .collect()
}

/// Format an `Error` for the MySQL `ERR` packet when it is `HD001`, `HD002`, or `HD003`.
pub fn mysql_shard_error(error: &Error) -> Option<(u16, &'static str, String)> {
    let Error::Raised {
        sqlstate,
        message,
        detail,
        ..
    } = error
    else {
        return None;
    };
    let (errno, state) = match sqlstate.as_str() {
        SQLSTATE_WRONG_SHARD => (MYSQL_ERRNO_WRONG_SHARD, SQLSTATE_WRONG_SHARD),
        SQLSTATE_PIN_MISMATCH => (MYSQL_ERRNO_PIN_MISMATCH, SQLSTATE_PIN_MISMATCH),
        SQLSTATE_REFERENCE_WRITE => (MYSQL_ERRNO_REFERENCE_WRITE, SQLSTATE_REFERENCE_WRITE),
        _ => return None,
    };
    let formatted = match detail {
        Some(d) if !d.is_empty() => format!("{message} [{d}]"),
        _ => message.clone(),
    };
    Some((errno, state, formatted))
}

impl Error {
    /// True when this error is an `HD001` slot-ownership refusal.
    pub fn is_shard_slot_refused(&self) -> bool {
        self.raised_sqlstate() == Some(SQLSTATE_WRONG_SHARD)
    }

    /// True when this error is an `HD002` session-pin mismatch.
    pub fn is_shard_pin_mismatch(&self) -> bool {
        self.raised_sqlstate() == Some(SQLSTATE_PIN_MISMATCH)
    }

    /// True when this error is an `HD003` reference-table refusal or drift error.
    pub fn is_reference_write_refused(&self) -> bool {
        self.raised_sqlstate() == Some(SQLSTATE_REFERENCE_WRITE)
    }

    /// Machine-readable `key=value` pairs carried in `DETAIL` of `HD001` / `HD002` / `HD003`.
    pub fn shard_detail_pairs(&self) -> Vec<(String, String)> {
        match self {
            Error::Raised {
                sqlstate,
                detail: Some(d),
                ..
            } if matches!(
                sqlstate.as_str(),
                SQLSTATE_WRONG_SHARD | SQLSTATE_PIN_MISMATCH | SQLSTATE_REFERENCE_WRITE
            ) =>
            {
                parse_detail_pairs(d)
            }
            _ => Vec::new(),
        }
    }
}
