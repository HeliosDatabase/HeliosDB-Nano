//! `GET /metrics`: Prometheus text exposition (format 0.0.4) on the HTTP
//! listener.
//!
//! Fail closed: the endpoint is served only to a request that presents the
//! monitoring key (`[observability] metrics_token` or `metrics_token_file`)
//! as `Authorization: Bearer <key>` or `X-Monitoring-Key: <key>`, or — when
//! `[observability] metrics_allow_loopback = true` — to a client on the
//! loopback address. Everything else, including every request to a server
//! that has no key configured, is answered 403. The check runs in the HTTP
//! guard ([`super::http_auth`]) before the API's own authentication, so a
//! monitoring key is all a scraper needs.
//!
//! Families come from this module (process, audit log) and from sources the
//! subsystems register with [`register_source`].

use std::fmt::Write as _;
use std::net::IpAddr;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, OnceLock, RwLock};
use std::time::Instant;

use axum::http::HeaderMap;
use subtle::ConstantTimeEq;

/// Content type of the exposition.
pub const CONTENT_TYPE: &str = "text/plain; version=0.0.4; charset=utf-8";

/// Header a scraper may carry the key in instead of `Authorization`.
pub const MONITORING_KEY_HEADER: &str = "x-monitoring-key";

static TOKEN: RwLock<Option<String>> = RwLock::new(None);
static ALLOW_LOOPBACK: AtomicBool = AtomicBool::new(false);
static STARTED: OnceLock<Instant> = OnceLock::new();

/// Writes metric families (complete `# HELP`/`# TYPE` blocks) to the output.
pub type Source = Arc<dyn Fn(&mut String) + Send + Sync>;

static SOURCES: RwLock<Vec<Source>> = RwLock::new(Vec::new());

/// Set who may read `/metrics` (the server, at start and on reload).
pub fn configure(token: Option<String>, allow_loopback: bool) {
    let _ = STARTED.get_or_init(Instant::now);
    if let Ok(mut slot) = TOKEN.write() {
        *slot = token.filter(|t| !t.is_empty());
    }
    ALLOW_LOOPBACK.store(allow_loopback, Ordering::Release);
}

/// Add a family source (a subsystem's counters).
pub fn register_source(source: Source) {
    if let Ok(mut sources) = SOURCES.write() {
        sources.push(source);
    }
}

fn presented_key(headers: &HeaderMap) -> Option<&str> {
    if let Some(key) = headers.get(MONITORING_KEY_HEADER).and_then(|v| v.to_str().ok()) {
        return Some(key.trim());
    }
    let auth = headers.get(axum::http::header::AUTHORIZATION)?.to_str().ok()?;
    let (scheme, rest) = auth.split_once(' ')?;
    scheme.eq_ignore_ascii_case("bearer").then(|| rest.trim())
}

/// Whether a request with `headers` from `peer` may read `/metrics`.
pub fn authorized(headers: &HeaderMap, peer: Option<IpAddr>) -> bool {
    let expected = TOKEN.read().ok().and_then(|slot| slot.clone());
    if let (Some(expected), Some(presented)) = (expected.as_deref(), presented_key(headers)) {
        // Constant-time for equal lengths; a length mismatch fails anyway.
        if bool::from(expected.as_bytes().ct_eq(presented.as_bytes())) {
            return true;
        }
    }
    ALLOW_LOOPBACK.load(Ordering::Acquire) && peer.is_some_and(|ip| ip.is_loopback())
}

fn family(out: &mut String, name: &str, kind: &str, help: &str, value: impl std::fmt::Display) {
    let _ = writeln!(out, "# HELP {name} {help}");
    let _ = writeln!(out, "# TYPE {name} {kind}");
    let _ = writeln!(out, "{name} {value}");
}

/// The exposition.
pub fn render() -> String {
    let mut out = String::with_capacity(2048);
    let _ = writeln!(out, "# HELP heliosdb_build_info Build of the running server.");
    let _ = writeln!(out, "# TYPE heliosdb_build_info gauge");
    let _ = writeln!(
        out,
        "heliosdb_build_info{{version=\"{}\"}} 1",
        env!("CARGO_PKG_VERSION")
    );
    let uptime = STARTED.get().map_or(0.0, |t| t.elapsed().as_secs_f64());
    family(
        &mut out,
        "heliosdb_uptime_seconds",
        "gauge",
        "Seconds since the server started.",
        uptime,
    );
    let (written, failures) = crate::audit::sink::counters();
    family(
        &mut out,
        "heliosdb_audit_enabled",
        "gauge",
        "1 when the audit log is installed.",
        u8::from(crate::audit::sink::active().is_some()),
    );
    family(
        &mut out,
        "heliosdb_audit_records_written_total",
        "counter",
        "Audit records appended.",
        written,
    );
    family(
        &mut out,
        "heliosdb_audit_write_failures_total",
        "counter",
        "Audit records that could not be written.",
        failures,
    );
    let (enc_invocations, enc_due) = crate::storage::tde::aggregate_encryption_metrics();
    family(
        &mut out,
        "heliosdb_encryption_invocations_total",
        "counter",
        "Total AEAD seal invocations across active data keys.",
        enc_invocations,
    );
    family(
        &mut out,
        "heliosdb_encryption_rotation_due",
        "gauge",
        "1 when any active data key is due for manual rotation.",
        u8::from(enc_due),
    );
    let backends: Vec<crate::session::scoped::BackendSnapshot> = crate::session::scoped::live_backends()
        .iter()
        .filter_map(|e| e.value().upgrade().map(|s| s.snapshot()))
        .collect();
    family(
        &mut out,
        "heliosdb_sessions_active",
        "gauge",
        "Currently registered live sessions across all surfaces.",
        backends.len(),
    );
    let mut by_surface_state: std::collections::BTreeMap<(&'static str, &'static str), usize> =
        std::collections::BTreeMap::new();
    for b in &backends {
        let surface = match b.listener {
            Some("tcp" | "tls" | "unix") => "pg",
            Some("mysql") => "mysql",
            Some("http") => "http",
            Some("mcp") => "mcp",
            Some("admin") => "admin",
            _ => "embedded",
        };
        let state = match b.state {
            "active" => "active",
            "idle in transaction" => "idle_in_transaction",
            "idle in transaction (aborted)" => "idle_in_transaction_aborted",
            _ => "idle",
        };
        *by_surface_state.entry((surface, state)).or_insert(0) += 1;
    }
    if !by_surface_state.is_empty() {
        let _ = writeln!(
            out,
            "# HELP heliosdb_sessions_by_state Live sessions grouped by surface and state."
        );
        let _ = writeln!(out, "# TYPE heliosdb_sessions_by_state gauge");
        for ((surface, state), count) in by_surface_state {
            let _ = writeln!(
                out,
                "heliosdb_sessions_by_state{{surface=\"{surface}\",state=\"{state}\"}} {count}"
            );
        }
    }
    if let Ok(sources) = SOURCES.read() {
        for source in sources.iter() {
            source(&mut out);
        }
    }
    out
}

#[cfg(test)]
#[allow(clippy::unwrap_used)]
mod tests {
    use super::*;
    use axum::http::HeaderValue;

    #[test]
    fn fails_closed_and_accepts_the_key() {
        configure(None, false);
        let mut headers = HeaderMap::new();
        assert!(!authorized(&headers, Some(IpAddr::from([127, 0, 0, 1]))));
        configure(Some("k3y".into()), false);
        headers.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer k3y"),
        );
        assert!(authorized(&headers, None));
        headers.insert(
            axum::http::header::AUTHORIZATION,
            HeaderValue::from_static("Bearer nope"),
        );
        assert!(!authorized(&headers, None));
        let mut other = HeaderMap::new();
        other.insert(MONITORING_KEY_HEADER, HeaderValue::from_static("k3y"));
        assert!(authorized(&other, None));
        configure(None, true);
        assert!(authorized(&HeaderMap::new(), Some(IpAddr::from([127, 0, 0, 1]))));
        assert!(!authorized(&HeaderMap::new(), Some(IpAddr::from([10, 0, 0, 1]))));
        configure(None, false);
        let text = render();
        assert!(text.contains("# TYPE heliosdb_audit_records_written_total counter"));
        assert!(text.lines().all(|l| l.starts_with('#') || l.split(' ').count() == 2));
    }
}
