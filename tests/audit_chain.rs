#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
use heliosdb_nano::audit::chain::*;
use std::fs;

fn entry(class: EventClass, stmt: &str) -> AuditEntry {
    AuditEntry {
        role: "admin".into(),
        class: Some(class),
        statement: stmt.into(),
        outcome: "ok".into(),
        ..Default::default()
    }
}

fn tmp(name: &str) -> std::path::PathBuf {
    let d = std::path::PathBuf::from(std::env::var("HOME").unwrap())
        .join(".cache")
        .join("audit-chain-tests")
        .join(name);
    let _ = fs::remove_dir_all(&d);
    d
}

#[test]
fn chain_verifies_and_continues_across_restart() {
    let d = tmp("restart");
    let w = ChainWriter::open(ChainConfig::new(&d)).unwrap();
    for i in 0..5 {
        w.append(entry(EventClass::Ddl, &format!("CREATE TABLE t{i}"))).unwrap();
    }
    drop(w);
    let w = ChainWriter::open(ChainConfig::new(&d)).unwrap();
    for _ in 0..3 {
        w.append(entry(EventClass::Read, "SELECT 1")).unwrap();
    }
    w.flush().unwrap();
    assert_eq!(verify(&d, None, None).unwrap(), VerifyReport::Ok { records: 8 });
    assert_eq!(read_all(&d).unwrap().last().unwrap().seq, 8);
    let _ = fs::remove_dir_all(&d);
}

#[test]
fn tampering_is_detected_at_the_right_place() {
    let d = tmp("tamper");
    let w = ChainWriter::open(ChainConfig::new(&d)).unwrap();
    for i in 0..6 {
        w.append(entry(EventClass::Admin, &format!("stmt {i}"))).unwrap();
    }
    let seg = d.join("audit-00000001.log");
    let orig = fs::read_to_string(&seg).unwrap();
    // flip a byte in record 3
    fs::write(&seg, orig.replacen("stmt 2", "stmt X", 1)).unwrap();
    match verify(&d, None, None).unwrap() {
        VerifyReport::Broken { line, .. } => assert_eq!(line, 3),
        r => panic!("{r:?}"),
    }
    // delete record 3
    let kept: Vec<&str> = orig
        .lines()
        .enumerate()
        .filter(|(i, _)| *i != 2)
        .map(|(_, l)| l)
        .collect();
    fs::write(&seg, kept.join("\n") + "\n").unwrap();
    match verify(&d, None, None).unwrap() {
        VerifyReport::Broken { line, .. } => assert_eq!(line, 3),
        r => panic!("{r:?}"),
    }
    let _ = fs::remove_dir_all(&d);
}

#[test]
fn rotation_keeps_chain_and_retention_trims() {
    let d = tmp("rotate");
    let mut cfg = ChainConfig::new(&d);
    cfg.max_segment_bytes = 400;
    let w = ChainWriter::open(cfg.clone()).unwrap();
    for i in 0..12 {
        w.append(entry(EventClass::Role, &format!("GRANT {i}"))).unwrap();
    }
    let n = fs::read_dir(&d).unwrap().count();
    assert!(n > 2);
    assert_eq!(verify(&d, None, None).unwrap(), VerifyReport::Ok { records: 12 });
    // a whole middle segment removed breaks the chain
    fs::remove_file(d.join("audit-00000002.log")).unwrap();
    assert!(matches!(verify(&d, None, None).unwrap(), VerifyReport::Broken { .. }));
    let _ = fs::remove_dir_all(&d);
    // retention
    cfg.max_segments = 2;
    let w = ChainWriter::open(cfg).unwrap();
    for i in 0..12 {
        w.append(entry(EventClass::Role, &format!("GRANT {i}"))).unwrap();
    }
    assert!(fs::read_dir(&d).unwrap().count() <= 2);
    assert!(matches!(verify(&d, None, None).unwrap(), VerifyReport::Ok { .. }));
    let _ = fs::remove_dir_all(&d);
}

#[test]
fn on_error_refuse_vs_continue_and_filters() {
    let d = tmp("onerr");
    let mut cfg = ChainConfig::new(&d);
    cfg.events = vec![EventClass::Ddl];
    cfg.redact_literals = true;
    let w = ChainWriter::open(cfg.clone()).unwrap();
    w.append(entry(EventClass::Read, "SELECT 1")).unwrap();
    w.append(entry(EventClass::Ddl, "INSERT INTO t VALUES ('secret', 42)"))
        .unwrap();
    let recs = read_all(&d).unwrap();
    assert_eq!(recs.len(), 1);
    assert_eq!(recs[0].entry.statement, "INSERT INTO t VALUES (?, ?)");
    assert_eq!(
        redact_literals("SELECT $1, E'a\\'b', $$x 'y'$$, $t$ 1 $t$, t1.c2 FROM t1 WHERE a = 'it''s' AND b = 3.5"),
        "SELECT $1, E?, ?, ?, t1.c2 FROM t1 WHERE a = ? AND b = ?"
    );
    // break the log: replace the directory by a file so writes fail after rotation is forced
    let mut small = cfg.clone();
    small.max_segment_bytes = 1;
    let w = ChainWriter::open(small.clone()).unwrap();
    w.append(entry(EventClass::Ddl, "CREATE TABLE first")).unwrap();
    fs::remove_dir_all(&d).unwrap();
    fs::write(&d, b"x").unwrap();
    assert!(w.append(entry(EventClass::Ddl, "CREATE TABLE a")).is_err());
    assert_eq!(w.failures(), 1);
    fs::remove_file(&d).unwrap();
    small.on_error = OnError::Continue;
    fs::create_dir_all(&d).unwrap();
    let w = ChainWriter::open(small).unwrap();
    w.append(entry(EventClass::Ddl, "CREATE TABLE first")).unwrap();
    fs::remove_dir_all(&d).unwrap();
    fs::write(&d, b"x").unwrap();
    w.append(entry(EventClass::Ddl, "CREATE TABLE a")).unwrap();
    assert_eq!(w.failures(), 1);
    let _ = fs::remove_file(&d);
}

#[test]
fn a_torn_last_line_is_not_glued_to_the_next_record() {
    let d = tmp("torn");
    let w = ChainWriter::open(ChainConfig::new(&d)).unwrap();
    for i in 0..3 {
        w.append(entry(EventClass::Ddl, &format!("CREATE TABLE t{i}"))).unwrap();
    }
    drop(w);
    // A crash in the middle of the fourth record's write.
    let seg = d.join("audit-00000001.log");
    let mut bytes = fs::read(&seg).unwrap();
    bytes.extend_from_slice(b"{\"seq\":4,\"time\":\"20");
    fs::write(&seg, &bytes).unwrap();
    let w = ChainWriter::open(ChainConfig::new(&d)).unwrap();
    w.append(entry(EventClass::Ddl, "CREATE TABLE after")).unwrap();
    drop(w);
    assert!(d.join("audit-00000002.log").exists());
    let records = read_all(&d).unwrap();
    assert_eq!(records.len(), 4);
    assert_eq!(records[3].seq, 4);
    assert_eq!(records[3].prev, records[2].hash);
    // The fragment is the cut-short end of its segment: the chain verifies
    // around it.
    assert_eq!(verify(&d, None, None).unwrap(), VerifyReport::Ok { records: 4 });
    // A complete record cut down to a fragment is not excused: the record
    // after it links to the record that is gone.
    let whole = fs::read_to_string(&seg).unwrap();
    let two: Vec<&str> = whole.lines().take(2).collect();
    fs::write(&seg, two.join("\n") + "\n{\"seq\":3,\"time\":\"20").unwrap();
    match verify(&d, None, None).unwrap() {
        VerifyReport::Broken { segment, line, .. } => {
            assert_eq!(segment, "audit-00000002.log");
            assert_eq!(line, 1);
        }
        r => panic!("{r:?}"),
    }
    // A fragment that is not the last line of its segment is unparseable.
    fs::write(&seg, two.join("\n") + "\n{\"seq\":3,\n").unwrap();
    match verify(&d, None, None).unwrap() {
        VerifyReport::Broken { segment, line, .. } => {
            assert_eq!(segment, "audit-00000001.log");
            assert_eq!(line, 3);
        }
        r => panic!("{r:?}"),
    }
    let _ = fs::remove_dir_all(&d);
}

#[test]
fn cli_audit_verify_checks_dir_and_to_range() {
    let d = tmp("cli_verify");
    let w = ChainWriter::open(ChainConfig::new(&d)).unwrap();
    for i in 0..3 {
        w.append(entry(EventClass::Ddl, &format!("CREATE TABLE c{i}"))).unwrap();
    }
    drop(w);

    let out = std::process::Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args(["audit", "verify", "--dir"])
        .arg(&d)
        .args(["--to", "2"])
        .output()
        .unwrap();
    assert!(out.status.success(), "stderr: {}", String::from_utf8_lossy(&out.stderr));
    let _ = fs::remove_dir_all(&d);
}

#[test]
fn audit_age_rotation_and_observability_metrics_token_config_load() {
    let d = tmp("obs_cfg");
    fs::create_dir_all(&d).unwrap();
    let token_path = d.join("metrics.key");
    fs::write(&token_path, "secret-metrics-key\nignored\n").unwrap();
    let cfg_path = d.join("helios.toml");
    fs::write(
        &cfg_path,
        format!(
            "[audit]
enabled = true
max_segment_age_secs = 60

[observability]
metrics_allow_loopback = true
metrics_token_file = {token_path:?}
"
        ),
    )
    .unwrap();

    let mut cfg = heliosdb_nano::Config::from_file(&cfg_path).unwrap();
    assert_eq!(cfg.audit.max_segment_age_secs, 60);
    assert!(cfg.observability.metrics_allow_loopback);
    assert_eq!(
        cfg.observability.resolve_metrics_token().unwrap().as_deref(),
        Some("secret-metrics-key")
    );
    cfg.observability.metrics_token = Some("inline-key".to_string());
    assert_eq!(
        cfg.observability.resolve_metrics_token().unwrap().as_deref(),
        Some("inline-key")
    );
    let _ = fs::remove_dir_all(&d);
}
