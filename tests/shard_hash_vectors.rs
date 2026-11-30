#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! Published `partition_hash_v1` vectors, standalone zero-engine verifier,
//! separate-process stability check, and SQL scalar function tests.

use heliosdb_nano::{EmbeddedDatabase, Value};
use serde::Deserialize;
use std::path::Path;

#[derive(Debug, Deserialize)]
struct VectorRow {
    name: String,
    types: Vec<String>,
    values: Vec<Option<String>>,
    bytes_hex: String,
    hash_hex: String,
    slot: u16,
}

fn load_vectors() -> Vec<VectorRow> {
    let path = Path::new(env!("CARGO_MANIFEST_DIR")).join("docs/reference/shard-node-vectors.json");
    let raw = std::fs::read_to_string(&path).expect("read shard-node-vectors.json");
    serde_json::from_str(&raw).expect("parse shard-node-vectors.json")
}

/// Standalone reference implementation of `partition_hash_v1` written purely
/// from the public specification, with zero dependency on `heliosdb_nano`!
mod standalone_verifier {
    const P1: u64 = 0x9E37_79B1_85EB_CA87;
    const P2: u64 = 0xC2B2_AE3D_27D4_EB4F;
    const P3: u64 = 0x1656_67B1_9E37_79F9;
    const P4: u64 = 0x85EB_CA77_C2B2_AE63;
    const P5: u64 = 0x27D4_EB2F_1656_67C5;

    fn le_u64(b: &[u8]) -> u64 {
        b.iter().take(8).rev().fold(0u64, |acc, &x| (acc << 8) | u64::from(x))
    }

    fn round(acc: u64, inp: u64) -> u64 {
        acc.wrapping_add(inp.wrapping_mul(P2)).rotate_left(31).wrapping_mul(P1)
    }

    fn merge(hash: u64, lane: u64) -> u64 {
        (hash ^ round(0, lane)).wrapping_mul(P1).wrapping_add(P4)
    }

    pub fn xxh64_seed0(bytes: &[u8]) -> u64 {
        let mut i = 0usize;
        let n = bytes.len();
        let mut h = if n >= 32 {
            let mut lanes = [P1.wrapping_add(P2), P2, 0, 0u64.wrapping_sub(P1)];
            while i + 32 <= n {
                for (k, lane) in lanes.iter_mut().enumerate() {
                    *lane = round(*lane, le_u64(&bytes[i + 8 * k..i + 8 * k + 8]));
                }
                i += 32;
            }
            let mut acc = lanes[0]
                .rotate_left(1)
                .wrapping_add(lanes[1].rotate_left(7))
                .wrapping_add(lanes[2].rotate_left(12))
                .wrapping_add(lanes[3].rotate_left(18));
            for lane in lanes {
                acc = merge(acc, lane);
            }
            acc
        } else {
            P5
        };
        h = h.wrapping_add(n as u64);
        while i + 8 <= n {
            h = (h ^ round(0, le_u64(&bytes[i..i + 8])))
                .rotate_left(27)
                .wrapping_mul(P1)
                .wrapping_add(P4);
            i += 8;
        }
        while i + 4 <= n {
            h = (h ^ le_u64(&bytes[i..i + 4]).wrapping_mul(P1))
                .rotate_left(23)
                .wrapping_mul(P2)
                .wrapping_add(P3);
            i += 4;
        }
        while i < n {
            h = (h ^ u64::from(bytes[i]).wrapping_mul(P5))
                .rotate_left(11)
                .wrapping_mul(P1);
            i += 1;
        }
        h ^= h >> 33;
        h = h.wrapping_mul(P2);
        h ^= h >> 29;
        h = h.wrapping_mul(P3);
        h ^= h >> 32;
        h
    }

    pub fn decode_hex(s: &str) -> Vec<u8> {
        assert_eq!(s.len() % 2, 0);
        (0..s.len())
            .step_by(2)
            .map(|i| u8::from_str_radix(&s[i..i + 2], 16).expect("hex byte"))
            .collect()
    }
}

fn hex_of(bytes: &[u8]) -> String {
    bytes.iter().map(|b| format!("{b:02x}")).collect()
}

#[test]
fn standalone_verifier_confirms_every_published_vector_without_engine() {
    let vectors = load_vectors();
    assert_eq!(vectors.len(), 46, "expected 44 design vectors + 2 D2 collision vectors");

    // Published XXH64(seed=0) reference checks
    assert_eq!(standalone_verifier::xxh64_seed0(b""), 0xef46_db37_51d8_e999);
    assert_eq!(standalone_verifier::xxh64_seed0(b"a"), 0xd24e_c4f1_a98c_6e5b);
    assert_eq!(standalone_verifier::xxh64_seed0(b"abc"), 0x44bc_2cf5_ad77_0999);

    for row in &vectors {
        let bytes = standalone_verifier::decode_hex(&row.bytes_hex);
        let hash = standalone_verifier::xxh64_seed0(&bytes);
        assert_eq!(
            format!("{hash:016x}"),
            row.hash_hex,
            "standalone hash mismatch on {}",
            row.name
        );
        let slot = (hash & 0x3FFF) as u16;
        assert_eq!(slot, row.slot, "standalone slot mismatch on {}", row.name);
    }

    // D2 check: ('a\0', 'b') vs ('a', '\0b') must never collide
    let d2a = vectors.iter().find(|v| v.name.starts_with("D2a_")).unwrap();
    let d2b = vectors.iter().find(|v| v.name.starts_with("D2b_")).unwrap();
    assert_ne!(d2a.bytes_hex, d2b.bytes_hex);
    assert_ne!(d2a.hash_hex, d2b.hash_hex);
    assert_ne!(d2a.slot, d2b.slot);
}

#[test]
fn sql_hdb_shard_slot_and_key_bytes_match_every_published_vector() {
    let db = EmbeddedDatabase::new_in_memory().expect("db");
    let vectors = load_vectors();

    for row in &vectors {
        if row.types.is_empty() {
            // Empty key is tested via partition_hash(&[]) in unit tests; SQL function requires >= 1 arg (42883).
            let err = db.query("SELECT hdb_shard_slot()", &[]).unwrap_err();
            assert_eq!(err.raised_sqlstate(), Some("42883"), "0-arg error: {err}");
            continue;
        }
        // Build typed SQL argument list for non-NUL strings, or bind parameters for NUL-containing strings
        let has_nul = row
            .values
            .iter()
            .any(|v| v.as_deref().is_some_and(|s| s.contains('\0')));
        if has_nul {
            let mut placeholders = Vec::new();
            let mut params = Vec::new();
            for (ty, val) in row.types.iter().zip(row.values.iter()) {
                assert_eq!(ty, "text");
                placeholders.push(format!("${}", params.len() + 1));
                params.push(Value::String(val.clone().unwrap()));
            }
            let args_sql = placeholders.join(", ");
            let slot_rows = db
                .query_params(&format!("SELECT hdb_shard_slot({args_sql})"), &params)
                .unwrap();
            assert_eq!(
                slot_rows[0].values[0],
                Value::Int4(i32::from(row.slot)),
                "slot mismatch on {}",
                row.name
            );
            let byte_rows = db
                .query_params(&format!("SELECT hdb_shard_key_bytes({args_sql})"), &params)
                .unwrap();
            let Value::Bytes(ref b) = byte_rows[0].values[0] else {
                panic!("expected Bytes on {}", row.name);
            };
            assert_eq!(hex_of(b), row.bytes_hex, "bytes mismatch on {}", row.name);
            continue;
        }

        let mut exprs = Vec::new();
        for (ty, val) in row.types.iter().zip(row.values.iter()) {
            let expr = match (ty.as_str(), val.as_deref()) {
                ("null", None) => "NULL".to_string(),
                ("integer", Some(v)) => format!("({v})::integer"),
                ("bigint", Some(v)) => format!("({v})::bigint"),
                ("smallint", Some(v)) => format!("({v})::smallint"),
                ("boolean", Some(v)) => format!("{v}::boolean"),
                ("float8", Some(v)) => format!("'{v}'::double precision"),
                ("float4", Some(v)) => format!("'{v}'::real"),
                ("numeric", Some(v)) => format!("'{v}'::numeric"),
                ("text", Some(v)) => format!("'{}'::text", v.replace('\'', "''")),
                ("char(5)", Some(v)) => format!("'{}'::char(5)", v.replace('\'', "''")),
                ("bytea", Some(v)) => format!("'\\x{v}'::bytea"),
                ("date", Some(v)) => format!("'{v}'::date"),
                ("timestamp", Some(v)) => format!("'{v}'::timestamp"),
                ("timestamptz", Some(v)) => format!("'{v}'::timestamptz"),
                ("time", Some(v)) => format!("'{v}'::time"),
                ("uuid", Some(v)) => format!("'{v}'::uuid"),
                other => panic!("unexpected vector type/val: {other:?}"),
            };
            exprs.push(expr);
        }
        let args_sql = exprs.join(", ");

        // Both statement families: query() and query_params()
        for use_params in [false, true] {
            let slot_sql = format!("SELECT hdb_shard_slot({args_sql})");
            let slot_rows = if use_params {
                db.query_params(&slot_sql, &[]).unwrap()
            } else {
                db.query(&slot_sql, &[]).unwrap()
            };
            assert_eq!(
                slot_rows[0].values[0],
                Value::Int4(i32::from(row.slot)),
                "slot mismatch on {} (params={use_params})",
                row.name
            );

            let bytes_sql = format!("SELECT hdb_shard_key_bytes({args_sql})");
            let byte_rows = if use_params {
                db.query_params(&bytes_sql, &[]).unwrap()
            } else {
                db.query(&bytes_sql, &[]).unwrap()
            };
            let Value::Bytes(ref b) = byte_rows[0].values[0] else {
                panic!("expected Bytes on {}", row.name);
            };
            assert_eq!(
                hex_of(b),
                row.bytes_hex,
                "bytes mismatch on {} (params={use_params})",
                row.name
            );
        }
    }
}

#[test]
fn bare_decimal_literal_and_domain_errors_match_spec() {
    let db = EmbeddedDatabase::new_in_memory().expect("db");

    // Bare `1.5` and `1.50` in SQL hash as numeric (slot 6785), distinct from `1.5::float8` (slot 1629)
    let r_num = db
        .query("SELECT hdb_shard_slot(1.5), hdb_shard_slot(1.50)", &[])
        .unwrap();
    assert_eq!(r_num[0].values[0], Value::Int4(6785));
    assert_eq!(r_num[0].values[1], Value::Int4(6785));

    // Integer 1 (slot 21) vs Numeric 1 (slot 6785? no, numeric 1 is tag 04 '1') must differ
    let r_int_vs_num = db
        .query("SELECT hdb_shard_slot(1), hdb_shard_slot(1::numeric)", &[])
        .unwrap();
    assert_eq!(r_int_vs_num[0].values[0], Value::Int4(21));
    assert_ne!(r_int_vs_num[0].values[0], r_int_vs_num[0].values[1]);

    // Unsupported type (JSONB) -> SQLSTATE 0A000
    let err_json = db.query("SELECT hdb_shard_slot('{\"a\":1}'::jsonb)", &[]).unwrap_err();
    assert_eq!(err_json.raised_sqlstate(), Some("0A000"), "got: {err_json}");

    // Out-of-domain / NaN numeric -> SQLSTATE 22003
    let err_nan = db
        .query_params("SELECT hdb_shard_slot($1)", &[Value::Numeric("NaN".to_string())])
        .unwrap_err();
    assert_eq!(err_nan.raised_sqlstate(), Some("22003"), "got: {err_nan}");

    let err_huge = db
        .query_params(
            "SELECT hdb_shard_slot($1)",
            &[Value::Numeric(
                "99999999999999999999999999999999999999999999".to_string(),
            )],
        )
        .unwrap_err();
    assert_eq!(err_huge.raised_sqlstate(), Some("22003"), "got: {err_huge}");
}

#[test]
fn separate_process_hash_stability_d1() {
    if std::env::var_os("SHARD_VECTOR_SUBPROC").is_some() {
        return;
    }
    let exe = std::env::current_exe().expect("current test binary");
    let out = std::process::Command::new(exe)
        .env("SHARD_VECTOR_SUBPROC", "1")
        .args([
            "--exact",
            "sql_hdb_shard_slot_and_key_bytes_match_every_published_vector",
        ])
        .output()
        .expect("spawn child test process");
    assert!(
        out.status.success(),
        "child process failed:\nstdout: {}\nstderr: {}",
        String::from_utf8_lossy(&out.stdout),
        String::from_utf8_lossy(&out.stderr)
    );
}
