//! Integration tests for 5.0 full-text search boolean/phrase/prefix/weighted
//! ranking and SQLite `STRFTIME` / `JULIANDAY` compatibility functions.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::float_cmp
)]

use heliosdb_nano::{EmbeddedDatabase, Value};

fn scalar_bool(db: &EmbeddedDatabase, sql: &str) -> bool {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
    match rows[0].values[0] {
        Value::Boolean(b) => b,
        ref other => panic!("{sql}: expected Boolean, got {other:?}"),
    }
}

fn scalar_f64(db: &EmbeddedDatabase, sql: &str) -> f64 {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
    match rows[0].values[0] {
        Value::Float8(f) => f,
        Value::Float4(f) => f64::from(f),
        ref other => panic!("{sql}: expected Float8, got {other:?}"),
    }
}

fn scalar_str(db: &EmbeddedDatabase, sql: &str) -> String {
    let rows = db.query(sql, &[]).unwrap_or_else(|e| panic!("{sql}: {e}"));
    match &rows[0].values[0] {
        Value::String(s) => s.clone(),
        other => panic!("{sql}: expected String, got {other:?}"),
    }
}

#[test]
fn fts_boolean_phrase_prefix_websearch_and_weights_work() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    // Boolean AND / OR / NOT / parentheses
    assert!(scalar_bool(
        &db,
        "SELECT to_tsvector('the quick brown fox') @@ to_tsquery('quick & fox')"
    ));
    assert!(!scalar_bool(
        &db,
        "SELECT to_tsvector('the quick brown fox') @@ to_tsquery('quick & wolf')"
    ));
    assert!(scalar_bool(
        &db,
        "SELECT to_tsvector('the quick brown fox') @@ to_tsquery('(wolf | fox) & !tiger')"
    ));
    assert!(!scalar_bool(
        &db,
        "SELECT to_tsvector('the quick brown fox') @@ to_tsquery('fox & !quick')"
    ));

    // Prefix match `:*`
    assert!(scalar_bool(
        &db,
        "SELECT to_tsvector('heliosdb database engine') @@ to_tsquery('helios:* & eng:*')"
    ));

    // Phrase `<->` / `<2>` and `phraseto_tsquery` / `plainto_tsquery` / `websearch_to_tsquery`
    assert!(scalar_bool(
        &db,
        "SELECT to_tsvector('the quick brown fox') @@ phraseto_tsquery('quick brown')"
    ));
    assert!(!scalar_bool(
        &db,
        "SELECT to_tsvector('the quick brown fox') @@ phraseto_tsquery('brown quick')"
    ));
    assert!(scalar_bool(
        &db,
        "SELECT to_tsvector('the quick brown fox') @@ to_tsquery('quick <2> fox')"
    ));
    assert!(!scalar_bool(
        &db,
        "SELECT to_tsvector('the quick brown fox') @@ plainto_tsquery('quick missing')"
    ));
    assert!(scalar_bool(
        &db,
        "SELECT to_tsvector('the quick brown fox') @@ websearch_to_tsquery('\"quick brown\" -wolf')"
    ));
    assert!(!scalar_bool(
        &db,
        "SELECT to_tsvector('the quick brown fox') @@ websearch_to_tsquery('\"quick brown\" -fox')"
    ));

    // Weighted ranking (`setweight` + `ts_rank` weight array + normalization)
    let score_a = scalar_f64(
        &db,
        "SELECT ts_rank('{0.1, 0.2, 0.4, 1.0}', setweight(to_tsvector('heliosdb engine'), 'A'), to_tsquery('heliosdb'))",
    );
    let score_d = scalar_f64(
        &db,
        "SELECT ts_rank('{0.1, 0.2, 0.4, 1.0}', setweight(to_tsvector('heliosdb engine'), 'D'), to_tsquery('heliosdb'))",
    );
    assert!(
        score_a > score_d * 5.0,
        "weight A ({score_a}) must rank higher than weight D ({score_d})"
    );

    // Non-matching boolean query scores 0.0 even when one conjunct is present
    let miss = scalar_f64(
        &db,
        "SELECT ts_rank(to_tsvector('heliosdb engine'), to_tsquery('heliosdb & missing'))",
    );
    assert_eq!(miss, 0.0);

    // Normalization bit 32 bounds score in [0, 1)
    let norm32 = scalar_f64(
        &db,
        "SELECT ts_rank(to_tsvector('heliosdb engine'), to_tsquery('heliosdb'), 32)",
    );
    assert!(norm32 > 0.0 && norm32 < 1.0, "norm 32 score={norm32}");
}

#[test]
fn sqlite_strftime_and_julianday_work() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();

    assert_eq!(
        scalar_str(&db, "SELECT STRFTIME('%Y-%m-%d %H:%M:%S', '2026-11-30 15:04:05')"),
        "2026-11-30 15:04:05"
    );
    assert_eq!(
        scalar_str(
            &db,
            "SELECT STRFTIME('%Y-%m-%d', '2026-11-30 15:04:05', 'start of month', '+1 month')"
        ),
        "2026-12-01"
    );
    assert_eq!(
        scalar_str(&db, "SELECT STRFTIME('%Y-%m-%d', 0, 'unixepoch')"),
        "1970-01-01"
    );

    // Unix epoch 1970-01-01 00:00:00 UTC == Julian day 2440587.5
    let jd_epoch = scalar_f64(&db, "SELECT JULIANDAY('1970-01-01 00:00:00')");
    assert!((jd_epoch - 2_440_587.5).abs() < 1e-6, "jd_epoch={jd_epoch}");

    let diff_days = scalar_f64(
        &db,
        "SELECT JULIANDAY('2026-11-30 12:00:00') - JULIANDAY('2026-11-20 12:00:00')",
    );
    assert!((diff_days - 10.0).abs() < 1e-6, "diff_days={diff_days}");
}
