//! Full-text search regression tests (FTS / tsvector / tsquery / @@).
//!
//! Tracks what EasyRAG was forced to work around in
//! `heliosdb_nano_adapter.py` before v3.13.0 landed Postgres-compatible
//! FTS scalar functions.

use heliosdb_nano::{EmbeddedDatabase, Result, Value};

fn seed_articles(db: &EmbeddedDatabase) -> Result<()> {
    db.execute("CREATE TABLE articles (id SERIAL PRIMARY KEY, title TEXT, body TEXT, body_tsv TSVECTOR)")?;
    db.execute(
        "INSERT INTO articles (title, body, body_tsv) VALUES \
            ('A', 'hello heliosdb fulltext', to_tsvector('hello heliosdb fulltext')), \
            ('B', 'lorem ipsum dolor sit amet', to_tsvector('lorem ipsum dolor sit amet')), \
            ('C', 'HeliosDB Nano is fast',     to_tsvector('HeliosDB Nano is fast'))",
    )?;
    Ok(())
}

#[test]
fn to_tsvector_returns_token_list() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    let rows = db.query("SELECT to_tsvector('Hello, World!')", &[])?;
    let got = match &rows[0].values[0] {
        Value::Json(s) => s.clone(),
        other => panic!("expected Json, got {other:?}"),
    };
    // Normalised, lower-cased, whitespace-tokenised.
    assert_eq!(got, r#"["hello","world"]"#);
    Ok(())
}

#[test]
fn tsvector_optional_config_arg_is_accepted() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    // `to_tsvector('english', text)` is the two-arg form Postgres
    // apps emit; we accept the config but ignore it.
    let rows = db.query("SELECT to_tsvector('english', 'HeliosDB')", &[])?;
    if let Value::Json(s) = &rows[0].values[0] {
        assert_eq!(s, r#"["heliosdb"]"#);
    } else {
        panic!("expected Json");
    }
    Ok(())
}

#[test]
fn ts_match_operator_filters_rows() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    seed_articles(&db)?;
    let rows = db.query(
        "SELECT title FROM articles WHERE body_tsv @@ to_tsquery('heliosdb')",
        &[],
    )?;
    // Rows A and C both contain 'heliosdb'; B does not.
    assert_eq!(rows.len(), 2);
    Ok(())
}

#[test]
fn ts_rank_cd_produces_non_zero_for_match() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    seed_articles(&db)?;
    let rows = db.query(
        "SELECT ts_rank_cd(body_tsv, to_tsquery('heliosdb')) AS r \
         FROM articles \
         WHERE body_tsv @@ to_tsquery('heliosdb')",
        &[],
    )?;
    assert_eq!(rows.len(), 2);
    for r in &rows {
        let score = match r.values[0] {
            Value::Float8(f) => f,
            Value::Float4(f) => f as f64,
            _ => panic!("expected float"),
        };
        assert!(score > 0.0, "expected positive BM25 score, got {score}");
    }
    Ok(())
}

#[test]
fn ts_rank_cd_returns_zero_for_miss() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    let rows = db.query(
        "SELECT ts_rank_cd(to_tsvector('cats and dogs'), to_tsquery('fox'))",
        &[],
    )?;
    let score = match rows[0].values[0] {
        Value::Float8(f) => f,
        _ => panic!("expected Float8"),
    };
    assert_eq!(score, 0.0);
    Ok(())
}

#[test]
fn gin_index_ddl_is_accepted() -> Result<()> {
    // Django / SQLAlchemy migrations emit this — we accept the DDL
    // even though no backing index is built yet.
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE t (id SERIAL PRIMARY KEY, body TEXT, body_tsv TSVECTOR)")?;
    db.execute("CREATE INDEX t_body_fts ON t USING gin (body_tsv)")?;
    db.execute("CREATE INDEX t_body_gist ON t USING gist (body_tsv)")?;
    Ok(())
}

#[test]
fn version_string_matches_cargo() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    let rows = db.query("SELECT version()", &[])?;
    let v = match &rows[0].values[0] {
        Value::String(s) => s.clone(),
        _ => panic!("expected String"),
    };
    // Must end with the real crate version — no more stale "3.7.0".
    let cargo_ver = env!("CARGO_PKG_VERSION");
    assert!(
        v.contains(cargo_ver),
        "version() = {:?}; expected to contain {:?}",
        v,
        cargo_ver
    );
    Ok(())
}

#[test]
fn fts_null_propagation() -> Result<()> {
    // NULL tsvector or tsquery should propagate NULL through @@ and ts_rank_cd.
    let db = EmbeddedDatabase::new_in_memory()?;
    let rows = db.query("SELECT ts_rank_cd(NULL, to_tsquery('x'))", &[])?;
    assert!(matches!(rows[0].values[0], Value::Null));
    Ok(())
}

#[test]
fn probe_insert_omitted_column_stores_full_tuple() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE hh (id SERIAL PRIMARY KEY, n TEXT)")?;
    db.execute("INSERT INTO hh (n) VALUES ('bb')")?;
    let rows = db.query("SELECT * FROM hh", &[])?;
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values.len(), 2, "tuple: {:?}", rows[0].values);
    Ok(())
}

#[test]
fn probe_insert_returning_omitted_column_returns_full_tuple() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE hh (id SERIAL PRIMARY KEY, n TEXT)")?;
    let (count, rows) = db.execute_returning("INSERT INTO hh (n) VALUES ('bb') RETURNING *")?;
    assert_eq!(count, 1);
    assert_eq!(rows.len(), 1);
    assert_eq!(rows[0].values.len(), 2, "returning tuple: {:?}", rows[0].values);
    Ok(())
}

/// A whole document as the query: each of its words is one condition. Expected
/// values from PostgreSQL 18.
#[test]
fn a_query_of_thousands_of_words_matches() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    for count in [70, 5_000] {
        let words = vec!["word"; count];
        for query in [
            format!("to_tsquery('simple', '{}')", words.join(" & ")),
            format!("to_tsquery('simple', '{}')", words.join(" | ")),
            format!("plainto_tsquery('simple', '{}')", words.join(" ")),
            format!("websearch_to_tsquery('simple', '{}')", words.join(" ")),
        ] {
            let start: String = query.chars().take(40).collect();
            for (document, matches) in [("a word", true), ("another", false)] {
                let rows = db.query(&format!("SELECT to_tsvector('simple', '{document}') @@ {query}"), &[])?;
                assert_eq!(
                    rows[0].values[0],
                    Value::Boolean(matches),
                    "{count} words, {start}, {document}"
                );
            }
        }
    }
    Ok(())
}

/// A query that nests too deep is refused with an error, and the next one works.
#[test]
fn a_query_nested_too_deep_is_refused() {
    let thread = std::thread::Builder::new().stack_size(16 * 1024 * 1024).spawn(|| {
        let db = EmbeddedDatabase::new_in_memory().unwrap();
        for query in [
            format!("{}word{}", "(".repeat(100_000), ")".repeat(100_000)),
            format!("{}word", "!".repeat(100_000)),
            format!("{}word{}", "(b & ".repeat(5_000), ")".repeat(5_000)),
            format!("{}word", "!".repeat(200)),
        ] {
            let start: String = query.chars().take(20).collect();
            for sql in [
                format!("SELECT to_tsquery('simple', '{query}')"),
                format!("SELECT '{query}'::tsquery"),
            ] {
                let error = db.query(&sql, &[]).unwrap_err();
                assert_eq!(error.raised_sqlstate(), Some("54001"), "{start}: {error}");
            }
        }
        let rows = db
            .query(
                "SELECT to_tsvector('simple', 'a word') @@ to_tsquery('simple', '((word)) & !!word')",
                &[],
            )
            .unwrap();
        assert_eq!(rows[0].values[0], Value::Boolean(true));
    });
    thread.unwrap().join().unwrap();
}

#[test]
fn f16_t2_04_deep_tsquery_matches_and_excessive_nesting_rejects_54001() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    let rows = db.query(
        "SELECT to_tsvector('english', 'a') @@ to_tsquery('english', 'a' || repeat(' & a', 55))",
        &[],
    )?;
    assert_eq!(rows.len(), 1);
    assert_eq!(
        rows.first().and_then(|r| r.values.first()),
        Some(&Value::Boolean(true))
    );

    let paren_rows = db.query(
        &format!(
            "SELECT to_tsvector('english', 'a') @@ to_tsquery('english', '{}a{}')",
            "(".repeat(2000),
            ")".repeat(2000)
        ),
        &[],
    )?;
    assert_eq!(
        paren_rows.first().and_then(|r| r.values.first()),
        Some(&Value::Boolean(true))
    );

    let nested = format!("{}a{}", "(a & ".repeat(70), ")".repeat(70));
    let res = db.query(
        &format!("SELECT to_tsvector('english', 'a') @@ to_tsquery('english', '{nested}')"),
        &[],
    );
    assert!(res.is_err(), "nested depth 70 tsquery must be rejected with 54001");
    if let Err(err) = res {
        assert_eq!(err.raised_sqlstate(), Some("54001"), "unexpected error: {err}");
    }

    let neg = format!("{}a", "!".repeat(200));
    let res_neg = db.query(
        &format!("SELECT to_tsvector('english', 'a') @@ to_tsquery('english', '{neg}')"),
        &[],
    );
    assert!(res_neg.is_err(), "200 negations must be rejected with 54001");
    if let Err(err) = res_neg {
        assert_eq!(err.raised_sqlstate(), Some("54001"), "unexpected error: {err}");
    }
    Ok(())
}
