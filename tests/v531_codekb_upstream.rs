#![forbid(unsafe_code)]
#![cfg(all(feature = "code-graph", feature = "graph-rag", feature = "mcp-endpoint"))]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use heliosdb_nano::code_graph::{
    ast_diff, code_index_with_embedder, lsp_body_diff, AsOfRef, CodeIndexOptions, DiffChange, Embedder,
};
use heliosdb_nano::graph_rag::{ChunkStrategy, GraphRagOptions, GraphRagScoring, IngestDocsOptions};
use heliosdb_nano::mcp::call_tool;
use heliosdb_nano::{EmbeddedDatabase, Result, Value};
use serde_json::json;

struct FixedDimMockEmbedder {
    dim: usize,
}

impl Embedder for FixedDimMockEmbedder {
    fn dimension(&self) -> Option<usize> {
        Some(self.dim)
    }

    fn embed(&self, text: &str) -> Result<Option<Vec<f32>>> {
        let mut v = vec![0.0_f32; self.dim];
        v[0] = (text.len().max(1)) as f32;
        Ok(Some(v))
    }
}

#[test]
fn split_markdown_headings_ignores_fenced_hash_comments() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE docs (id TEXT PRIMARY KEY, body TEXT)")?;
    let md = "\
# Deployment Guide

Intro line.

```bash
# not a heading in bash fence
echo ok
```

~~~yaml
# not a heading in tilde fence
key: val
~~~

## Rollback

Undo steps.
";
    db.execute_params_returning(
        "INSERT INTO docs VALUES ($1, $2)",
        &[Value::String("runbook".into()), Value::String(md.into())],
    )?;

    let stats = db.graph_rag_ingest_docs(&IngestDocsOptions {
        source_table: "docs".into(),
        id_col: "id".into(),
        text_col: "body".into(),
        title_col: None,
        chunk_by: ChunkStrategy::Headings,
        ..Default::default()
    })?;
    assert_eq!(stats.nodes_added, 4, "2 DocSection + 2 DocChunk only: {stats:?}");
    assert_eq!(stats.edges_added, 2, "2 PART_OF edges only: {stats:?}");

    let sections = db.query(
        "SELECT title FROM _hdb_graph_nodes WHERE node_kind = 'DocSection' ORDER BY node_id",
        &[],
    )?;
    let titles: Vec<String> = sections
        .into_iter()
        .filter_map(|r| match &r.values[0] {
            Value::String(s) => Some(s.clone()),
            _ => None,
        })
        .collect();
    assert_eq!(titles, vec!["Deployment Guide", "Rollback"]);
    Ok(())
}

#[test]
fn ingest_docs_updates_edited_doc_and_preserves_section_parent() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE docs (id TEXT PRIMARY KEY, body TEXT)")?;
    db.execute_params_returning(
        "INSERT INTO docs VALUES ($1, $2)",
        &[
            Value::String("guide".into()),
            Value::String("# Alpha\n\nv1 text\n".into()),
        ],
    )?;

    let opts = IngestDocsOptions::for_table("docs", "id", "body").with_chunk_by(ChunkStrategy::Headings);
    let first = db.graph_rag_ingest_docs(&opts)?;
    assert_eq!(first.nodes_added, 2);

    // Unchanged re-ingest skips in O(1) with zero writes.
    let noop = db.graph_rag_ingest_docs(&opts)?;
    assert_eq!(noop.nodes_added, 0);
    assert_eq!(noop.edges_added, 0);

    // Edit doc: change v1 text and add a second section.
    db.execute_params_returning(
        "UPDATE docs SET body = $1 WHERE id = 'guide'",
        &[Value::String(
            "# Alpha\n\nv2 text updated\n\n## Beta\n\nnew beta\n".into(),
        )],
    )?;
    let second = db.graph_rag_ingest_docs(&opts)?;
    assert_eq!(second.nodes_added, 4);
    assert_eq!(second.edges_added, 2);

    let chunks = db.query(
        "SELECT source_ref, text FROM _hdb_graph_nodes WHERE node_kind = 'DocChunk' ORDER BY source_ref",
        &[],
    )?;
    assert_eq!(chunks.len(), 2, "stale chunks must be replaced cleanly: {chunks:?}");
    let edge_cnt = db.query("SELECT COUNT(*) FROM _hdb_graph_edges WHERE edge_kind = 'PART_OF'", &[])?;
    assert!(matches!(edge_cnt[0].values[0], Value::Int8(2) | Value::Int4(2)));
    Ok(())
}

#[test]
fn ingest_docs_strips_frontmatter_and_prepends_breadcrumbs() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE docs (id TEXT PRIMARY KEY, body TEXT)")?;
    let md = "\
---
title: \"Service Runbook\"
source_url: https://wiki.example.internal/runbook
updated_at: 2026-12-17
tags:
  - ops
  - urgent
---
# Operations

Overview here.

## Ziel

Restore primary quickly.
";
    db.execute_params_returning(
        "INSERT INTO docs VALUES ($1, $2)",
        &[Value::String("rb1".into()), Value::String(md.into())],
    )?;

    let opts = IngestDocsOptions::for_table("docs", "id", "body")
        .with_strip_frontmatter(true)
        .with_prepend_breadcrumbs(true);
    db.graph_rag_ingest_docs(&opts)?;

    let rows = db.query(
        "SELECT title, text, extra FROM _hdb_graph_nodes WHERE source_ref = 'doc:rb1:chunk:1'",
        &[],
    )?;
    assert_eq!(rows.len(), 1);
    let Value::String(ref text) = rows[0].values[1] else {
        panic!("expected chunk text");
    };
    assert!(!text.contains("source_url:"), "frontmatter must be stripped: {text}");
    assert!(
        text.starts_with("[Service Runbook > Operations > Ziel]\n"),
        "expected breadcrumb prefix, got: {text}"
    );
    let Value::String(ref extra) = rows[0].values[2] else {
        panic!("expected extra JSON");
    };
    let parsed: serde_json::Value = serde_json::from_str(extra).unwrap();
    assert_eq!(
        parsed["frontmatter"]["source_url"].as_str(),
        Some("https://wiki.example.internal/runbook")
    );
    assert_eq!(parsed["frontmatter"]["tags"][0].as_str(), Some("ops"));
    Ok(())
}

#[test]
fn graph_rag_search_respects_max_chunks_per_doc_bm25_and_hybrid_rrf() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE docs (id TEXT PRIMARY KEY, body TEXT)")?;
    let mut long_a = String::from("# Runbook A\n\n");
    for i in 1..=6 {
        long_a.push_str(&format!(
            "## Step {i}\n\nfailover replication standby quorum section {i}\n\n"
        ));
    }
    let long_b = "# Runbook B\n\n## Recovery\n\nstandby promotion replication quorum checklist\n";
    db.execute_params_returning(
        "INSERT INTO docs VALUES ($1, $2), ($3, $4)",
        &[
            Value::String("doc_a".into()),
            Value::String(long_a),
            Value::String("doc_b".into()),
            Value::String(long_b.into()),
        ],
    )?;

    let opts = IngestDocsOptions::for_table("docs", "id", "body")
        .with_strip_frontmatter(true)
        .with_prepend_breadcrumbs(true);
    db.graph_rag_ingest_docs(&opts)?;

    let bm25_hits = db.graph_rag_search(&GraphRagOptions {
        seed_text: "quorum replication standby".into(),
        hops: 0,
        limit: 4,
        scoring: GraphRagScoring::Bm25,
        max_chunks_per_doc: Some(2),
        ..Default::default()
    })?;
    assert!(bm25_hits.iter().all(|h| h.extra.is_some() && h.score.is_some()));
    let a_hits = bm25_hits
        .iter()
        .filter(|h| h.source_ref.as_deref().is_some_and(|s| s.starts_with("doc:doc_a:")))
        .count();
    let b_hits = bm25_hits
        .iter()
        .filter(|h| h.source_ref.as_deref().is_some_and(|s| s.starts_with("doc:doc_b:")))
        .count();
    assert!(a_hits <= 2, "doc_a exceeded cap: {a_hits}");
    assert!(
        b_hits >= 1,
        "doc_b should appear due to max_chunks_per_doc diversity: {bm25_hits:?}"
    );

    // Exercise HybridRrf with an explicit vector seed boosting doc_b chunk.
    let doc_b_id = db
        .query(
            "SELECT node_id FROM _hdb_graph_nodes WHERE source_ref = 'doc:doc_b:chunk:1'",
            &[],
        )?
        .into_iter()
        .find_map(|r| match r.values.first() {
            Some(Value::Int4(n)) => Some(i64::from(*n)),
            Some(Value::Int8(n)) => Some(*n),
            _ => None,
        })
        .unwrap();

    let hybrid_hits = db.graph_rag_search(&GraphRagOptions {
        seed_text: "replication".into(),
        hops: 0,
        limit: 3,
        scoring: GraphRagScoring::HybridRrf,
        max_chunks_per_doc: Some(1),
        vector_seeds: vec![(doc_b_id, 0.99)],
        ..Default::default()
    })?;
    assert_eq!(hybrid_hits[0].node_id, doc_b_id);
    assert!(hybrid_hits[0].score.unwrap_or(0.0) > 0.0);
    Ok(())
}

#[test]
fn mcp_lsp_and_graphrag_and_cross_branch_ast_diff_work() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE src (path TEXT PRIMARY KEY, lang TEXT, content TEXT)")?;
    db.execute("CREATE TABLE docs (id TEXT PRIMARY KEY, body TEXT)")?;
    db.execute_params_returning(
        "INSERT INTO src VALUES ($1, 'rust', $2)",
        &[
            Value::String("lib.rs".into()),
            Value::String("pub fn alpha() {}\n".into()),
        ],
    )?;
    db.execute_params_returning(
        "INSERT INTO docs VALUES ($1, $2)",
        &[
            Value::String("notes".into()),
            Value::String("# Main Note\n\nmainbranchsentinel\n".into()),
        ],
    )?;
    db.code_index(CodeIndexOptions::for_table("src"))?;
    db.graph_rag_ingest_docs(&IngestDocsOptions::for_table("docs", "id", "body"))?;

    db.create_branch("wt_a")?;
    db.with_request_branch_scope("wt_a", || {
        db.execute_params_returning(
            "UPDATE src SET content = $1 WHERE path = 'lib.rs'",
            &[Value::String("pub fn alpha_v2() {}\npub fn beta() {}\n".into())],
        )?;
        db.execute_params_returning(
            "INSERT INTO docs VALUES ($1, $2)",
            &[
                Value::String("wt_note".into()),
                Value::String("# Worktree Note\n\nworktreeonlysentinel\n".into()),
            ],
        )?;
        db.code_index(CodeIndexOptions::for_table("src"))?;
        db.graph_rag_ingest_docs(&IngestDocsOptions::for_table("docs", "id", "body"))?;
        Ok(())
    })?;

    // Main still has alpha, not beta; wt_a has beta, not alpha.
    let def_main = call_tool(
        Some(&db),
        "helios_lsp_definition",
        json!({ "name": "alpha", "branch": "main" }),
    );
    assert!(!def_main.is_error, "{def_main:?}");
    assert_eq!(def_main.payload["count"].as_i64(), Some(1));

    let def_wt = call_tool(
        Some(&db),
        "helios_lsp_definition",
        json!({ "name": "beta", "branch": "wt_a" }),
    );
    assert!(!def_wt.is_error, "{def_wt:?}");
    assert_eq!(def_wt.payload["count"].as_i64(), Some(1));

    // Branch-scoped MCP GraphRAG search.
    let gr_main = call_tool(
        Some(&db),
        "helios_graphrag_search",
        json!({ "seed_text": "worktreeonlysentinel", "branch": "main", "scoring": "bm25", "hops": 0 }),
    );
    assert_eq!(gr_main.payload["count"].as_i64(), Some(0));
    let gr_wt = call_tool(
        Some(&db),
        "helios_graphrag_search",
        json!({ "seed_text": "worktreeonlysentinel", "branch": "wt_a", "scoring": "bm25", "hops": 0 }),
    );
    assert_eq!(gr_wt.payload["count"].as_i64(), Some(1));

    // Cross-branch AsOfRef::Branch via Rust API & MCP tool.
    let diff_rows = ast_diff(&db, "lib.rs", &AsOfRef::branch("main"), &AsOfRef::branch("wt_a"))?;
    assert!(diff_rows
        .iter()
        .any(|r| r.change == DiffChange::Removed && r.qualified == "alpha"));
    assert!(diff_rows
        .iter()
        .any(|r| r.change == DiffChange::Added && r.qualified == "beta"));

    let mcp_diff = call_tool(
        Some(&db),
        "helios_ast_diff",
        json!({
            "path": "lib.rs",
            "at_a": { "branch": "main" },
            "at_b": { "branch": "wt_a" }
        }),
    );
    assert!(!mcp_diff.is_error, "{mcp_diff:?}");
    assert_eq!(mcp_diff.payload["count"].as_i64(), Some(3));
    let _ = lsp_body_diff(&db, 1, &AsOfRef::branch("main"), &AsOfRef::branch("wt_a"))?;
    Ok(())
}

#[test]
fn clean_start_body_vec_autocommit_and_populated_force_reparse() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE src (path TEXT PRIMARY KEY, lang TEXT, content TEXT)")?;
    db.execute_params_returning(
        "INSERT INTO src VALUES ($1, 'rust', $2)",
        &[
            Value::String("m.rs".into()),
            Value::String("pub fn caller() { callee(); }\npub fn callee() {}\n".into()),
        ],
    )?;

    // First run on brand-new DB using dimension-reporting embedder must not fail with
    // `_hdb_code_symbols schema has 12 cols`.
    let stats = code_index_with_embedder(
        &db,
        CodeIndexOptions::for_table("src"),
        Box::new(FixedDimMockEmbedder { dim: 384 }),
    )?;
    assert_eq!(stats.symbols_written, 2);
    assert_eq!(stats.embed_calls, 2);

    // Populated force_reparse = true with _hdb_code_symbol_refs present must truncate safely.
    let mut force_opts = CodeIndexOptions::for_table("src");
    force_opts.force_reparse = true;
    let stats2 = code_index_with_embedder(&db, force_opts, Box::new(FixedDimMockEmbedder { dim: 384 }))?;
    assert_eq!(stats2.symbols_written, 2);
    Ok(())
}

#[test]
fn bash_grammar_extracts_functions_calls_and_sources() -> Result<()> {
    let db = EmbeddedDatabase::new_in_memory()?;
    db.execute("CREATE TABLE src (path TEXT PRIMARY KEY, lang TEXT, content TEXT)")?;
    let script = "\
#!/usr/bin/env bash
source ./common.sh

deploy_service() {
    echo \"deploying\"
    check_health
}

function check_health() {
    curl -fsS http://127.0.0.1/health
}
";
    db.execute_params_returning(
        "INSERT INTO src VALUES ($1, 'bash', $2)",
        &[Value::String("deploy.sh".into()), Value::String(script.into())],
    )?;

    let stats = db.code_index(CodeIndexOptions::for_table("src"))?;
    assert!(stats.symbols_written >= 2, "{stats:?}");

    let syms = db.query("SELECT name FROM _hdb_code_symbols ORDER BY line_start", &[])?;
    let names: Vec<String> = syms
        .into_iter()
        .filter_map(|r| match &r.values[0] {
            Value::String(s) => Some(s.clone()),
            _ => None,
        })
        .collect();
    assert!(names.contains(&"deploy_service".to_string()), "{names:?}");
    assert!(names.contains(&"check_health".to_string()), "{names:?}");

    let refs = db.query("SELECT kind, to_name FROM _hdb_code_symbol_refs ORDER BY line", &[])?;
    let ref_pairs: Vec<(String, String)> = refs
        .into_iter()
        .filter_map(|r| match (&r.values[0], &r.values[1]) {
            (Value::String(k), Value::String(t)) => Some((k.clone(), t.clone())),
            _ => None,
        })
        .collect();
    assert!(
        ref_pairs.iter().any(|(k, t)| k == "IMPORTS" && t == "./common.sh"),
        "missing bash source import: {ref_pairs:?}"
    );
    assert!(
        ref_pairs.iter().any(|(k, t)| k == "CALLS" && t == "check_health"),
        "missing bash function call ref: {ref_pairs:?}"
    );
    Ok(())
}
