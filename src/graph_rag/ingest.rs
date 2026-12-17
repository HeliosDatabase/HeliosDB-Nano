//! Ingestion adapters (FR 4 §4.2).
//!
//! Each adapter takes a **structured** user table — one that the
//! caller has already loaded (via INSERT, COPY, an external parser,
//! etc.) — and projects it into the universal `_hdb_graph_*` schema.
//! The Nano project does not ship raw mbox or JSON-tracker parsers;
//! users either call the adapter against pre-parsed rows or use the
//! optional helper constructors on each adapter's options struct.
//!
//! The four adapters are:
//!
//! * [`ingest_docs`]    — text column → DocSection + DocChunk nodes.
//!   Splits on Markdown-style heading boundaries (`# heading`, `## heading`)
//!   when `chunk_by = Headings`; otherwise one DocChunk per row.
//!   `PART_OF` edges connect chunks to their section.
//! * [`ingest_email`]   — Email + Person nodes. AUTHORED_BY / REPLIES_TO / SENT_TO edges.
//! * [`ingest_issues`]  — Issue + Comment + Person nodes.
//!   REPORTED_BY / REPLIES_TO / FIXED_BY edges.
//! * [`ingest_qa`]      — InvestorQuestion + Answer + Person nodes.
//!   ASKS_ABOUT / ANSWERED_BY edges.
//!
//! Idempotent via `source_ref` keys (`doc:<id>`, `email:<mid>`, …).

use std::collections::{HashMap, HashSet};

use crate::{EmbeddedDatabase, Error, Result, Value};

use super::schema::ensure_tables;

// -- ingest_docs -------------------------------------------------------------

#[derive(Debug, Clone, Default)]
pub struct IngestDocsOptions {
    pub source_table: String,
    /// Column that holds the unique stable id per row (path, guid, …).
    pub id_col: String,
    /// Column that holds the full text body.
    pub text_col: String,
    /// Optional column for the title; falls back to frontmatter `title` or first heading/line.
    pub title_col: Option<String>,
    /// How to split the body.
    pub chunk_by: ChunkStrategy,
    /// Extract leading YAML frontmatter (`--- ... ---`) into `_hdb_graph_nodes.extra`
    /// and strip it from the chunk body text.
    pub strip_frontmatter: bool,
    /// Prepend `[Doc Title > H1 > H2]` ancestor breadcrumbs to non-empty `DocChunk` bodies.
    pub prepend_breadcrumbs: bool,
}

impl IngestDocsOptions {
    /// Construct defaults for indexing Markdown / text rows from `source_table`.
    pub fn for_table(
        source_table: impl Into<String>,
        id_col: impl Into<String>,
        text_col: impl Into<String>,
    ) -> Self {
        Self {
            source_table: source_table.into(),
            id_col: id_col.into(),
            text_col: text_col.into(),
            ..Default::default()
        }
    }

    pub fn with_title_col(mut self, title_col: impl Into<String>) -> Self {
        self.title_col = Some(title_col.into());
        self
    }

    pub fn with_chunk_by(mut self, chunk_by: ChunkStrategy) -> Self {
        self.chunk_by = chunk_by;
        self
    }

    pub fn with_strip_frontmatter(mut self, strip: bool) -> Self {
        self.strip_frontmatter = strip;
        self
    }

    pub fn with_prepend_breadcrumbs(mut self, prepend: bool) -> Self {
        self.prepend_breadcrumbs = prepend;
        self
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub enum ChunkStrategy {
    /// One DocChunk per row, no splitting.
    Row,
    /// Split on Markdown atx headings (`#`, `##`, …).  Each heading
    /// becomes a DocSection; the text beneath becomes a DocChunk
    /// with a `PART_OF` edge into the section.
    #[default]
    Headings,
}

#[derive(Debug, Clone, Default)]
pub struct IngestStats {
    pub nodes_added: u64,
    pub edges_added: u64,
    pub rows_seen: u64,
    pub rows_skipped: u64,
}

pub fn ingest_docs(db: &EmbeddedDatabase, opts: &IngestDocsOptions) -> Result<IngestStats> {
    ensure_tables(db)?;
    let mut stats = IngestStats::default();
    let cols = match &opts.title_col {
        Some(tc) => format!(
            "{id}, {text}, {title}",
            id = opts.id_col,
            text = opts.text_col,
            title = tc
        ),
        None => format!("{id}, {text}", id = opts.id_col, text = opts.text_col),
    };
    let rows = db.query(&format!("SELECT {cols} FROM {tbl}", tbl = opts.source_table), &[])?;

    // Build per-document digest + node id inventory from one scan so
    // edited documents cleanly drop stale nodes/edges and unchanged ones skip in O(1).
    let (existing_hashes, doc_nodes) = load_existing_doc_state(db)?;

    struct StagedDocNode {
        kind: &'static str,
        source_ref: String,
        title: Option<String>,
        text: Option<String>,
        extra: Option<String>,
        parent_section_idx: Option<usize>,
    }

    let mut stale_node_ids: Vec<i64> = Vec::new();
    let mut staged_nodes: Vec<StagedDocNode> = Vec::new();

    for row in rows {
        stats.rows_seen += 1;
        let id = as_string(row.values.first()).unwrap_or_default();
        if id.is_empty() {
            stats.rows_skipped += 1;
            continue;
        }
        let raw_body = as_string(row.values.get(1)).unwrap_or_default();
        let explicit_title = opts.title_col.as_deref().and_then(|_| as_string(row.values.get(2)));

        let (frontmatter_map, stripped_body) = if opts.strip_frontmatter {
            extract_yaml_frontmatter(&raw_body)
        } else {
            (None, raw_body.as_str())
        };

        let fm_title = frontmatter_map
            .as_ref()
            .and_then(|m| m.get("title"))
            .and_then(|v| v.as_str())
            .map(str::trim)
            .filter(|s| !s.is_empty())
            .map(str::to_string);

        let fallback_title = stripped_body
            .lines()
            .find(|l| !l.trim().is_empty())
            .map(|l| l.trim_start_matches('#').trim().to_string());

        let doc_title = explicit_title.or(fm_title).or(fallback_title);

        let digest = compute_doc_digest(
            &raw_body,
            doc_title.as_deref(),
            opts.chunk_by,
            opts.strip_frontmatter,
            opts.prepend_breadcrumbs,
        );
        if existing_hashes.get(&id).is_some_and(|h| h == &digest) {
            continue;
        }
        if let Some(old_ids) = doc_nodes.get(&id) {
            stale_node_ids.extend_from_slice(old_ids);
        }

        let mut extra_obj = serde_json::Map::new();
        extra_obj.insert("sha256".to_string(), serde_json::Value::String(digest));
        if let Some(fm) = frontmatter_map {
            if !fm.is_empty() {
                extra_obj.insert("frontmatter".to_string(), serde_json::Value::Object(fm));
            }
        }
        let extra_json = serde_json::Value::Object(extra_obj).to_string();

        match opts.chunk_by {
            ChunkStrategy::Row => {
                let src_ref = format!("doc:{id}");
                let body_out = if opts.prepend_breadcrumbs {
                    prepend_doc_breadcrumb(doc_title.as_deref(), &[], stripped_body)
                } else {
                    stripped_body.to_string()
                };
                staged_nodes.push(StagedDocNode {
                    kind: "DocChunk",
                    source_ref: src_ref,
                    title: doc_title,
                    text: Some(body_out),
                    extra: Some(extra_json),
                    parent_section_idx: None,
                });
            }
            ChunkStrategy::Headings => {
                let chunks = split_markdown_headings_with_breadcrumbs(stripped_body);
                for (i, chunk) in chunks.iter().enumerate() {
                    let mut section_idx: Option<usize> = None;
                    if chunk.level > 0 {
                        let s_idx = staged_nodes.len();
                        let section_ref = format!("doc:{id}:section:{i}");
                        staged_nodes.push(StagedDocNode {
                            kind: "DocSection",
                            source_ref: section_ref,
                            title: Some(chunk.heading.clone()),
                            text: None,
                            extra: Some(extra_json.clone()),
                            parent_section_idx: None,
                        });
                        section_idx = Some(s_idx);
                    }
                    if !chunk.content.trim().is_empty() {
                        let chunk_ref = format!("doc:{id}:chunk:{i}");
                        let chunk_title = if !chunk.heading.is_empty() {
                            Some(chunk.heading.clone())
                        } else {
                            doc_title.clone()
                        };
                        let chunk_body = if opts.prepend_breadcrumbs {
                            prepend_doc_breadcrumb(doc_title.as_deref(), &chunk.breadcrumbs, &chunk.content)
                        } else {
                            chunk.content.clone()
                        };
                        staged_nodes.push(StagedDocNode {
                            kind: "DocChunk",
                            source_ref: chunk_ref,
                            title: chunk_title,
                            text: Some(chunk_body),
                            extra: Some(extra_json.clone()),
                            parent_section_idx: section_idx,
                        });
                    }
                }
            }
        }
    }

    if stale_node_ids.is_empty() && staged_nodes.is_empty() {
        return Ok(stats);
    }

    let own_txn = !db.in_transaction();
    if own_txn {
        db.begin()?;
    }
    let write_res: Result<()> = (|| {
        // Delete stale incident edges then stale nodes in 250-id batches.
        stale_node_ids.sort_unstable();
        stale_node_ids.dedup();
        for batch in stale_node_ids.chunks(250) {
            let csv = batch.iter().map(i64::to_string).collect::<Vec<_>>().join(",");
            db.execute(&format!(
                "DELETE FROM _hdb_graph_edges WHERE from_node IN ({csv}) OR to_node IN ({csv})"
            ))?;
            db.execute(&format!("DELETE FROM _hdb_graph_nodes WHERE node_id IN ({csv})"))?;
        }

        // Batch-insert all DocSection / DocChunk rows (200 rows per RETURNING query).
        let mut inserted_ids: Vec<Option<i64>> = vec![None; staged_nodes.len()];
        for (chunk_idx, batch) in staged_nodes.chunks(200).enumerate() {
            let base_offset = chunk_idx * 200;
            let mut sql = String::from(
                "INSERT INTO _hdb_graph_nodes (node_kind, source_ref, title, text, extra) VALUES ",
            );
            let mut params: Vec<Value> = Vec::with_capacity(batch.len() * 5);
            for (j, node) in batch.iter().enumerate() {
                if j > 0 {
                    sql.push_str(", ");
                }
                let p = params.len();
                sql.push_str(&format!(
                    "(${}, ${}, ${}, ${}, ${})",
                    p + 1,
                    p + 2,
                    p + 3,
                    p + 4,
                    p + 5
                ));
                params.push(Value::String(node.kind.to_string()));
                params.push(Value::String(node.source_ref.clone()));
                params.push(node.title.as_ref().map_or(Value::Null, |s| Value::String(s.clone())));
                params.push(node.text.as_ref().map_or(Value::Null, |s| Value::String(s.clone())));
                params.push(node.extra.as_ref().map_or(Value::Null, |s| Value::String(s.clone())));
            }
            sql.push_str(" RETURNING node_id");
            let (_, ret_rows) = db.execute_params_returning(&sql, &params)?;
            if ret_rows.len() != batch.len() {
                return Err(Error::query_execution(
                    "ingest_docs multi-row INSERT returned unexpected row count",
                ));
            }
            for (j, r) in ret_rows.into_iter().enumerate() {
                let nid = match r.values.first() {
                    Some(Value::Int4(n)) => Some(i64::from(*n)),
                    Some(Value::Int8(n)) => Some(*n),
                    _ => None,
                };
                if let Some(slot) = inserted_ids.get_mut(base_offset + j) {
                    *slot = nid;
                }
            }
            stats.nodes_added += batch.len() as u64;
        }

        // Batch-insert PART_OF edges (250 rows per query).
        let mut edges: Vec<(i64, i64)> = Vec::new();
        for (idx, node) in staged_nodes.iter().enumerate() {
            if let Some(parent_idx) = node.parent_section_idx {
                if let (Some(Some(cid)), Some(Some(pid))) = (inserted_ids.get(idx), inserted_ids.get(parent_idx)) {
                    edges.push((*cid, *pid));
                }
            }
        }
        for batch in edges.chunks(250) {
            let mut sql = String::from("INSERT INTO _hdb_graph_edges (from_node, to_node, edge_kind, weight) VALUES ");
            let mut params: Vec<Value> = Vec::with_capacity(batch.len() * 2);
            for (j, (from_id, to_id)) in batch.iter().enumerate() {
                if j > 0 {
                    sql.push_str(", ");
                }
                let p = params.len();
                sql.push_str(&format!("(${}, ${}, 'PART_OF', 1.0)", p + 1, p + 2));
                params.push(Value::Int8(*from_id));
                params.push(Value::Int8(*to_id));
            }
            db.execute_params(&sql, &params)?;
            stats.edges_added += batch.len() as u64;
        }

        Ok(())
    })();

    if own_txn {
        match write_res {
            Ok(()) => db.commit()?,
            Err(e) => {
                let _ = db.rollback();
                return Err(e);
            }
        }
    } else {
        write_res?;
    }
    Ok(stats)
}

#[derive(Debug, Clone)]
struct HeadingChunk {
    level: u32,
    heading: String,
    content: String,
    breadcrumbs: Vec<String>,
}

/// Detect whether `line` opens or closes a CommonMark fenced code block (``` or ~~~).
fn parse_fence_delimiter(line: &str) -> Option<(char, usize, &str)> {
    let leading_spaces = line.bytes().take_while(|b| *b == b' ').count();
    if leading_spaces > 3 {
        return None;
    }
    let rest = line.get(leading_spaces..)?;
    let mut chars = rest.chars();
    let fence_ch = chars.next()?;
    if fence_ch != '`' && fence_ch != '~' {
        return None;
    }
    let len = rest.chars().take_while(|c| *c == fence_ch).count();
    if len < 3 {
        return None;
    }
    let info = rest.get(len * fence_ch.len_utf8()..).unwrap_or("");
    Some((fence_ch, len, info))
}

fn split_markdown_headings_with_breadcrumbs(body: &str) -> Vec<HeadingChunk> {
    let mut chunks: Vec<HeadingChunk> = Vec::new();
    let mut cur_level: u32 = 0;
    let mut cur_heading = String::new();
    let mut cur_body = String::new();
    let mut cur_breadcrumbs: Vec<String> = Vec::new();
    let mut stack: Vec<(u32, String)> = Vec::new();
    let mut in_fence: Option<(char, usize)> = None;

    for line in body.lines() {
        if let Some((open_ch, open_len)) = in_fence {
            if let Some((ch, len, info)) = parse_fence_delimiter(line) {
                if ch == open_ch && len >= open_len && info.trim().is_empty() {
                    in_fence = None;
                }
            }
            cur_body.push_str(line);
            cur_body.push('\n');
            continue;
        }
        if let Some((ch, len, info)) = parse_fence_delimiter(line) {
            if ch != '`' || !info.contains('`') {
                in_fence = Some((ch, len));
                cur_body.push_str(line);
                cur_body.push('\n');
                continue;
            }
        }

        let leading_spaces = line.bytes().take_while(|b| *b == b' ').count();
        let trimmed = line.get(leading_spaces..).unwrap_or("");
        let hashes = trimmed.chars().take_while(|c| *c == '#').count();
        let is_atx = leading_spaces <= 3
            && hashes > 0
            && hashes <= 6
            && trimmed
                .get(hashes..)
                .is_some_and(|after| after.starts_with(' ') || after.starts_with('\t') || after.is_empty());

        if is_atx {
            let heading = trimmed
                .get(hashes..)
                .unwrap_or("")
                .trim()
                .trim_end_matches('#')
                .trim()
                .to_string();
            if !cur_heading.is_empty() || !cur_body.is_empty() {
                chunks.push(HeadingChunk {
                    level: cur_level,
                    heading: cur_heading.clone(),
                    content: cur_body.clone(),
                    breadcrumbs: cur_breadcrumbs.clone(),
                });
            }
            cur_level = hashes as u32;
            while stack.last().is_some_and(|(lvl, _)| *lvl >= cur_level) {
                stack.pop();
            }
            if !heading.is_empty() {
                stack.push((cur_level, heading.clone()));
            }
            cur_heading = heading;
            cur_breadcrumbs = stack.iter().map(|(_, h)| h.clone()).collect();
            cur_body.clear();
        } else {
            cur_body.push_str(line);
            cur_body.push('\n');
        }
    }
    if !cur_heading.is_empty() || !cur_body.is_empty() {
        chunks.push(HeadingChunk {
            level: cur_level,
            heading: cur_heading,
            content: cur_body,
            breadcrumbs: cur_breadcrumbs,
        });
    }
    chunks
}

fn split_markdown_headings(body: &str) -> Vec<(u32, String, String)> {
    split_markdown_headings_with_breadcrumbs(body)
        .into_iter()
        .map(|c| (c.level, c.heading, c.content))
        .collect()
}

fn prepend_doc_breadcrumb(doc_title: Option<&str>, breadcrumbs: &[String], body: &str) -> String {
    let mut parts: Vec<&str> = Vec::with_capacity(breadcrumbs.len() + 1);
    if let Some(dt) = doc_title.map(str::trim).filter(|s| !s.is_empty()) {
        if breadcrumbs.first().map(String::as_str) != Some(dt) {
            parts.push(dt);
        }
    }
    for b in breadcrumbs {
        if !b.is_empty() {
            parts.push(b.as_str());
        }
    }
    if parts.is_empty() {
        body.to_string()
    } else {
        format!("[{}]\n{}", parts.join(" > "), body)
    }
}

/// Extract leading `--- ... ---` YAML frontmatter (up to 8 KiB) using pure Rust string scanning.
fn extract_yaml_frontmatter(body: &str) -> (Option<serde_json::Map<String, serde_json::Value>>, &str) {
    let Some(after_open) = body.strip_prefix("---\r\n").or_else(|| body.strip_prefix("---\n")) else {
        return (None, body);
    };
    let max_scan = after_open.len().min(8192);
    let mut pos = 0usize;
    let mut close_end: Option<(usize, usize)> = None;
    for raw_line in after_open.split_inclusive('\n') {
        let line_start = pos;
        pos += raw_line.len();
        let trimmed = raw_line.trim_end_matches(['\r', '\n']).trim();
        if trimmed == "---" {
            close_end = Some((line_start, pos));
            break;
        }
        if pos > max_scan {
            break;
        }
    }
    let Some((yaml_end, body_start)) = close_end else {
        return (None, body);
    };
    let yaml_block = after_open.get(..yaml_end).unwrap_or("");
    let rest_body = after_open.get(body_start..).unwrap_or("");

    let mut map = serde_json::Map::new();
    let mut active_list_key: Option<String> = None;
    for raw_line in yaml_block.lines() {
        let line = raw_line.trim();
        if line.is_empty() || line.starts_with('#') {
            continue;
        }
        if let Some(item) = line.strip_prefix("- ") {
            if let Some(ref key) = active_list_key {
                let clean = unquote_yaml_scalar(item.trim());
                if !clean.is_empty() {
                    if let Some(serde_json::Value::Array(arr)) = map.get_mut(key) {
                        arr.push(serde_json::Value::String(clean));
                    }
                }
            }
            continue;
        }
        active_list_key = None;
        if let Some((raw_k, raw_v)) = line.split_once(':') {
            let k = raw_k.trim().to_ascii_lowercase();
            let v = raw_v.trim();
            if k.is_empty() {
                continue;
            }
            if v.is_empty() {
                map.insert(k.clone(), serde_json::Value::Array(Vec::new()));
                active_list_key = Some(k);
            } else if v.starts_with('[') && v.ends_with(']') && v.len() >= 2 {
                let inner = v.get(1..v.len() - 1).unwrap_or("");
                let items: Vec<serde_json::Value> = inner
                    .split(',')
                    .map(|p| unquote_yaml_scalar(p.trim()))
                    .filter(|s| !s.is_empty())
                    .map(serde_json::Value::String)
                    .collect();
                map.insert(k, serde_json::Value::Array(items));
            } else {
                map.insert(k, serde_json::Value::String(unquote_yaml_scalar(v)));
            }
        }
    }
    (Some(map), rest_body)
}

fn unquote_yaml_scalar(s: &str) -> String {
    if s.len() >= 2 && ((s.starts_with('"') && s.ends_with('"')) || (s.starts_with('\'') && s.ends_with('\''))) {
        s.get(1..s.len() - 1).unwrap_or("").to_string()
    } else {
        s.to_string()
    }
}

fn compute_doc_digest(
    raw_body: &str,
    title: Option<&str>,
    chunk_by: ChunkStrategy,
    strip_frontmatter: bool,
    prepend_breadcrumbs: bool,
) -> String {
    use sha2::{Digest, Sha256};
    let mut h = Sha256::new();
    h.update(match chunk_by {
        ChunkStrategy::Row => b"row:" as &[u8],
        ChunkStrategy::Headings => b"hdg:",
    });
    h.update([u8::from(strip_frontmatter), u8::from(prepend_breadcrumbs)]);
    h.update(b":t:");
    h.update(title.unwrap_or("").as_bytes());
    h.update(b":b:");
    h.update(raw_body.as_bytes());
    let bytes = h.finalize();
    bytes.iter().fold(String::with_capacity(64), |mut acc, b| {
        use std::fmt::Write;
        let _ = write!(acc, "{b:02x}");
        acc
    })
}

fn parse_doc_id_from_source_ref(source_ref: &str) -> Option<&str> {
    let rest = source_ref.strip_prefix("doc:")?;
    if let Some((doc_id, _)) = rest.split_once(":section:") {
        Some(doc_id)
    } else if let Some((doc_id, _)) = rest.split_once(":chunk:") {
        Some(doc_id)
    } else if let Some((doc_id, _)) = rest.split_once(":meta") {
        Some(doc_id)
    } else {
        Some(rest)
    }
}

fn load_existing_doc_state(db: &EmbeddedDatabase) -> Result<(HashMap<String, String>, HashMap<String, Vec<i64>>)> {
    let rows = db.query(
        "SELECT node_id, source_ref, extra FROM _hdb_graph_nodes WHERE source_ref LIKE 'doc:%'",
        &[],
    )?;
    let mut hashes: HashMap<String, String> = HashMap::new();
    let mut doc_nodes: HashMap<String, Vec<i64>> = HashMap::new();
    for row in rows {
        let Some(node_id) = row.values.first().and_then(|v| match v {
            Value::Int4(n) => Some(i64::from(*n)),
            Value::Int8(n) => Some(*n),
            _ => None,
        }) else {
            continue;
        };
        let Some(src_ref) = as_string(row.values.get(1)) else {
            continue;
        };
        let Some(doc_id) = parse_doc_id_from_source_ref(&src_ref).map(str::to_string) else {
            continue;
        };
        doc_nodes.entry(doc_id.clone()).or_default().push(node_id);
        if let Some(extra_raw) = as_string(row.values.get(2)) {
            if let Ok(serde_json::Value::Object(obj)) = serde_json::from_str::<serde_json::Value>(&extra_raw) {
                if let Some(sha) = obj.get("sha256").and_then(|v| v.as_str()) {
                    hashes.entry(doc_id).or_insert_with(|| sha.to_string());
                }
            }
        }
    }
    Ok((hashes, doc_nodes))
}

// -- ingest_email ------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct IngestEmailOptions {
    pub source_table: String,
    pub message_id_col: String,
    pub from_col: String,
    pub to_col: Option<String>,
    pub subject_col: Option<String>,
    pub body_col: String,
    pub in_reply_to_col: Option<String>,
}

pub fn ingest_email(db: &EmbeddedDatabase, opts: &IngestEmailOptions) -> Result<IngestStats> {
    ensure_tables(db)?;
    let mut stats = IngestStats::default();

    let mut sel = format!(
        "SELECT {mid}, {from}, {body}",
        mid = opts.message_id_col,
        from = opts.from_col,
        body = opts.body_col,
    );
    if let Some(t) = &opts.to_col {
        sel.push_str(&format!(", {t}"));
    } else {
        sel.push_str(", NULL");
    }
    if let Some(s) = &opts.subject_col {
        sel.push_str(&format!(", {s}"));
    } else {
        sel.push_str(", NULL");
    }
    if let Some(r) = &opts.in_reply_to_col {
        sel.push_str(&format!(", {r}"));
    } else {
        sel.push_str(", NULL");
    }
    sel.push_str(&format!(" FROM {}", opts.source_table));
    let rows = db.query(&sel, &[])?;

    let mut existing_emails = source_refs_with_prefix(db, "email:")?;
    let mut known_persons: HashMap<String, i64> = source_refs_map_with_prefix(db, "person:")?;

    // Second pass so we can resolve in_reply_to to its message id.
    let mut mid_to_node: HashMap<String, i64> = HashMap::new();

    for row in &rows {
        stats.rows_seen += 1;
        let mid = as_string(row.values.first()).unwrap_or_default();
        if mid.is_empty() {
            stats.rows_skipped += 1;
            continue;
        }
        let from = as_string(row.values.get(1)).unwrap_or_default();
        let body = as_string(row.values.get(2)).unwrap_or_default();
        let to = as_string(row.values.get(3)).unwrap_or_default();
        let subject = as_string(row.values.get(4)).unwrap_or_default();
        let _ = as_string(row.values.get(5));

        let src_ref = format!("email:{mid}");
        if existing_emails.contains(&src_ref) {
            // Still need to know the node id for in_reply_to resolution.
            if let Some(gid) = lookup_graph_node(db, &src_ref)? {
                mid_to_node.insert(mid.clone(), gid);
            }
            continue;
        }
        let eid = insert_node(
            db,
            "Email",
            &src_ref,
            if subject.is_empty() { None } else { Some(&subject) },
            Some(&body),
        )?;
        mid_to_node.insert(mid.clone(), eid);
        existing_emails.insert(src_ref);
        stats.nodes_added += 1;

        if !from.is_empty() {
            let pid = upsert_person(db, &mut known_persons, &from, &mut stats)?;
            insert_edge(db, eid, pid, "AUTHORED_BY", 1.0)?;
            stats.edges_added += 1;
        }
        if !to.is_empty() {
            for addr in to.split(',').map(str::trim).filter(|s| !s.is_empty()) {
                let pid = upsert_person(db, &mut known_persons, addr, &mut stats)?;
                insert_edge(db, eid, pid, "SENT_TO", 1.0)?;
                stats.edges_added += 1;
            }
        }
    }

    // Second pass: REPLIES_TO.
    for row in &rows {
        let mid = as_string(row.values.first()).unwrap_or_default();
        let reply_to = as_string(row.values.get(5)).unwrap_or_default();
        if reply_to.is_empty() {
            continue;
        }
        let (Some(this), Some(parent)) = (mid_to_node.get(&mid).copied(), mid_to_node.get(&reply_to).copied()) else {
            continue;
        };
        insert_edge(db, this, parent, "REPLIES_TO", 1.0)?;
        stats.edges_added += 1;
    }

    Ok(stats)
}

// -- ingest_issues -----------------------------------------------------------

#[derive(Debug, Clone)]
pub struct IngestIssuesOptions {
    pub source_table: String,
    pub id_col: String,
    pub title_col: String,
    pub body_col: String,
    pub reporter_col: Option<String>,
    /// Optional column holding JSON-encoded comments, shape
    /// `[{"author":"..","body":".."}, ...]`. Each comment becomes a
    /// Comment node with a REPLIES_TO edge to the issue.
    pub comments_json_col: Option<String>,
    /// Optional column holding JSON-encoded fix refs (commit shas or
    /// symbol qualified names) to connect via FIXED_BY edges.
    pub fixed_by_json_col: Option<String>,
}

pub fn ingest_issues(db: &EmbeddedDatabase, opts: &IngestIssuesOptions) -> Result<IngestStats> {
    ensure_tables(db)?;
    let mut stats = IngestStats::default();
    let mut sel = format!(
        "SELECT {id}, {title}, {body}",
        id = opts.id_col,
        title = opts.title_col,
        body = opts.body_col,
    );
    if let Some(c) = &opts.reporter_col {
        sel.push_str(&format!(", {c}"));
    } else {
        sel.push_str(", NULL");
    }
    if let Some(c) = &opts.comments_json_col {
        sel.push_str(&format!(", {c}"));
    } else {
        sel.push_str(", NULL");
    }
    if let Some(c) = &opts.fixed_by_json_col {
        sel.push_str(&format!(", {c}"));
    } else {
        sel.push_str(", NULL");
    }
    sel.push_str(&format!(" FROM {}", opts.source_table));
    let rows = db.query(&sel, &[])?;

    let mut existing = source_refs_with_prefix(db, "issue:")?;
    let mut known_persons: HashMap<String, i64> = source_refs_map_with_prefix(db, "person:")?;

    for row in rows {
        stats.rows_seen += 1;
        let id = as_string(row.values.first()).unwrap_or_default();
        if id.is_empty() {
            stats.rows_skipped += 1;
            continue;
        }
        let title = as_string(row.values.get(1)).unwrap_or_default();
        let body = as_string(row.values.get(2)).unwrap_or_default();
        let reporter = as_string(row.values.get(3)).unwrap_or_default();
        let comments = as_string(row.values.get(4)).unwrap_or_default();
        let fixed_by = as_string(row.values.get(5)).unwrap_or_default();

        let src_ref = format!("issue:{id}");
        if existing.contains(&src_ref) {
            continue;
        }
        let iid = insert_node(db, "Issue", &src_ref, Some(&title), Some(&body))?;
        existing.insert(src_ref);
        stats.nodes_added += 1;

        if !reporter.is_empty() {
            let pid = upsert_person(db, &mut known_persons, &reporter, &mut stats)?;
            insert_edge(db, iid, pid, "REPORTED_BY", 1.0)?;
            stats.edges_added += 1;
        }

        if !comments.is_empty() {
            if let Ok(arr) = serde_json::from_str::<serde_json::Value>(&comments) {
                if let Some(list) = arr.as_array() {
                    for (ci, c) in list.iter().enumerate() {
                        let author = c.get("author").and_then(|v| v.as_str()).unwrap_or("");
                        let cbody = c.get("body").and_then(|v| v.as_str()).unwrap_or("");
                        if cbody.is_empty() {
                            continue;
                        }
                        let c_ref = format!("issue:{id}:comment:{ci}");
                        let cid = insert_node(db, "Comment", &c_ref, None, Some(cbody))?;
                        stats.nodes_added += 1;
                        insert_edge(db, cid, iid, "REPLIES_TO", 1.0)?;
                        stats.edges_added += 1;
                        if !author.is_empty() {
                            let pid = upsert_person(db, &mut known_persons, author, &mut stats)?;
                            insert_edge(db, cid, pid, "AUTHORED_BY", 1.0)?;
                            stats.edges_added += 1;
                        }
                    }
                }
            }
        }

        if !fixed_by.is_empty() {
            if let Ok(arr) = serde_json::from_str::<serde_json::Value>(&fixed_by) {
                if let Some(list) = arr.as_array() {
                    for item in list {
                        let Some(tgt) = item.as_str() else { continue };
                        let sid = upsert_external_ref(db, tgt, "ExternalRef")?;
                        insert_edge(db, iid, sid, "FIXED_BY", 1.0)?;
                        stats.edges_added += 1;
                    }
                }
            }
        }
    }
    Ok(stats)
}

// -- ingest_qa ---------------------------------------------------------------

#[derive(Debug, Clone)]
pub struct IngestQaOptions {
    pub source_table: String,
    pub id_col: String,
    pub question_col: String,
    pub answer_col: Option<String>,
    pub asker_col: Option<String>,
    pub answerer_col: Option<String>,
}

pub fn ingest_qa(db: &EmbeddedDatabase, opts: &IngestQaOptions) -> Result<IngestStats> {
    ensure_tables(db)?;
    let mut stats = IngestStats::default();
    let mut sel = format!("SELECT {id}, {q}", id = opts.id_col, q = opts.question_col);
    if let Some(c) = &opts.answer_col {
        sel.push_str(&format!(", {c}"));
    } else {
        sel.push_str(", NULL");
    }
    if let Some(c) = &opts.asker_col {
        sel.push_str(&format!(", {c}"));
    } else {
        sel.push_str(", NULL");
    }
    if let Some(c) = &opts.answerer_col {
        sel.push_str(&format!(", {c}"));
    } else {
        sel.push_str(", NULL");
    }
    sel.push_str(&format!(" FROM {}", opts.source_table));
    let rows = db.query(&sel, &[])?;

    let mut existing = source_refs_with_prefix(db, "qa:")?;
    let mut known_persons: HashMap<String, i64> = source_refs_map_with_prefix(db, "person:")?;

    for row in rows {
        stats.rows_seen += 1;
        let id = as_string(row.values.first()).unwrap_or_default();
        if id.is_empty() {
            stats.rows_skipped += 1;
            continue;
        }
        let question = as_string(row.values.get(1)).unwrap_or_default();
        let answer = as_string(row.values.get(2)).unwrap_or_default();
        let asker = as_string(row.values.get(3)).unwrap_or_default();
        let answerer = as_string(row.values.get(4)).unwrap_or_default();

        let q_ref = format!("qa:{id}:q");
        if existing.contains(&q_ref) {
            continue;
        }
        let qid = insert_node(
            db,
            "InvestorQuestion",
            &q_ref,
            Some(&format!("Q-{id}")),
            Some(&question),
        )?;
        existing.insert(q_ref);
        stats.nodes_added += 1;

        if !asker.is_empty() {
            let pid = upsert_person(db, &mut known_persons, &asker, &mut stats)?;
            insert_edge(db, qid, pid, "AUTHORED_BY", 1.0)?;
            stats.edges_added += 1;
        }

        if !answer.is_empty() {
            let a_ref = format!("qa:{id}:a");
            let aid = insert_node(db, "Answer", &a_ref, Some(&format!("A-{id}")), Some(&answer))?;
            stats.nodes_added += 1;
            insert_edge(db, aid, qid, "ANSWERED_BY", 1.0)?;
            stats.edges_added += 1;
            if !answerer.is_empty() {
                let pid = upsert_person(db, &mut known_persons, &answerer, &mut stats)?;
                insert_edge(db, aid, pid, "AUTHORED_BY", 1.0)?;
                stats.edges_added += 1;
            }
        }
    }

    Ok(stats)
}

// -- helpers -----------------------------------------------------------------

fn as_string(v: Option<&Value>) -> Option<String> {
    match v {
        Some(Value::String(s)) => Some(s.clone()),
        _ => None,
    }
}

fn insert_node(
    db: &EmbeddedDatabase,
    kind: &str,
    source_ref: &str,
    title: Option<&str>,
    text: Option<&str>,
) -> Result<i64> {
    let (_, rows) = db.execute_params_returning(
        "INSERT INTO _hdb_graph_nodes (node_kind, source_ref, title, text) \
         VALUES ($1, $2, $3, $4) RETURNING node_id",
        &[
            Value::String(kind.into()),
            Value::String(source_ref.into()),
            title.map(|s| Value::String(s.into())).unwrap_or(Value::Null),
            text.map(|s| Value::String(s.into())).unwrap_or(Value::Null),
        ],
    )?;
    rows.first()
        .and_then(|r| r.values.first())
        .and_then(|v| match v {
            Value::Int4(n) => Some(*n as i64),
            Value::Int8(n) => Some(*n),
            _ => None,
        })
        .ok_or_else(|| Error::query_execution("insert_node: no RETURNING node_id"))
}

fn insert_edge(db: &EmbeddedDatabase, from: i64, to: i64, kind: &str, weight: f64) -> Result<()> {
    db.execute_params_returning(
        "INSERT INTO _hdb_graph_edges (from_node, to_node, edge_kind, weight) \
         VALUES ($1, $2, $3, $4)",
        &[
            Value::Int8(from),
            Value::Int8(to),
            Value::String(kind.into()),
            Value::Float8(weight),
        ],
    )?;
    Ok(())
}

fn source_refs_with_prefix(db: &EmbeddedDatabase, prefix: &str) -> Result<HashSet<String>> {
    let rows = db.query_params(
        "SELECT source_ref FROM _hdb_graph_nodes WHERE source_ref LIKE $1",
        &[Value::String(format!("{prefix}%"))],
    )?;
    let mut out = HashSet::with_capacity(rows.len());
    for row in rows {
        if let Some(Value::String(s)) = row.values.first() {
            out.insert(s.clone());
        }
    }
    Ok(out)
}

fn source_refs_map_with_prefix(db: &EmbeddedDatabase, prefix: &str) -> Result<HashMap<String, i64>> {
    let rows = db.query_params(
        "SELECT source_ref, node_id FROM _hdb_graph_nodes WHERE source_ref LIKE $1",
        &[Value::String(format!("{prefix}%"))],
    )?;
    let mut out = HashMap::with_capacity(rows.len());
    for row in rows {
        let s = match row.values.first() {
            Some(Value::String(s)) => s.clone(),
            _ => continue,
        };
        let id = match row.values.get(1) {
            Some(Value::Int4(n)) => *n as i64,
            Some(Value::Int8(n)) => *n,
            _ => continue,
        };
        out.insert(s, id);
    }
    Ok(out)
}

fn lookup_graph_node(db: &EmbeddedDatabase, source_ref: &str) -> Result<Option<i64>> {
    let rows = db.query_params(
        "SELECT node_id FROM _hdb_graph_nodes WHERE source_ref = $1",
        &[Value::String(source_ref.into())],
    )?;
    Ok(rows.first().and_then(|r| r.values.first()).and_then(|v| match v {
        Value::Int4(n) => Some(*n as i64),
        Value::Int8(n) => Some(*n),
        _ => None,
    }))
}

fn upsert_person(
    db: &EmbeddedDatabase,
    cache: &mut HashMap<String, i64>,
    ident: &str,
    stats: &mut IngestStats,
) -> Result<i64> {
    let src_ref = format!("person:{ident}");
    if let Some(id) = cache.get(&src_ref) {
        return Ok(*id);
    }
    let pid = insert_node(db, "Person", &src_ref, Some(ident), None)?;
    cache.insert(src_ref, pid);
    stats.nodes_added += 1;
    Ok(pid)
}

fn upsert_external_ref(db: &EmbeddedDatabase, target: &str, kind: &str) -> Result<i64> {
    let src_ref = format!("ext:{target}");
    if let Some(id) = lookup_graph_node(db, &src_ref)? {
        return Ok(id);
    }
    insert_node(db, kind, &src_ref, Some(target), None)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    #[test]
    fn heading_splitter_simple() {
        let chunks = split_markdown_headings("# A\n\nbody\n\n## B\n\nmore\n");
        assert_eq!(chunks.len(), 2);
        assert_eq!(chunks[0].0, 1);
        assert_eq!(chunks[0].1, "A");
        assert_eq!(chunks[1].0, 2);
        assert_eq!(chunks[1].1, "B");
    }
}
