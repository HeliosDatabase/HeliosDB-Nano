//! The statements WordPress core sends, replayed over the MySQL wire against a
//! listener that asks for a password.
//!
//! `tests/fixtures/wordpress_core_queries.sql` holds the statements of one
//! WordPress run (`tests/conformance/apps/wordpress/run.sh`), one per line, with
//! what MySQL itself answered to each (`corpus.sh` in the same directory):
//!
//! * `ok` / `ok:N`: MySQL runs it (and returns or affects N rows), and so must
//!   this server;
//! * `err`: MySQL refuses it, and so must this server;
//! * `gap` / `gap:N`: MySQL runs it; this server refuses it or answers with
//!   another row count;
//! * `gaperr`: MySQL refuses it; this server runs it.
//!
//! A gap that starts answering as MySQL does fails the test, so the list only
//! shrinks on purpose; an `ok` or `err` that stops doing so fails it too.
//!
//! `WORDPRESS_CORPUS_MARK=1 cargo test --test mysql_wordpress_corpus` rewrites
//! the marks of the fixture from what this server answers (MySQL's own answer,
//! which every line keeps, is never changed) instead of failing.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

mod mysql_wire_client;

use mysql_wire_client::*;
use std::sync::Arc;

/// Read when the test runs, so that a re-marked fixture needs no rebuild.
const FIXTURE_PATH: &str = concat!(env!("CARGO_MANIFEST_DIR"), "/tests/fixtures/wordpress_core_queries.sql");

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Expect {
    Ok,
    Err,
    Gap,
    GapErr,
}

struct Entry {
    line: usize,
    expect: Expect,
    count: Option<u64>,
    sql: String,
}

/// A statement as the client sent it: the fixture writes a backslash, a line
/// feed and a carriage return as `\\`, `\n` and `\r`.
fn unescape(line: &str) -> String {
    let mut out = String::with_capacity(line.len());
    let mut chars = line.chars();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.next() {
            Some('n') => out.push('\n'),
            Some('r') => out.push('\r'),
            Some('\\') => out.push('\\'),
            other => panic!("unknown escape \\{other:?} in the fixture"),
        }
    }
    out
}

fn entries(fixture: &str) -> Vec<Entry> {
    fixture
        .lines()
        .enumerate()
        .filter(|(_, line)| !line.trim().is_empty() && !line.starts_with('#'))
        .map(|(index, line)| {
            let (head, sql) = line
                .split_once('\t')
                .unwrap_or_else(|| panic!("line {}: <expectation><TAB><statement>", index + 1));
            let (kind, count) = match head.split_once(':') {
                Some((kind, count)) => (kind, Some(count.parse().expect("a row count"))),
                None => (head, None),
            };
            let expect = match kind {
                "ok" => Expect::Ok,
                "err" => Expect::Err,
                "gap" => Expect::Gap,
                "gaperr" => Expect::GapErr,
                other => panic!("line {}: unknown expectation `{other}`", index + 1),
            };
            Entry {
                line: index + 1,
                expect,
                count,
                sql: unescape(sql),
            }
        })
        .collect()
}

/// What the server did with a statement: `Err(text)` or the rows it returned /
/// affected.
fn outcome(answer: &Answer) -> Result<u64, String> {
    match answer {
        Answer::Ok { affected, .. } => Ok(*affected),
        Answer::Rows { rows, .. } => Ok(rows.len() as u64),
        Answer::Err { code, message, .. } => Err(format!("{code} {message}")),
    }
}

#[tokio::test]
async fn wordpress_core_corpus_replays() {
    let db = test_db();
    // WordPress's usual layout: its own account, a password, plain TCP inside
    // a container network (the RSA public-key exchange).
    let auth = scram_auth(&[("admin", "admin-secret")]);
    let mut admin = open(&db, Some(Arc::clone(&auth)), false).await;
    assert!(admin
        .login_sha2(CAPS, "admin", "admin-secret", FullAuth::PublicKey)
        .await
        .accepted());
    admin
        .ok("CREATE USER 'wordpress'@'%' IDENTIFIED BY 'wp-db-password'")
        .await;
    admin
        .ok("GRANT ALL PRIVILEGES ON *.* TO 'wordpress'@'%'")
        .await;

    let mut wp = open(&db, Some(auth), false).await;
    wp.send_handshake_response(
        CAPS | CLIENT_CONNECT_WITH_DB,
        "wordpress",
        &sha2_scramble("wp-db-password", &wp.nonce.clone()),
        Some("wordpress"),
        Some(CACHING_SHA2),
    )
    .await;
    assert!(wp.finish_sha2("wp-db-password", FullAuth::PublicKey).await.accepted());

    let fixture = std::fs::read_to_string(FIXTURE_PATH).expect("the fixture");
    let entries = entries(&fixture);
    let mark = std::env::var_os("WORDPRESS_CORPUS_MARK").is_some();
    let mut marks: std::collections::HashMap<usize, String> = std::collections::HashMap::new();
    let mut problems = Vec::new();
    let (mut ok, mut refused, mut gaps) = (0usize, 0usize, 0usize);
    for entry in &entries {
        let got = outcome(&wp.query(&entry.sql).await);
        // Does this server answer as MySQL did?
        let mysql_ran_it = matches!(entry.expect, Expect::Ok | Expect::Gap);
        let as_mysql = match (&got, mysql_ran_it, entry.count) {
            (Err(_), ran, _) => !ran,
            (Ok(_), false, _) => false,
            (Ok(_), true, None) => true,
            (Ok(n), true, Some(expected)) => *n == expected,
        };
        let count = entry.count.map(|n| format!(":{n}")).unwrap_or_default();
        marks.insert(
            entry.line,
            match (mysql_ran_it, as_mysql) {
                (true, true) => format!("ok{count}"),
                (true, false) => format!("gap{count}"),
                (false, true) => "err".to_string(),
                (false, false) => "gaperr".to_string(),
            },
        );
        let shown = match &got {
            Ok(n) => format!("{n} rows"),
            Err(text) => format!("error {text}"),
        };
        match (entry.expect, as_mysql) {
            (Expect::Ok, true) => ok += 1,
            (Expect::Err, true) => refused += 1,
            (Expect::Gap | Expect::GapErr, false) => gaps += 1,
            (Expect::Ok, false) => problems.push(format!(
                "line {}: expected ok{count}, got {shown}\n    {}",
                entry.line, entry.sql
            )),
            (Expect::Err, false) => problems.push(format!(
                "line {}: MySQL refuses this, got {shown}\n    {}",
                entry.line, entry.sql
            )),
            (Expect::Gap | Expect::GapErr, true) => problems.push(format!(
                "line {}: listed as a gap and it answers as MySQL now ({shown}): mark it\n    {}",
                entry.line, entry.sql
            )),
        }
    }
    if mark {
        let mut out = String::with_capacity(fixture.len());
        for (index, line) in fixture.lines().enumerate() {
            match (marks.get(&(index + 1)), line.split_once('\t')) {
                (Some(head), Some((_, sql))) => {
                    out.push_str(head);
                    out.push('\t');
                    out.push_str(sql);
                }
                _ => out.push_str(line),
            }
            out.push('\n');
        }
        std::fs::write(FIXTURE_PATH, out).expect("write the fixture");
        println!("wordpress corpus: {} marks changed in {FIXTURE_PATH}", problems.len());
        return;
    }
    assert!(
        problems.is_empty(),
        "{} of {} statements differ from the fixture:\n{}",
        problems.len(),
        entries.len(),
        problems.join("\n")
    );
    // The counts the README sentence about WordPress states.
    println!(
        "wordpress corpus: {} statements, {ok} answered as MySQL answers ({refused} more refused as MySQL refuses), {gaps} known gaps",
        entries.len()
    );
    assert_eq!(ok + refused + gaps, entries.len());
    assert!(entries.len() >= 100, "the corpus was cut down to {}", entries.len());
}

/// What stops the pages of the run from rendering, and what the row counts of
/// the corpus cannot show: `SELECT *` names a column in lower case, whatever
/// case the table was created with, and WordPress reads `$post->ID` and
/// `$comment->comment_ID`. MySQL sends the name as it was declared.
///
/// This pins the gap. When the declared case is sent, this assertion fails:
/// assert `["ID", "comment_ID"]` then, and correct the sentence about
/// WordPress in the README.
#[tokio::test]
async fn select_star_sends_lower_case_column_names_known_gap() {
    let db = test_db();
    let mut c = trust_session(&db, CAPS).await;
    c.ok("CREATE TABLE wp_case (ID bigint(20) unsigned NOT NULL auto_increment, comment_ID bigint(20) NOT NULL default '0', PRIMARY KEY (ID))")
        .await;
    c.ok("INSERT INTO wp_case (comment_ID) VALUES (7)").await;
    let answer = c.query("SELECT * FROM wp_case").await;
    assert_eq!(answer.columns(), ["id", "comment_id"]);
    assert_eq!(answer.rows(), [["1", "7"]]);
}
