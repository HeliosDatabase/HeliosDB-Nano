#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! Integration tests for context-aware SQL and Pipe-SQL (`|>`) completion,
//! catalog refresh across `CREATE TABLE` and `USE BRANCH`, and syntax highlighting.

use heliosdb_nano::repl::completion::context::complete_in_context;
use heliosdb_nano::repl::completion::highlight::highlight_sql_line;
use heliosdb_nano::repl::completion::CompletionCatalog;
use heliosdb_nano::EmbeddedDatabase;

#[test]
fn from_first_pipe_sql_immediately_completes_columns_with_types_and_pipe_stages() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE orders (order_id INT PRIMARY KEY, total_cents BIGINT, status TEXT)")
        .unwrap();
    db.execute("CREATE TABLE customers (customer_id INT PRIMARY KEY, email TEXT)")
        .unwrap();

    let mut catalog = CompletionCatalog::new();
    catalog.refresh_from_session(&db, true);

    // 1. Right after `FROM orders |>`, offer pipe stage operators!
    let line = "FROM orders |> ";
    let (_, stage_pairs) = complete_in_context(&catalog, "", line, line.len(), true);
    let stage_reps: Vec<&str> = stage_pairs.iter().map(|p| p.replacement.as_str()).collect();
    assert!(stage_reps.contains(&"WHERE "), "{stage_reps:?}");
    assert!(stage_reps.contains(&"EXTEND "), "{stage_reps:?}");
    assert!(stage_reps.contains(&"AGGREGATE "), "{stage_reps:?}");

    // 2. Right after `FROM orders |> WHERE `, immediately offer `orders` columns with types!
    let line = "FROM orders |> WHERE ";
    let (_, col_pairs) = complete_in_context(&catalog, "", line, line.len(), true);
    let displays: Vec<&str> = col_pairs.iter().map(|p| p.display.as_str()).collect();
    assert!(
        displays
            .iter()
            .any(|d| d.starts_with("total_cents") && d.contains("int8")),
        "{displays:?}"
    );
    assert!(
        displays.iter().any(|d| d.starts_with("status") && d.contains("text")),
        "{displays:?}"
    );
    assert!(
        !displays.iter().any(|d| d.starts_with("email")),
        "unrelated table columns must not pollute FROM orders completion: {displays:?}"
    );

    // 3. Qualified `alias.col` completion across multi-line Pipe JOIN!
    let open = "FROM orders AS o\n|> JOIN customers AS c ON ";
    let cur = "c.em";
    let (start, qual_pairs) = complete_in_context(&catalog, open, cur, cur.len(), true);
    assert_eq!(start, 2);
    assert_eq!(qual_pairs.len(), 1);
    assert_eq!(qual_pairs[0].replacement, "email");

    // 4. Computed alias from `EXTEND` is offered in subsequent `|> WHERE`!
    let ext_line = "FROM orders |> EXTEND total_cents * 2 AS doubled_total |> WHERE doub";
    let (_, ext_pairs) = complete_in_context(&catalog, "", ext_line, ext_line.len(), true);
    let ext_reps: Vec<&str> = ext_pairs.iter().map(|p| p.replacement.as_str()).collect();
    assert!(ext_reps.contains(&"doubled_total"), "{ext_reps:?}");
}

#[test]
fn catalog_refreshes_on_schema_and_branch_changes_and_completes_meta_commands() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE base_tbl (id INT PRIMARY KEY)").unwrap();
    db.execute("CREATE BRANCH exp_branch").unwrap();

    let mut catalog = CompletionCatalog::new();
    catalog.refresh_from_session(&db, false);
    assert!(catalog.relations.contains(&"base_tbl".to_string()));
    assert!(catalog.branches.contains(&"exp_branch".to_string()));

    // Create a branch-isolated table on `exp_branch`: `(schema_generation, branch)` moves!
    db.switch_branch("exp_branch").unwrap();
    db.execute("CREATE TABLE branch_only_tbl (branch_col TEXT)").unwrap();
    catalog.refresh_from_session(&db, false);
    assert!(catalog.relations.contains(&"branch_only_tbl".to_string()));

    let from_line = "FROM branch_o";
    let (_, rel_pairs) = complete_in_context(&catalog, "", from_line, from_line.len(), true);
    assert!(rel_pairs.iter().any(|p| p.replacement == "branch_only_tbl"));

    // Meta-command and branch argument completion
    let meta_line = "\\pi";
    let (mstart, mpairs) = complete_in_context(&catalog, "", meta_line, meta_line.len(), true);
    let mreps: Vec<&str> = mpairs.iter().map(|p| p.replacement.as_str()).collect();
    assert_eq!(mstart, 1);
    assert!(mreps.contains(&"pipe"), "{mreps:?}");

    let use_line = "USE BRANCH exp_";
    let (_, bpairs) = complete_in_context(&catalog, "", use_line, use_line.len(), false);
    let breps: Vec<&str> = bpairs.iter().map(|p| p.replacement.as_str()).collect();
    assert!(breps.contains(&"exp_branch"), "{breps:?}");

    // Highlighting preserves exact SQL characters once ANSI SGR sequences are stripped
    let highlighted = highlight_sql_line("FROM orders |> WHERE id = 1");
    let mut stripped = String::new();
    let mut in_esc = false;
    for ch in highlighted.chars() {
        if in_esc {
            if ch == 'm' {
                in_esc = false;
            }
        } else if ch == '\x1b' {
            in_esc = true;
        } else {
            stripped.push(ch);
        }
    }
    assert_eq!(stripped, "FROM orders |> WHERE id = 1");
}
