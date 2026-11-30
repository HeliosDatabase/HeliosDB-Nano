#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
//! Integration tests for Pipe SQL (`|>`, `FROM` comes first), `[repl]`
//! config keys, `\import` / `\export` / `\explain` / `\diff` / `\bench` / `\watch`,
//! `heliosdb-nano dev`, and `heliosdb-nano completions`.

use std::process::Command;

use heliosdb_nano::repl::dev_commands::fast_path_badges;
use heliosdb_nano::repl::pipe_syntax::{desugar_if_pipe, desugar_pipe_query};
use heliosdb_nano::repl::runner::{run_batch, BatchOptions};
use heliosdb_nano::repl::OutputFormat;
use heliosdb_nano::{Config, EmbeddedDatabase, Value};

fn seeded_db() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE customers (id INT PRIMARY KEY, name TEXT, tier TEXT)")
        .unwrap();
    db.execute("INSERT INTO customers VALUES (1, 'Ada', 'enterprise'), (2, 'Grace', 'pro'), (3, 'Linus', 'free')")
        .unwrap();
    db.execute("CREATE TABLE orders (id INT PRIMARY KEY, customer_id INT, status TEXT, price INT, qty INT, note TEXT)")
        .unwrap();
    db.execute(
        "INSERT INTO orders VALUES \
         (10, 1, 'paid', 50, 3, 'fast database engine'), \
         (11, 1, 'paid', 120, 2, 'vector search index'), \
         (12, 2, 'paid', 40, 2, 'embedded sql engine'), \
         (13, 3, 'cancelled', 200, 1, 'refunded order')",
    )
    .unwrap();
    db
}

fn run_pipe_batch(db: &EmbeddedDatabase, commands: &[&str]) -> (i32, String, String) {
    let opts = BatchOptions {
        commands: commands.iter().map(|s| (*s).to_string()).collect(),
        format: OutputFormat::Csv,
        pipe_syntax: true,
        ..BatchOptions::default()
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run_batch(db, &opts, &mut std::io::empty(), &mut out, &mut err);
    (code, String::from_utf8(out).unwrap(), String::from_utf8(err).unwrap())
}

#[test]
fn bare_from_and_flat_pipe_stages_desugar_without_subquery_wrapping() {
    assert_eq!(desugar_pipe_query("FROM orders", None).unwrap(), "SELECT * FROM orders");
    assert_eq!(
        desugar_pipe_query(
            "FROM orders |> WHERE status = 'paid' |> SELECT id, price |> ORDER BY id DESC |> LIMIT 2 OFFSET 1",
            None
        )
        .unwrap(),
        "SELECT id, price FROM orders WHERE status = 'paid' ORDER BY id DESC LIMIT 2 OFFSET 1"
    );
}

#[test]
fn pipe_sql_ignores_pipe_operator_inside_quotes_comments_and_parens() {
    let passthrough = "SELECT 'a |> b' AS txt /* |> WHERE false */ FROM orders";
    assert_eq!(desugar_if_pipe(passthrough, true, None).unwrap().as_ref(), passthrough);

    let with_literal = "FROM orders |> WHERE note != 'x |> y' |> SELECT id";
    assert_eq!(
        desugar_pipe_query(with_literal, None).unwrap(),
        "SELECT id FROM orders WHERE note != 'x |> y'"
    );

    let vec_pipe = "FROM docs |> WHERE category = 'arch' |> SEARCH emb <-> '[0.1, 0.2]' AS distance LIMIT 5 |> SELECT id, distance";
    assert_eq!(
        desugar_pipe_query(vec_pipe, None).unwrap(),
        "SELECT id, distance FROM (SELECT *, emb <-> '[0.1, 0.2]' AS distance FROM docs WHERE category = 'arch' ORDER BY emb <-> '[0.1, 0.2]' LIMIT 5) AS _pipe_1"
    );
}

#[test]
fn pipe_sql_executes_extend_where_aggregate_join_and_cte_end_to_end() {
    let db = seeded_db();
    let (code, stdout, stderr) = run_pipe_batch(
        &db,
        &["FROM orders AS o \
             |> JOIN customers AS c ON o.customer_id = c.id \
             |> WHERE o.status = 'paid' \
             |> EXTEND o.price * o.qty AS line_total \
             |> WHERE line_total > 100 \
             |> AGGREGATE COUNT(*) AS cnt, SUM(line_total) AS revenue GROUP BY c.tier \
             |> ORDER BY revenue DESC \
             |> LIMIT 5"],
    );
    assert_eq!(code, 0, "stderr: {stderr}");
    assert_eq!(stdout, "tier,cnt,revenue\nenterprise,2,390\n");

    // CTE leading into FROM |> pipeline
    let (code_cte, out_cte, err_cte) = run_pipe_batch(
        &db,
        &[
            "WITH paid AS (SELECT id, price, qty FROM orders WHERE status = 'paid') \
           FROM paid |> EXTEND price * qty AS total |> ORDER BY total ASC |> SELECT id, total |> LIMIT 2",
        ],
    );
    assert_eq!(code_cte, 0, "stderr: {err_cte}");
    assert_eq!(out_cte, "id,total\n12,80\n10,150\n");
}

#[test]
fn pipe_sql_set_drop_rename_distinct_window_as_and_search_stages_work() {
    let db = seeded_db();
    let (code, stdout, stderr) = run_pipe_batch(
        &db,
        &["FROM customers \
             |> SET tier = UPPER(tier) \
             |> DROP id \
             |> RENAME name AS customer_name \
             |> ORDER BY customer_name ASC"],
    );
    assert_eq!(code, 0, "stderr: {stderr}");
    assert_eq!(stdout, "customer_name,tier\nAda,ENTERPRISE\nGrace,PRO\nLinus,FREE\n");

    let (code_d, out_d, err_d) = run_pipe_batch(
        &db,
        &["FROM orders |> SELECT status |> DISTINCT |> ORDER BY status ASC"],
    );
    assert_eq!(code_d, 0, "stderr: {err_d}");
    assert_eq!(out_d, "status\ncancelled\npaid\n");

    let (code_w, out_w, err_w) = run_pipe_batch(
        &db,
        &["FROM orders \
             |> WHERE status = 'paid' \
             |> WINDOW ROW_NUMBER() OVER (ORDER BY id) AS rn \
             |> AS ranked \
             |> WHERE ranked.rn <= 2 \
             |> SELECT id, rn"],
    );
    assert_eq!(code_w, 0, "stderr: {err_w}");
    assert_eq!(out_w, "id,rn\n10,1\n11,2\n");

    let (code_s, out_s, err_s) = run_pipe_batch(&db, &["FROM orders |> SEARCH note, 'vector' |> SELECT id"]);
    assert_eq!(code_s, 0, "stderr: {err_s}");
    assert_eq!(out_s, "id\n11\n");
}

#[test]
fn repl_section_config_and_rapid_prototyping_meta_commands_work() {
    let dir = tempfile::tempdir().unwrap();
    let cfg_path = dir.path().join("helios.toml");
    std::fs::write(&cfg_path, "[repl]\npipe_syntax = true\nexpanded = \"auto\"\n").unwrap();
    let cfg = Config::from_file(&cfg_path).unwrap();
    assert!(cfg.repl.pipe_syntax);
    assert_eq!(cfg.repl.expanded.as_deref(), Some("auto"));

    let csv_in = dir.path().join("metrics.csv");
    std::fs::write(
        &csv_in,
        "service,latency_ms,ok\napi,12,true\nworker,45,true\ngateway,90,false\n",
    )
    .unwrap();
    let jsonl_out = dir.path().join("healthy.jsonl");

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    let opts = BatchOptions {
        commands: vec![
            "\\pipe on".to_string(),
            format!("\\import '{}'", csv_in.display()),
            format!(
                "\\export \"FROM metrics |> WHERE ok = true |> ORDER BY latency_ms DESC\" '{}'",
                jsonl_out.display()
            ),
            "CREATE BRANCH feature_a".to_string(),
            "\\diff feature_a main".to_string(),
            "\\bench 2 FROM metrics |> WHERE service = 'api'".to_string(),
            "\\watch 1 FROM metrics |> SELECT COUNT(*) AS n".to_string(),
        ],
        format: OutputFormat::Table,
        pipe_syntax: false,
        ..BatchOptions::default()
    };
    let (mut out, mut err) = (Vec::new(), Vec::new());
    let code = run_batch(&db, &opts, &mut std::io::empty(), &mut out, &mut err);
    let stdout = String::from_utf8(out).unwrap();
    let stderr = String::from_utf8(err).unwrap();
    assert_eq!(code, 0, "stderr: {stderr}");
    assert!(stdout.contains("Imported 3 row(s) into metrics"), "{stdout}");
    assert!(stdout.contains("Exported 2 row(s)"), "{stdout}");
    assert!(stdout.contains("Benchmark (2 runs"), "{stdout}");

    let exported = std::fs::read_to_string(&jsonl_out).unwrap();
    assert!(exported.contains("\"service\":\"worker\""), "{exported}");
    assert!(!exported.contains("gateway"), "{exported}");

    let rows = db
        .query("SELECT latency_ms FROM metrics WHERE service = 'api'", &[])
        .unwrap();
    assert_eq!(rows[0].values[0], Value::Int8(12));

    // Fast-path badge detector
    assert_eq!(
        fast_path_badges("PK Point Lookup on orders.id = 10"),
        vec!["[PK Point Lookup]"]
    );
    assert_eq!(
        fast_path_badges("Ordered index scan (no sort) on idx_orders"),
        vec!["[Ordered Index Top-K]", "[ART Index Scan]"]
    );
}

#[test]
fn cli_repl_pipe_dev_sandbox_and_completions_subcommands_work() {
    let dir = tempfile::tempdir().unwrap();
    let seed = dir.path().join("items.jsonl");
    std::fs::write(&seed, "{\"sku\":\"a1\",\"qty\":5}\n{\"sku\":\"b2\",\"qty\":15}\n").unwrap();

    // `heliosdb-nano dev --data-dir ... --memory --seed ... --command ...`
    let dev_out = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args(["dev", "--data-dir"])
        .arg(dir.path().join("dev-db"))
        .arg("--memory")
        .arg("--seed")
        .arg(&seed)
        .args(["--command", "FROM items |> WHERE qty > 10 |> SELECT sku"])
        .output()
        .unwrap();
    assert!(
        dev_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&dev_out.stderr)
    );
    let dev_stdout = String::from_utf8_lossy(&dev_out.stdout);
    assert!(dev_stdout.contains("b2"), "{dev_stdout}");

    // `heliosdb-nano repl --memory --pipe --format csv -c ...`
    let repl_out = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args([
            "repl",
            "--memory",
            "--pipe",
            "--format",
            "csv",
            "-c",
            "CREATE TABLE t (x INT); INSERT INTO t VALUES (3), (9); FROM t |> WHERE x > 5",
        ])
        .output()
        .unwrap();
    assert!(
        repl_out.status.success(),
        "stderr: {}",
        String::from_utf8_lossy(&repl_out.stderr)
    );
    assert_eq!(String::from_utf8_lossy(&repl_out.stdout), "x\n9\n");

    // `heliosdb-nano completions bash|zsh|fish|powershell`
    for sh in ["bash", "zsh", "fish", "powershell"] {
        let comp = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
            .args(["completions", sh])
            .output()
            .unwrap();
        assert!(comp.status.success(), "{sh}: {}", String::from_utf8_lossy(&comp.stderr));
        let text = String::from_utf8_lossy(&comp.stdout);
        assert!(text.contains("dev") && text.contains("repl"), "{sh}: {text}");
    }
}
