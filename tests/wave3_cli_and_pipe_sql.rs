//! Wave 3 verification: Pipe SQL set operations (`UNION`, `INTERSECT`, `EXCEPT`),
//! `helios.pipe_sql`, `OutputFormat::Box`, `\pipe echo|explain`, `\bench` p99,
//! zero-argument `\diff`, SQLite `.sqlite` `\import`, attached `CompletionCatalog`
//! SQL parity, and `doctor` / `bench` / `dev --print-env` CLI subcommands.
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

use std::process::Command;

use heliosdb_nano::repl::completion::CompletionCatalog;
use heliosdb_nano::repl::dev_commands::{
    execute_bench, execute_diff, execute_import, execute_pipe_meta_with_session, DevCommandOutcome,
};
use heliosdb_nano::repl::display::parse_format;
use heliosdb_nano::repl::pipe_syntax::desugar_pipe_query;
use heliosdb_nano::repl::runner::{run_batch, BatchOptions, EXIT_OK};
use heliosdb_nano::repl::session::ShellSession;
use heliosdb_nano::repl::writers::{writer_for, WriterOptions};
use heliosdb_nano::repl::{MetaCommand, OutputFormat};
use heliosdb_nano::{EmbeddedDatabase, Result, StatementOutcome, Value};

fn q(db: &EmbeddedDatabase, sql: &str) -> Vec<Vec<Value>> {
    db.query(sql, &[]).unwrap().into_iter().map(|t| t.values).collect()
}

struct MockAttachedSession<'a> {
    db: &'a EmbeddedDatabase,
}

impl ShellSession for MockAttachedSession<'_> {
    fn run_statement(&self, sql: &str) -> Result<StatementOutcome> {
        self.db.run_statement(sql)
    }

    fn embedded(&self) -> Option<&EmbeddedDatabase> {
        None
    }

    fn conninfo(&self) -> String {
        "attached-mock".to_string()
    }
}

#[test]
fn pipe_sql_set_operations_and_sql_bridge() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE left_nums (id INT4 PRIMARY KEY, tag TEXT)")
        .unwrap();
    db.execute("CREATE TABLE right_nums (id INT4 PRIMARY KEY, tag TEXT)")
        .unwrap();
    db.execute("INSERT INTO left_nums VALUES (1, 'a'), (2, 'b'), (3, 'c')")
        .unwrap();
    db.execute("INSERT INTO right_nums VALUES (2, 'b'), (3, 'c'), (4, 'd')")
        .unwrap();

    // UNION
    let sql_union = desugar_pipe_query("FROM left_nums |> UNION FROM right_nums |> ORDER BY id", None).unwrap();
    let rows = q(&db, &sql_union);
    let ids: Vec<i32> = rows
        .iter()
        .map(|r| match r[0] {
            Value::Int4(v) => v,
            Value::Int8(v) => v as i32,
            ref other => panic!("unexpected {other:?}"),
        })
        .collect();
    assert_eq!(ids, vec![1, 2, 3, 4]);

    // UNION ALL + AGGREGATE
    let sql_union_all = desugar_pipe_query(
        "FROM left_nums |> UNION ALL FROM right_nums |> WHERE id >= 2 |> AGGREGATE COUNT(*) AS cnt",
        None,
    )
    .unwrap();
    let cnt_rows = q(&db, &sql_union_all);
    assert_eq!(cnt_rows[0][0], Value::Int8(5));

    // INTERSECT
    let sql_intersect = desugar_pipe_query("FROM left_nums |> INTERSECT FROM right_nums |> ORDER BY id", None).unwrap();
    let inter_rows = q(&db, &sql_intersect);
    assert_eq!(inter_rows.len(), 2);

    // EXCEPT
    let sql_except = desugar_pipe_query(
        "FROM left_nums |> EXCEPT (FROM right_nums |> WHERE id > 0) |> ORDER BY id",
        None,
    )
    .unwrap();
    let exc_rows = q(&db, &sql_except);
    assert_eq!(exc_rows.len(), 1);
    assert_eq!(exc_rows[0][0], Value::Int4(1));

    // SQL bridge functions: helios.pipe_sql() & pipe_sql()
    let bridged = q(
        &db,
        "SELECT helios.pipe_sql('FROM left_nums |> WHERE id > 1 |> SELECT id')",
    );
    assert_eq!(
        bridged[0][0],
        Value::String("SELECT id FROM left_nums WHERE id > 1".to_string())
    );
    let bridged_bare = q(&db, "SELECT pipe_sql('FROM left_nums |> LIMIT 2')");
    assert_eq!(
        bridged_bare[0][0],
        Value::String("SELECT * FROM left_nums LIMIT 2".to_string())
    );
    let bridged_null = q(&db, "SELECT helios.pipe_sql(NULL)");
    assert_eq!(bridged_null[0][0], Value::Null);
}

#[test]
fn repl_box_pipe_echo_explain_bench_p99_zero_arg_diff_and_sqlite_import() {
    assert_eq!(parse_format("box").unwrap(), OutputFormat::Box);
    assert_eq!(parse_format("unicode").unwrap(), OutputFormat::Box);

    let mut box_buf = Vec::new();
    let mut writer = writer_for(
        OutputFormat::Box,
        WriterOptions {
            null: Some("NULL".to_string()),
            tuples_only: false,
        },
    );
    writer
        .write_rows(
            &mut box_buf,
            &["id".to_string(), "name".to_string()],
            &[
                heliosdb_nano::Tuple::new(vec![Value::Int4(1), Value::String("alpha".to_string())]),
                heliosdb_nano::Tuple::new(vec![Value::Int4(2), Value::Null]),
            ],
        )
        .unwrap();
    let rendered = String::from_utf8(box_buf).unwrap();
    assert!(
        rendered.contains('┌') && rendered.contains('├') && rendered.contains('└'),
        "{rendered}"
    );
    assert!(
        rendered.contains("alpha") && rendered.contains("NULL") && rendered.contains("(2 rows)"),
        "{rendered}"
    );

    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE items (id INT4 PRIMARY KEY, price INT4)")
        .unwrap();
    db.execute("INSERT INTO items VALUES (1, 10), (2, 25), (3, 40)")
        .unwrap();

    // \pipe echo toggle & \pipe explain
    let mut out = Vec::new();
    let outcome = execute_pipe_meta_with_session(Some(&db), Some("echo on"), true, false, None, &mut out).unwrap();
    assert_eq!(outcome, DevCommandOutcome::SetPipeEcho(true));
    out.clear();
    let outcome_ex = execute_pipe_meta_with_session(
        Some(&db),
        Some("explain FROM items |> WHERE id = 2 |> SELECT price"),
        true,
        true,
        None,
        &mut out,
    )
    .unwrap();
    assert_eq!(outcome_ex, DevCommandOutcome::Handled);
    let explain_txt = String::from_utf8(out).unwrap();
    assert!(
        explain_txt.contains("-- SQL: SELECT price FROM items WHERE id = 2;"),
        "{explain_txt}"
    );

    // batch \pipe echo emits `-- SQL:` for Pipe SQL statements
    let mut batch_out = Vec::new();
    let mut batch_err = Vec::new();
    let opts = BatchOptions {
        commands: vec![
            "\\pipe on".into(),
            "\\pipe echo on".into(),
            "FROM items |> WHERE id = 1 |> SELECT price".into(),
        ],
        format: OutputFormat::Csv,
        ..Default::default()
    };
    let mut empty_in = std::io::empty();
    let code = run_batch(&db, &opts, &mut empty_in, &mut batch_out, &mut batch_err);
    assert_eq!(code, EXIT_OK, "stderr={}", String::from_utf8_lossy(&batch_err));
    let batch_txt = String::from_utf8(batch_out).unwrap();
    assert!(
        batch_txt.contains("-- SQL: SELECT price FROM items WHERE id = 1;"),
        "{batch_txt}"
    );
    assert!(batch_txt.contains("10"), "{batch_txt}");

    // \bench includes p99
    let mut bench_out = Vec::new();
    execute_bench(&db, 10, "FROM items |> WHERE id = 2", true, None, &mut bench_out).unwrap();
    let bench_txt = String::from_utf8(bench_out).unwrap();
    assert!(bench_txt.contains("p99 ") && bench_txt.contains("qps"), "{bench_txt}");

    // 0-argument \diff resolves active branch
    assert!(matches!(
        MetaCommand::parse("\\diff"),
        Some(MetaCommand::Diff { ref source, target: None, table: None }) if source.is_empty()
    ));
    db.execute("CREATE BRANCH feat_w3").unwrap();
    db.execute("USE BRANCH feat_w3").unwrap();
    db.execute("INSERT INTO items VALUES (4, 99)").unwrap();
    let mut diff_out = Vec::new();
    execute_diff(&db, "", None, None, &mut diff_out).unwrap();
    let diff_txt = String::from_utf8(diff_out).unwrap();
    assert!(
        diff_txt.contains("feat_w3 vs main") && diff_txt.contains("items"),
        "{diff_txt}"
    );

    // SQLite .sqlite import via sqlite3 CLI
    if Command::new("sqlite3")
        .arg("--version")
        .output()
        .is_ok_and(|o| o.status.success())
    {
        let dir = tempfile::tempdir().unwrap();
        let sqlite_path = dir.path().join("seed.sqlite");
        let setup_sql = "\
            CREATE TABLE shop_cats (id INTEGER PRIMARY KEY, label TEXT);\
            INSERT INTO shop_cats VALUES (1, 'db'), (2, 'cli');\
            CREATE TABLE shop_empty (k INT, v TEXT);";
        let status = Command::new("sqlite3")
            .arg(&sqlite_path)
            .arg(setup_sql)
            .status()
            .unwrap();
        assert!(status.success());

        let mut imp_out = Vec::new();
        execute_import(&db, sqlite_path.to_str().unwrap(), None, &mut imp_out).unwrap();
        let imp_txt = String::from_utf8(imp_out).unwrap();
        assert!(imp_txt.contains("2 row(s) across 2 table(s)"), "{imp_txt}");

        let imported = q(&db, "SELECT label FROM shop_cats ORDER BY id");
        assert_eq!(
            imported,
            vec![
                vec![Value::String("db".to_string())],
                vec![Value::String("cli".to_string())]
            ]
        );
    }
}

#[test]
fn attached_completion_catalog_parity() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute("CREATE TABLE orders (id INT4 PRIMARY KEY, amount INT8)")
        .unwrap();
    db.execute("CREATE VIEW open_orders AS SELECT id, amount FROM orders")
        .unwrap();
    db.execute("CREATE FUNCTION fn_wave3_double(x INT4) RETURNS INT4 LANGUAGE SQL AS $$ SELECT x * 2 $$")
        .unwrap();

    let attached = MockAttachedSession { db: &db };
    let mut catalog = CompletionCatalog::new();
    catalog.refresh_from_session(&attached, true);

    assert!(
        catalog.relations.iter().any(|r| r == "orders"),
        "{:?}",
        catalog.relations
    );
    assert!(
        catalog.relations.iter().any(|r| r == "open_orders"),
        "{:?}",
        catalog.relations
    );
    let cols = catalog.column_names_of("orders").expect("orders columns");
    assert!(cols.iter().any(|c| c == "id") && cols.iter().any(|c| c == "amount"));
    assert!(catalog.column_names_of("public.orders").is_some());
    assert!(catalog
        .functions
        .iter()
        .any(|f| f.eq_ignore_ascii_case("fn_wave3_double")));
    assert!(catalog.dictionary_views.iter().any(|v| v == "pg_stat_statements"));
    assert!(catalog
        .settings
        .iter()
        .any(|s| s == "storage.durable_commit" || s == "search_path"));
}

#[test]
fn cli_doctor_bench_dev_print_env_and_completions() {
    let dir = tempfile::tempdir().unwrap();

    // `heliosdb-nano doctor --format json`
    let doc = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args(["doctor", "--data-dir"])
        .arg(dir.path())
        .args(["--pg-port", "59999", "--format", "json"])
        .output()
        .unwrap();
    assert!(doc.status.success(), "stderr={}", String::from_utf8_lossy(&doc.stderr));
    let doc_json: serde_json::Value = serde_json::from_slice(&doc.stdout).expect("valid doctor json");
    let checks = doc_json["checks"].as_array().expect("checks array");
    let check_names: Vec<&str> = checks.iter().filter_map(|c| c["name"].as_str()).collect();
    assert!(check_names.contains(&"cpu_threads"));
    assert!(check_names.contains(&"open_files_limit"));
    assert!(check_names.contains(&"data_directory"));
    assert!(check_names.contains(&"config_and_durability"));
    assert!(check_names.contains(&"pg_wire_port"));

    // `heliosdb-nano bench --memory --rows 200 --iterations 15 --suite all --format json`
    let bench = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args([
            "bench",
            "--memory",
            "--rows",
            "200",
            "--iterations",
            "15",
            "--suite",
            "all",
            "--format",
            "json",
        ])
        .output()
        .unwrap();
    assert!(
        bench.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&bench.stderr)
    );
    let bench_json: serde_json::Value = serde_json::from_slice(&bench.stdout).expect("valid bench json");
    let workloads = bench_json["workloads"].as_array().expect("workloads array");
    assert_eq!(workloads.len(), 5, "{bench_json}");
    for w in workloads {
        assert!(w["ops_per_sec"].as_f64().unwrap_or(0.0) > 0.0, "{w}");
        assert!(w["p99_ms"].as_f64().unwrap_or(-1.0) >= 0.0, "{w}");
    }

    // `heliosdb-nano dev --print-env --pg-port 15432`
    let dev_env = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args(["dev", "--data-dir"])
        .arg(dir.path())
        .args(["--pg-port", "15432", "--print-env"])
        .output()
        .unwrap();
    assert!(
        dev_env.status.success(),
        "stderr={}",
        String::from_utf8_lossy(&dev_env.stderr)
    );
    let env_txt = String::from_utf8_lossy(&dev_env.stdout);
    assert!(
        env_txt.contains("15432")
            && env_txt.contains("DATABASE_URL=")
            && env_txt.contains("psql")
            && env_txt.contains("Prisma")
            && env_txt.contains("Drizzle"),
        "{env_txt}"
    );

    // `heliosdb-nano completions bash`
    let comp = Command::new(env!("CARGO_BIN_EXE_heliosdb-nano"))
        .args(["completions", "bash"])
        .output()
        .unwrap();
    assert!(comp.status.success());
    let comp_txt = String::from_utf8_lossy(&comp.stdout);
    assert!(
        comp_txt.contains("doctor") && comp_txt.contains("bench") && comp_txt.contains("dev"),
        "{comp_txt}"
    );
}
