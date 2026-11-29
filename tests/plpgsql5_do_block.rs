#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
//! `DO $$ … $$` blocks with declarations, IF and loops run on every route:
//! embedded `execute()` / `execute_params()`, `run_statement` (the shell and
//! script files) and the PostgreSQL wire (simple and extended protocol).
//!
//! Variables carry the `$` sigil, as in procedure bodies on this base.

use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::{EmbeddedDatabase, Value};
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls};

fn db() -> EmbeddedDatabase {
    EmbeddedDatabase::new_in_memory().expect("in-memory db")
}

fn count(db: &EmbeddedDatabase, table: &str) -> usize {
    db.query(&format!("SELECT * FROM {table}"), &[]).unwrap().len()
}

fn ints(db: &EmbeddedDatabase, sql: &str) -> Vec<i64> {
    db.query(sql, &[])
        .unwrap()
        .iter()
        .map(|r| match &r.values[0] {
            Value::Int2(n) => i64::from(*n),
            Value::Int4(n) => i64::from(*n),
            Value::Int8(n) => *n,
            other => panic!("expected an integer, got {other:?}"),
        })
        .collect()
}

const WHILE_BLOCK: &str = "DO $$
    DECLARE i INT := 0;
    BEGIN
      WHILE $i < 3 LOOP
        i := $i + 1;
        INSERT INTO d VALUES ($i);
      END LOOP;
    END $$";

#[test]
fn a_while_loop_with_a_declared_counter_runs_on_execute() {
    let d = db();
    d.execute("CREATE TABLE d (n INT)").unwrap();
    d.execute(WHILE_BLOCK).unwrap();
    assert_eq!(ints(&d, "SELECT n FROM d ORDER BY n"), vec![1, 2, 3]);
}

#[test]
fn a_while_loop_runs_on_execute_params() {
    let d = db();
    d.execute("CREATE TABLE d (n INT)").unwrap();
    d.execute_params(WHILE_BLOCK, &[]).unwrap();
    assert_eq!(ints(&d, "SELECT n FROM d ORDER BY n"), vec![1, 2, 3]);
}

#[test]
fn if_not_exists_then_insert_is_idempotent() {
    let d = db();
    d.execute("CREATE TABLE tenants (id TEXT PRIMARY KEY)").unwrap();
    let block = "DO $$ BEGIN
        IF NOT EXISTS (SELECT 1 FROM tenants WHERE id = 'default') THEN
          INSERT INTO tenants VALUES ('default');
        END IF;
      END $$;";
    d.execute(block).unwrap();
    d.execute(block).unwrap();
    assert_eq!(count(&d, "tenants"), 1);
}

#[test]
fn the_forms_of_do_are_accepted() {
    let d = db();
    d.execute("CREATE TABLE d (n INT)").unwrap();
    d.execute("DO LANGUAGE plpgsql $x$ BEGIN INSERT INTO d VALUES (1); END $x$")
        .unwrap();
    d.execute("DO $$ BEGIN INSERT INTO d VALUES (2); END $$ LANGUAGE plpgsql;")
        .unwrap();
    d.execute("DO 'BEGIN INSERT INTO d VALUES (3); END'").unwrap();
    assert_eq!(ints(&d, "SELECT n FROM d ORDER BY n"), vec![1, 2, 3]);
}

#[test]
fn another_language_is_refused() {
    let d = db();
    let e = d.execute("DO LANGUAGE plperl $$ print 1 $$").unwrap_err().to_string();
    assert!(e.contains("language \"plperl\" does not exist"), "{e}");
}

#[test]
fn a_syntax_error_in_the_block_is_reported() {
    let d = db();
    let e = d.execute("DO $$ BEGIN IF THEN END; $$").unwrap_err().to_string();
    assert!(e.contains("DO"), "{e}");
}

#[test]
fn do_inside_begin_rollback_leaves_no_rows() {
    let d = db();
    d.execute("CREATE TABLE d (n INT)").unwrap();
    d.execute("BEGIN").unwrap();
    d.execute(WHILE_BLOCK).unwrap();
    d.execute("ROLLBACK").unwrap();
    assert_eq!(count(&d, "d"), 0);
}

#[test]
fn a_failing_autocommit_do_leaves_no_rows() {
    let d = db();
    d.execute("CREATE TABLE p (id INT PRIMARY KEY)").unwrap();
    d.execute("INSERT INTO p VALUES (5)").unwrap();
    let block = "DO $$ BEGIN INSERT INTO p VALUES (1); INSERT INTO p VALUES (5); END $$";
    assert!(d.execute(block).is_err());
    assert_eq!(ints(&d, "SELECT id FROM p"), vec![5]);
    assert!(d.execute_params(block, &[]).is_err());
    assert_eq!(ints(&d, "SELECT id FROM p"), vec![5]);
}

#[test]
fn run_statement_runs_a_do_block() {
    // The shell and script files go through `run_statement`.
    let d = db();
    d.execute("CREATE TABLE d (n INT)").unwrap();
    d.run_statement(WHILE_BLOCK).unwrap();
    assert_eq!(count(&d, "d"), 3);
}

#[test]
fn mysql_do_expr_is_not_taken_for_a_block() {
    // `DO expr` (MySQL) is not a PostgreSQL DO: it is not parsed as a block.
    let d = db();
    if let Err(e) = d.execute("DO SLEEP(0)") {
        assert!(!e.to_string().contains("DO expects its code"), "{e}");
    }
}

// ---- PostgreSQL wire ----------------------------------------------------

async fn pg_wire_server() -> (String, Arc<EmbeddedDatabase>, tokio::task::JoinHandle<()>) {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind test port");
    let addr = listener.local_addr().expect("test addr");
    drop(listener);
    let db = Arc::new(EmbeddedDatabase::new_in_memory().expect("db"));
    let server = PgServer::new(PgServerConfig::with_address(addr), Arc::clone(&db)).expect("server");
    let handle = tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    let conn = format!("host=127.0.0.1 port={} user=postgres dbname=postgres", addr.port());
    (conn, db, handle)
}

async fn connect(conn_string: &str) -> Client {
    let (client, connection) = timeout(Duration::from_secs(10), tokio_postgres::connect(conn_string, NoTls))
        .await
        .expect("connect timeout")
        .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

#[tokio::test]
async fn a_do_block_with_control_flow_runs_over_the_simple_protocol() {
    let (conn, db, server) = pg_wire_server().await;
    let client = connect(&conn).await;
    client.simple_query("CREATE TABLE d (n INT)").await.unwrap();
    client.simple_query(WHILE_BLOCK).await.unwrap();
    assert_eq!(ints(&db, "SELECT n FROM d ORDER BY n"), vec![1, 2, 3]);
    // Plain-SQL blocks keep their path.
    client
        .simple_query("DO $$ BEGIN INSERT INTO d VALUES (4); END $$")
        .await
        .unwrap();
    assert_eq!(count(&db, "d"), 4);
    // Inside a transaction block, rolled back with it.
    client.simple_query("BEGIN").await.unwrap();
    client.simple_query(WHILE_BLOCK).await.unwrap();
    client.simple_query("ROLLBACK").await.unwrap();
    assert_eq!(count(&db, "d"), 4);
    server.abort();
}

#[tokio::test]
async fn a_do_block_with_control_flow_runs_over_the_extended_protocol() {
    let (conn, db, server) = pg_wire_server().await;
    let client = connect(&conn).await;
    client.batch_execute("CREATE TABLE d (n INT)").await.unwrap();
    // `execute` with no parameters goes through Parse / Bind / Execute.
    client.execute(WHILE_BLOCK, &[]).await.unwrap();
    assert_eq!(ints(&db, "SELECT n FROM d ORDER BY n"), vec![1, 2, 3]);
    server.abort();
}
