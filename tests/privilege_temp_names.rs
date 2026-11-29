//! The gate skips a session's own temporary tables (`pg_temp_<pid>.<name>`)
//! and nothing else: a permanent table or schema whose name merely starts
//! like the temporary namespace is checked like any other.

#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::protocol::postgres::server::{PgServer, PgServerConfig};
use heliosdb_nano::session::{IsolationLevel, SessionId};
use heliosdb_nano::{EmbeddedDatabase, Error, Value};
use std::net::SocketAddr;
use std::sync::Arc;
use std::time::Duration;
use tokio::time::timeout;
use tokio_postgres::{Client, NoTls, SimpleQueryMessage};

const TIMEOUT: Duration = Duration::from_secs(15);

fn login(db: &EmbeddedDatabase, role: &str) -> SessionId {
    db.create_session(role, IsolationLevel::ReadCommitted)
        .unwrap_or_else(|e| panic!("session for {role}: {e}"))
}

fn run(db: &EmbeddedDatabase, session: SessionId, params: bool, sql: &str) -> Result<u64, Error> {
    if params {
        db.execute_params_for_session(session, sql, &[])
    } else {
        db.execute_for_session(session, sql)
    }
}

fn read(db: &EmbeddedDatabase, session: SessionId, params: bool, sql: &str) -> Result<usize, Error> {
    if params {
        db.query_params_for_session(session, sql, &[]).map(|rows| rows.len())
    } else {
        db.query_with_columns_for_session(session, sql)
            .map(|(rows, _)| rows.len())
    }
}

fn assert_refused<T: std::fmt::Debug>(result: Result<T, Error>, expected: &str, context: &str) {
    match result {
        Ok(value) => panic!("{context}: must be refused, but returned {value:?}"),
        Err(error) => {
            let text = error.to_string();
            assert!(text.contains(expected), "{context}: expected `{expected}`, got: {text}");
        }
    }
}

fn scalar(db: &EmbeddedDatabase, sql: &str) -> Value {
    db.query(sql, &[]).unwrap()[0].values[0].clone()
}

fn setup() -> EmbeddedDatabase {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    for table in ["pg_temp_audit", "pg_temporary"] {
        db.execute(&format!("CREATE TABLE {table} (id INT PRIMARY KEY, body TEXT)"))
            .unwrap();
        db.execute(&format!("INSERT INTO {table} VALUES (1, 'classified')"))
            .unwrap();
    }
    db.execute("CREATE ROLE reader LOGIN").unwrap();
    db
}

#[test]
fn ddl_on_a_table_named_like_the_temp_namespace_needs_the_owner() {
    let db = setup();
    let reader = login(&db, "reader");
    let anonymous = db.create_network_session("listener").unwrap();
    for table in ["pg_temp_audit", "pg_temporary"] {
        for (who, session) in [("reader", reader), ("anonymous", anonymous)] {
            for params in [false, true] {
                let context = format!("{who} params={params}");
                for sql in [
                    format!("TRUNCATE {table}"),
                    format!("ALTER TABLE {table} ADD COLUMN extra TEXT"),
                    format!("CREATE INDEX {table}_body ON {table} (body)"),
                    format!("DROP TABLE {table}"),
                ] {
                    let result = run(&db, session, params, &sql);
                    match result {
                        Ok(value) => panic!("{context}: `{sql}` ran and returned {value}"),
                        Err(error) => {
                            let text = error.to_string();
                            assert!(
                                text.contains("must be owner") || text.contains("permission denied"),
                                "{context}: `{sql}`: {text}"
                            );
                        }
                    }
                }
            }
        }
        assert_eq!(
            scalar(&db, &format!("SELECT count(*) FROM {table}")),
            Value::Int8(1),
            "{table} lost its row"
        );
    }
    assert_eq!(
        scalar(&db, "SELECT has_table_privilege('reader', 'pg_temp_audit', 'SELECT')"),
        Value::Boolean(false)
    );
}

#[test]
fn a_table_named_like_the_temp_namespace_opens_with_a_grant() {
    let db = setup();
    let reader = login(&db, "reader");
    for params in [false, true] {
        assert_refused(
            read(&db, reader, params, "SELECT * FROM pg_temp_audit"),
            "permission denied for table pg_temp_audit",
            "before the grant",
        );
    }
    db.execute("GRANT SELECT ON pg_temp_audit TO reader").unwrap();
    for params in [false, true] {
        assert_eq!(read(&db, reader, params, "SELECT * FROM pg_temp_audit").unwrap(), 1);
        assert_refused(
            run(&db, reader, params, "DELETE FROM pg_temp_audit"),
            "permission denied for table pg_temp_audit",
            "DELETE was not granted",
        );
    }
}

#[test]
fn a_schema_named_like_the_temp_namespace_needs_usage() {
    let db = setup();
    db.execute("CREATE SCHEMA pg_tempest").unwrap();
    db.execute("CREATE TABLE pg_tempest.t (id INT PRIMARY KEY, body TEXT)")
        .unwrap();
    db.execute("INSERT INTO pg_tempest.t VALUES (1, 'classified')").unwrap();
    let reader = login(&db, "reader");
    let anonymous = db.create_network_session("listener").unwrap();
    for params in [false, true] {
        assert_refused(
            read(&db, reader, params, "SELECT * FROM pg_tempest.t"),
            "permission denied",
            "reader without a grant",
        );
        assert_refused(
            read(&db, anonymous, params, "SELECT * FROM pg_tempest.t"),
            "permission denied",
            "anonymous",
        );
        assert_refused(
            run(&db, reader, params, "CREATE TABLE pg_tempest.planted (id INT)"),
            "permission denied for schema pg_tempest",
            "CREATE in the schema",
        );
    }
    // A grant on the table is not enough without USAGE on its schema.
    db.execute("GRANT SELECT ON pg_tempest.t TO reader").unwrap();
    for params in [false, true] {
        assert_refused(
            read(&db, reader, params, "SELECT * FROM pg_tempest.t"),
            "permission denied for schema pg_tempest",
            "no USAGE",
        );
    }
    db.execute("GRANT USAGE ON SCHEMA pg_tempest TO reader").unwrap();
    for params in [false, true] {
        assert_eq!(read(&db, reader, params, "SELECT * FROM pg_tempest.t").unwrap(), 1);
    }
}

// ---------------------------------------------------------------------------
// A role's own temporary table stays unchecked.
// ---------------------------------------------------------------------------

async fn serve(db: Arc<EmbeddedDatabase>) -> SocketAddr {
    let listener = std::net::TcpListener::bind("127.0.0.1:0").expect("bind an ephemeral port");
    let addr = listener.local_addr().expect("address");
    drop(listener);
    let server = PgServer::new(PgServerConfig::with_address(addr), db).expect("server");
    tokio::spawn(async move {
        let _ = server.serve().await;
    });
    tokio::time::sleep(Duration::from_millis(150)).await;
    addr
}

async fn connect(addr: SocketAddr, user: &str) -> Client {
    let conn = format!("host=127.0.0.1 port={} user={user} dbname=postgres", addr.port());
    let (client, connection) = timeout(TIMEOUT, tokio_postgres::connect(&conn, NoTls))
        .await
        .expect("connect timeout")
        .expect("connect");
    tokio::spawn(async move {
        let _ = connection.await;
    });
    client
}

async fn simple(client: &Client, sql: &str) -> Vec<SimpleQueryMessage> {
    timeout(TIMEOUT, client.simple_query(sql))
        .await
        .expect("query timeout")
        .unwrap_or_else(|e| panic!("`{sql}`: {e}"))
}

async fn simple_scalar(client: &Client, sql: &str) -> String {
    for message in simple(client, sql).await {
        if let SimpleQueryMessage::Row(row) = message {
            return row.get(0).unwrap_or_default().to_string();
        }
    }
    panic!("`{sql}` returned no row");
}

#[tokio::test(flavor = "multi_thread")]
async fn a_role_uses_its_own_temporary_table_without_a_grant() {
    let addr = serve(Arc::new(setup())).await;
    let reader = connect(addr, "reader").await;
    simple(
        &reader,
        "CREATE TEMPORARY TABLE scratch (id INT PRIMARY KEY, note TEXT)",
    )
    .await;
    simple(&reader, "INSERT INTO scratch VALUES (1, 'a'), (2, 'b')").await;
    simple(&reader, "UPDATE scratch SET note = 'c' WHERE id = 1").await;
    simple(&reader, "DELETE FROM scratch WHERE id = 2").await;
    assert_eq!(simple_scalar(&reader, "SELECT note FROM scratch").await, "c");
    assert_eq!(
        simple_scalar(&reader, "SELECT count(*) FROM pg_temp.scratch").await,
        "1"
    );
    let params = timeout(
        TIMEOUT,
        reader.query("SELECT note FROM scratch WHERE id = $1", &[&1i32]),
    )
    .await
    .expect("query timeout")
    .unwrap();
    assert_eq!(params.len(), 1);
    simple(&reader, "TRUNCATE scratch").await;
    simple(&reader, "DROP TABLE scratch").await;
    // The ordinary table named like the namespace is still closed to it.
    let refused = timeout(TIMEOUT, reader.simple_query("SELECT * FROM pg_temp_audit"))
        .await
        .expect("query timeout")
        .expect_err("pg_temp_audit must be refused");
    let db_error = refused.as_db_error().expect("a server error");
    assert_eq!(db_error.code().code(), "42501", "{}", db_error.message());
}
