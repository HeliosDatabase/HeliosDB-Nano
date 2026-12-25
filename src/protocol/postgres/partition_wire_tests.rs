#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names,
    clippy::large_futures
)]
//! Partitioned tables on the PostgreSQL wire: routing and reads through the
//! simple and the extended protocol, the SQLSTATEs of the refusals, COPY, and
//! the catalog questions `psql \d` asks.

use super::handler::{sqlstate_for_error, PgConnectionHandler};
use super::messages::FrontendMessage;
use crate::EmbeddedDatabase;
use std::sync::Arc;
use tokio::io::{AsyncReadExt, DuplexStream};

fn test_handler(db: Arc<EmbeddedDatabase>) -> (PgConnectionHandler<DuplexStream>, DuplexStream) {
    let (server, client) = tokio::io::duplex(8 << 20);
    (PgConnectionHandler::new_for_tests(db, server), client)
}

async fn drain(client: &mut DuplexStream) -> Vec<u8> {
    let mut out = Vec::new();
    let mut buf = vec![0u8; 65536];
    loop {
        match tokio::time::timeout(std::time::Duration::from_millis(50), client.read(&mut buf)).await {
            Ok(Ok(0)) => break,
            Ok(Ok(n)) => out.extend_from_slice(&buf[..n]),
            _ => break,
        }
    }
    out
}

fn messages(bytes: &[u8]) -> Vec<(u8, Vec<u8>)> {
    let mut out = Vec::new();
    let mut pos = 0;
    while pos + 5 <= bytes.len() {
        let ty = bytes[pos];
        let len = i32::from_be_bytes([bytes[pos + 1], bytes[pos + 2], bytes[pos + 3], bytes[pos + 4]]) as usize;
        let end = pos + 1 + len;
        assert!(end <= bytes.len(), "truncated message {ty:#x}");
        out.push((ty, bytes[pos + 5..end].to_vec()));
        pos = end;
    }
    out
}

/// `(SQLSTATE, message)` of every ErrorResponse.
fn errors(bytes: &[u8]) -> Vec<(String, String)> {
    messages(bytes)
        .into_iter()
        .filter(|(t, _)| *t == b'E')
        .map(|(_, p)| {
            let field = |code: u8| {
                p.split(|&b| b == 0)
                    .find(|f| f.first() == Some(&code))
                    .map(|f| String::from_utf8_lossy(&f[1..]).to_string())
                    .unwrap_or_default()
            };
            (field(b'C'), field(b'M'))
        })
        .collect()
}

/// Every DataRow as text columns.
fn rows(bytes: &[u8]) -> Vec<Vec<String>> {
    messages(bytes)
        .into_iter()
        .filter(|(t, _)| *t == b'D')
        .map(|(_, p)| {
            let n = i16::from_be_bytes([p[0], p[1]]) as usize;
            let mut pos = 2;
            let mut out = Vec::with_capacity(n);
            for _ in 0..n {
                let len = i32::from_be_bytes([p[pos], p[pos + 1], p[pos + 2], p[pos + 3]]);
                pos += 4;
                if len < 0 {
                    out.push("NULL".to_string());
                } else {
                    out.push(String::from_utf8_lossy(&p[pos..pos + len as usize]).to_string());
                    pos += len as usize;
                }
            }
            out
        })
        .collect()
}

fn partitioned_db() -> Arc<EmbeddedDatabase> {
    let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
    db.execute("CREATE TABLE m (id INT NOT NULL, v TEXT) PARTITION BY RANGE (id)")
        .unwrap();
    db.execute("CREATE TABLE m_1 PARTITION OF m FOR VALUES FROM (0) TO (10)")
        .unwrap();
    db.execute("CREATE TABLE m_2 PARTITION OF m FOR VALUES FROM (10) TO (20)")
        .unwrap();
    db
}

/// One simple query and its reply. Boxed: the handler's futures are large, and
/// an `async fn`'s state is part of its caller's.
fn simple<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    sql: &'a str,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + 'a>> {
    Box::pin(async move {
        // Through the connection loop's own dispatch, which answers a failed
        // statement with its ErrorResponse.
        handler
            .dispatch_message(FrontendMessage::Query { query: sql.into() })
            .await
            .unwrap();
        drain(client).await
    })
}

/// Parse, Bind (text parameters), Execute and Sync of one statement, and the
/// reply.
fn extended<'a>(
    handler: &'a mut PgConnectionHandler<DuplexStream>,
    client: &'a mut DuplexStream,
    name: &'a str,
    sql: &'a str,
    params: Vec<Option<Vec<u8>>>,
) -> std::pin::Pin<Box<dyn std::future::Future<Output = Vec<u8>> + 'a>> {
    Box::pin(async move {
        for message in [
            FrontendMessage::Parse {
                statement_name: name.into(),
                query: sql.into(),
                param_types: vec![],
            },
            FrontendMessage::Bind {
                portal_name: format!("p_{name}"),
                statement_name: name.into(),
                param_formats: vec![],
                params,
                result_formats: vec![],
            },
            FrontendMessage::Execute {
                portal_name: format!("p_{name}"),
                max_rows: 0,
            },
            FrontendMessage::Sync,
        ] {
            handler.dispatch_message(message).await.unwrap();
        }
        drain(client).await
    })
}

/// Run a wire test on a thread with a 16 MiB stack: a statement on a
/// partitioned table runs statements on its partitions inside it, which in a
/// debug build needs more than a test thread's 2 MiB.
fn on_a_large_stack<F: std::future::Future<Output = ()>>(body: impl FnOnce() -> F + Send + 'static) {
    std::thread::Builder::new()
        .stack_size(16 * 1024 * 1024)
        .spawn(|| {
            tokio::runtime::Builder::new_current_thread()
                .enable_all()
                .build()
                .expect("runtime")
                .block_on(body());
        })
        .expect("thread")
        .join()
        .expect("the wire test panicked");
}

#[test]
fn simple_protocol_routes_reads_and_reports_23514() {
    on_a_large_stack(|| async {
        let db = partitioned_db();
        let (mut handler, mut client) = test_handler(Arc::clone(&db));
        let out = simple(&mut handler, &mut client, "INSERT INTO m VALUES (1, 'a'), (11, 'b')").await;
        assert!(errors(&out).is_empty(), "{:?}", errors(&out));
        let out = simple(&mut handler, &mut client, "SELECT id, v FROM m ORDER BY id").await;
        assert_eq!(rows(&out), vec![vec!["1", "a"], vec!["11", "b"]]);
        let out = simple(&mut handler, &mut client, "SELECT id FROM m_2").await;
        assert_eq!(rows(&out), vec![vec!["11"]]);

        // no partition for the row
        let out = simple(&mut handler, &mut client, "INSERT INTO m VALUES (99, 'x')").await;
        let got = errors(&out);
        assert_eq!(got.len(), 1, "{got:?}");
        assert_eq!(got[0].0, "23514");
        assert!(
            got[0].1.contains("no partition of relation \"m\" found for row"),
            "{got:?}"
        );
        assert!(got[0].1.contains("(id) = (99)"), "{got:?}");
        // a row outside the bound of the partition it is written to
        let out = simple(&mut handler, &mut client, "INSERT INTO m_1 VALUES (99, 'x')").await;
        let got = errors(&out);
        assert_eq!(got[0].0, "23514", "{got:?}");
        assert!(got[0].1.contains("violates partition constraint"), "{got:?}");
        // an update of the key to a value no partition holds
        let out = simple(&mut handler, &mut client, "UPDATE m SET id = 500 WHERE id = 1").await;
        assert_eq!(errors(&out)[0].0, "23514");
        // and one that moves the row
        let out = simple(&mut handler, &mut client, "UPDATE m SET id = 12 WHERE id = 1").await;
        assert!(errors(&out).is_empty(), "{:?}", errors(&out));
        let out = simple(&mut handler, &mut client, "SELECT id FROM m_2 ORDER BY id").await;
        assert_eq!(rows(&out), vec![vec!["11"], vec!["12"]]);

        // inside a transaction block
        let out = simple(&mut handler, &mut client, "BEGIN").await;
        assert_eq!(errors(&out), Vec::<(String, String)>::new());
        simple(&mut handler, &mut client, "INSERT INTO m VALUES (2, 't'), (13, 't')").await;
        simple(&mut handler, &mut client, "ROLLBACK").await;
        let out = simple(&mut handler, &mut client, "SELECT count(*) FROM m").await;
        assert_eq!(rows(&out), vec![vec!["2"]]);
    });
}

#[test]
fn extended_protocol_routes_and_checks_bound_parameters() {
    on_a_large_stack(|| async {
        let db = partitioned_db();
        let (mut handler, mut client) = test_handler(Arc::clone(&db));
        let run = |name: &'static str, sql: &'static str, params: Vec<&'static str>| {
            let params: Vec<Option<Vec<u8>>> = params.into_iter().map(|p| Some(p.as_bytes().to_vec())).collect();
            (name, sql, params)
        };
        let cases = vec![
            run("i1", "INSERT INTO m (id, v) VALUES ($1, $2)", vec!["3", "p"]),
            run("i2", "INSERT INTO m (id, v) VALUES ($1, $2)", vec!["14", "p"]),
            run("i3", "INSERT INTO m (id, v) VALUES ($1, $2)", vec!["99", "p"]),
            run("i4", "INSERT INTO m_1 (id, v) VALUES ($1, $2)", vec!["15", "p"]),
            run("u1", "UPDATE m SET id = $1 WHERE id = $2", vec!["16", "3"]),
        ];
        let mut outcomes = Vec::new();
        for (name, sql, params) in cases {
            let out = extended(&mut handler, &mut client, name, sql, params).await;
            outcomes.push(errors(&out).first().map(|e| e.0.clone()));
        }
        assert_eq!(
            outcomes,
            vec![None, None, Some("23514".to_string()), Some("23514".to_string()), None]
        );
        let got: Vec<i64> = db
            .query("SELECT id FROM m_2 ORDER BY id", &[])
            .unwrap()
            .iter()
            .map(|r| match r.values[0] {
                crate::Value::Int4(i) => i64::from(i),
                crate::Value::Int8(i) => i,
                ref other => panic!("{other:?}"),
            })
            .collect();
        assert_eq!(got, vec![14, 16]);
        assert_eq!(db.query("SELECT id FROM m_1", &[]).unwrap().len(), 0);

        // a select through the parent with the key bound at execution
        handler
            .handle_parse_extended("s1".into(), "SELECT v FROM m WHERE id = $1".into(), vec![])
            .await
            .unwrap();
        handler
            .handle_bind_extended("ps1".into(), "s1".into(), vec![], vec![Some(b"14".to_vec())], vec![])
            .await
            .unwrap();
        handler.handle_execute_extended("ps1".into(), 0).await.unwrap();
        assert_eq!(rows(&drain(&mut client).await), vec![vec!["p"]]);
    });
}

#[test]
fn the_refusals_of_partitioning_ddl_have_their_sqlstates() {
    let db = partitioned_db();
    db.execute("CREATE TABLE plain (id INT NOT NULL, v TEXT)").unwrap();
    let code = |sql: &str| -> &'static str { sqlstate_for_error(&db.execute(sql).expect_err(sql)) };
    // 42P17: a bound that collides or is empty
    assert_eq!(
        code("CREATE TABLE m_x PARTITION OF m FOR VALUES FROM (5) TO (15)"),
        "42P17"
    );
    assert_eq!(
        code("CREATE TABLE m_x PARTITION OF m FOR VALUES FROM (30) TO (30)"),
        "42P17"
    );
    db.execute("CREATE TABLE m_d PARTITION OF m DEFAULT").unwrap();
    assert_eq!(code("CREATE TABLE m_d2 PARTITION OF m DEFAULT"), "42P17");
    db.execute("CREATE TABLE h (k INT) PARTITION BY HASH (k)").unwrap();
    assert_eq!(
        code("CREATE TABLE h_x PARTITION OF h FOR VALUES WITH (MODULUS 2, REMAINDER 5)"),
        "42P17"
    );
    // 23514: rows that do not fit
    db.execute("INSERT INTO plain VALUES (500, 'x')").unwrap();
    assert_eq!(
        code("ALTER TABLE m ATTACH PARTITION plain FOR VALUES FROM (20) TO (30)"),
        "23514"
    );
    db.execute("INSERT INTO m VALUES (40, 'in default')").unwrap();
    assert_eq!(
        code("CREATE TABLE m_40 PARTITION OF m FOR VALUES FROM (40) TO (50)"),
        "23514"
    );
    assert_eq!(code("INSERT INTO m_1 VALUES (40, 'x')"), "23514");
    // 42809: the wrong kind of table
    assert_eq!(
        code("CREATE TABLE p_1 PARTITION OF plain FOR VALUES FROM (0) TO (1)"),
        "42809"
    );
    assert_eq!(
        code("ALTER TABLE plain ATTACH PARTITION m_1 FOR VALUES FROM (0) TO (1)"),
        "42809"
    );
    assert_eq!(code("ALTER TABLE m_1 ADD COLUMN extra INT"), "42809");
    // 0A000: what is not supported, said so
    assert_eq!(
        code("CREATE TABLE u_e (id INT PRIMARY KEY, d INT) PARTITION BY RANGE ((d + 1))"),
        "0A000"
    );
    assert_eq!(
        code("CREATE TABLE u (id INT PRIMARY KEY, d INT) PARTITION BY RANGE (d)"),
        "0A000"
    );
    assert_eq!(code("CREATE UNIQUE INDEX m_v ON m (v)"), "0A000");
}

#[test]
fn copy_into_a_partitioned_table_is_routed_and_checked() {
    on_a_large_stack(|| async {
        let db = partitioned_db();
        let columns = vec!["id".to_string(), "v".to_string()];
        let row = |id: &str| vec![Some(id.to_string()), Some("c".to_string())];
        // The typed COPY batch path writes straight to one table's storage: it
        // steps aside for a partitioned table and for a partition.
        assert!(db.copy_bulk_insert("m", &columns, &[row("1")]).is_none());
        assert!(db.copy_bulk_insert("m_1", &columns, &[row("1")]).is_none());
        // What the handler then runs: the rows as INSERT statements.
        let good = super::copy::build_insert_sql("m", &columns, &[row("1"), row("11"), row("2")]).unwrap();
        db.execute(&good).unwrap();
        assert_eq!(db.query("SELECT id FROM m_1", &[]).unwrap().len(), 2);
        assert_eq!(db.query("SELECT id FROM m_2", &[]).unwrap().len(), 1);
        let stray = super::copy::build_insert_sql("m", &columns, &[row("3"), row("99")]).unwrap();
        assert_eq!(sqlstate_for_error(&db.execute(&stray).unwrap_err()), "23514");
        let outside = super::copy::build_insert_sql("m_1", &columns, &[row("15")]).unwrap();
        assert_eq!(sqlstate_for_error(&db.execute(&outside).unwrap_err()), "23514");
        assert_eq!(db.query("SELECT id FROM m", &[]).unwrap().len(), 3);

        // COPY … FROM STDIN through the handler
        let (mut handler, mut client) = test_handler(Arc::clone(&db));
        let out = simple(&mut handler, &mut client, "COPY m TO STDOUT").await;
        assert!(errors(&out).is_empty(), "{:?}", errors(&out));
        let copied = messages(&out).into_iter().filter(|(t, _)| *t == b'd').count();
        assert_eq!(copied, 3, "COPY TO of the parent writes the rows of its partitions");
    });
}

#[test]
fn psql_describe_sees_partitioned_tables_and_partitions() {
    on_a_large_stack(|| async {
        let db = partitioned_db();
        db.execute("CREATE TABLE m_d PARTITION OF m DEFAULT").unwrap();
        db.execute("CREATE TABLE plain (id INT)").unwrap();
        let oid = |name: &str| -> usize {
            let res = db
                .query(
                    &format!("SELECT oid FROM pg_catalog.pg_class WHERE relname = '{name}'"),
                    &[],
                )
                .unwrap();
            match &res[0].values[0] {
                crate::Value::Int4(n) => usize::try_from(*n).unwrap(),
                crate::Value::Int8(n) => usize::try_from(*n).unwrap(),
                crate::Value::String(s) => s.parse::<usize>().unwrap(),
                other => panic!("unexpected oid value for {name}: {other:?}"),
            }
        };
        let (mut handler, mut client) = test_handler(Arc::clone(&db));

        // psql's `\d <table>` header query
        let describe = |oid: usize| {
            format!(
                "SELECT c.relchecks, c.relkind, c.relhasindex, c.relhasrules, c.relhastriggers, c.relrowsecurity, \
                 c.relforcerowsecurity, false AS relhasoids, c.relispartition, '', c.reltablespace, \
                 CASE WHEN c.reloftype = 0 THEN '' ELSE c.reloftype::pg_catalog.regtype::pg_catalog.text END, \
                 c.relpersistence, c.relreplident, am.amname \
                 FROM pg_catalog.pg_class c LEFT JOIN pg_catalog.pg_class tc ON (c.reltoastrelid = tc.oid) \
                 LEFT JOIN pg_catalog.pg_am am ON (c.relam = am.oid) WHERE c.oid = '{oid}';"
            )
        };
        let out = simple(&mut handler, &mut client, &describe(oid("m"))).await;
        let got = rows(&out);
        assert_eq!((got[0][1].as_str(), got[0][8].as_str()), ("p", "f"), "{got:?}");
        let out = simple(&mut handler, &mut client, &describe(oid("m_1"))).await;
        let got = rows(&out);
        assert_eq!((got[0][1].as_str(), got[0][8].as_str()), ("r", "t"), "{got:?}");
        let out = simple(&mut handler, &mut client, &describe(oid("plain"))).await;
        let got = rows(&out);
        assert_eq!((got[0][1].as_str(), got[0][8].as_str()), ("r", "f"), "{got:?}");

        // the partition key of a partitioned table
        let out = simple(
            &mut handler,
            &mut client,
            &format!("SELECT pg_catalog.pg_get_partkeydef('{}'::pg_catalog.oid);", oid("m")),
        )
        .await;
        assert_eq!(rows(&out), vec![vec!["RANGE (id)"]], "{:?}", errors(&out));

        // its partitions, DEFAULT last
        let out = simple(
            &mut handler,
            &mut client,
            &format!(
                "SELECT c.oid::pg_catalog.regclass, c.relkind, inhdetachpending, \
                 pg_catalog.pg_get_expr(c.relpartbound, c.oid) \
                 FROM pg_catalog.pg_class c, pg_catalog.pg_inherits i \
                 WHERE c.oid = i.inhrelid AND i.inhparent = '{}' \
                 ORDER BY pg_catalog.pg_get_expr(c.relpartbound, c.oid) = 'DEFAULT', \
                 c.oid::pg_catalog.regclass::pg_catalog.text;",
                oid("m")
            ),
        )
        .await;
        assert_eq!(
            rows(&out),
            vec![
                vec!["m_1", "r", "f", "FOR VALUES FROM (0) TO (10)"],
                vec!["m_2", "r", "f", "FOR VALUES FROM (10) TO (20)"],
                vec!["m_d", "r", "f", "DEFAULT"],
            ],
            "{:?}",
            errors(&out)
        );

        // the table and the bound of a partition
        let out = simple(
            &mut handler,
            &mut client,
            &format!(
                "SELECT inhparent::pg_catalog.regclass, pg_catalog.pg_get_expr(c.relpartbound, c.oid), inhdetachpending \
                 FROM pg_catalog.pg_class c JOIN pg_catalog.pg_inherits i ON c.oid = inhrelid WHERE c.oid = '{}';",
                oid("m_2")
            ),
        )
        .await;
        assert_eq!(
            rows(&out),
            vec![vec!["m", "FOR VALUES FROM (10) TO (20)", "f"]],
            "{:?}",
            errors(&out)
        );
        // a plain table has no partitions and belongs to none
        let out = simple(
            &mut handler,
            &mut client,
            &format!(
                "SELECT c.oid::pg_catalog.regclass, c.relkind, inhdetachpending, \
                 pg_catalog.pg_get_expr(c.relpartbound, c.oid) FROM pg_catalog.pg_class c, pg_catalog.pg_inherits i \
                 WHERE c.oid = i.inhrelid AND i.inhparent = '{}' ORDER BY 1;",
                oid("plain")
            ),
        )
        .await;
        assert!(rows(&out).is_empty() && errors(&out).is_empty(), "{:?}", errors(&out));

        // a direct query on pg_inherits lists every partition
        let out = simple(&mut handler, &mut client, "SELECT count(*) FROM pg_inherits").await;
        assert_eq!(rows(&out), vec![vec!["3"]], "{:?}", errors(&out));
    });
}

#[test]
fn partitions_are_attached_and_detached_over_both_protocols() {
    on_a_large_stack(|| async {
        let db = Arc::new(EmbeddedDatabase::new_in_memory().unwrap());
        for sql in [
            "CREATE TABLE t (id INT PRIMARY KEY, v INT) PARTITION BY RANGE (id)",
            "CREATE INDEX t_v ON t(v)",
        ] {
            db.execute(sql).unwrap();
        }
        let (mut handler, mut client) = test_handler(db);
        let tags = |out: &[u8]| -> Vec<String> {
            messages(out)
                .into_iter()
                .filter(|(t, _)| *t == b'C')
                .map(|(_, p)| String::from_utf8_lossy(&p).trim_end_matches('\0').to_string())
                .collect()
        };
        // Several statements in one string are one transaction.
        let out = simple(
            &mut handler,
            &mut client,
            "CREATE TABLE t_b (id INT PRIMARY KEY, v INT); INSERT INTO t_b VALUES (15, 1015); \
             ALTER TABLE t ATTACH PARTITION t_b FOR VALUES FROM (10) TO (20)",
        )
        .await;
        assert!(errors(&out).is_empty(), "{:?}", errors(&out));
        let out = simple(&mut handler, &mut client, "SELECT id FROM t WHERE v = 1015").await;
        assert_eq!(rows(&out), vec![vec!["15"]], "{:?}", errors(&out));

        let detach = "ALTER TABLE t DETACH PARTITION t_b";
        let attach = "ALTER TABLE t ATTACH PARTITION t_b FOR VALUES FROM (10) TO (20)";
        let out = extended(&mut handler, &mut client, "d1", detach, vec![]).await;
        assert_eq!(tags(&out), vec!["ALTER TABLE"], "{:?}", errors(&out));
        for sql in ["BEGIN", "INSERT INTO t_b VALUES (16, 1016)"] {
            let out = simple(&mut handler, &mut client, sql).await;
            assert!(errors(&out).is_empty(), "{sql}: {:?}", errors(&out));
        }
        let out = extended(&mut handler, &mut client, "a1", attach, vec![]).await;
        assert_eq!(tags(&out), vec!["ALTER TABLE"], "{:?}", errors(&out));
        simple(&mut handler, &mut client, "COMMIT").await;
        let out = simple(&mut handler, &mut client, "SELECT id FROM t WHERE v = 1016").await;
        assert_eq!(rows(&out), vec![vec!["16"]], "{:?}", errors(&out));

        // A refusal has PostgreSQL's code, here too.
        simple(&mut handler, &mut client, detach).await;
        simple(&mut handler, &mut client, "BEGIN").await;
        simple(&mut handler, &mut client, "INSERT INTO t_b VALUES (99, 0)").await;
        let out = extended(&mut handler, &mut client, "a2", attach, vec![]).await;
        assert_eq!(errors(&out).first().map(|(code, _)| code.as_str()), Some("23514"));
        simple(&mut handler, &mut client, "ROLLBACK").await;
    });
}
