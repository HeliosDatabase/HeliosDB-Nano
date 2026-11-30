#![allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]

use heliosdb_nano::{session::IsolationLevel, EmbeddedDatabase, Value};
use std::io::Write;
use std::process::{Command, Stdio};

fn q(db: &EmbeddedDatabase, sql: &str) -> heliosdb_nano::Result<Vec<heliosdb_nano::Tuple>> {
    db.query_params(sql, &[])
}

fn q_sess(
    db: &EmbeddedDatabase,
    sid: heliosdb_nano::session::SessionId,
    sql: &str,
) -> heliosdb_nano::Result<Vec<heliosdb_nano::Tuple>> {
    db.query_params_for_session(sid, sql, &[])
}

#[test]
fn graph_table_functions_neighbors_traverse_and_path_enforce_grants_and_rls() {
    let db = EmbeddedDatabase::new_in_memory().unwrap();
    db.execute(
        "CREATE TABLE IF NOT EXISTS _hdb_graph_nodes (\
            node_id BIGSERIAL PRIMARY KEY, \
            node_kind TEXT NOT NULL, \
            source_ref TEXT, \
            title TEXT, \
            text TEXT, \
            extra TEXT\
        )",
    )
    .unwrap();
    db.execute(
        "CREATE TABLE IF NOT EXISTS _hdb_graph_edges (\
            edge_id BIGSERIAL PRIMARY KEY, \
            from_node BIGINT NOT NULL, \
            to_node BIGINT NOT NULL, \
            edge_kind TEXT NOT NULL, \
            weight REAL, \
            extra TEXT\
        )",
    )
    .unwrap();

    // Graph: 1 -> 2 (calls, w=1.0) -> 3 (imports, w=2.0) -> 4 (calls, w=1.0), plus 1 -> 5 (secret_node).
    db.execute(
        "INSERT INTO _hdb_graph_nodes (node_id, node_kind, source_ref, title, text) VALUES \
         (1, 'fn', 'alice', 'entry', 'fn entry()'), \
         (2, 'fn', 'alice', 'helper', 'fn helper()'), \
         (3, 'mod', 'alice', 'parser', 'mod parser'), \
         (4, 'fn', 'alice', 'leaf', 'fn leaf()'), \
         (5, 'fn', 'secret', 'hidden', 'fn hidden()')",
    )
    .unwrap();
    db.execute(
        "INSERT INTO _hdb_graph_edges (edge_id, from_node, to_node, edge_kind, weight) VALUES \
         (10, 1, 2, 'calls', 1.0), \
         (11, 2, 3, 'imports', 2.0), \
         (12, 3, 4, 'calls', 1.0), \
         (13, 1, 5, 'calls', 0.5)",
    )
    .unwrap();

    // 1. hdb_graph_neighbors(node_id [, direction [, edge_kinds]])
    let neigh = q(&db, "SELECT neighbor_id, edge_kind, direction FROM hdb_graph_neighbors(1, 'outgoing', 'calls') ORDER BY neighbor_id")
        .unwrap();
    assert_eq!(neigh.len(), 2);
    assert_eq!(neigh[0].values[0], Value::Int8(2));
    assert_eq!(neigh[1].values[0], Value::Int8(5));

    // Parameterized form
    let neigh_in = db
        .query_params(
            "SELECT neighbor_id FROM hdb_graph_neighbors($1, $2, $3)",
            &[
                Value::Int8(3),
                Value::String("incoming".into()),
                Value::String("imports".into()),
            ],
        )
        .unwrap();
    assert_eq!(neigh_in.len(), 1);
    assert_eq!(neigh_in[0].values[0], Value::Int8(2));

    // 2. hdb_graph_traverse(start_id, max_depth [, edge_kinds])
    let trav = q(
        &db,
        "SELECT node_id, depth FROM hdb_graph_traverse(1, 2, 'calls,imports') ORDER BY depth, node_id",
    )
    .unwrap();
    let visited: Vec<(i64, i64)> = trav
        .iter()
        .map(|r| {
            let id = match r.values[0] {
                Value::Int8(v) => v,
                _ => panic!("expected Int8"),
            };
            let d = match r.values[1] {
                Value::Int8(v) => v,
                _ => panic!("expected Int8"),
            };
            (id, d)
        })
        .collect();
    assert!(visited.contains(&(1, 0)));
    assert!(visited.contains(&(2, 1)));
    assert!(visited.contains(&(5, 1)));
    assert!(visited.contains(&(3, 2)));
    assert!(
        !visited.iter().any(|(id, _)| *id == 4),
        "depth=2 must stop before node 4"
    );

    // 3. hdb_graph_path(start_id, target_id)
    let path = q(
        &db,
        "SELECT step, node_id, edge_kind FROM hdb_graph_path(1, 4) ORDER BY step",
    )
    .unwrap();
    let path_nodes: Vec<Value> = path.iter().map(|r| r.values[1].clone()).collect();
    assert_eq!(
        path_nodes,
        vec![Value::Int8(1), Value::Int8(2), Value::Int8(3), Value::Int8(4)]
    );

    // 4. Role grants & RLS enforcement!
    db.execute("CREATE ROLE ungranted LOGIN").unwrap();
    db.execute("CREATE ROLE alice LOGIN").unwrap();
    db.execute("GRANT SELECT ON _hdb_graph_nodes TO alice").unwrap();
    db.execute("GRANT SELECT ON _hdb_graph_edges TO alice").unwrap();
    db.execute("ALTER TABLE _hdb_graph_nodes ENABLE ROW LEVEL SECURITY")
        .unwrap();
    db.execute("CREATE POLICY graph_node_pol ON _hdb_graph_nodes FOR SELECT USING (source_ref = current_user)")
        .unwrap();

    let denied_sid = db.create_session("ungranted", IsolationLevel::ReadCommitted).unwrap();
    let denied = q_sess(&db, denied_sid, "SELECT * FROM hdb_graph_neighbors(1)").unwrap_err();
    assert!(denied.to_string().to_lowercase().contains("permission denied"));

    // Alice cannot see node 5 (`source_ref = 'secret'`).
    let alice_sid = db.create_session("alice", IsolationLevel::ReadCommitted).unwrap();
    let alice_neigh = q_sess(
        &db,
        alice_sid,
        "SELECT neighbor_id FROM hdb_graph_neighbors(1, 'outgoing', 'calls') ORDER BY neighbor_id",
    )
    .unwrap();
    assert_eq!(
        alice_neigh.len(),
        1,
        "RLS must hide secret node 5 from alice: {alice_neigh:?}"
    );
    assert_eq!(alice_neigh[0].values[0], Value::Int8(2));
}

#[test]
#[cfg(feature = "code-graph")]
fn concurrent_two_process_code_graph_ingest_serializes_cleanly() {
    let dir = tempfile::tempdir().unwrap();
    let repo_dir = dir.path().join("repo");
    let data_dir = dir.path().join("helios-data");
    std::fs::create_dir_all(&repo_dir).unwrap();

    for i in 0..12 {
        std::fs::write(
            repo_dir.join(format!("mod_{i}.rs")),
            format!("pub fn func_{i}(x: i32) -> i32 {{ x + {i} }}\n"),
        )
        .unwrap();
    }

    let bin = env!("CARGO_BIN_EXE_heliosdb-nano");
    let list_a: String = (0..6).map(|i| format!("mod_{i}.rs\n")).collect();
    let list_b: String = (6..12).map(|i| format!("mod_{i}.rs\n")).collect();

    let spawn_hook = |stdin_payload: &str| {
        let mut child = Command::new(bin)
            .args([
                "code-graph",
                "hook",
                "--data-dir",
                data_dir.to_str().unwrap(),
                "--repo-root",
                repo_dir.to_str().unwrap(),
                "--source-table",
                "src_files",
            ])
            .stdin(Stdio::piped())
            .stdout(Stdio::piped())
            .stderr(Stdio::piped())
            .spawn()
            .unwrap();
        child.stdin.take().unwrap().write_all(stdin_payload.as_bytes()).unwrap();
        child
    };

    let c1 = spawn_hook(&list_a);
    let c2 = spawn_hook(&list_b);
    let out1 = c1.wait_with_output().unwrap();
    let out2 = c2.wait_with_output().unwrap();

    assert!(
        out1.status.success(),
        "indexer 1 failed: stderr={}",
        String::from_utf8_lossy(&out1.stderr)
    );
    assert!(
        out2.status.success(),
        "indexer 2 failed: stderr={}",
        String::from_utf8_lossy(&out2.stderr)
    );

    let db = EmbeddedDatabase::new(&data_dir).unwrap();
    let rows = q(&db, "SELECT count(*) FROM _hdb_code_files").unwrap();
    assert_eq!(rows[0].values[0], Value::Int8(12));
}
