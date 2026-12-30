#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]

//! SQL adapter integration tests for the graph module.
//!
//! RAG-native (idea 1).

use heliosdb_nano::graph::{
    sql,
    storage::{Direction, Edge, GraphStore},
    traverse::ShortestPathAlgorithm,
};
use heliosdb_nano::Value;
use std::sync::Arc;
use uuid::Uuid;

#[test]
fn parse_helpers_roundtrip() {
    assert_eq!(sql::parse_direction("out").unwrap(), Direction::Outgoing);
    assert_eq!(
        sql::parse_algorithm("dijkstra").unwrap(),
        ShortestPathAlgorithm::Dijkstra
    );
    assert!(sql::parse_direction("nope").is_err());
    assert!(sql::parse_algorithm("astar").is_err());
}

#[test]
fn graph_traverse_via_adapter() {
    let g = Arc::new(GraphStore::new());
    let a = Uuid::new_v4();
    let b = Uuid::new_v4();
    let c = Uuid::new_v4();
    g.add_edge(Edge::new(a, b, "knows"));
    g.add_edge(Edge::new(b, c, "knows"));

    let rows = sql::graph_traverse(&g, a, Some("knows"), Direction::Outgoing, 5);
    assert_eq!(rows.len(), 3);
    assert_eq!(rows[0].depth, 0);
    assert_eq!(rows[2].depth, 2);
}

#[test]
fn graph_shortest_path_via_adapter() {
    let graph = Arc::new(GraphStore::new());
    let node_a = Uuid::new_v4();
    let node_b = Uuid::new_v4();
    let node_c = Uuid::new_v4();
    graph.add_edge(Edge::new(node_a, node_b, "x").with_weight(1.0));
    graph.add_edge(Edge::new(node_b, node_c, "x").with_weight(2.0));

    let path = sql::graph_shortest_path(
        &graph,
        node_a,
        node_c,
        ShortestPathAlgorithm::Dijkstra,
        Direction::Outgoing,
        Some("x"),
    )
    .expect("path");
    assert!((path.total_weight - 3.0).abs() < f64::EPSILON);
    assert_eq!(path.hops(), 2);
}

#[test]
fn node_id_value_extraction_handles_uuid_and_string() {
    let id = Uuid::new_v4();
    assert_eq!(sql::node_id_from_value(&Value::Uuid(id)).unwrap(), id);
    assert_eq!(sql::node_id_from_value(&Value::String(id.to_string())).unwrap(), id);
    assert!(sql::node_id_from_value(&Value::String("not-a-valid-uuid".into())).is_err());
    assert!(sql::node_id_from_value(&Value::Int4(7)).is_err());
}

#[test]
fn graph_traverse_max_depth_zero_and_cycles() {
    let g = Arc::new(GraphStore::new());
    let a = Uuid::new_v4();
    let b = Uuid::new_v4();
    let c = Uuid::new_v4();
    g.add_edge(Edge::new(a, a, "loop"));
    g.add_edge(Edge::new(a, b, "next"));
    g.add_edge(Edge::new(b, c, "next"));
    g.add_edge(Edge::new(c, a, "next"));

    let depth0 = sql::graph_traverse(&g, a, None, Direction::Outgoing, 0);
    assert_eq!(depth0.len(), 1);
    assert_eq!(depth0[0].node, a);
    assert_eq!(depth0[0].depth, 0);

    let full = sql::graph_traverse(&g, a, None, Direction::Outgoing, 10);
    assert_eq!(full.len(), 3, "cycle/self-loop must terminate visiting each node once");
}

#[test]
fn graph_shortest_path_dijkstra_weights_directions_and_edge_cases() {
    let graph = Arc::new(GraphStore::new());
    let node_a = Uuid::new_v4();
    let node_b = Uuid::new_v4();
    let node_c = Uuid::new_v4();
    let node_d = Uuid::new_v4(); // disconnected node

    // Direct heavy edge (a -> c, weight 10) vs cheaper 2-hop path (a -> b -> c, weight 1 + 2 = 3).
    graph.add_edge(Edge::new(node_a, node_c, "road").with_weight(10.0));
    graph.add_edge(Edge::new(node_a, node_b, "road").with_weight(1.0));
    graph.add_edge(Edge::new(node_b, node_c, "road").with_weight(2.0));

    let dijkstra = sql::graph_shortest_path(
        &graph,
        node_a,
        node_c,
        ShortestPathAlgorithm::Dijkstra,
        Direction::Outgoing,
        Some("road"),
    )
    .expect("dijkstra path");
    assert_eq!(dijkstra.hops(), 2);
    assert!((dijkstra.total_weight - 3.0).abs() < f64::EPSILON);

    let bfs = sql::graph_shortest_path(
        &graph,
        node_a,
        node_c,
        ShortestPathAlgorithm::Bfs,
        Direction::Outgoing,
        Some("road"),
    )
    .expect("bfs path");
    assert_eq!(bfs.hops(), 1);

    // Direction::Incoming traverses c <- b <- a.
    let incoming_trav = sql::graph_traverse(&graph, node_c, Some("road"), Direction::Incoming, 5);
    assert_eq!(incoming_trav.len(), 3);
    let incoming_path = sql::graph_shortest_path(
        &graph,
        node_c,
        node_a,
        ShortestPathAlgorithm::Bfs,
        Direction::Incoming,
        Some("road"),
    )
    .expect("incoming path c -> a");
    assert_eq!(incoming_path.hops(), 1);

    // Direction::Both via BidirectionalBfs.
    let bidi = sql::graph_shortest_path(
        &graph,
        node_c,
        node_a,
        ShortestPathAlgorithm::BidirectionalBfs,
        Direction::Both,
        Some("road"),
    )
    .expect("bidirectional path");
    assert_eq!(bidi.hops(), 1);

    // Disconnected node returns None; from == to returns 0-hop path.
    assert!(sql::graph_shortest_path(
        &graph,
        node_a,
        node_d,
        ShortestPathAlgorithm::Dijkstra,
        Direction::Outgoing,
        None,
    )
    .is_none());

    let self_path = sql::graph_shortest_path(
        &graph,
        node_a,
        node_a,
        ShortestPathAlgorithm::Dijkstra,
        Direction::Outgoing,
        None,
    )
    .expect("from == to path");
    assert_eq!(self_path.hops(), 0);
    assert!((self_path.total_weight - 0.0).abs() < f64::EPSILON);
}
