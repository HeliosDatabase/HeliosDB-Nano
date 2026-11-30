//! SQL table functions over `_hdb_graph_nodes` and `_hdb_graph_edges`:
//! - `hdb_graph_neighbors(node_id [, direction [, edge_kinds]])`
//! - `hdb_graph_traverse(start_id [, max_depth [, edge_kinds [, direction]]])`
//! - `hdb_graph_path(start_id, target_id [, edge_kinds [, direction]])`
//!
//! Enforces caller `SELECT` table privileges and row-level security policies on
//! both `_hdb_graph_nodes` and `_hdb_graph_edges` before traversal.

use crate::graph::sql::parse_direction;
use crate::graph::storage::Direction;
use crate::privileges::gate::{Gate, RequiredColumns};
use crate::sql::{Evaluator, LogicalExpr};
use crate::storage::StorageEngine;
use crate::{Column, DataType, EmbeddedDatabase, Error, Result, Schema, Tuple, Value};
use std::cmp::Ordering;
use std::collections::{BinaryHeap, HashMap, HashSet, VecDeque};
use std::sync::Arc;

pub const NEIGHBORS_FN: &str = "hdb_graph_neighbors";
pub const TRAVERSE_FN: &str = "hdb_graph_traverse";
pub const PATH_FN: &str = "hdb_graph_path";

const NODES_TABLE: &str = "_hdb_graph_nodes";
const EDGES_TABLE: &str = "_hdb_graph_edges";

/// True if `name` (lowercase) is one of the SQL graph table functions.
pub fn is_graph_table_function(name: &str) -> bool {
    matches!(name, NEIGHBORS_FN | TRAVERSE_FN | PATH_FN)
}

fn build_cols(cols: &[(&str, DataType)], alias: Option<&str>) -> Schema {
    Schema::new(
        cols.iter()
            .map(|(n, dt)| {
                let c = Column::new(*n, dt.clone());
                match alias {
                    Some(a) => c.with_source_table(a),
                    None => c,
                }
            })
            .collect(),
    )
}

/// Output schema for `hdb_graph_neighbors`, `hdb_graph_traverse`, and `hdb_graph_path`.
pub fn schema(name: &str, alias: Option<&str>) -> Option<Schema> {
    match name {
        NEIGHBORS_FN => Some(build_cols(
            &[
                ("neighbor_id", DataType::Int8),
                ("edge_id", DataType::Int8),
                ("edge_kind", DataType::Text),
                ("weight", DataType::Float8),
                ("direction", DataType::Text),
                ("node_kind", DataType::Text),
                ("title", DataType::Text),
            ],
            alias,
        )),
        TRAVERSE_FN => Some(build_cols(
            &[
                ("node_id", DataType::Int8),
                ("depth", DataType::Int8),
                ("node_kind", DataType::Text),
                ("title", DataType::Text),
            ],
            alias,
        )),
        PATH_FN => Some(build_cols(
            &[
                ("step", DataType::Int8),
                ("node_id", DataType::Int8),
                ("edge_id", DataType::Int8),
                ("edge_kind", DataType::Text),
                ("total_weight", DataType::Float8),
            ],
            alias,
        )),
        _ => None,
    }
}

fn eval_arg(expr: &LogicalExpr, params: &[Value]) -> Result<Value> {
    let empty_schema = Arc::new(Schema::new(Vec::new()));
    let eval = Evaluator::with_parameters(empty_schema, params.to_vec());
    eval.evaluate(expr, &Tuple::new(Vec::new()))
}

fn i64_arg(fn_name: &str, pos: usize, args: &[LogicalExpr], params: &[Value], label: &str) -> Result<i64> {
    let expr = args
        .get(pos)
        .ok_or_else(|| Error::query_execution(format!("{fn_name}: missing required argument '{label}'")))?;
    match eval_arg(expr, params)? {
        Value::Int2(v) => Ok(i64::from(v)),
        Value::Int4(v) => Ok(i64::from(v)),
        Value::Int8(v) => Ok(v),
        other => Err(Error::query_execution(format!(
            "{fn_name}: argument '{label}' must be integer, got {other:?}"
        ))),
    }
}

fn opt_edge_kinds(expr_opt: Option<&LogicalExpr>, params: &[Value]) -> Result<Option<HashSet<String>>> {
    let Some(expr) = expr_opt else {
        return Ok(None);
    };
    match eval_arg(expr, params)? {
        Value::Null => Ok(None),
        Value::String(s) => {
            let set: HashSet<String> = s
                .split([',', '|'])
                .map(|p| p.trim().to_string())
                .filter(|p| !p.is_empty())
                .collect();
            if set.is_empty() {
                Ok(None)
            } else {
                Ok(Some(set))
            }
        }
        Value::Array(items) => {
            let mut set = HashSet::new();
            for item in items {
                if let Value::String(s) = item {
                    let trimmed = s.trim();
                    if !trimmed.is_empty() {
                        set.insert(trimmed.to_string());
                    }
                }
            }
            if set.is_empty() {
                Ok(None)
            } else {
                Ok(Some(set))
            }
        }
        other => Err(Error::query_execution(format!(
            "edge_kinds must be text or text[], got {other:?}"
        ))),
    }
}

fn opt_direction(expr_opt: Option<&LogicalExpr>, params: &[Value]) -> Result<Direction> {
    let Some(expr) = expr_opt else {
        return Ok(Direction::Both);
    };
    match eval_arg(expr, params)? {
        Value::Null => Ok(Direction::Both),
        Value::String(s) => parse_direction(&s),
        other => Err(Error::query_execution(format!(
            "direction must be text ('outgoing', 'incoming', 'both'), got {other:?}"
        ))),
    }
}

#[derive(Clone)]
struct VisibleNode {
    node_id: i64,
    node_kind: String,
    title: Option<String>,
}

#[derive(Clone)]
struct VisibleEdge {
    edge_id: i64,
    from_node: i64,
    to_node: i64,
    edge_kind: String,
    weight: f64,
}

fn val_as_i64(v: Option<&Value>) -> Option<i64> {
    match v {
        Some(Value::Int2(n)) => Some(i64::from(*n)),
        Some(Value::Int4(n)) => Some(i64::from(*n)),
        Some(Value::Int8(n)) => Some(*n),
        _ => None,
    }
}

fn val_as_f64(v: Option<&Value>) -> f64 {
    match v {
        Some(Value::Float4(f)) => f64::from(*f),
        Some(Value::Float8(f)) => *f,
        Some(Value::Int2(n)) => f64::from(*n),
        Some(Value::Int4(n)) => f64::from(*n),
        Some(Value::Int8(n)) => *n as f64,
        _ => 1.0,
    }
}

fn load_visible_graph(
    storage: &StorageEngine,
    params: &[Value],
) -> Result<(HashMap<i64, VisibleNode>, Vec<VisibleEdge>)> {
    if let Some(gate) = Gate::current(storage)? {
        gate.require_relation(NODES_TABLE, "SELECT", &RequiredColumns::AllColumns)?;
        gate.require_relation(EDGES_TABLE, "SELECT", &RequiredColumns::AllColumns)?;
    }

    if !storage.catalog().table_exists(NODES_TABLE)? || !storage.catalog().table_exists(EDGES_TABLE)? {
        return Ok((HashMap::new(), Vec::new()));
    }

    let nodes_schema = storage.catalog().get_table_schema(NODES_TABLE)?;
    let edges_schema = storage.catalog().get_table_schema(EDGES_TABLE)?;

    let nodes_rls = EmbeddedDatabase::storage_rls_select_predicate(storage, NODES_TABLE, None)?;
    let edges_rls = EmbeddedDatabase::storage_rls_select_predicate(storage, EDGES_TABLE, None)?;
    let nodes_eval = Evaluator::with_parameters(Arc::new(nodes_schema.clone()), params.to_vec());
    let edges_eval = Evaluator::with_parameters(Arc::new(edges_schema.clone()), params.to_vec());

    let col_idx = |schema: &Schema, name: &str| schema.columns.iter().position(|c| c.name.eq_ignore_ascii_case(name));

    let n_id_i = col_idx(&nodes_schema, "node_id").unwrap_or(0);
    let n_kind_i = col_idx(&nodes_schema, "node_kind").unwrap_or(1);
    let n_title_i = col_idx(&nodes_schema, "title");

    let mut nodes_map = HashMap::new();
    for tuple in storage.scan_table_with_schema(NODES_TABLE, &nodes_schema)? {
        if let Some(pred) = &nodes_rls {
            match nodes_eval.evaluate(pred, &tuple)? {
                Value::Boolean(true) => {}
                Value::Boolean(false) | Value::Null => continue,
                other => {
                    return Err(Error::query_execution(format!(
                        "RLS predicate on {NODES_TABLE} must evaluate to boolean, got {other:?}"
                    )));
                }
            }
        }
        let Some(node_id) = val_as_i64(tuple.values.get(n_id_i)) else {
            continue;
        };
        let node_kind = match tuple.values.get(n_kind_i) {
            Some(Value::String(s)) => s.clone(),
            _ => String::new(),
        };
        let title = match n_title_i.and_then(|i| tuple.values.get(i)) {
            Some(Value::String(s)) => Some(s.clone()),
            _ => None,
        };
        nodes_map.insert(
            node_id,
            VisibleNode {
                node_id,
                node_kind,
                title,
            },
        );
    }

    let e_id_i = col_idx(&edges_schema, "edge_id").unwrap_or(0);
    let e_from_i = col_idx(&edges_schema, "from_node").unwrap_or(1);
    let e_to_i = col_idx(&edges_schema, "to_node").unwrap_or(2);
    let e_kind_i = col_idx(&edges_schema, "edge_kind").unwrap_or(3);
    let e_weight_i = col_idx(&edges_schema, "weight");

    let mut edges_vec = Vec::new();
    for tuple in storage.scan_table_with_schema(EDGES_TABLE, &edges_schema)? {
        if let Some(pred) = &edges_rls {
            match edges_eval.evaluate(pred, &tuple)? {
                Value::Boolean(true) => {}
                Value::Boolean(false) | Value::Null => continue,
                other => {
                    return Err(Error::query_execution(format!(
                        "RLS predicate on {EDGES_TABLE} must evaluate to boolean, got {other:?}"
                    )));
                }
            }
        }
        let (Some(edge_id), Some(from_node), Some(to_node)) = (
            val_as_i64(tuple.values.get(e_id_i)),
            val_as_i64(tuple.values.get(e_from_i)),
            val_as_i64(tuple.values.get(e_to_i)),
        ) else {
            continue;
        };
        // Only retain edges where BOTH endpoint nodes are visible to the caller's role!
        if !nodes_map.contains_key(&from_node) || !nodes_map.contains_key(&to_node) {
            continue;
        }
        let edge_kind = match tuple.values.get(e_kind_i) {
            Some(Value::String(s)) => s.clone(),
            _ => String::new(),
        };
        let weight = val_as_f64(e_weight_i.and_then(|i| tuple.values.get(i))).max(0.0);
        edges_vec.push(VisibleEdge {
            edge_id,
            from_node,
            to_node,
            edge_kind,
            weight,
        });
    }
    edges_vec.sort_by_key(|e| e.edge_id);

    Ok((nodes_map, edges_vec))
}

fn incident_neighbors(
    current: i64,
    edges: &[VisibleEdge],
    direction: Direction,
    kinds: Option<&HashSet<String>>,
) -> Vec<(i64, VisibleEdge, &'static str)> {
    let mut out = Vec::new();
    for e in edges {
        if let Some(filter) = kinds {
            if !filter.contains(&e.edge_kind) {
                continue;
            }
        }
        match direction {
            Direction::Outgoing => {
                if e.from_node == current {
                    out.push((e.to_node, e.clone(), "outgoing"));
                }
            }
            Direction::Incoming => {
                if e.to_node == current {
                    out.push((e.from_node, e.clone(), "incoming"));
                }
            }
            Direction::Both => {
                if e.from_node == current {
                    out.push((e.to_node, e.clone(), "outgoing"));
                } else if e.to_node == current {
                    out.push((e.from_node, e.clone(), "incoming"));
                }
            }
        }
    }
    out
}

/// Execute one of the `hdb_graph_*` SQL table functions.
pub fn execute(
    storage: Option<&StorageEngine>,
    name: &str,
    args: &[LogicalExpr],
    params: &[Value],
) -> Result<Vec<Tuple>> {
    let storage = storage.ok_or_else(|| Error::query_execution(format!("{name} requires an open database")))?;
    let (nodes, edges) = load_visible_graph(storage, params)?;

    match name {
        NEIGHBORS_FN => {
            if args.is_empty() || args.len() > 3 {
                return Err(Error::query_execution(
                    "hdb_graph_neighbors requires 1 to 3 arguments: hdb_graph_neighbors(node_id [, direction [, edge_kinds]])",
                ));
            }
            let node_id = i64_arg(NEIGHBORS_FN, 0, args, params, "node_id")?;
            let direction = opt_direction(args.get(1), params)?;
            let kinds = opt_edge_kinds(args.get(2), params)?;
            if !nodes.contains_key(&node_id) {
                return Ok(Vec::new());
            }

            let mut rows = Vec::new();
            for (nbr_id, edge, dir_label) in incident_neighbors(node_id, &edges, direction, kinds.as_ref()) {
                if let Some(n) = nodes.get(&nbr_id) {
                    rows.push(Tuple::new(vec![
                        Value::Int8(n.node_id),
                        Value::Int8(edge.edge_id),
                        Value::String(edge.edge_kind),
                        Value::Float8(edge.weight),
                        Value::String(dir_label.to_string()),
                        Value::String(n.node_kind.clone()),
                        n.title.clone().map_or(Value::Null, Value::String),
                    ]));
                }
            }
            Ok(rows)
        }
        TRAVERSE_FN => {
            if args.is_empty() || args.len() > 4 {
                return Err(Error::query_execution(
                    "hdb_graph_traverse requires 1 to 4 arguments: hdb_graph_traverse(start_id [, max_depth [, edge_kinds [, direction]]])",
                ));
            }
            let start_id = i64_arg(TRAVERSE_FN, 0, args, params, "start_id")?;
            let max_depth = match args.get(1) {
                Some(_) => i64_arg(TRAVERSE_FN, 1, args, params, "max_depth")?.max(0) as usize,
                None => 3,
            };
            let kinds = opt_edge_kinds(args.get(2), params)?;
            let direction = match args.get(3) {
                Some(expr) => opt_direction(Some(expr), params)?,
                None => Direction::Outgoing,
            };

            if !nodes.contains_key(&start_id) {
                return Ok(Vec::new());
            }

            let mut visited: HashMap<i64, usize> = HashMap::new();
            let mut queue: VecDeque<(i64, usize)> = VecDeque::new();
            visited.insert(start_id, 0);
            queue.push_back((start_id, 0));

            while let Some((curr, depth)) = queue.pop_front() {
                if depth >= max_depth {
                    continue;
                }
                for (nbr_id, _, _) in incident_neighbors(curr, &edges, direction, kinds.as_ref()) {
                    if !visited.contains_key(&nbr_id) {
                        visited.insert(nbr_id, depth + 1);
                        queue.push_back((nbr_id, depth + 1));
                    }
                }
            }

            let mut ordered: Vec<(i64, usize)> = visited.into_iter().collect();
            ordered.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.0.cmp(&b.0)));

            let mut rows = Vec::with_capacity(ordered.len());
            for (nid, d) in ordered {
                if let Some(n) = nodes.get(&nid) {
                    rows.push(Tuple::new(vec![
                        Value::Int8(nid),
                        Value::Int8(d as i64),
                        Value::String(n.node_kind.clone()),
                        n.title.clone().map_or(Value::Null, Value::String),
                    ]));
                }
            }
            Ok(rows)
        }
        PATH_FN => {
            if args.len() < 2 || args.len() > 4 {
                return Err(Error::query_execution(
                    "hdb_graph_path requires 2 to 4 arguments: hdb_graph_path(start_id, target_id [, edge_kinds [, direction]])",
                ));
            }
            let start_id = i64_arg(PATH_FN, 0, args, params, "start_id")?;
            let target_id = i64_arg(PATH_FN, 1, args, params, "target_id")?;
            let kinds = opt_edge_kinds(args.get(2), params)?;
            let direction = match args.get(3) {
                Some(expr) => opt_direction(Some(expr), params)?,
                None => Direction::Outgoing,
            };

            if !nodes.contains_key(&start_id) || !nodes.contains_key(&target_id) {
                return Ok(Vec::new());
            }
            if start_id == target_id {
                return Ok(vec![Tuple::new(vec![
                    Value::Int8(0),
                    Value::Int8(start_id),
                    Value::Null,
                    Value::Null,
                    Value::Float8(0.0),
                ])]);
            }

            #[derive(Clone, Copy)]
            struct State {
                cost: f64,
                node: i64,
            }
            impl PartialEq for State {
                fn eq(&self, other: &Self) -> bool {
                    self.cost.to_bits() == other.cost.to_bits() && self.node == other.node
                }
            }
            impl Eq for State {}
            impl Ord for State {
                fn cmp(&self, other: &Self) -> Ordering {
                    other
                        .cost
                        .partial_cmp(&self.cost)
                        .unwrap_or(Ordering::Equal)
                        .then_with(|| other.node.cmp(&self.node))
                }
            }
            impl PartialOrd for State {
                fn partial_cmp(&self, other: &Self) -> Option<Ordering> {
                    Some(self.cmp(other))
                }
            }

            let mut dist: HashMap<i64, f64> = HashMap::new();
            let mut prev: HashMap<i64, (i64, VisibleEdge)> = HashMap::new();
            let mut heap = BinaryHeap::new();

            dist.insert(start_id, 0.0);
            heap.push(State {
                cost: 0.0,
                node: start_id,
            });

            while let Some(State { cost, node }) = heap.pop() {
                if node == target_id {
                    break;
                }
                if dist.get(&node).is_some_and(|&best| cost > best) {
                    continue;
                }
                for (nbr_id, edge, _) in incident_neighbors(node, &edges, direction, kinds.as_ref()) {
                    let step_cost = if edge.weight > 0.0 { edge.weight } else { 1.0 };
                    let next_cost = cost + step_cost;
                    let improve = dist.get(&nbr_id).is_none_or(|&best| next_cost < best);
                    if improve {
                        dist.insert(nbr_id, next_cost);
                        prev.insert(nbr_id, (node, edge));
                        heap.push(State {
                            cost: next_cost,
                            node: nbr_id,
                        });
                    }
                }
            }

            if !prev.contains_key(&target_id) {
                return Ok(Vec::new());
            }

            let mut chain: Vec<(i64, Option<VisibleEdge>, f64)> = Vec::new();
            let mut cur = target_id;
            while cur != start_id {
                let Some((parent, edge)) = prev.get(&cur).cloned() else {
                    return Ok(Vec::new());
                };
                let c = dist.get(&cur).copied().unwrap_or(0.0);
                chain.push((cur, Some(edge), c));
                cur = parent;
            }
            chain.push((start_id, None, 0.0));
            chain.reverse();

            let mut rows = Vec::with_capacity(chain.len());
            for (step, (nid, edge_opt, cum_w)) in chain.into_iter().enumerate() {
                rows.push(Tuple::new(vec![
                    Value::Int8(step as i64),
                    Value::Int8(nid),
                    edge_opt.as_ref().map_or(Value::Null, |e| Value::Int8(e.edge_id)),
                    edge_opt
                        .as_ref()
                        .map_or(Value::Null, |e| Value::String(e.edge_kind.clone())),
                    Value::Float8(cum_w),
                ]));
            }
            Ok(rows)
        }
        _ => Err(Error::query_execution(format!("Unknown graph table function: {name}"))),
    }
}
