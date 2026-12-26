//! Clean-room deterministic graph community detection and partition packing
//! for `PARTITION BY COMMUNITY` and `ALTER TABLE ... REBALANCE PARTITIONS`.
//!
//! Pure Rust using only `std` and `crate::{Error, Result}` — no `graph-rag`
//! feature requirement and no dependency on `StorageEngine` or session TLS.

use std::cmp::Reverse;
use std::collections::{BinaryHeap, VecDeque};

use crate::{Error, Result};

/// Default memory budget (MiB) for edge-graph clustering (`helios.rebalance_memory_mb`).
pub const DEFAULT_REBALANCE_MEMORY_MB: usize = 1024;
/// Minimum allowed memory budget (MiB) for `helios.rebalance_memory_mb`.
pub const MIN_REBALANCE_MEMORY_MB: usize = 16;
/// Maximum number of distinct graph nodes (`2^32 - 2`; `u32::MAX` is sentinel).
pub const MAX_GRAPH_NODES: usize = (u32::MAX as usize) - 1;
/// Maximum aggregation levels in Leiden.
pub const MAX_CLUSTERING_LEVELS: usize = 20;
/// Maximum rounds in Label Propagation.
pub const MAX_LABEL_PROPAGATION_ROUNDS: usize = 20;
/// Minimum gain margin to leave the current community in Leiden Step 1.
pub const LEIDEN_GAIN_EPS: f64 = 1e-12;
/// Relative gain threshold required to leave the current home partition (`S-12`).
pub const PACK_STABILITY_REL_MARGIN: f64 = 0.05;
/// Absolute tie-break margin for packing stability (`S-12`).
pub const PACK_STABILITY_ABS_EPS: f64 = 1e-9;
/// Minimum absolute cut-share improvement required to publish a new map (`S-12`).
pub const MIN_PUBLISH_CUT_IMPROVEMENT: f64 = 0.005;
/// Minimum relative cut-share improvement required to publish a new map (`S-12`).
pub const MIN_PUBLISH_REL_CUT_IMPROVEMENT: f64 = 0.01;
/// Cancel/timeout check mask: invoke `tick` every 1,024 steps.
const TICK_MASK: u64 = 1023;
/// Marker substring included in `54000` memory limit error messages.
pub const REBALANCE_MEMORY_LIMIT_MARKER: &str = "helios.rebalance_memory_mb";

/// Community detection algorithm selected by `REBALANCE PARTITIONS USING ...`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CommunityAlgorithm {
    /// Multi-level Leiden modularity optimization (Traag, Waltman, van Eck 2019).
    Leiden,
    /// Synchronous-order Label Propagation with capacity constraint.
    LabelPropagation,
}

impl CommunityAlgorithm {
    /// Parse a SQL `USING <algo>` algorithm name case-insensitively (`42601` if unknown).
    pub fn parse(raw: &str) -> Result<Self> {
        let trimmed = raw.trim();
        if trimmed.eq_ignore_ascii_case("LEIDEN") {
            Ok(Self::Leiden)
        } else if trimmed.eq_ignore_ascii_case("LABEL_PROPAGATION") {
            Ok(Self::LabelPropagation)
        } else {
            Err(Error::sql_state(
                "42601",
                format!(
                    "unknown REBALANCE PARTITIONS algorithm \"{trimmed}\": \
                     expected LEIDEN or LABEL_PROPAGATION"
                ),
            ))
        }
    }

    /// Canonical SQL name stored in `CommunityRun::algorithm` and views.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Leiden => "LEIDEN",
            Self::LabelPropagation => "LABEL_PROPAGATION",
        }
    }
}

/// Raw undirected edge sample fed into [`GraphBuilder`].
#[derive(Debug, Clone, Copy, PartialEq)]
pub struct RawEdge {
    /// Partition hash of `from` endpoint (caller filters `NULL` endpoints first).
    pub from_hash: u64,
    /// Partition hash of `to` endpoint (caller filters `NULL` endpoints first).
    pub to_hash: u64,
    /// Edge weight (`None` defaults to `1.0`).
    pub weight: Option<f64>,
}

/// Entity sizing and prior partition placement metadata passed to [`cluster_graph`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct EntityMetadata {
    /// Entity partition hash (`partition_hash(&[datum])`).
    pub hash: u64,
    /// Entity weight (`1 + row_count`).
    pub size: u64,
    /// Current home partition under the active layout (`None` if hash-placed).
    pub old_home: Option<u32>,
}

/// Deterministic clustering and partition packing result.
#[derive(Debug, Clone, PartialEq)]
pub struct CommunityResult {
    /// Sorted by `entity_hash` ascending: `(entity_hash, partition_id)`.
    pub assignments: Vec<(u64, u32)>,
    /// Number of unique graph vertices.
    pub nodes: u64,
    /// Number of deduplicated undirected edges.
    pub edges: u64,
    /// Number of final connected communities.
    pub communities: u32,
    /// Final modularity on the level-0 graph.
    pub modularity: f64,
    /// Fraction of edge weight crossing prior partition boundaries.
    pub cut_before: f64,
    /// Fraction of edge weight crossing new partition boundaries.
    pub cut_after: f64,
    /// Whether the layout improved enough (or partition count changed) to publish.
    pub should_publish: bool,
}

#[derive(Debug, Clone, Copy)]
struct NormalizedEdge {
    u: u64,
    v: u64,
    w: f64,
}

#[derive(Debug, Clone, Copy)]
struct CoalescedEdge {
    u: u64,
    v: u64,
    w: f32,
}

/// Construct SQLSTATE `54000` when graph clustering memory exceeds `helios.rebalance_memory_mb`.
pub fn memory_limit_error(estimated_bytes: u64, edges_read: u64, limit_mb: usize) -> Error {
    Error::sql_state(
        "54000",
        format!(
            "graph clustering memory estimate ({estimated_bytes} bytes for {edges_read} edges read) \
             exceeds {REBALANCE_MEMORY_LIMIT_MARKER} ({limit_mb} MB)"
        ),
    )
}

/// Validate that the distinct vertex count fits in `u32` node IDs (`<= 2^32 - 2`).
pub fn validate_node_count(nodes: usize, edges_read: u64, limit_mb: usize) -> Result<()> {
    if nodes > MAX_GRAPH_NODES {
        let est = 64_u64.saturating_mul(nodes as u64);
        return Err(Error::sql_state(
            "54000",
            format!(
                "graph node count ({nodes}) exceeds maximum supported nodes ({MAX_GRAPH_NODES}; \
                 estimate {est} bytes for {edges_read} edges read, {REBALANCE_MEMORY_LIMIT_MARKER} = {limit_mb} MB)"
            ),
        ));
    }
    Ok(())
}

/// Streaming undirected edge builder enforcing `helios.rebalance_memory_mb` before growth.
pub struct GraphBuilder {
    edges: Vec<NormalizedEdge>,
    edges_read: u64,
    limit_bytes: u64,
    limit_mb: usize,
}

impl GraphBuilder {
    /// Create a builder capped at `memory_limit_mb.max(16)` MiB.
    pub fn new(memory_limit_mb: usize) -> Self {
        let limit_mb = memory_limit_mb.max(MIN_REBALANCE_MEMORY_MB);
        let limit_bytes = (limit_mb as u64).saturating_mul(1024 * 1024);
        Self {
            edges: Vec::new(),
            edges_read: 0,
            limit_bytes,
            limit_mb,
        }
    }

    /// Total raw edge rows inspected so far (including filtered rows).
    pub fn edges_read(&self) -> u64 {
        self.edges_read
    }

    /// Normalize and append an edge, checking the memory budget before reallocation.
    pub fn push_edge(&mut self, edge: RawEdge) -> Result<()> {
        self.edges_read = self.edges_read.saturating_add(1);
        let w = edge.weight.unwrap_or(1.0_f64);
        if edge.from_hash == edge.to_hash || !w.is_finite() || w <= 0.0 {
            return Ok(());
        }
        let (u, v) = if edge.from_hash <= edge.to_hash {
            (edge.from_hash, edge.to_hash)
        } else {
            (edge.to_hash, edge.from_hash)
        };
        let next_est = 40_u64.saturating_mul((self.edges.len() as u64).saturating_add(1));
        if next_est > self.limit_bytes {
            return Err(memory_limit_error(next_est, self.edges_read, self.limit_mb));
        }
        self.edges.push(NormalizedEdge { u, v, w });
        Ok(())
    }

    /// Sort, coalesce parallel edges in `f64`, validate memory (`40*E + 64*N`), and build CSR.
    pub fn build_csr(mut self, tick: &mut dyn FnMut() -> Result<()>) -> Result<CsrGraph> {
        if self.edges.is_empty() {
            return Ok(CsrGraph::empty());
        }
        // Total deterministic order independent of input row order.
        self.edges
            .sort_unstable_by_key(|e| (e.u, e.v, e.w.to_bits()));

        let mut dedup: Vec<CoalescedEdge> = Vec::with_capacity(self.edges.len());
        let mut step = 0_u64;
        let mut iter = self.edges.iter().copied();
        if let Some(first) = iter.next() {
            let mut cur_u = first.u;
            let mut cur_v = first.v;
            let mut cur_sum = first.w;
            for e in iter {
                step = step.wrapping_add(1);
                if (step & TICK_MASK) == 0 {
                    tick()?;
                }
                if e.u == cur_u && e.v == cur_v {
                    cur_sum += e.w;
                } else {
                    if let Some(w_f32) = clamp_positive_f32(cur_sum) {
                        dedup.push(CoalescedEdge {
                            u: cur_u,
                            v: cur_v,
                            w: w_f32,
                        });
                    }
                    cur_u = e.u;
                    cur_v = e.v;
                    cur_sum = e.w;
                }
            }
            if let Some(w_f32) = clamp_positive_f32(cur_sum) {
                dedup.push(CoalescedEdge {
                    u: cur_u,
                    v: cur_v,
                    w: w_f32,
                });
            }
        }
        drop(self.edges);

        if dedup.is_empty() {
            return Ok(CsrGraph::empty());
        }

        let mut node_hashes: Vec<u64> = Vec::with_capacity(dedup.len().saturating_mul(2).min(1_048_576));
        for (idx, e) in dedup.iter().enumerate() {
            if ((idx as u64) & TICK_MASK) == 0 {
                tick()?;
            }
            node_hashes.push(e.u);
            node_hashes.push(e.v);
        }
        node_hashes.sort_unstable();
        node_hashes.dedup();

        let num_nodes = node_hashes.len();
        validate_node_count(num_nodes, self.edges_read, self.limit_mb)?;

        let peak_est = 40_u64
            .saturating_mul(dedup.len() as u64)
            .saturating_add(64_u64.saturating_mul(num_nodes as u64));
        if peak_est > self.limit_bytes {
            return Err(memory_limit_error(peak_est, self.edges_read, self.limit_mb));
        }

        let mut deg_counts = vec![0_usize; num_nodes];
        let mut pairs: Vec<(u32, u32, f32)> = Vec::with_capacity(dedup.len());
        for (idx, e) in dedup.iter().enumerate() {
            if ((idx as u64) & TICK_MASK) == 0 {
                tick()?;
            }
            let Ok(u_idx) = node_hashes.binary_search(&e.u) else {
                continue;
            };
            let Ok(v_idx) = node_hashes.binary_search(&e.v) else {
                continue;
            };
            if let Some(d) = deg_counts.get_mut(u_idx) {
                *d = d.saturating_add(1);
            }
            if let Some(d) = deg_counts.get_mut(v_idx) {
                *d = d.saturating_add(1);
            }
            pairs.push((u_idx as u32, v_idx as u32, e.w));
        }
        let edge_count = pairs.len() as u64;
        drop(dedup);

        let csr = build_csr_from_pairs(num_nodes, &deg_counts, &pairs, tick)?;
        Ok(CsrGraph {
            node_hashes,
            offsets: csr.offsets,
            neighbors: csr.neighbors,
            weights: csr.weights,
            degrees: csr.degrees,
            total_weight_2m: csr.total_weight_2m,
            edge_count,
        })
    }
}

fn clamp_positive_f32(w: f64) -> Option<f32> {
    if !w.is_finite() || w <= 0.0 {
        return None;
    }
    let f = (w as f32).min(f32::MAX);
    if f <= 0.0 {
        Some(f32::MIN_POSITIVE)
    } else {
        Some(f)
    }
}

struct RawCsr {
    offsets: Vec<usize>,
    neighbors: Vec<u32>,
    weights: Vec<f32>,
    degrees: Vec<f64>,
    total_weight_2m: f64,
}

fn build_csr_from_pairs(
    num_nodes: usize,
    deg_counts: &[usize],
    pairs: &[(u32, u32, f32)],
    tick: &mut dyn FnMut() -> Result<()>,
) -> Result<RawCsr> {
    let mut offsets = Vec::with_capacity(num_nodes.saturating_add(1));
    offsets.push(0_usize);
    let mut total_half_edges = 0_usize;
    for &cnt in deg_counts {
        total_half_edges = total_half_edges.saturating_add(cnt);
        offsets.push(total_half_edges);
    }

    let mut cursor = offsets.clone();
    let mut neighbors = vec![0_u32; total_half_edges];
    let mut weights = vec![0.0_f32; total_half_edges];

    for (idx, &(u, v, w)) in pairs.iter().enumerate() {
        if ((idx as u64) & TICK_MASK) == 0 {
            tick()?;
        }
        if let Some(pos_u) = cursor.get_mut(u as usize) {
            let slot = *pos_u;
            *pos_u = slot.saturating_add(1);
            if let Some(n_slot) = neighbors.get_mut(slot) {
                *n_slot = v;
            }
            if let Some(w_slot) = weights.get_mut(slot) {
                *w_slot = w;
            }
        }
        if let Some(pos_v) = cursor.get_mut(v as usize) {
            let slot = *pos_v;
            *pos_v = slot.saturating_add(1);
            if let Some(n_slot) = neighbors.get_mut(slot) {
                *n_slot = u;
            }
            if let Some(w_slot) = weights.get_mut(slot) {
                *w_slot = w;
            }
        }
    }

    // Sort each vertex's adjacency slice by neighbor ID and compute f64 degrees deterministically.
    let mut degrees = vec![0.0_f64; num_nodes];
    let mut scratch: Vec<(u32, f32)> = Vec::new();
    let mut total_weight_2m = 0.0_f64;
    for v in 0..num_nodes {
        if ((v as u64) & TICK_MASK) == 0 {
            tick()?;
        }
        let start = offsets.get(v).copied().unwrap_or(0);
        let end = offsets.get(v.saturating_add(1)).copied().unwrap_or(start);
        if start >= end {
            continue;
        }
        scratch.clear();
        for pos in start..end {
            let nb = neighbors.get(pos).copied().unwrap_or(0);
            let wt = weights.get(pos).copied().unwrap_or(0.0);
            scratch.push((nb, wt));
        }
        scratch.sort_unstable_by_key(|&(nb, _)| nb);
        let mut deg = 0.0_f64;
        for (offset, &(nb, wt)) in scratch.iter().enumerate() {
            let pos = start + offset;
            if let Some(n_slot) = neighbors.get_mut(pos) {
                *n_slot = nb;
            }
            if let Some(w_slot) = weights.get_mut(pos) {
                *w_slot = wt;
            }
            deg += f64::from(wt);
        }
        if let Some(d_slot) = degrees.get_mut(v) {
            *d_slot = deg;
        }
        total_weight_2m += deg;
    }

    Ok(RawCsr {
        offsets,
        neighbors,
        weights,
        degrees,
        total_weight_2m,
    })
}

/// Compressed Sparse Row representation of a coalesced weighted undirected graph.
#[derive(Debug, Clone)]
pub struct CsrGraph {
    node_hashes: Vec<u64>,
    offsets: Vec<usize>,
    neighbors: Vec<u32>,
    weights: Vec<f32>,
    degrees: Vec<f64>,
    total_weight_2m: f64,
    edge_count: u64,
}

impl CsrGraph {
    /// Empty CSR graph.
    pub fn empty() -> Self {
        Self {
            node_hashes: Vec::new(),
            offsets: vec![0],
            neighbors: Vec::new(),
            weights: Vec::new(),
            degrees: Vec::new(),
            total_weight_2m: 0.0,
            edge_count: 0,
        }
    }

    /// Number of unique vertices.
    pub fn node_count(&self) -> usize {
        self.node_hashes.len()
    }

    /// Number of deduplicated undirected edges.
    pub fn edge_count(&self) -> u64 {
        self.edge_count
    }

    /// True if there are no vertices or no edges.
    pub fn is_empty(&self) -> bool {
        self.node_hashes.is_empty() || self.edge_count == 0
    }

    /// Sorted slice of vertex partition hashes (`len == node_count()`).
    pub fn node_hashes(&self) -> &[u64] {
        &self.node_hashes
    }

    /// Binary search for a vertex index by its entity partition hash.
    pub fn lookup_node(&self, hash: u64) -> Option<usize> {
        self.node_hashes.binary_search(&hash).ok()
    }

    fn adj(&self, v: usize) -> (&[u32], &[f32]) {
        let start = self.offsets.get(v).copied().unwrap_or(0);
        let end = self.offsets.get(v.saturating_add(1)).copied().unwrap_or(start);
        let nbs = self.neighbors.get(start..end).unwrap_or(&[]);
        let wts = self.weights.get(start..end).unwrap_or(&[]);
        (nbs, wts)
    }
}

/// SplitMix64 mixing function for per-node deterministic visit ordering (`S-12`).
#[inline]
fn mix64(mut z: u64) -> u64 {
    z = z.wrapping_add(0x9e37_79b9_7f4a_7c15);
    z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
    z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
    z ^ (z >> 31)
}

fn deterministic_visit_order(rep_hashes: &[u64]) -> Vec<u32> {
    let mut order: Vec<u32> = (0..rep_hashes.len()).map(|i| i as u32).collect();
    order.sort_unstable_by_key(|&v| {
        let h = rep_hashes.get(v as usize).copied().unwrap_or(0);
        (mix64(h), h)
    });
    order
}

/// Cluster `csr` with `algo`, enforce connected components, pack into `partitions`
/// with `S-12` stability bias, and compute cut statistics.
pub fn cluster_graph(
    csr: &CsrGraph,
    algo: CommunityAlgorithm,
    partitions: u32,
    old_partitions: u32,
    entities: &[EntityMetadata],
    base_load: &[u64],
    tick: &mut dyn FnMut() -> Result<()>,
) -> Result<CommunityResult> {
    let n = partitions.max(1);
    let old_n = old_partitions.max(1);
    let num_nodes = csr.node_count();
    if num_nodes == 0 || csr.total_weight_2m <= 0.0 {
        return Ok(CommunityResult {
            assignments: Vec::new(),
            nodes: 0,
            edges: 0,
            communities: 0,
            modularity: 0.0,
            cut_before: 0.0,
            cut_after: 0.0,
            should_publish: partitions != old_partitions,
        });
    }

    let mut node_sizes = vec![1_u64; num_nodes];
    let mut present_homes: Vec<u32> = csr
        .node_hashes
        .iter()
        .map(|&h| (h % u64::from(old_n)) as u32)
        .collect();

    for (idx, meta) in entities.iter().enumerate() {
        if ((idx as u64) & TICK_MASK) == 0 {
            tick()?;
        }
        if let Some(v) = csr.lookup_node(meta.hash) {
            if let Some(s) = node_sizes.get_mut(v) {
                *s = meta.size.max(1);
            }
            if let Some(oh) = meta.old_home {
                if oh < old_n {
                    if let Some(ph) = present_homes.get_mut(v) {
                        *ph = oh;
                    }
                }
            }
        }
    }

    let total_node_size = node_sizes.iter().copied().fold(0_u64, u64::saturating_add);
    let total_base_load = (0..(n as usize))
        .map(|p| base_load.get(p).copied().unwrap_or(0))
        .fold(0_u64, u64::saturating_add);
    let total_size = total_node_size.saturating_add(total_base_load);
    let mean_load = (total_size as f64) / f64::from(n);
    let cap = (total_size / (4_u64.saturating_mul(u64::from(n)))).max(1);

    let raw_comm = match algo {
        CommunityAlgorithm::Leiden => run_leiden_levels(csr, &node_sizes, cap, tick)?.0,
        CommunityAlgorithm::LabelPropagation => run_label_propagation(csr, &node_sizes, cap, tick)?,
    };

    let (comp, num_comms) = split_connected_components(csr, &raw_comm, tick)?;
    let modularity = compute_modularity_l0(csr, &comp, num_comms);

    let cut_before = compute_cut_share(csr, &present_homes, tick)?;
    let assignments_vec = pack_communities(
        csr,
        &comp,
        num_comms,
        &node_sizes,
        &present_homes,
        n,
        base_load,
        mean_load,
        tick,
    )?;
    let cut_after = compute_cut_share(csr, &assignments_vec, tick)?;

    let any_changed = assignments_vec
        .iter()
        .zip(present_homes.iter())
        .any(|(&new_p, &old_p)| new_p != old_p);
    let cut_drop = cut_before - cut_after;
    let partitions_changed = partitions != old_partitions;
    let improved = cut_drop >= MIN_PUBLISH_CUT_IMPROVEMENT
        || (cut_before > 0.0 && (cut_drop / cut_before) >= MIN_PUBLISH_REL_CUT_IMPROVEMENT);
    let should_publish = partitions_changed || (any_changed && improved);

    let assignments: Vec<(u64, u32)> = csr
        .node_hashes
        .iter()
        .copied()
        .zip(assignments_vec.iter().copied())
        .collect();

    Ok(CommunityResult {
        assignments,
        nodes: num_nodes as u64,
        edges: csr.edge_count,
        communities: num_comms,
        modularity,
        cut_before,
        cut_after,
        should_publish,
    })
}

struct LevelGraph {
    offsets: Vec<usize>,
    neighbors: Vec<u32>,
    weights: Vec<f32>,
    degrees: Vec<f64>,
    self_loop_2: Vec<f64>,
    sizes: Vec<u64>,
    rep_hashes: Vec<u64>,
    two_m: f64,
}

impl LevelGraph {
    fn node_count(&self) -> usize {
        self.degrees.len()
    }

    fn adj(&self, v: usize) -> (&[u32], &[f32]) {
        let start = self.offsets.get(v).copied().unwrap_or(0);
        let end = self.offsets.get(v.saturating_add(1)).copied().unwrap_or(start);
        let nbs = self.neighbors.get(start..end).unwrap_or(&[]);
        let wts = self.weights.get(start..end).unwrap_or(&[]);
        (nbs, wts)
    }
}

/// Multi-level Leiden returning `(level0_communities, per_level_modularity)`.
fn run_leiden_levels(
    csr: &CsrGraph,
    node_sizes: &[u64],
    cap: u64,
    tick: &mut dyn FnMut() -> Result<()>,
) -> Result<(Vec<u32>, Vec<f64>)> {
    let num_orig = csr.node_count();
    let mut graph = LevelGraph {
        offsets: csr.offsets.clone(),
        neighbors: csr.neighbors.clone(),
        weights: csr.weights.clone(),
        degrees: csr.degrees.clone(),
        self_loop_2: vec![0.0_f64; num_orig],
        sizes: node_sizes.to_vec(),
        rep_hashes: csr.node_hashes.clone(),
        two_m: csr.total_weight_2m,
    };

    let mut orig_to_cur: Vec<u32> = (0..num_orig).map(|i| i as u32).collect();
    let mut init_comm: Vec<u32> = (0..num_orig).map(|i| i as u32).collect();
    let mut level_qs: Vec<f64> = Vec::new();

    for level in 0..MAX_CLUSTERING_LEVELS {
        let n_cur = graph.node_count();
        let (comm, comm_deg, comm_size, comm_count) =
            leiden_local_moving(&graph, &init_comm, cap, tick)?;

        let q = compute_level_modularity(&graph, &comm, &comm_deg, &comm_count);
        level_qs.push(q);

        if level + 1 >= MAX_CLUSTERING_LEVELS || n_cur <= 1 {
            let final_comm: Vec<u32> = orig_to_cur
                .iter()
                .map(|&cur| comm.get(cur as usize).copied().unwrap_or(0))
                .collect();
            return Ok((final_comm, level_qs));
        }

        let ref_comm = leiden_refine(&graph, &comm, &comm_deg, cap, tick)?;
        let Some((next_graph, next_init_comm, cur_to_next)) =
            aggregate_level(&graph, &comm, &ref_comm, tick)?
        else {
            let final_comm: Vec<u32> = orig_to_cur
                .iter()
                .map(|&cur| comm.get(cur as usize).copied().unwrap_or(0))
                .collect();
            return Ok((final_comm, level_qs));
        };

        for slot in &mut orig_to_cur {
            *slot = cur_to_next.get(*slot as usize).copied().unwrap_or(0);
        }
        graph = next_graph;
        init_comm = next_init_comm;
    }

    let final_comm: Vec<u32> = orig_to_cur
        .iter()
        .map(|&cur| init_comm.get(cur as usize).copied().unwrap_or(0))
        .collect();
    Ok((final_comm, level_qs))
}

fn leiden_local_moving(
    graph: &LevelGraph,
    init_comm: &[u32],
    cap: u64,
    tick: &mut dyn FnMut() -> Result<()>,
) -> Result<(Vec<u32>, Vec<f64>, Vec<u64>, Vec<u32>)> {
    let n = graph.node_count();
    let mut comm = init_comm.to_vec();
    let mut comm_deg = vec![0.0_f64; n];
    let mut comm_size = vec![0_u64; n];
    let mut comm_count = vec![0_u32; n];

    for v in 0..n {
        let c = comm.get(v).copied().unwrap_or(0) as usize;
        if let Some(d) = comm_deg.get_mut(c) {
            *d += graph.degrees.get(v).copied().unwrap_or(0.0);
        }
        if let Some(s) = comm_size.get_mut(c) {
            *s = s.saturating_add(graph.sizes.get(v).copied().unwrap_or(1));
        }
        if let Some(cnt) = comm_count.get_mut(c) {
            *cnt = cnt.saturating_add(1);
        }
    }

    let mut free_ids: BinaryHeap<Reverse<u32>> = BinaryHeap::new();
    for (c, &cnt) in comm_count.iter().enumerate() {
        if cnt == 0 {
            free_ids.push(Reverse(c as u32));
        }
    }

    let order = deterministic_visit_order(&graph.rep_hashes);
    let mut queue: VecDeque<u32> = VecDeque::with_capacity(n);
    let mut in_queue = vec![true; n];
    for &v in &order {
        queue.push_back(v);
    }

    let mut neigh_weights = vec![0.0_f64; n];
    let mut touched_comms: Vec<u32> = Vec::new();
    let mut steps = 0_u64;

    while let Some(v_u32) = queue.pop_front() {
        steps = steps.wrapping_add(1);
        if (steps & TICK_MASK) == 0 {
            tick()?;
        }
        let v = v_u32 as usize;
        if let Some(iq) = in_queue.get_mut(v) {
            *iq = false;
        }

        let v_size = graph.sizes.get(v).copied().unwrap_or(1);
        if v_size > cap {
            continue;
        }

        let c_cur = comm.get(v).copied().unwrap_or(0);
        let k_v = graph.degrees.get(v).copied().unwrap_or(0.0);
        let (nbs, wts) = graph.adj(v);
        for (&nb_u32, &wt_f32) in nbs.iter().zip(wts.iter()) {
            if nb_u32 == v_u32 {
                continue;
            }
            let c_nb = comm.get(nb_u32 as usize).copied().unwrap_or(0);
            if let Some(slot) = neigh_weights.get_mut(c_nb as usize) {
                if *slot == 0.0 {
                    touched_comms.push(c_nb);
                }
                *slot += f64::from(wt_f32);
            }
        }

        let w_to_cur = neigh_weights.get(c_cur as usize).copied().unwrap_or(0.0);
        let k_cur_rest = (comm_deg.get(c_cur as usize).copied().unwrap_or(0.0) - k_v).max(0.0);
        let stay_gain = w_to_cur - k_v * k_cur_rest / graph.two_m;

        let mut best_gain = f64::NEG_INFINITY;
        let mut best_c: Option<u32> = None;

        for &c in &touched_comms {
            if c == c_cur {
                continue;
            }
            let c_sz = comm_size.get(c as usize).copied().unwrap_or(0);
            if c_sz.saturating_add(v_size) > cap {
                continue;
            }
            let w_to_c = neigh_weights.get(c as usize).copied().unwrap_or(0.0);
            let k_c = comm_deg.get(c as usize).copied().unwrap_or(0.0);
            let gain = w_to_c - k_v * k_c / graph.two_m;
            let better = match best_c {
                None => true,
                Some(prev_c) => match gain.total_cmp(&best_gain) {
                    std::cmp::Ordering::Greater => true,
                    std::cmp::Ordering::Equal => c < prev_c,
                    std::cmp::Ordering::Less => false,
                },
            };
            if better {
                best_gain = gain;
                best_c = Some(c);
            }
        }

        // Consider splitting off into an empty community only if `v` is not already alone.
        let cur_cnt = comm_count.get(c_cur as usize).copied().unwrap_or(1);
        if cur_cnt > 1 {
            if let Some(&Reverse(empty_id)) = free_ids.peek() {
                let gain = 0.0_f64;
                let better = match best_c {
                    None => true,
                    Some(prev_c) => match gain.total_cmp(&best_gain) {
                        std::cmp::Ordering::Greater => true,
                        std::cmp::Ordering::Equal => empty_id < prev_c,
                        std::cmp::Ordering::Less => false,
                    },
                };
                if better {
                    best_gain = gain;
                    best_c = Some(empty_id);
                }
            }
        }

        for &c in &touched_comms {
            if let Some(slot) = neigh_weights.get_mut(c as usize) {
                *slot = 0.0;
            }
        }
        touched_comms.clear();

        if let Some(c_best) = best_c {
            if best_gain > stay_gain + LEIDEN_GAIN_EPS * k_v {
                if comm_count.get(c_best as usize).copied().unwrap_or(0) == 0 {
                    // Remove `c_best` from `free_ids` (it must be top of heap if it came from peek,
                    // or rarely a non-empty check; pop if matching).
                    if free_ids.peek().is_some_and(|r| r.0 == c_best) {
                        let _ = free_ids.pop();
                    }
                }
                if let Some(slot) = comm.get_mut(v) {
                    *slot = c_best;
                }
                if let Some(d) = comm_deg.get_mut(c_cur as usize) {
                    *d = (*d - k_v).max(0.0);
                }
                if let Some(s) = comm_size.get_mut(c_cur as usize) {
                    *s = s.saturating_sub(v_size);
                }
                if let Some(cnt) = comm_count.get_mut(c_cur as usize) {
                    *cnt = cnt.saturating_sub(1);
                    if *cnt == 0 {
                        free_ids.push(Reverse(c_cur));
                    }
                }

                if let Some(d) = comm_deg.get_mut(c_best as usize) {
                    *d += k_v;
                }
                if let Some(s) = comm_size.get_mut(c_best as usize) {
                    *s = s.saturating_add(v_size);
                }
                if let Some(cnt) = comm_count.get_mut(c_best as usize) {
                    *cnt = cnt.saturating_add(1);
                }

                for &nb_u32 in nbs {
                    if nb_u32 == v_u32 {
                        continue;
                    }
                    let nb = nb_u32 as usize;
                    if comm.get(nb).copied() != Some(c_best)
                        && !in_queue.get(nb).copied().unwrap_or(true)
                    {
                        if let Some(iq) = in_queue.get_mut(nb) {
                            *iq = true;
                        }
                        queue.push_back(nb_u32);
                    }
                }
            }
        }
    }

    Ok((comm, comm_deg, comm_size, comm_count))
}

fn leiden_refine(
    graph: &LevelGraph,
    comm: &[u32],
    comm_deg: &[f64],
    cap: u64,
    tick: &mut dyn FnMut() -> Result<()>,
) -> Result<Vec<u32>> {
    let n = graph.node_count();
    let mut ref_comm: Vec<u32> = (0..n).map(|i| i as u32).collect();
    let mut ref_deg = graph.degrees.clone();
    let mut ref_size = graph.sizes.clone();
    let mut ref_count = vec![1_u32; n];

    let mut ext_in_c = vec![0.0_f64; n];
    for v in 0..n {
        if ((v as u64) & TICK_MASK) == 0 {
            tick()?;
        }
        let c_v = comm.get(v).copied().unwrap_or(0);
        let (nbs, wts) = graph.adj(v);
        let mut sum = 0.0_f64;
        for (&nb_u32, &wt_f32) in nbs.iter().zip(wts.iter()) {
            if nb_u32 != v as u32 && comm.get(nb_u32 as usize).copied() == Some(c_v) {
                sum += f64::from(wt_f32);
            }
        }
        if let Some(slot) = ext_in_c.get_mut(v) {
            *slot = sum;
        }
    }

    let order = deterministic_visit_order(&graph.rep_hashes);
    let mut neigh_r_w = vec![0.0_f64; n];
    let mut touched_r: Vec<u32> = Vec::new();

    for (idx, &v_u32) in order.iter().enumerate() {
        if ((idx as u64) & TICK_MASK) == 0 {
            tick()?;
        }
        let v = v_u32 as usize;
        let r_self = ref_comm.get(v).copied().unwrap_or(v_u32);
        if ref_count.get(r_self as usize).copied().unwrap_or(0) != 1 {
            continue;
        }
        let v_size = graph.sizes.get(v).copied().unwrap_or(1);
        if v_size > cap {
            continue;
        }
        let c_v = comm.get(v).copied().unwrap_or(0);
        let k_c = comm_deg.get(c_v as usize).copied().unwrap_or(0.0);
        let k_v = graph.degrees.get(v).copied().unwrap_or(0.0);
        let e_v = ext_in_c.get(v).copied().unwrap_or(0.0);
        if e_v < k_v * (k_c - k_v).max(0.0) / graph.two_m {
            continue;
        }

        let (nbs, wts) = graph.adj(v);
        for (&nb_u32, &wt_f32) in nbs.iter().zip(wts.iter()) {
            if nb_u32 == v_u32 {
                continue;
            }
            let nb = nb_u32 as usize;
            if comm.get(nb).copied() != Some(c_v) {
                continue;
            }
            let r_nb = ref_comm.get(nb).copied().unwrap_or(0);
            if let Some(slot) = neigh_r_w.get_mut(r_nb as usize) {
                if *slot == 0.0 {
                    touched_r.push(r_nb);
                }
                *slot += f64::from(wt_f32);
            }
        }

        let mut best_gain = f64::NEG_INFINITY;
        let mut best_r: Option<u32> = None;
        for &r in &touched_r {
            if r == r_self {
                continue;
            }
            let w_v_r = neigh_r_w.get(r as usize).copied().unwrap_or(0.0);
            if w_v_r <= 0.0 {
                continue;
            }
            let r_sz = ref_size.get(r as usize).copied().unwrap_or(0);
            if r_sz.saturating_add(v_size) > cap {
                continue;
            }
            let k_r = ref_deg.get(r as usize).copied().unwrap_or(0.0);
            let e_r = ext_in_c.get(r as usize).copied().unwrap_or(0.0);
            if e_r < k_r * (k_c - k_r).max(0.0) / graph.two_m {
                continue;
            }
            let gain = w_v_r - k_v * k_r / graph.two_m;
            if gain < 0.0 {
                continue;
            }
            let better = match best_r {
                None => true,
                Some(prev_r) => match gain.total_cmp(&best_gain) {
                    std::cmp::Ordering::Greater => true,
                    std::cmp::Ordering::Equal => r < prev_r,
                    std::cmp::Ordering::Less => false,
                },
            };
            if better {
                best_gain = gain;
                best_r = Some(r);
            }
        }

        if let Some(r_best) = best_r {
            let w_v_r = neigh_r_w.get(r_best as usize).copied().unwrap_or(0.0);
            if let Some(slot) = ref_comm.get_mut(v) {
                *slot = r_best;
            }
            if let Some(cnt) = ref_count.get_mut(r_self as usize) {
                *cnt = cnt.saturating_sub(1);
            }
            if let Some(cnt) = ref_count.get_mut(r_best as usize) {
                *cnt = cnt.saturating_add(1);
            }
            if let Some(d) = ref_deg.get_mut(r_best as usize) {
                *d += k_v;
            }
            if let Some(s) = ref_size.get_mut(r_best as usize) {
                *s = s.saturating_add(v_size);
            }
            if let Some(e) = ext_in_c.get_mut(r_best as usize) {
                *e = (*e + e_v - 2.0 * w_v_r).max(0.0);
            }
        }

        for &r in &touched_r {
            if let Some(slot) = neigh_r_w.get_mut(r as usize) {
                *slot = 0.0;
            }
        }
        touched_r.clear();
    }

    Ok(ref_comm)
}

fn aggregate_level(
    graph: &LevelGraph,
    comm: &[u32],
    ref_comm: &[u32],
    tick: &mut dyn FnMut() -> Result<()>,
) -> Result<Option<(LevelGraph, Vec<u32>, Vec<u32>)>> {
    let n = graph.node_count();
    let mut min_hash_for_r = vec![u64::MAX; n];
    let mut has_r = vec![false; n];
    for (v, &r_u32) in ref_comm.iter().enumerate() {
        let r = r_u32 as usize;
        if let Some(flag) = has_r.get_mut(r) {
            *flag = true;
        }
        let h = graph.rep_hashes.get(v).copied().unwrap_or(u64::MAX);
        if let Some(mh) = min_hash_for_r.get_mut(r) {
            if h < *mh {
                *mh = h;
            }
        }
    }

    let mut active_r: Vec<(u64, u32)> = has_r
        .iter()
        .enumerate()
        .filter(|&(_, &active)| active)
        .map(|(r, _)| (min_hash_for_r.get(r).copied().unwrap_or(u64::MAX), r as u32))
        .collect();
    if active_r.len() >= n {
        return Ok(None);
    }
    active_r.sort_unstable();

    let n_next = active_r.len();
    let mut r_to_super = vec![0_u32; n];
    let mut next_rep_hashes = Vec::with_capacity(n_next);
    for (super_id, &(mh, r)) in active_r.iter().enumerate() {
        if let Some(slot) = r_to_super.get_mut(r as usize) {
            *slot = super_id as u32;
        }
        next_rep_hashes.push(mh);
    }

    let mut cur_to_next = vec![0_u32; n];
    let mut next_sizes = vec![0_u64; n_next];
    let mut next_degrees = vec![0.0_f64; n_next];
    let mut next_self_loop_2 = vec![0.0_f64; n_next];
    let mut super_to_old_comm = vec![u32::MAX; n_next];

    for v in 0..n {
        let r = ref_comm.get(v).copied().unwrap_or(0) as usize;
        let s = r_to_super.get(r).copied().unwrap_or(0);
        if let Some(slot) = cur_to_next.get_mut(v) {
            *slot = s;
        }
        let s_idx = s as usize;
        if let Some(sz) = next_sizes.get_mut(s_idx) {
            *sz = sz.saturating_add(graph.sizes.get(v).copied().unwrap_or(1));
        }
        if let Some(deg) = next_degrees.get_mut(s_idx) {
            *deg += graph.degrees.get(v).copied().unwrap_or(0.0);
        }
        if let Some(sl) = next_self_loop_2.get_mut(s_idx) {
            *sl += graph.self_loop_2.get(v).copied().unwrap_or(0.0);
        }
        if let Some(oc) = super_to_old_comm.get_mut(s_idx) {
            if *oc == u32::MAX {
                *oc = comm.get(v).copied().unwrap_or(0);
            }
        }
    }

    // Canonicalize projected Step-1 communities into `0..n_init_comms` sorted by min rep_hash.
    let mut old_comm_min_hash: Vec<(u64, u32)> = Vec::new();
    let mut old_comm_seen = vec![u64::MAX; n];
    for (s_idx, &oc) in super_to_old_comm.iter().enumerate() {
        let mh = next_rep_hashes.get(s_idx).copied().unwrap_or(u64::MAX);
        if let Some(slot) = old_comm_seen.get_mut(oc as usize) {
            if mh < *slot {
                *slot = mh;
            }
        }
    }
    for (oc, &mh) in old_comm_seen.iter().enumerate() {
        if mh != u64::MAX {
            old_comm_min_hash.push((mh, oc as u32));
        }
    }
    old_comm_min_hash.sort_unstable();
    let mut old_comm_remap = vec![0_u32; n];
    for (new_c, &(_, oc)) in old_comm_min_hash.iter().enumerate() {
        if let Some(slot) = old_comm_remap.get_mut(oc as usize) {
            *slot = new_c as u32;
        }
    }
    let next_init_comm: Vec<u32> = super_to_old_comm
        .iter()
        .map(|&oc| old_comm_remap.get(oc as usize).copied().unwrap_or(0))
        .collect();

    // Collect supernode self-loops and inter-supernode off-diagonal edges.
    let mut raw_pairs: Vec<(u32, u32, f64)> = Vec::new();
    for v in 0..n {
        if ((v as u64) & TICK_MASK) == 0 {
            tick()?;
        }
        let s_v = cur_to_next.get(v).copied().unwrap_or(0);
        let (nbs, wts) = graph.adj(v);
        for (&nb_u32, &wt_f32) in nbs.iter().zip(wts.iter()) {
            let nb = nb_u32 as usize;
            if nb <= v {
                continue;
            }
            let s_u = cur_to_next.get(nb).copied().unwrap_or(0);
            if s_u == s_v {
                if let Some(sl) = next_self_loop_2.get_mut(s_v as usize) {
                    *sl += 2.0 * f64::from(wt_f32);
                }
            } else {
                let (a, b) = if s_v < s_u { (s_v, s_u) } else { (s_u, s_v) };
                raw_pairs.push((a, b, f64::from(wt_f32)));
            }
        }
    }

    raw_pairs.sort_unstable_by_key(|e| (e.0, e.1, e.2.to_bits()));
    let mut coalesced: Vec<(u32, u32, f32)> = Vec::with_capacity(raw_pairs.len());
    let mut deg_counts = vec![0_usize; n_next];
    let mut iter = raw_pairs.into_iter();
    if let Some(first) = iter.next() {
        let mut cu = first.0;
        let mut cv = first.1;
        let mut cw = first.2;
        for (idx, (u, v, w)) in iter.enumerate() {
            if ((idx as u64) & TICK_MASK) == 0 {
                tick()?;
            }
            if u == cu && v == cv {
                cw += w;
            } else {
                if let Some(wf) = clamp_positive_f32(cw) {
                    coalesced.push((cu, cv, wf));
                    if let Some(d) = deg_counts.get_mut(cu as usize) {
                        *d = d.saturating_add(1);
                    }
                    if let Some(d) = deg_counts.get_mut(cv as usize) {
                        *d = d.saturating_add(1);
                    }
                }
                cu = u;
                cv = v;
                cw = w;
            }
        }
        if let Some(wf) = clamp_positive_f32(cw) {
            coalesced.push((cu, cv, wf));
            if let Some(d) = deg_counts.get_mut(cu as usize) {
                *d = d.saturating_add(1);
            }
            if let Some(d) = deg_counts.get_mut(cv as usize) {
                *d = d.saturating_add(1);
            }
        }
    }

    let raw_csr = build_csr_from_pairs(n_next, &deg_counts, &coalesced, tick)?;
    Ok(Some((
        LevelGraph {
            offsets: raw_csr.offsets,
            neighbors: raw_csr.neighbors,
            weights: raw_csr.weights,
            degrees: next_degrees,
            self_loop_2: next_self_loop_2,
            sizes: next_sizes,
            rep_hashes: next_rep_hashes,
            two_m: graph.two_m,
        },
        next_init_comm,
        cur_to_next,
    )))
}

fn compute_level_modularity(graph: &LevelGraph, comm: &[u32], comm_deg: &[f64], comm_count: &[u32]) -> f64 {
    if graph.two_m <= 0.0 {
        return 0.0;
    }
    let n = graph.node_count();
    let mut e_in = vec![0.0_f64; n];
    for v in 0..n {
        let c = comm.get(v).copied().unwrap_or(0);
        let mut sum = graph.self_loop_2.get(v).copied().unwrap_or(0.0);
        let (nbs, wts) = graph.adj(v);
        for (&nb_u32, &wt_f32) in nbs.iter().zip(wts.iter()) {
            if nb_u32 != v as u32 && comm.get(nb_u32 as usize).copied() == Some(c) {
                sum += f64::from(wt_f32);
            }
        }
        if let Some(slot) = e_in.get_mut(c as usize) {
            *slot += sum;
        }
    }
    let mut q = 0.0_f64;
    for c in 0..n {
        if comm_count.get(c).copied().unwrap_or(0) == 0 {
            continue;
        }
        let e = e_in.get(c).copied().unwrap_or(0.0);
        let k = comm_deg.get(c).copied().unwrap_or(0.0);
        let ratio = k / graph.two_m;
        q += (e / graph.two_m) - ratio * ratio;
    }
    q
}

fn run_label_propagation(
    csr: &CsrGraph,
    node_sizes: &[u64],
    cap: u64,
    tick: &mut dyn FnMut() -> Result<()>,
) -> Result<Vec<u32>> {
    let n = csr.node_count();
    let mut label: Vec<u32> = (0..n).map(|i| i as u32).collect();
    let mut label_size = node_sizes.to_vec();
    let order = deterministic_visit_order(&csr.node_hashes);
    let mut neigh_w = vec![0.0_f64; n];
    let mut touched: Vec<u32> = Vec::new();
    let mut steps = 0_u64;

    for _round in 0..MAX_LABEL_PROPAGATION_ROUNDS {
        let mut changed = false;
        for &v_u32 in &order {
            steps = steps.wrapping_add(1);
            if (steps & TICK_MASK) == 0 {
                tick()?;
            }
            let v = v_u32 as usize;
            let v_size = node_sizes.get(v).copied().unwrap_or(1);
            if v_size > cap {
                continue;
            }
            let own = label.get(v).copied().unwrap_or(v_u32);
            let (nbs, wts) = csr.adj(v);
            for (&nb_u32, &wt_f32) in nbs.iter().zip(wts.iter()) {
                if nb_u32 == v_u32 {
                    continue;
                }
                let l_nb = label.get(nb_u32 as usize).copied().unwrap_or(0);
                if let Some(slot) = neigh_w.get_mut(l_nb as usize) {
                    if *slot == 0.0 {
                        touched.push(l_nb);
                    }
                    *slot += f64::from(wt_f32);
                }
            }

            let own_w = neigh_w.get(own as usize).copied().unwrap_or(0.0);
            let mut best_w = own_w;
            let mut best_is_own = true;
            let mut best_label = own;

            for &cand in &touched {
                if cand == own {
                    continue;
                }
                let c_sz = label_size.get(cand as usize).copied().unwrap_or(0);
                if c_sz.saturating_add(v_size) > cap {
                    continue;
                }
                let w = neigh_w.get(cand as usize).copied().unwrap_or(0.0);
                let better = match w.total_cmp(&best_w) {
                    std::cmp::Ordering::Greater => true,
                    std::cmp::Ordering::Equal => !best_is_own && cand < best_label,
                    std::cmp::Ordering::Less => false,
                };
                if better {
                    best_w = w;
                    best_is_own = false;
                    best_label = cand;
                }
            }

            for &cand in &touched {
                if let Some(slot) = neigh_w.get_mut(cand as usize) {
                    *slot = 0.0;
                }
            }
            touched.clear();

            if best_label != own {
                if let Some(slot) = label.get_mut(v) {
                    *slot = best_label;
                }
                if let Some(s) = label_size.get_mut(own as usize) {
                    *s = s.saturating_sub(v_size);
                }
                if let Some(s) = label_size.get_mut(best_label as usize) {
                    *s = s.saturating_add(v_size);
                }
                changed = true;
            }
        }
        if !changed {
            break;
        }
    }

    Ok(label)
}

fn split_connected_components(
    csr: &CsrGraph,
    comm: &[u32],
    tick: &mut dyn FnMut() -> Result<()>,
) -> Result<(Vec<u32>, u32)> {
    let n = csr.node_count();
    let mut visited = vec![false; n];
    let mut comp = vec![0_u32; n];
    let mut next_comp = 0_u32;
    let mut q: VecDeque<u32> = VecDeque::new();
    let mut steps = 0_u64;

    for v in 0..n {
        if visited.get(v).copied().unwrap_or(true) {
            continue;
        }
        let target_comm = comm.get(v).copied().unwrap_or(0);
        if let Some(vis) = visited.get_mut(v) {
            *vis = true;
        }
        q.push_back(v as u32);
        while let Some(x_u32) = q.pop_front() {
            steps = steps.wrapping_add(1);
            if (steps & TICK_MASK) == 0 {
                tick()?;
            }
            let x = x_u32 as usize;
            if let Some(slot) = comp.get_mut(x) {
                *slot = next_comp;
            }
            let (nbs, _) = csr.adj(x);
            for &nb_u32 in nbs {
                let nb = nb_u32 as usize;
                if !visited.get(nb).copied().unwrap_or(true)
                    && comm.get(nb).copied() == Some(target_comm)
                {
                    if let Some(vis) = visited.get_mut(nb) {
                        *vis = true;
                    }
                    q.push_back(nb_u32);
                }
            }
        }
        next_comp = next_comp.saturating_add(1);
    }

    Ok((comp, next_comp))
}

fn compute_modularity_l0(csr: &CsrGraph, comm: &[u32], num_comms: u32) -> f64 {
    if csr.total_weight_2m <= 0.0 {
        return 0.0;
    }
    let nc = num_comms as usize;
    let mut e_in = vec![0.0_f64; nc];
    let mut k_c = vec![0.0_f64; nc];
    for v in 0..csr.node_count() {
        let c = comm.get(v).copied().unwrap_or(0) as usize;
        if let Some(k) = k_c.get_mut(c) {
            *k += csr.degrees.get(v).copied().unwrap_or(0.0);
        }
        let (nbs, wts) = csr.adj(v);
        let mut sum = 0.0_f64;
        for (&nb_u32, &wt_f32) in nbs.iter().zip(wts.iter()) {
            if comm.get(nb_u32 as usize).copied().unwrap_or(u32::MAX) as usize == c {
                sum += f64::from(wt_f32);
            }
        }
        if let Some(e) = e_in.get_mut(c) {
            *e += sum;
        }
    }
    let mut q = 0.0_f64;
    for c in 0..nc {
        let e = e_in.get(c).copied().unwrap_or(0.0);
        let k = k_c.get(c).copied().unwrap_or(0.0);
        let ratio = k / csr.total_weight_2m;
        q += (e / csr.total_weight_2m) - ratio * ratio;
    }
    q
}

fn compute_cut_share(csr: &CsrGraph, homes: &[u32], tick: &mut dyn FnMut() -> Result<()>) -> Result<f64> {
    if csr.total_weight_2m <= 0.0 {
        return Ok(0.0);
    }
    let mut cut_2 = 0.0_f64;
    for v in 0..csr.node_count() {
        if ((v as u64) & TICK_MASK) == 0 {
            tick()?;
        }
        let h_v = homes.get(v).copied().unwrap_or(0);
        let (nbs, wts) = csr.adj(v);
        for (&nb_u32, &wt_f32) in nbs.iter().zip(wts.iter()) {
            if homes.get(nb_u32 as usize).copied().unwrap_or(0) != h_v {
                cut_2 += f64::from(wt_f32);
            }
        }
    }
    Ok((cut_2 / csr.total_weight_2m).clamp(0.0, 1.0))
}

#[derive(Debug)]
struct CommPackInfo {
    id: u32,
    size: u64,
    min_hash: u64,
    nodes: Vec<u32>,
}

#[allow(clippy::too_many_arguments)]
fn pack_communities(
    csr: &CsrGraph,
    comp: &[u32],
    num_comms: u32,
    node_sizes: &[u64],
    present_homes: &[u32],
    partitions: u32,
    base_load: &[u64],
    mean_load: f64,
    tick: &mut dyn FnMut() -> Result<()>,
) -> Result<Vec<u32>> {
    let nc = num_comms as usize;
    let n = partitions as usize;
    let mut groups: Vec<Vec<u32>> = vec![Vec::new(); nc];
    let mut group_sizes = vec![0_u64; nc];
    let mut group_min_hash = vec![u64::MAX; nc];

    for v in 0..csr.node_count() {
        if ((v as u64) & TICK_MASK) == 0 {
            tick()?;
        }
        let c = comp.get(v).copied().unwrap_or(0) as usize;
        if let Some(nodes) = groups.get_mut(c) {
            nodes.push(v as u32);
        }
        if let Some(sz) = group_sizes.get_mut(c) {
            *sz = sz.saturating_add(node_sizes.get(v).copied().unwrap_or(1));
        }
        let h = csr.node_hashes.get(v).copied().unwrap_or(u64::MAX);
        if let Some(mh) = group_min_hash.get_mut(c) {
            if h < *mh {
                *mh = h;
            }
        }
    }

    let mut infos: Vec<CommPackInfo> = groups
        .into_iter()
        .enumerate()
        .filter(|(_, nodes)| !nodes.is_empty())
        .map(|(id, nodes)| CommPackInfo {
            id: id as u32,
            size: group_sizes.get(id).copied().unwrap_or(0),
            min_hash: group_min_hash.get(id).copied().unwrap_or(u64::MAX),
            nodes,
        })
        .collect();
    infos.sort_unstable_by_key(|c| (Reverse(c.size), c.min_hash));

    let mut part_load: Vec<u64> = (0..n).map(|p| base_load.get(p).copied().unwrap_or(0)).collect();
    let mut node_part = vec![u32::MAX; csr.node_count()];
    let mut comm_part = Vec::with_capacity(infos.len());
    let max_fit_load = 1.25_f64 * mean_load;
    let mut edge_w = vec![0.0_f64; n];
    let mut old_sz = vec![0_u64; n];

    for (idx, c) in infos.iter().enumerate() {
        if ((idx as u64) & TICK_MASK) == 0 {
            tick()?;
        }
        edge_w.fill(0.0);
        old_sz.fill(0);

        let mut c_total_w = 0.0_f64;
        for &v_u32 in &c.nodes {
            let v = v_u32 as usize;
            let ph = present_homes.get(v).copied().unwrap_or(u32::MAX);
            if (ph as usize) < n {
                if let Some(slot) = old_sz.get_mut(ph as usize) {
                    *slot = slot.saturating_add(node_sizes.get(v).copied().unwrap_or(1));
                }
            }
            let (nbs, wts) = csr.adj(v);
            for (&nb_u32, &wt_f32) in nbs.iter().zip(wts.iter()) {
                let wf = f64::from(wt_f32);
                c_total_w += wf;
                let nb = nb_u32 as usize;
                if comp.get(nb).copied() == Some(c.id) {
                    continue;
                }
                let p_nb = node_part.get(nb).copied().unwrap_or(u32::MAX);
                let target_p = if (p_nb as usize) < n {
                    p_nb
                } else {
                    present_homes.get(nb).copied().unwrap_or(u32::MAX)
                };
                if (target_p as usize) < n {
                    if let Some(slot) = edge_w.get_mut(target_p as usize) {
                        *slot += wf;
                    }
                }
            }
        }

        let mut best_fitting: Option<usize> = None;
        let mut home_fitting: Option<usize> = None;
        for p in 0..n {
            let load_p = part_load.get(p).copied().unwrap_or(0);
            if (load_p.saturating_add(c.size) as f64) > max_fit_load {
                continue;
            }
            let ew_p = edge_w.get(p).copied().unwrap_or(0.0);
            let osz_p = old_sz.get(p).copied().unwrap_or(0);

            let better_best = match best_fitting {
                None => true,
                Some(bp) => {
                    let ew_b = edge_w.get(bp).copied().unwrap_or(0.0);
                    let osz_b = old_sz.get(bp).copied().unwrap_or(0);
                    let load_b = part_load.get(bp).copied().unwrap_or(0);
                    match ew_p.total_cmp(&ew_b) {
                        std::cmp::Ordering::Greater => true,
                        std::cmp::Ordering::Less => false,
                        std::cmp::Ordering::Equal => (osz_p, Reverse(load_p), Reverse(p))
                            > (osz_b, Reverse(load_b), Reverse(bp)),
                    }
                }
            };
            if better_best {
                best_fitting = Some(p);
            }

            if osz_p > 0 {
                let better_home = match home_fitting {
                    None => true,
                    Some(hp) => {
                        let osz_h = old_sz.get(hp).copied().unwrap_or(0);
                        let load_h = part_load.get(hp).copied().unwrap_or(0);
                        (osz_p, Reverse(load_p), Reverse(p)) > (osz_h, Reverse(load_h), Reverse(hp))
                    }
                };
                if better_home {
                    home_fitting = Some(p);
                }
            }
        }

        let chosen = match best_fitting {
            Some(best_p) => match home_fitting {
                Some(home_p) if home_p != best_p => {
                    let ew_best = edge_w.get(best_p).copied().unwrap_or(0.0);
                    let ew_home = edge_w.get(home_p).copied().unwrap_or(0.0);
                    let home_majority = old_sz.get(home_p).copied().unwrap_or(0).saturating_mul(2) >= c.size;
                    let stability_floor = if home_majority { 0.01 * c_total_w } else { 0.0 };
                    if ew_best
                        > ew_home * (1.0 + PACK_STABILITY_REL_MARGIN) + PACK_STABILITY_ABS_EPS + stability_floor
                    {
                        best_p
                    } else {
                        home_p
                    }
                }
                _ => best_p,
            },
            None => (0..n)
                .min_by_key(|&p| (part_load.get(p).copied().unwrap_or(u64::MAX), p))
                .unwrap_or(0),
        };

        if let Some(load) = part_load.get_mut(chosen) {
            *load = load.saturating_add(c.size);
        }
        let chosen_u32 = chosen as u32;
        comm_part.push(chosen_u32);
        for &v_u32 in &c.nodes {
            if let Some(slot) = node_part.get_mut(v_u32 as usize) {
                *slot = chosen_u32;
            }
        }
        let _ = c.id;
    }

    // Refine initial greedy placement once all communities have a concrete partition,
    // avoiding stale `present_homes` guesses on unplaced neighbors.
    for _pass in 0..4 {
        let mut moved_any = false;
        for (idx, c) in infos.iter().enumerate() {
            if ((idx as u64) & TICK_MASK) == 0 {
                tick()?;
            }
            let cur_p = comm_part.get(idx).copied().unwrap_or(0) as usize;
            edge_w.fill(0.0);
            old_sz.fill(0);
            let mut c_total_w = 0.0_f64;
            for &v_u32 in &c.nodes {
                let v = v_u32 as usize;
                let ph = present_homes.get(v).copied().unwrap_or(u32::MAX);
                if (ph as usize) < n {
                    if let Some(slot) = old_sz.get_mut(ph as usize) {
                        *slot = slot.saturating_add(node_sizes.get(v).copied().unwrap_or(1));
                    }
                }
                let (nbs, wts) = csr.adj(v);
                for (&nb_u32, &wt_f32) in nbs.iter().zip(wts.iter()) {
                    let wf = f64::from(wt_f32);
                    c_total_w += wf;
                    let nb = nb_u32 as usize;
                    if comp.get(nb).copied() == Some(c.id) {
                        continue;
                    }
                    let p_nb = node_part.get(nb).copied().unwrap_or(u32::MAX);
                    if (p_nb as usize) < n {
                        if let Some(slot) = edge_w.get_mut(p_nb as usize) {
                            *slot += wf;
                        }
                    }
                }
            }
            let mut best_p = cur_p;
            let mut best_ew = edge_w.get(cur_p).copied().unwrap_or(0.0);
            let mut best_load = part_load.get(cur_p).copied().unwrap_or(0);
            for p in 0..n {
                if p == cur_p {
                    continue;
                }
                let after_load = part_load.get(p).copied().unwrap_or(0).saturating_add(c.size);
                if (after_load as f64) > max_fit_load {
                    continue;
                }
                let ew_p = edge_w.get(p).copied().unwrap_or(0.0);
                let better = match ew_p.total_cmp(&best_ew) {
                    std::cmp::Ordering::Greater => true,
                    std::cmp::Ordering::Less => false,
                    std::cmp::Ordering::Equal => {
                        (Reverse(after_load), Reverse(p)) > (Reverse(best_load), Reverse(best_p))
                    }
                };
                if better {
                    best_p = p;
                    best_ew = ew_p;
                    best_load = after_load;
                }
            }
            if best_p != cur_p {
                let ew_cur = edge_w.get(cur_p).copied().unwrap_or(0.0);
                let cur_is_home = old_sz.get(cur_p).copied().unwrap_or(0).saturating_mul(2) >= c.size;
                let floor = if cur_is_home { 0.01 * c_total_w } else { 0.0 };
                if best_ew > ew_cur * (1.0 + PACK_STABILITY_REL_MARGIN) + PACK_STABILITY_ABS_EPS + floor {
                    if let Some(load) = part_load.get_mut(cur_p) {
                        *load = load.saturating_sub(c.size);
                    }
                    if let Some(load) = part_load.get_mut(best_p) {
                        *load = load.saturating_add(c.size);
                    }
                    let best_u32 = best_p as u32;
                    if let Some(slot) = comm_part.get_mut(idx) {
                        *slot = best_u32;
                    }
                    for &v_u32 in &c.nodes {
                        if let Some(slot) = node_part.get_mut(v_u32 as usize) {
                            *slot = best_u32;
                        }
                    }
                    moved_any = true;
                }
            }
        }
        if !moved_any {
            break;
        }
    }

    Ok(node_part)
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn next_u64(state: &mut u64) -> u64 {
        *state = state.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = *state;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        z ^ (z >> 31)
    }

    fn planted_cliques_edges(groups: usize, group_size: usize, seed: u64) -> Vec<RawEdge> {
        let mut rng = seed;
        let mut edges = Vec::new();
        for g in 0..groups {
            let base = (g * group_size) as u64 + 1;
            for i in 0..group_size {
                for j in (i + 1)..group_size {
                    edges.push(RawEdge {
                        from_hash: mix64(base + i as u64),
                        to_hash: mix64(base + j as u64),
                        weight: Some(2.0),
                    });
                }
            }
        }
        // Add 1 sparse inter-group bridge edge per group.
        for g in 0..groups {
            let u = mix64((g * group_size) as u64 + 1);
            let next_g = (g + 1) % groups;
            let off = (next_u64(&mut rng) % (group_size as u64)) + 1;
            let v = mix64((next_g * group_size) as u64 + off);
            edges.push(RawEdge {
                from_hash: u,
                to_hash: v,
                weight: Some(0.25),
            });
        }
        edges
    }

    fn build_from_slice(edges: &[RawEdge], mem_mb: usize) -> Result<CsrGraph> {
        let mut b = GraphBuilder::new(mem_mb);
        for &e in edges {
            b.push_edge(e)?;
        }
        b.build_csr(&mut || Ok(()))
    }

    fn verify_connected_communities(csr: &CsrGraph, comm: &[u32]) {
        let n = csr.node_count();
        let mut seen_comms: std::collections::HashMap<u32, Vec<usize>> = std::collections::HashMap::new();
        for (idx, &c) in comm.iter().enumerate() {
            seen_comms.entry(c).or_default().push(idx);
        }
        for (c, members) in seen_comms {
            let mut visited = std::collections::HashSet::new();
            let mut q = VecDeque::new();
            let start = members[0];
            visited.insert(start);
            q.push_back(start);
            while let Some(u) = q.pop_front() {
                let (nbs, _) = csr.adj(u);
                for &nb in nbs {
                    let nb_idx = nb as usize;
                    if comm[nb_idx] == c && visited.insert(nb_idx) {
                        q.push_back(nb_idx);
                    }
                }
            }
            assert_eq!(
                visited.len(),
                members.len(),
                "community {c} is disconnected (visited {}, total {})",
                visited.len(),
                members.len()
            );
            assert!(n >= members.len());
        }
    }

    #[test]
    fn planted_groups_recovered_by_leiden_and_label_propagation() {
        let edges = planted_cliques_edges(32, 8, 42);
        let csr = build_from_slice(&edges, 128).unwrap();
        for algo in [CommunityAlgorithm::Leiden, CommunityAlgorithm::LabelPropagation] {
            for parts in [4_u32, 8_u32] {
                let res = cluster_graph(&csr, algo, parts, parts, &[], &[], &mut || Ok(())).unwrap();
                assert_eq!(res.nodes, 256);
                assert!(res.modularity > 0.5, "low modularity for {algo:?}: {}", res.modularity);
                assert!(
                    res.cut_after < res.cut_before,
                    "expected cut reduction for {algo:?}: before={} after={}",
                    res.cut_before,
                    res.cut_after
                );
                assert!(res.should_publish);
                assert!(res.assignments.iter().all(|&(_, p)| p < parts));
            }
        }
    }

    #[test]
    fn every_community_is_connected_after_bridge_move_and_random_graphs() {
        // Two 4-cliques bridged by `bridge` which has stronger weight to clique B than A,
        // plus A split into two pieces if `bridge` leaves A.
        let mut edges = Vec::new();
        let a1 = [1_u64, 2, 3];
        let a2 = [4_u64, 5, 6];
        let bridge = 7_u64;
        for g in [&a1[..], &a2[..]] {
            for i in 0..g.len() {
                for j in (i + 1)..g.len() {
                    edges.push(RawEdge {
                        from_hash: g[i],
                        to_hash: g[j],
                        weight: Some(5.0),
                    });
                }
            }
            edges.push(RawEdge {
                from_hash: g[0],
                to_hash: bridge,
                weight: Some(1.0),
            });
        }
        let b = [10_u64, 11, 12, 13];
        for i in 0..b.len() {
            for j in (i + 1)..b.len() {
                edges.push(RawEdge {
                    from_hash: b[i],
                    to_hash: b[j],
                    weight: Some(5.0),
                });
            }
        }
        edges.push(RawEdge {
            from_hash: bridge,
            to_hash: b[0],
            weight: Some(10.0),
        });
        let csr = build_from_slice(&edges, 64).unwrap();
        let sizes = vec![1_u64; csr.node_count()];
        for algo in [CommunityAlgorithm::Leiden, CommunityAlgorithm::LabelPropagation] {
            let raw = match algo {
                CommunityAlgorithm::Leiden => run_leiden_levels(&csr, &sizes, 10, &mut || Ok(())).unwrap().0,
                CommunityAlgorithm::LabelPropagation => {
                    run_label_propagation(&csr, &sizes, 10, &mut || Ok(())).unwrap()
                }
            };
            let (comp, _) = split_connected_components(&csr, &raw, &mut || Ok(())).unwrap();
            verify_connected_communities(&csr, &comp);
        }

        // 20 seeded random graphs.
        for seed in 1_u64..=20 {
            let mut rng = seed * 997;
            let mut rand_edges = Vec::new();
            for _ in 0..250 {
                let u = (next_u64(&mut rng) % 48) + 1;
                let v = (next_u64(&mut rng) % 48) + 1;
                let w = ((next_u64(&mut rng) % 10) + 1) as f64;
                rand_edges.push(RawEdge {
                    from_hash: mix64(u),
                    to_hash: mix64(v),
                    weight: Some(w),
                });
            }
            let csr = build_from_slice(&rand_edges, 64).unwrap();
            let sizes = vec![1_u64; csr.node_count()];
            for algo in [CommunityAlgorithm::Leiden, CommunityAlgorithm::LabelPropagation] {
                let raw = match algo {
                    CommunityAlgorithm::Leiden => run_leiden_levels(&csr, &sizes, 12, &mut || Ok(())).unwrap().0,
                    CommunityAlgorithm::LabelPropagation => {
                        run_label_propagation(&csr, &sizes, 12, &mut || Ok(())).unwrap()
                    }
                };
                let (comp, _) = split_connected_components(&csr, &raw, &mut || Ok(())).unwrap();
                verify_connected_communities(&csr, &comp);
            }
        }
    }

    #[test]
    fn leiden_modularity_never_decreases_across_levels() {
        let edges = planted_cliques_edges(16, 12, 7);
        let csr = build_from_slice(&edges, 64).unwrap();
        let sizes = vec![1_u64; csr.node_count()];
        let (_, qs) = run_leiden_levels(&csr, &sizes, 48, &mut || Ok(())).unwrap();
        assert_ne!(qs, Vec::<f64>::new());
        for pair in qs.windows(2) {
            assert!(
                pair[1] >= pair[0] - 1e-12,
                "modularity decreased: {} -> {}",
                pair[0],
                pair[1]
            );
        }
    }

    #[test]
    fn capacity_and_packing_load_bounds() {
        let edges = planted_cliques_edges(8, 12, 99);
        let csr = build_from_slice(&edges, 64).unwrap();
        let mut rng = 1234_u64;
        let mut metas: Vec<EntityMetadata> = csr
            .node_hashes()
            .iter()
            .map(|&h| EntityMetadata {
                hash: h,
                size: (next_u64(&mut rng) % 20) + 1,
                old_home: None,
            })
            .collect();
        // Make node 0 a giant entity well above M/4.
        metas[0].size = 5_000;
        let base_load = vec![10_u64, 25, 5, 40, 0, 15, 30, 8];
        let n = 8_u32;

        let total_node_size: u64 = metas.iter().map(|m| m.size).sum();
        let total_base: u64 = base_load.iter().sum();
        let total_size = total_node_size + total_base;
        let mean_load = total_size as f64 / f64::from(n);
        let cap = (total_size / (4 * u64::from(n))).max(1);
        assert!(metas[0].size > cap);

        let res = cluster_graph(
            &csr,
            CommunityAlgorithm::Leiden,
            n,
            n,
            &metas,
            &base_load,
            &mut || Ok(()),
        )
        .unwrap();

        let mut part_loads = base_load.clone();
        for (idx, &(_, p)) in res.assignments.iter().enumerate() {
            part_loads[p as usize] += metas[idx].size;
        }
        // Any partition receiving only regular communities stays within M + max(M/4, s);
        // the one receiving the giant entity can exceed M/4 by the giant entity's size.
        let giant_p = res.assignments[0].1 as usize;
        for (p, &load) in part_loads.iter().enumerate() {
            if p != giant_p {
                assert!(
                    (load as f64) <= 1.25 * mean_load + (cap as f64) + 1.0,
                    "partition {p} overloaded: {load} vs mean {mean_load}"
                );
            }
        }

        // Verify n > communities (2 disconnected triangles, n = 8).
        let small = vec![
            RawEdge {
                from_hash: 1,
                to_hash: 2,
                weight: None,
            },
            RawEdge {
                from_hash: 2,
                to_hash: 3,
                weight: None,
            },
            RawEdge {
                from_hash: 1,
                to_hash: 3,
                weight: None,
            },
            RawEdge {
                from_hash: 10,
                to_hash: 11,
                weight: None,
            },
            RawEdge {
                from_hash: 11,
                to_hash: 12,
                weight: None,
            },
            RawEdge {
                from_hash: 10,
                to_hash: 12,
                weight: None,
            },
        ];
        let small_csr = build_from_slice(&small, 16).unwrap();
        let small_res = cluster_graph(
            &small_csr,
            CommunityAlgorithm::Leiden,
            8,
            8,
            &[],
            &[],
            &mut || Ok(()),
        )
        .unwrap();
        assert_eq!(small_res.nodes, 6);
        assert!(small_res.assignments.iter().all(|&(_, p)| p < 8));
    }

    #[test]
    fn edge_normalization_and_degenerate_inputs() {
        // Empty and all-filtered edges.
        let degenerate = vec![
            RawEdge {
                from_hash: 5,
                to_hash: 5,
                weight: Some(1.0),
            },
            RawEdge {
                from_hash: 1,
                to_hash: 2,
                weight: Some(0.0),
            },
            RawEdge {
                from_hash: 1,
                to_hash: 2,
                weight: Some(-3.0),
            },
            RawEdge {
                from_hash: 1,
                to_hash: 2,
                weight: Some(f64::NAN),
            },
            RawEdge {
                from_hash: 1,
                to_hash: 2,
                weight: Some(f64::INFINITY),
            },
            RawEdge {
                from_hash: 1,
                to_hash: 2,
                weight: Some(f64::NEG_INFINITY),
            },
        ];
        let empty_csr = build_from_slice(&[], 16).unwrap();
        assert!(empty_csr.is_empty());
        let deg_csr = build_from_slice(&degenerate, 16).unwrap();
        assert!(deg_csr.is_empty());

        // Star graph + None == Some(1.0) + reversed/parallel/shuffled invariance.
        let base_edges = vec![
            RawEdge {
                from_hash: 100,
                to_hash: 200,
                weight: None,
            },
            RawEdge {
                from_hash: 100,
                to_hash: 300,
                weight: Some(2.5),
            },
            RawEdge {
                from_hash: 100,
                to_hash: 300,
                weight: Some(1.5),
            },
            RawEdge {
                from_hash: 100,
                to_hash: 400,
                weight: None,
            },
            RawEdge {
                from_hash: 500,
                to_hash: 600,
                weight: Some(3.0),
            },
        ];
        let mut equivalent = vec![
            RawEdge {
                from_hash: 600,
                to_hash: 500,
                weight: Some(3.0),
            },
            RawEdge {
                from_hash: 300,
                to_hash: 100,
                weight: Some(1.5),
            },
            RawEdge {
                from_hash: 400,
                to_hash: 100,
                weight: Some(1.0),
            },
            RawEdge {
                from_hash: 200,
                to_hash: 100,
                weight: Some(1.0),
            },
            RawEdge {
                from_hash: 100,
                to_hash: 300,
                weight: Some(2.5),
            },
        ];
        let c1 = build_from_slice(&base_edges, 16).unwrap();
        let c2 = build_from_slice(&equivalent, 16).unwrap();
        let r1 = cluster_graph(&c1, CommunityAlgorithm::Leiden, 4, 4, &[], &[], &mut || Ok(())).unwrap();
        let r2 = cluster_graph(&c2, CommunityAlgorithm::Leiden, 4, 4, &[], &[], &mut || Ok(())).unwrap();
        assert_eq!(r1.assignments, r2.assignments);
        assert_eq!(r1.modularity.to_bits(), r2.modularity.to_bits());
        assert_eq!(r1.cut_after.to_bits(), r2.cut_after.to_bits());
        equivalent.clear();
    }

    #[test]
    fn memory_budget_54000_and_max_nodes_guard() {
        let mut b = GraphBuilder::new(16);
        let limit_bytes = 16_u64 * 1024 * 1024;
        let max_edges_in_16mb = (limit_bytes / 40) as usize;
        let mut failed_at = None;
        for i in 0..(max_edges_in_16mb + 500) {
            let edge = RawEdge {
                from_hash: mix64(i as u64 + 1),
                to_hash: mix64(i as u64 + 1_000_000),
                weight: Some(1.0),
            };
            if let Err(err) = b.push_edge(edge) {
                assert_eq!(err.raised_sqlstate(), Some("54000"));
                let msg = err.to_string();
                assert!(msg.contains(REBALANCE_MEMORY_LIMIT_MARKER), "{msg}");
                assert!(msg.contains(&(i + 1).to_string()), "{msg}");
                failed_at = Some(i);
                break;
            }
        }
        assert!(failed_at.is_some());

        // Peak CSR formula: 40*E + 64*N > 16 MiB even if edge list alone fit.
        // Choose ~210_000 disjoint edges: 40*E = 8.4 MB (< 16 MB), N = 420_000 -> 64*N = 26.88 MB -> total > 16 MB.
        let mut b2 = GraphBuilder::new(16);
        for i in 0..210_000_u64 {
            b2.push_edge(RawEdge {
                from_hash: i * 2 + 1,
                to_hash: i * 2 + 2,
                weight: None,
            })
            .unwrap();
        }
        let err = b2.build_csr(&mut || Ok(())).unwrap_err();
        assert_eq!(err.raised_sqlstate(), Some("54000"));

        let node_err = validate_node_count(MAX_GRAPH_NODES + 1, 10, 1024).unwrap_err();
        assert_eq!(node_err.raised_sqlstate(), Some("54000"));
    }

    #[test]
    fn cancel_tick_invoked_every_1024_steps() {
        let edges = planted_cliques_edges(64, 32, 17);
        let csr = build_from_slice(&edges, 64).unwrap();
        let mut calls = 0_u64;
        let err = cluster_graph(&csr, CommunityAlgorithm::Leiden, 8, 8, &[], &[], &mut || {
            calls += 1;
            if calls >= 2 {
                return Err(Error::query_cancelled("stop"));
            }
            Ok(())
        })
        .unwrap_err();
        assert!(matches!(err, Error::QueryCancelled(_)), "{err:?}");
        assert_eq!(calls, 2);
    }

    #[test]
    fn s12_stability_on_unchanged_and_plus_one_percent_edges() {
        let mut edges = planted_cliques_edges(64, 32, 314);
        let csr1 = build_from_slice(&edges, 128).unwrap();
        let res1 = cluster_graph(&csr1, CommunityAlgorithm::Leiden, 8, 8, &[], &[], &mut || Ok(())).unwrap();
        let metas1: Vec<EntityMetadata> = res1
            .assignments
            .iter()
            .map(|&(hash, home)| EntityMetadata {
                hash,
                size: 1,
                old_home: Some(home),
            })
            .collect();

        // Unchanged re-run must be a fixed point with should_publish == false.
        let res2 = cluster_graph(
            &csr1,
            CommunityAlgorithm::Leiden,
            8,
            8,
            &metas1,
            &[],
            &mut || Ok(()),
        )
        .unwrap();
        assert_eq!(res1.assignments, res2.assignments);
        assert_eq!(res2.cut_before.to_bits(), res2.cut_after.to_bits());
        assert!(!res2.should_publish);

        // Add +1% random edges across existing nodes.
        let extra = (edges.len() / 100).max(1);
        let mut rng = 555_u64;
        let nodes = csr1.node_hashes();
        for _ in 0..extra {
            let u = nodes[(next_u64(&mut rng) as usize) % nodes.len()];
            let v = nodes[(next_u64(&mut rng) as usize) % nodes.len()];
            edges.push(RawEdge {
                from_hash: u,
                to_hash: v,
                weight: Some(1.0),
            });
        }
        let csr3 = build_from_slice(&edges, 128).unwrap();
        let res3 = cluster_graph(
            &csr3,
            CommunityAlgorithm::Leiden,
            8,
            8,
            &metas1,
            &[],
            &mut || Ok(()),
        )
        .unwrap();
        let moved = res1
            .assignments
            .iter()
            .zip(res3.assignments.iter())
            .filter(|(a, b)| a.1 != b.1)
            .count();
        assert!(
            moved * 20 < res1.assignments.len(),
            "too many nodes moved under +1% churn: {moved}/{}",
            res1.assignments.len()
        );
    }

    #[test]
    fn s29_partitions_override_expand_and_shrink() {
        let edges = planted_cliques_edges(16, 12, 88);
        let csr = build_from_slice(&edges, 64).unwrap();
        let res8 = cluster_graph(&csr, CommunityAlgorithm::Leiden, 8, 8, &[], &[], &mut || Ok(())).unwrap();
        let metas8: Vec<EntityMetadata> = res8
            .assignments
            .iter()
            .map(|&(hash, home)| EntityMetadata {
                hash,
                size: 1,
                old_home: Some(home),
            })
            .collect();

        // Grow 8 -> 16.
        let res16 = cluster_graph(
            &csr,
            CommunityAlgorithm::Leiden,
            16,
            8,
            &metas8,
            &[],
            &mut || Ok(()),
        )
        .unwrap();
        assert!(res16.should_publish);
        assert!(res16.assignments.iter().all(|&(_, p)| p < 16));

        // Shrink 8 -> 4 (old_homes 4..8 are ignored gracefully).
        let res4 = cluster_graph(
            &csr,
            CommunityAlgorithm::Leiden,
            4,
            8,
            &metas8,
            &[],
            &mut || Ok(()),
        )
        .unwrap();
        assert!(res4.should_publish);
        assert!(res4.assignments.iter().all(|&(_, p)| p < 4));
    }

    #[test]
    fn community_algorithm_parse_is_case_insensitive_and_rejects_unknown() {
        assert_eq!(CommunityAlgorithm::parse("LEIDEN").unwrap(), CommunityAlgorithm::Leiden);
        assert_eq!(CommunityAlgorithm::parse("leiden").unwrap(), CommunityAlgorithm::Leiden);
        assert_eq!(
            CommunityAlgorithm::parse("  Label_Propagation  ").unwrap(),
            CommunityAlgorithm::LabelPropagation
        );
        for bad in ["", "louvain", "LEIDEN_2"] {
            let err = CommunityAlgorithm::parse(bad).unwrap_err();
            assert_eq!(err.raised_sqlstate(), Some("42601"), "input: {bad}");
        }
    }
}
