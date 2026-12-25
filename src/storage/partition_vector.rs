//! Where the rows of a `PARTITION BY VECTOR` table go.
//!
//! Every cluster of such a table is a partition `FOR VALUES CLUSTER <id>`. This
//! module maps a vector to its cluster: a tree of centroids trained from the
//! table's own rows, stored under `meta:partcentroids:<table>`. It holds no
//! rows and touches no storage: `partition_vector_exec` runs the training and
//! the splits, and moves the rows.
//!
//! * **Untrained** (no centroid yet): every row belongs to the lowest cluster,
//!   and a query reads every cluster.
//! * **Trained**: a row belongs to the nearest root; if that cluster was split
//!   since, to the nearest of its parts, and so on down. A split therefore never
//!   changes where a row of a *sibling* cluster belongs.
//! * **Unsettled** clusters may still hold rows that belong elsewhere, because
//!   the centroids changed and the rows have not all been moved. Every query
//!   reads them.

use serde::{Deserialize, Serialize};

use crate::sql::partition::VectorMetric;

/// One point of the centroid tree.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CentroidNode {
    /// The point.
    pub centroid: Vec<f32>,
    /// What the vectors nearest to it belong to.
    pub body: CentroidBody,
}

/// What a [`CentroidNode`] stands for.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CentroidBody {
    /// The cluster with this id.
    Cluster(u32),
    /// A cluster that was split: the nearest of these parts decides.
    Split(Vec<CentroidNode>),
}

/// Shared placement metadata tail of [`VectorCentroidTable`] and curve layouts.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct PlacementState {
    /// The id the next new cluster gets. Ids are never reused.
    pub next_cluster_id: u32,
    /// Raised by every change that makes a row belong to another partition.
    pub version: u64,
    /// Clusters that may hold rows that belong elsewhere, ascending.
    pub unsettled: Vec<u32>,
    /// When a cluster last left that list (an engine timestamp): in an older
    /// snapshot its rows are still where they were before.
    pub settled_at: u64,
    /// How many rows/vectors the layout was trained or cut on.
    pub trained_on: u64,
}

impl PlacementState {
    /// Record that `cluster` may hold rows that belong elsewhere.
    pub fn mark_unsettled(&mut self, cluster: u32) {
        if let Err(at) = self.unsettled.binary_search(&cluster) {
            self.unsettled.insert(at, cluster);
        }
    }

    /// Record that rows were stored in `clusters` without being routed.
    pub fn rows_arrived(&mut self, clusters: &[u32]) {
        for cluster in clusters {
            self.mark_unsettled(*cluster);
        }
        // A search for misplaced rows that has been through them starts again.
        self.version = self.version.saturating_add(1);
    }

    /// Retain only unsettled cluster ids permitted by `keep`.
    pub fn retain_unsettled(&mut self, keep: &dyn Fn(u32) -> bool) {
        self.unsettled.retain(|id| keep(*id));
    }
}

/// The centroids of one `PARTITION BY VECTOR` table (or vector-subpartitioned
/// partition).
#[derive(Debug, Clone, Default, PartialEq, Serialize, Deserialize)]
pub struct VectorCentroidTable {
    /// The trained points, empty while untrained.
    pub roots: Vec<CentroidNode>,
    /// Shared placement state (must remain the last field for bincode wire compatibility).
    pub state: PlacementState,
}

impl std::ops::Deref for VectorCentroidTable {
    type Target = PlacementState;

    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

impl std::ops::DerefMut for VectorCentroidTable {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.state
    }
}

/// The distance used to compare a vector with a centroid. Inner product ranks
/// unit centroids as cosine does, and unlike it does not send every row to the
/// longest centroid.
fn routing_metric(metric: VectorMetric) -> VectorMetric {
    match metric {
        VectorMetric::Ip => VectorMetric::Cosine,
        other => other,
    }
}

/// `metric`'s distance with NaN (a zero vector under cosine) sorted last.
fn distance(metric: VectorMetric, a: &[f32], b: &[f32]) -> f32 {
    let d = metric.distance(a, b);
    if d.is_nan() {
        f32::INFINITY
    } else {
        d
    }
}

impl CentroidNode {
    fn collect<'a>(&'a self, out: &mut Vec<(u32, &'a [f32])>) {
        match &self.body {
            CentroidBody::Cluster(id) => out.push((*id, &self.centroid)),
            CentroidBody::Split(parts) => parts.iter().for_each(|part| part.collect(out)),
        }
    }

    fn find_mut(&mut self, id: u32) -> Option<&mut CentroidNode> {
        match &self.body {
            CentroidBody::Cluster(own) => return (*own == id).then_some(self),
            CentroidBody::Split(_) => {}
        }
        match &mut self.body {
            CentroidBody::Split(parts) => parts.iter_mut().find_map(|part| part.find_mut(id)),
            CentroidBody::Cluster(_) => None,
        }
    }

    /// This node without the clusters `keep` refuses; `None` when none is left.
    fn retain(self, keep: &dyn Fn(u32) -> bool) -> Option<CentroidNode> {
        match self.body {
            CentroidBody::Cluster(id) => keep(id).then_some(CentroidNode {
                centroid: self.centroid,
                body: CentroidBody::Cluster(id),
            }),
            CentroidBody::Split(parts) => {
                let mut left: Vec<CentroidNode> = parts.into_iter().filter_map(|part| part.retain(keep)).collect();
                match left.len() {
                    0 => None,
                    // The other parts are gone: all that came here goes to this one.
                    1 => left.pop(),
                    _ => Some(CentroidNode {
                        centroid: self.centroid,
                        body: CentroidBody::Split(left),
                    }),
                }
            }
        }
    }
}

impl VectorCentroidTable {
    /// The centroids of a new table with clusters `0..clusters`: none yet.
    pub fn untrained(clusters: u32) -> Self {
        Self {
            roots: Vec::new(),
            state: PlacementState {
                next_cluster_id: clusters,
                ..PlacementState::default()
            },
        }
    }

    /// Has the table been trained?
    pub fn is_trained(&self) -> bool {
        !self.roots.is_empty()
    }

    /// Dimensions of the centroids, 0 while untrained.
    pub fn dim(&self) -> usize {
        self.roots.first().map_or(0, |root| root.centroid.len())
    }

    /// Every trained cluster with its centroid, in tree order.
    pub fn clusters(&self) -> Vec<(u32, &[f32])> {
        let mut out = Vec::new();
        self.roots.iter().for_each(|root| root.collect(&mut out));
        out
    }

    /// The cluster a row with `vector` belongs to. `None` while untrained, and
    /// for a vector of another length.
    pub fn route(&self, metric: VectorMetric, vector: &[f32]) -> Option<u32> {
        if vector.len() != self.dim() || vector.is_empty() {
            return None;
        }
        let metric = routing_metric(metric);
        let mut nodes = &self.roots;
        // Bounded: a tree is as deep as the splits that made it.
        for _ in 0..=u16::MAX {
            let mut best: Option<(f32, &CentroidNode)> = None;
            for node in nodes {
                let d = distance(metric, &node.centroid, vector);
                if best.is_none_or(|(nearest, _)| d < nearest) {
                    best = Some((d, node));
                }
            }
            match best.map(|(_, node)| &node.body) {
                Some(CentroidBody::Cluster(id)) => return Some(*id),
                Some(CentroidBody::Split(parts)) => nodes = parts,
                None => return None,
            }
        }
        None
    }

    /// The clusters in the order a search for the neighbours of `query` reads
    /// them: the one [`Self::route`] names, then the others nearest first.
    /// Empty when the centroids say nothing about `query`.
    pub fn by_distance(&self, metric: VectorMetric, query: &[f32]) -> Vec<u32> {
        let Some(home) = self.route(metric, query) else {
            return Vec::new();
        };
        let metric = routing_metric(metric);
        let mut ranked: Vec<(bool, f32, u32)> = self
            .clusters()
            .into_iter()
            .map(|(id, centroid)| (id != home, distance(metric, centroid, query), id))
            .collect();
        ranked.sort_by(|a, b| a.0.cmp(&b.0).then(a.1.total_cmp(&b.1)).then(a.2.cmp(&b.2)));
        ranked.into_iter().map(|(_, _, id)| id).collect()
    }

    /// Record that `cluster` was split: its rows now belong to it or to the
    /// new cluster `added`. `false` when there is no such trained cluster.
    pub fn split(&mut self, cluster: u32, kept_centroid: Vec<f32>, added: u32, added_centroid: Vec<f32>) -> bool {
        let Some(node) = self.roots.iter_mut().find_map(|root| root.find_mut(cluster)) else {
            return false;
        };
        node.body = CentroidBody::Split(vec![
            CentroidNode {
                centroid: kept_centroid,
                body: CentroidBody::Cluster(cluster),
            },
            CentroidNode {
                centroid: added_centroid,
                body: CentroidBody::Cluster(added),
            },
        ]);
        self.next_cluster_id = self.next_cluster_id.max(added.saturating_add(1));
        self.version = self.version.saturating_add(1);
        self.mark_unsettled(cluster);
        true
    }

    /// Replace the trained points by `centroids`, made from `trained_on` vectors,
    /// for the clusters `ids` (ascending, at least as many). Each cluster that
    /// had a point gets the nearest new one, so that few rows have to move.
    pub fn retrain(&mut self, metric: VectorMetric, centroids: Vec<Vec<f32>>, ids: &[u32], trained_on: u64) {
        let metric = routing_metric(metric);
        let mut points: Vec<Option<Vec<f32>>> = centroids.into_iter().map(Some).collect();
        let mut roots: Vec<(u32, Vec<f32>)> = Vec::with_capacity(points.len());
        for (cluster, old) in self.clusters().into_iter().filter(|(id, _)| ids.contains(id)) {
            let nearest = points
                .iter_mut()
                .filter_map(|slot| {
                    let gap = distance(metric, slot.as_deref()?, old);
                    Some((gap, slot))
                })
                .min_by(|a, b| a.0.total_cmp(&b.0));
            if let Some(point) = nearest.and_then(|(_, slot)| slot.take()) {
                roots.push((cluster, point));
            }
        }
        let had_points = self.is_trained();
        let free: Vec<u32> = ids
            .iter()
            .copied()
            .filter(|id| !roots.iter().any(|(taken, _)| taken == id))
            .collect();
        roots.extend(free.into_iter().zip(points.into_iter().flatten()));
        roots.sort_by_key(|(id, _)| *id);
        self.roots = roots
            .into_iter()
            .map(|(id, centroid)| CentroidNode {
                centroid,
                body: CentroidBody::Cluster(id),
            })
            .collect();
        self.version = self.version.saturating_add(1);
        self.trained_on = trained_on;
        // Until the first training every row went to the lowest cluster.
        let holders = if had_points { ids } else { ids.get(..1).unwrap_or(ids) };
        for id in holders {
            self.mark_unsettled(*id);
        }
    }

    /// This table without the clusters `keep` refuses (their partition was
    /// dropped or detached): their neighbours take over.
    pub fn retain(self, keep: &dyn Fn(u32) -> bool) -> Self {
        let mut state = self.state;
        state.retain_unsettled(keep);
        Self {
            roots: self.roots.into_iter().filter_map(|root| root.retain(keep)).collect(),
            state,
        }
    }
}

/// `[1, 2.5, 3]` as a vector that can be placed: at least one element, all finite.
pub fn parse_vector_text(text: &str) -> Option<Vec<f32>> {
    crate::types::parse_vector_text(text).filter(|v| !v.is_empty() && v.iter().all(|x| x.is_finite()))
}

fn normalize(vector: &mut [f32]) {
    let norm = vector.iter().map(|x| x * x).sum::<f32>().sqrt();
    if norm > f32::MIN_POSITIVE {
        for x in vector.iter_mut() {
            *x /= norm;
        }
    }
}

/// A small deterministic generator: the same rows always give the same clusters.
struct Seeded(u64);

impl Seeded {
    /// The next number in `0.0..1.0` (splitmix64).
    fn unit(&mut self) -> f64 {
        self.0 = self.0.wrapping_add(0x9e37_79b9_7f4a_7c15);
        let mut z = self.0;
        z = (z ^ (z >> 30)).wrapping_mul(0xbf58_476d_1ce4_e5b9);
        z = (z ^ (z >> 27)).wrapping_mul(0x94d0_49bb_1331_11eb);
        ((z ^ (z >> 31)) >> 11) as f64 / (1u64 << 53) as f64
    }
}

/// Bound on the work of one training run, in vector components compared.
const MAX_TRAINING_WORK: usize = 4_000_000_000;

/// How many vectors to train `clusters` centroids of `dim` dimensions on.
pub fn training_sample_size(clusters: usize, dim: usize) -> usize {
    let per_vector = clusters.max(1).saturating_mul(dim.max(1)).saturating_mul(KMEANS_ROUNDS);
    let affordable = MAX_TRAINING_WORK / per_vector.max(1);
    clusters
        .saturating_mul(256)
        .min(affordable)
        .max(clusters.saturating_mul(16))
}

/// Rounds of k-means a training run makes at most.
const KMEANS_ROUNDS: usize = 12;

/// `clusters` centroids for `vectors` (all of one length), or fewer when there
/// are fewer distinct vectors. See [`Training`].
pub fn train_kmeans(vectors: &[&[f32]], clusters: usize, metric: VectorMetric) -> Vec<Vec<f32>> {
    let mut training = Training::new(vectors.to_vec(), clusters, metric);
    training.go_on(&mut || false);
    training.centroids
}

/// Looking for `clusters` centroids of some vectors: k-means++ seeding, then k-means.
/// Deterministic, and in steps ([`Self::go_on`]), so that it can be interrupted.
pub struct Training<P> {
    metric: VectorMetric,
    points: Vec<P>,
    clusters: usize,
    random: Seeded,
    /// How far each point is from the centroids chosen so far.
    gap: Vec<f32>,
    centroids: Vec<Vec<f32>>,
    /// The point the next centroid is made of, until there are enough.
    seed: Option<usize>,
    /// The centroid each point was nearest to when it was last looked at.
    owner: Vec<usize>,
    round: usize,
    /// The next point of this round, and what the points before it came to.
    at: usize,
    changed: bool,
    sums: Vec<Vec<f64>>,
    counts: Vec<u64>,
}

impl<P: AsRef<[f32]>> Training<P> {
    /// Nothing is done yet. Only the vectors as long as the first are used.
    pub fn new(mut points: Vec<P>, clusters: usize, metric: VectorMetric) -> Self {
        let dim = points.first().map_or(0, |point| point.as_ref().len());
        points.retain(|point| dim > 0 && point.as_ref().len() == dim);
        let mut random = Seeded(points.len() as u64);
        let first = (random.unit() * points.len() as f64) as usize;
        let first = if first < points.len() { first } else { 0 };
        Self {
            metric: routing_metric(metric),
            clusters,
            random,
            gap: vec![f32::INFINITY; points.len()],
            centroids: Vec::with_capacity(clusters.min(points.len())),
            seed: (first < points.len() && clusters > 0).then_some(first),
            owner: vec![usize::MAX; points.len()],
            round: 0,
            at: 0,
            changed: false,
            sums: Vec::new(),
            counts: Vec::new(),
            points,
        }
    }

    /// Go on, at least one step, until `stop` says so after a step. `true`: it is finished.
    pub fn go_on(&mut self, stop: &mut dyn FnMut() -> bool) -> bool {
        while let Some(seed) = self.seed {
            self.add_centroid(seed);
            if stop() {
                return false;
            }
        }
        while self.round < KMEANS_ROUNDS {
            if self.at == 0 {
                let dim = self.centroids.first().map_or(0, Vec::len);
                self.changed = false;
                self.sums = vec![vec![0.0_f64; dim]; self.centroids.len()];
                self.counts = vec![0_u64; self.centroids.len()];
            }
            while let (Some(point), Some(owner)) = (self.points.get(self.at), self.owner.get_mut(self.at)) {
                let point = point.as_ref();
                let nearest = nearest_index(&self.centroids, point, self.metric);
                self.changed |= *owner != nearest;
                *owner = nearest;
                if let (Some(sum), Some(count)) = (self.sums.get_mut(nearest), self.counts.get_mut(nearest)) {
                    *count += 1;
                    sum.iter_mut().zip(point).for_each(|(s, x)| *s += f64::from(*x));
                }
                self.at += 1;
                if stop() {
                    return false;
                }
            }
            self.end_round();
        }
        true
    }

    /// The centroids found. As many as it has, when it is not finished.
    pub fn centroids(&self) -> &[Vec<f32>] {
        &self.centroids
    }

    /// One centroid more, of the point `seed`, and the choice of the next: a point far from
    /// those chosen so far.
    fn add_centroid(&mut self, seed: usize) {
        self.seed = None;
        let Some(point) = self.points.get(seed) else {
            return;
        };
        let mut centroid = point.as_ref().to_vec();
        if self.metric == VectorMetric::Cosine {
            normalize(&mut centroid);
        }
        let mut weight = 0.0_f64;
        for (gap, point) in self.gap.iter_mut().zip(&self.points) {
            *gap = gap.min(distance(self.metric, &centroid, point.as_ref()).max(0.0));
            if gap.is_finite() {
                weight += f64::from(*gap) * f64::from(*gap);
            }
        }
        self.centroids.push(centroid);
        // No weight left: every point equals a centroid, more would be copies.
        if self.centroids.len() >= self.clusters || weight <= 1e-12 {
            return;
        }
        let mut pick = self.random.unit() * weight;
        for (at, gap) in self.gap.iter().enumerate() {
            if gap.is_finite() && *gap > 0.0 {
                self.seed = Some(at);
                pick -= f64::from(*gap) * f64::from(*gap);
                if pick <= 0.0 {
                    break;
                }
            }
        }
    }

    /// Every point was looked at: move the centroids to the middle of theirs.
    fn end_round(&mut self) {
        self.at = 0;
        self.round += 1;
        if !self.changed {
            self.round = KMEANS_ROUNDS;
            return;
        }
        for ((centroid, sum), count) in self.centroids.iter_mut().zip(&self.sums).zip(&self.counts) {
            // A centroid nothing is nearest to stays where its seed put it.
            if *count > 0 {
                *centroid = sum.iter().map(|s| (*s / *count as f64) as f32).collect();
                if self.metric == VectorMetric::Cosine {
                    normalize(centroid);
                }
            }
        }
    }
}

fn nearest_index(centroids: &[Vec<f32>], point: &[f32], metric: VectorMetric) -> usize {
    let mut best = (f32::INFINITY, 0);
    for (index, centroid) in centroids.iter().enumerate() {
        let d = distance(metric, centroid, point);
        if d < best.0 {
            best = (d, index);
        }
    }
    best.1
}

/// The two centroids to split a cluster holding `vectors` into. `None` when
/// they all fall on one side (one distinct vector, for example).
pub fn train_split(vectors: &[&[f32]], metric: VectorMetric) -> Option<(Vec<f32>, Vec<f32>)> {
    let centroids = train_kmeans(vectors, 2, metric);
    let metric = routing_metric(metric);
    let on_second = vectors
        .iter()
        .filter(|v| nearest_index(&centroids, v, metric) == 1)
        .count();
    if on_second == 0 || on_second == vectors.len() {
        return None;
    }
    let mut pair = centroids.into_iter();
    Some((pair.next()?, pair.next()?))
}

#[cfg(test)]
#[allow(clippy::unwrap_used, clippy::expect_used, clippy::panic, clippy::indexing_slicing)]
mod tests {
    use super::*;

    fn refs(vectors: &[Vec<f32>]) -> Vec<&[f32]> {
        vectors.iter().map(Vec::as_slice).collect()
    }

    /// `n` vectors around each unit axis of `dim` dimensions.
    fn around_axes(dim: usize, n: usize) -> Vec<Vec<f32>> {
        let mut random = Seeded(7);
        (0..dim * n)
            .map(|i| {
                (0..dim)
                    .map(|d| if d == i % dim { 1.0 } else { random.unit() as f32 * 0.1 })
                    .collect()
            })
            .collect()
    }

    fn trained(centroids: Vec<Vec<f32>>) -> VectorCentroidTable {
        let next_cluster_id = centroids.len() as u32;
        VectorCentroidTable {
            roots: centroids
                .into_iter()
                .enumerate()
                .map(|(id, centroid)| CentroidNode {
                    centroid,
                    body: CentroidBody::Cluster(id as u32),
                })
                .collect(),
            state: PlacementState {
                next_cluster_id,
                ..PlacementState::default()
            },
        }
    }

    #[test]
    fn training_finds_separate_groups_and_repeats_exactly() {
        for metric in [VectorMetric::Cosine, VectorMetric::L2, VectorMetric::Ip] {
            let vectors = around_axes(6, 20);
            let centroids = train_kmeans(&refs(&vectors), 6, metric);
            assert_eq!(centroids.len(), 6, "{metric:?}");
            assert_eq!(centroids, train_kmeans(&refs(&vectors), 6, metric), "{metric:?}");
            let table = trained(centroids);
            let homes: Vec<u32> = vectors.iter().map(|v| table.route(metric, v).unwrap()).collect();
            for (i, home) in homes.iter().enumerate() {
                assert_eq!(*home, homes[i % 6], "{metric:?}: vector {i} left its group");
            }
            let distinct: std::collections::HashSet<_> = homes[..6].iter().collect();
            assert_eq!(distinct.len(), 6, "{metric:?}");
        }
    }

    #[test]
    fn an_interrupted_training_goes_on_where_it_was() {
        for metric in [VectorMetric::Cosine, VectorMetric::L2] {
            let vectors = around_axes(6, 20);
            let mut training = Training::new(vectors.clone(), 6, metric);
            let mut slices = 1;
            while !training.go_on(&mut || true) {
                slices += 1;
                assert!(slices < 6 + 120 * KMEANS_ROUNDS + 2, "{metric:?}: no progress");
            }
            assert!(slices > 120, "{metric:?}: a slice is one step");
            assert_eq!(
                training.centroids(),
                train_kmeans(&refs(&vectors), 6, metric),
                "{metric:?}"
            );
            assert!(training.go_on(&mut || true), "it stays finished");
        }
    }

    #[test]
    fn long_vectors_do_not_attract_every_row_under_inner_product() {
        let mut vectors = around_axes(4, 10);
        vectors[0].iter_mut().for_each(|x| *x *= 1000.0);
        let table = trained(train_kmeans(&refs(&vectors), 4, VectorMetric::Ip));
        let homes: std::collections::HashSet<u32> = vectors
            .iter()
            .map(|v| table.route(VectorMetric::Ip, v).unwrap())
            .collect();
        assert_eq!(homes.len(), 4);
    }

    #[test]
    fn odd_inputs_train_without_copies_or_panics() {
        assert_eq!(train_kmeans(&[], 4, VectorMetric::L2).len(), 0);
        let same = vec![vec![1.0_f32, 2.0]; 9];
        assert_eq!(train_kmeans(&refs(&same), 4, VectorMetric::L2).len(), 1);
        assert!(train_split(&refs(&same), VectorMetric::L2).is_none());
        let zeros = vec![vec![0.0_f32; 3]; 5];
        assert_ne!(train_kmeans(&refs(&zeros), 2, VectorMetric::Cosine).len(), 0);
        assert!(train_split(&refs(&zeros), VectorMetric::Cosine).is_none());
        assert_eq!(train_kmeans(&refs(&around_axes(3, 1)), 8, VectorMetric::L2).len(), 3);
    }

    #[test]
    fn a_split_moves_no_row_of_another_cluster() {
        let mut table = trained(vec![vec![0.0, 0.0], vec![10.0, 0.0]]);
        let metric = VectorMetric::L2;
        // Cluster 0 is split into parts around (0,0) and (4,0): the point (5.2,0)
        // is nearer to the new part than to cluster 1, and still belongs to 1.
        assert_eq!(table.route(metric, &[5.2, 0.0]), Some(1));
        assert!(table.split(0, vec![0.0, 0.0], 2, vec![4.0, 0.0]));
        assert_eq!(table.route(metric, &[5.2, 0.0]), Some(1));
        assert_eq!(table.route(metric, &[4.5, 0.0]), Some(2));
        assert_eq!(table.route(metric, &[1.0, 0.0]), Some(0));
        assert_eq!(table.unsettled, vec![0]);
        assert_eq!(table.next_cluster_id, 3);
        assert!(!table.split(9, vec![], 10, vec![]));
        // The cluster that holds the query's own neighbourhood is read first.
        assert_eq!(table.by_distance(metric, &[5.2, 0.0]), vec![1, 2, 0]);
        assert_eq!(table.by_distance(metric, &[0.1, 0.0]), vec![0, 2, 1]);
    }

    #[test]
    fn retraining_keeps_clusters_where_they_were() {
        let metric = VectorMetric::L2;
        let mut table = VectorCentroidTable::untrained(4);
        table.retrain(metric, vec![vec![0.0], vec![10.0], vec![20.0]], &[0, 1, 2, 3], 3);
        assert_eq!((table.version, table.trained_on), (1, 3));
        // All rows were in the lowest cluster; the fourth cluster has no point.
        assert_eq!(table.unsettled, vec![0]);
        assert_eq!(table.clusters().len(), 3);
        table.unsettled.clear();
        table.retrain(
            metric,
            vec![vec![21.0], vec![1.0], vec![50.0], vec![11.0]],
            &[0, 1, 2, 3],
            9,
        );
        let homes: Vec<_> = [1.0, 11.0, 21.0, 50.0]
            .iter()
            .map(|x| table.route(metric, &[*x]).unwrap())
            .collect();
        assert_eq!(homes, vec![0, 1, 2, 3]);
        assert_eq!(table.unsettled, vec![0, 1, 2, 3]);
        assert_eq!(table.version, 2);
    }

    #[test]
    fn dropped_clusters_leave_their_rows_to_the_neighbours() {
        let metric = VectorMetric::L2;
        let mut table = trained(vec![vec![0.0], vec![10.0], vec![20.0]]);
        assert!(table.split(1, vec![9.0], 3, vec![12.0]));
        let without_3 = table.clone().retain(&|id| id != 3);
        assert_eq!(without_3.route(metric, &[12.0]), Some(1));
        let without_1_and_3 = table.clone().retain(&|id| id != 1 && id != 3);
        assert_eq!(without_1_and_3.route(metric, &[12.0]), Some(2));
        assert_eq!(without_1_and_3.unsettled, Vec::<u32>::new());
        assert!(!table.retain(&|_| false).is_trained());
    }

    #[test]
    fn an_untrained_table_and_a_vector_of_another_length_name_no_cluster() {
        let table = VectorCentroidTable::untrained(4);
        assert_eq!(table.route(VectorMetric::L2, &[1.0]), None);
        assert_eq!(table.by_distance(VectorMetric::L2, &[1.0]).len(), 0);
        let table = trained(vec![vec![1.0, 0.0]]);
        assert_eq!(table.route(VectorMetric::L2, &[1.0]), None);
        assert_eq!(table.route(VectorMetric::L2, &[]), None);
    }

    #[test]
    fn vector_text() {
        assert_eq!(parse_vector_text(" [1, 2.5,-3] "), Some(vec![1.0, 2.5, -3.0]));
        for bad in ["", "[]", "[1,,2]", "[1,a]", "[1,2", "[NaN]"] {
            assert_eq!(parse_vector_text(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_training_sample_stays_affordable() {
        assert_eq!(training_sample_size(8, 16), 2048);
        assert_eq!(training_sample_size(1000, 1536), 16_000);
        assert!(training_sample_size(64, 1536) >= 1024);
    }

    #[test]
    fn placement_state_preserves_vector_centroids_golden_bytes() {
        const GOLDEN_CENTROIDS_V1: &[u8] = &[
            0x01, 0x01, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x80, 0x3f, 0x00, 0x00, 0x00,
            0x40, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x02, 0x00, 0x00,
            0x00, 0x03, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x01, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x2a, 0x00, 0x00,
            0x00, 0x00, 0x00, 0x00, 0x00, 0x64, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00,
            0x00,
        ];
        let table = VectorCentroidTable {
            roots: vec![CentroidNode {
                centroid: vec![1.0, 2.0],
                body: CentroidBody::Cluster(0),
            }],
            state: PlacementState {
                next_cluster_id: 2,
                version: 3,
                unsettled: vec![0],
                settled_at: 42,
                trained_on: 100,
            },
        };
        let mut encoded = vec![1u8];
        encoded.extend(bincode::serialize(&table).unwrap());
        assert_eq!(encoded.as_slice(), GOLDEN_CENTROIDS_V1);
        let decoded: VectorCentroidTable = bincode::deserialize(&GOLDEN_CENTROIDS_V1[1..]).unwrap();
        assert_eq!(decoded, table);
    }
}
