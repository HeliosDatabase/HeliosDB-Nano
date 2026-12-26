//! Clean-room space-filling curve layout (`PARTITION BY HILBERT` / `ZORDER`).
//!
//! Pure-Rust curve arithmetic, sample-learned column cuts, flat depth-capped
//! layout trees, layout-derived 256-bit axis zone bitmaps, and sound multi-column
//! pruning. Contains zero storage-engine or RocksDB dependencies.

use std::cmp::Ordering;
use std::collections::{HashMap, HashSet};

use serde::{Deserialize, Deserializer, Serialize, Serializer};

use crate::sql::partition::{ColumnRestriction, KeyDatum, PartitionStrategy};
use crate::storage::partition_vector::PlacementState;

/// Hard maximum layout tree depth (`R-5`). Same-axis `Split` chains auto-balance
/// with zero row movement; alternating-axis chains reaching this depth flatten a
/// shallow subtree into one [`CurveGrid`].
pub const MAX_TREE_DEPTH: usize = 16;

/// Depth at which an over-deep alternating-axis subtree is flattened into a grid.
const FLATTEN_TARGET_DEPTH: usize = 12;

/// Maximum UTF-8 / byte prefix length stored inside a [`Cut`] (`B2`, `R-26`).
pub const MAX_CUT_BYTES: usize = 32;

/// Space-filling curve family.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum CurveKind {
    Hilbert,
    Zorder,
}

impl CurveKind {
    /// Map a partition strategy to its curve kind, if any.
    pub fn from_strategy(strategy: PartitionStrategy) -> Option<Self> {
        match strategy {
            PartitionStrategy::Hilbert => Some(Self::Hilbert),
            PartitionStrategy::Zorder => Some(Self::Zorder),
            _ => None,
        }
    }

    /// Canonical lowercase label for system views.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Hilbert => "hilbert",
            Self::Zorder => "zorder",
        }
    }

    /// Encode `coords` (`d = coords.len()` in `2..=4`, `bits` in `1..=8`,
    /// `first_axis` in `0..d`) into a curve index in `0..(1 << (d * bits))`.
    ///
    /// Bit `d * bits - 1` of the returned index always equals bit `bits - 1`
    /// of `coords[first_axis]` (top-bit rule).
    pub fn encode(self, coords: &[u32], bits: u8, first_axis: u8) -> u64 {
        let d = coords.len();
        if !(2..=4).contains(&d) || !(1..=8).contains(&bits) {
            return 0;
        }
        let b = usize::from(bits);
        let first = usize::from(first_axis) % d;
        let mask = (1u32 << b) - 1;
        let mut x = [0u32; 4];
        for (j, slot) in x.iter_mut().take(d).enumerate() {
            *slot = coords.get((first + j) % d).copied().unwrap_or(0) & mask;
        }
        if self == Self::Hilbert {
            if let Some(slice) = x.get_mut(..d) {
                hilbert_axes_to_transpose(slice, b);
            }
        }
        x.get(..d).map_or(0, |slice| interleave_msb(slice, b))
    }

    /// Inverse of [`Self::encode`]. Returns coordinates `[0..dims]` in the first
    /// `dims` slots of the fixed `[u32; 4]` array.
    pub fn decode(self, index: u64, dims: usize, bits: u8, first_axis: u8) -> [u32; 4] {
        let mut out = [0u32; 4];
        if !(2..=4).contains(&dims) || !(1..=8).contains(&bits) {
            return out;
        }
        let b = usize::from(bits);
        let first = usize::from(first_axis) % dims;
        let mut x = uninterleave_msb(index, dims, b);
        if self == Self::Hilbert {
            if let Some(slice) = x.get_mut(..dims) {
                hilbert_transpose_to_axes(slice, b);
            }
        }
        for (j, &val) in x.iter().take(dims).enumerate() {
            if let Some(slot) = out.get_mut((first + j) % dims) {
                *slot = val;
            }
        }
        out
    }
}

/// Interleave `d` `b`-bit coordinates MSB-first so bit `d * b - 1` comes from `x[0]`.
fn interleave_msb(x: &[u32], b: usize) -> u64 {
    let mut idx = 0u64;
    for bit in (0..b).rev() {
        for &coord in x {
            idx = (idx << 1) | u64::from((coord >> bit) & 1);
        }
    }
    idx
}

/// Unpack `d` `b`-bit coordinates from an MSB-first interleaved curve index.
fn uninterleave_msb(index: u64, d: usize, b: usize) -> [u32; 4] {
    let mut x = [0u32; 4];
    let mut shift = d * b;
    for bit in (0..b).rev() {
        for slot in x.iter_mut().take(d) {
            shift -= 1;
            let bval = u32::try_from((index >> shift) & 1).unwrap_or(0);
            *slot |= bval << bit;
        }
    }
    x
}

/// Skilling (2004) axes-to-transpose transform in `dims` dimensions, `bits` bits/axis.
/// Preserves the top bit `bits - 1` of `axes[0]`.
fn hilbert_axes_to_transpose(axes: &mut [u32], bits: usize) {
    let dims = axes.len();
    let top_bit = 1u32 << (bits - 1);
    let mut step = top_bit;
    while step > 1 {
        let mask = step - 1;
        for idx in 0..dims {
            let cur = axes.get(idx).copied().unwrap_or(0);
            if (cur & step) != 0 {
                if let Some(first) = axes.first_mut() {
                    *first ^= mask;
                }
            } else {
                let first_val = axes.first().copied().unwrap_or(0);
                let swap = (first_val ^ cur) & mask;
                if let Some(first) = axes.first_mut() {
                    *first ^= swap;
                }
                if let Some(slot) = axes.get_mut(idx) {
                    *slot ^= swap;
                }
            }
        }
        step >>= 1;
    }
    for idx in 1..dims {
        let prev = axes.get(idx - 1).copied().unwrap_or(0);
        if let Some(cur) = axes.get_mut(idx) {
            *cur ^= prev;
        }
    }
    let mut gray_xor = 0u32;
    let mut probe = top_bit;
    while probe > 1 {
        let last = axes.get(dims - 1).copied().unwrap_or(0);
        if (last & probe) != 0 {
            gray_xor ^= probe - 1;
        }
        probe >>= 1;
    }
    for slot in axes.iter_mut() {
        *slot ^= gray_xor;
    }
}

/// Skilling (2004) transpose-to-axes inverse transform.
fn hilbert_transpose_to_axes(axes: &mut [u32], bits: usize) {
    let dims = axes.len();
    let limit = 1u32 << bits;
    let gray_xor = axes.get(dims - 1).copied().unwrap_or(0) >> 1;
    for idx in (1..dims).rev() {
        let prev = axes.get(idx - 1).copied().unwrap_or(0);
        if let Some(cur) = axes.get_mut(idx) {
            *cur ^= prev;
        }
    }
    if let Some(first) = axes.first_mut() {
        *first ^= gray_xor;
    }
    let mut step = 2u32;
    while step < limit {
        let mask = step - 1;
        for idx in (0..dims).rev() {
            let cur = axes.get(idx).copied().unwrap_or(0);
            if (cur & step) != 0 {
                if let Some(first) = axes.first_mut() {
                    *first ^= mask;
                }
            } else {
                let first_val = axes.first().copied().unwrap_or(0);
                let swap = (first_val ^ cur) & mask;
                if let Some(first) = axes.first_mut() {
                    *first ^= swap;
                }
                if let Some(slot) = axes.get_mut(idx) {
                    *slot ^= swap;
                }
            }
        }
        step <<= 1;
    }
}

/// Normalize float `-0.0 -> +0.0` and any `NaN -> f64::NAN`.
pub fn normalize_datum(datum: KeyDatum) -> KeyDatum {
    match datum {
        KeyDatum::Float(0.0) => KeyDatum::Float(0.0),
        KeyDatum::Float(f) if f.is_nan() => KeyDatum::Float(f64::NAN),
        other => other,
    }
}

/// Total order on [`KeyDatum`] with normalized `-0.0 == +0.0` and `NaN == NaN > +Inf`.
pub fn cmp_datum(a: &KeyDatum, b: &KeyDatum) -> Ordering {
    match (a, b) {
        (KeyDatum::Float(fa), KeyDatum::Float(fb)) => {
            let na = if *fa == 0.0 {
                0.0
            } else if fa.is_nan() {
                f64::NAN
            } else {
                *fa
            };
            let nb = if *fb == 0.0 {
                0.0
            } else if fb.is_nan() {
                f64::NAN
            } else {
                *fb
            };
            na.total_cmp(&nb)
        }
        _ => a.total_cmp(b),
    }
}

/// One cut dividing a column's domain into cells.
///
/// - `after == false`: "from `value` on" (`x >= value` passes the cut).
/// - `after == true`: "past `value`" (`x > value` passes the cut).
#[derive(Debug, Clone, PartialEq)]
pub struct Cut {
    pub value: KeyDatum,
    pub after: bool,
}

impl Cut {
    /// True when `x` lies at or past this cut boundary.
    pub fn is_at_or_before(&self, x: &KeyDatum) -> bool {
        match cmp_datum(x, &self.value) {
            Ordering::Greater => true,
            Ordering::Equal => !self.after,
            Ordering::Less => false,
        }
    }
}

/// Total order on [`Cut`]: ascending by value, with `after = false` before `after = true`.
pub fn cmp_cut(a: &Cut, b: &Cut) -> Ordering {
    cmp_datum(&a.value, &b.value).then(a.after.cmp(&b.after))
}

/// Private mirror enum for [`Cut`] serialization without `deserialize_any` (`B3`).
#[derive(Serialize)]
enum CutValueSer<'a> {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    NumericText(String),
    Text(&'a str),
    Bytes(&'a [u8]),
    Date(i32),
    Timestamp(i64),
    Time(i64),
    Uuid([u8; 16]),
}

#[derive(Deserialize)]
enum CutValueDe {
    Null,
    Bool(bool),
    Int(i64),
    Float(f64),
    NumericText(String),
    Text(String),
    Bytes(Vec<u8>),
    Date(i32),
    Timestamp(i64),
    Time(i64),
    Uuid([u8; 16]),
}

impl Serialize for Cut {
    fn serialize<S: Serializer>(&self, serializer: S) -> Result<S::Ok, S::Error> {
        let value = match &self.value {
            KeyDatum::Null => CutValueSer::Null,
            KeyDatum::Bool(v) => CutValueSer::Bool(*v),
            KeyDatum::Int(v) => CutValueSer::Int(*v),
            KeyDatum::Float(v) => CutValueSer::Float(*v),
            KeyDatum::Numeric(d) => CutValueSer::NumericText(d.to_string()),
            KeyDatum::Text(s) => CutValueSer::Text(s.as_str()),
            KeyDatum::Bytes(b) => CutValueSer::Bytes(b.as_slice()),
            KeyDatum::Date(d) => CutValueSer::Date(*d),
            KeyDatum::Timestamp(ts) => CutValueSer::Timestamp(*ts),
            KeyDatum::Time(t) => CutValueSer::Time(*t),
            KeyDatum::Uuid(u) => CutValueSer::Uuid(*u),
        };
        (value, self.after).serialize(serializer)
    }
}

impl<'de> Deserialize<'de> for Cut {
    fn deserialize<D: Deserializer<'de>>(deserializer: D) -> Result<Self, D::Error> {
        let (raw, after) = <(CutValueDe, bool)>::deserialize(deserializer)?;
        let value = match raw {
            CutValueDe::Null => KeyDatum::Null,
            CutValueDe::Bool(v) => KeyDatum::Bool(v),
            CutValueDe::Int(v) => KeyDatum::Int(v),
            CutValueDe::Float(v) => KeyDatum::Float(v),
            CutValueDe::NumericText(s) => {
                let d = s.parse::<rust_decimal::Decimal>().map_err(serde::de::Error::custom)?;
                KeyDatum::Numeric(d)
            }
            CutValueDe::Text(s) => KeyDatum::Text(s),
            CutValueDe::Bytes(b) => KeyDatum::Bytes(b),
            CutValueDe::Date(d) => KeyDatum::Date(d),
            CutValueDe::Timestamp(ts) => KeyDatum::Timestamp(ts),
            CutValueDe::Time(t) => KeyDatum::Time(t),
            CutValueDe::Uuid(u) => KeyDatum::Uuid(u),
        };
        Ok(Self { value, after })
    }
}

/// Shorten `Text` / `Bytes` cuts to [`MAX_CUT_BYTES`] on a valid UTF-8 boundary
/// (MSRV 1.88 compatible) and normalize floats.
pub fn shorten_datum(datum: KeyDatum) -> KeyDatum {
    match normalize_datum(datum) {
        KeyDatum::Text(mut s) => {
            if s.len() > MAX_CUT_BYTES {
                let mut end = MAX_CUT_BYTES;
                while !s.is_char_boundary(end) {
                    end -= 1;
                }
                s.truncate(end);
            }
            KeyDatum::Text(s)
        }
        KeyDatum::Bytes(mut b) => {
            if b.len() > MAX_CUT_BYTES {
                b.truncate(MAX_CUT_BYTES);
            }
            KeyDatum::Bytes(b)
        }
        other => other,
    }
}

/// Shorten, sort, and deduplicate cuts (`R-26`).
pub fn finalize_cuts(cuts: &mut Vec<Cut>) {
    for cut in cuts.iter_mut() {
        let val = std::mem::replace(&mut cut.value, KeyDatum::Null);
        cut.value = shorten_datum(val);
    }
    cuts.sort_by(cmp_cut);
    cuts.dedup_by(|a, b| cmp_cut(a, b) == Ordering::Equal);
}

/// Cell index of `x` in `0..=cuts.len()`.
pub fn cell_of(cuts: &[Cut], x: &KeyDatum) -> usize {
    cuts.partition_point(|c| c.is_at_or_before(x))
}

/// Coordinate in `0..(1 << bits)` for `value` given `cuts` (`cuts.len() < (1 << bits)`).
pub fn coord_of(cuts: &[Cut], value: &KeyDatum, bits: u8) -> u32 {
    let cells = cuts.len() + 1;
    let cell = cell_of(cuts, value);
    let raw = (cell << usize::from(bits)) / cells;
    let max_coord = (1u32 << u32::from(bits)) - 1;
    u32::try_from(raw).unwrap_or(max_coord).min(max_coord)
}

/// Bits per axis (`2..=8`) for `clusters` partitions across `dims` columns (`dims * b <= 32`).
pub fn bits_per_axis(clusters: usize, dims: usize) -> u8 {
    let k = clusters.max(2);
    let ceil_log2_k = (usize::BITS - (k - 1).leading_zeros()) as usize;
    let b = (ceil_log2_k + 6).div_ceil(dims.max(1)).clamp(2, 8);
    u8::try_from(b).unwrap_or(8)
}

/// Build strictly ascending cuts from a sample of column values (`cuts.len() < (1 << bits)`).
pub fn cuts_from_sample(sample: &[KeyDatum], bits: u8) -> Vec<Cut> {
    if sample.is_empty() {
        return Vec::new();
    }
    let b = bits.clamp(1, 8);
    let max_cells = 1usize << usize::from(b);
    let max_cuts = max_cells - 1;

    let mut sorted: Vec<KeyDatum> = sample.iter().cloned().map(normalize_datum).collect();
    sorted.sort_by(cmp_datum);

    let mut runs: Vec<(KeyDatum, usize)> = Vec::new();
    for val in sorted {
        match runs.last_mut() {
            Some((prev, count)) if cmp_datum(prev, &val) == Ordering::Equal => *count += 1,
            _ => runs.push((val, 1)),
        }
    }
    if runs.len() <= 1 {
        return Vec::new();
    }

    let needed_small: usize = runs
        .iter()
        .map(|(v, _)| if matches!(v, KeyDatum::Null) { 1 } else { 2 })
        .sum();
    let small_limit = 1usize << usize::from(b.saturating_sub(1));

    let mut cuts = Vec::with_capacity(max_cuts);
    if runs.len() <= small_limit && needed_small <= max_cuts {
        for (val, _) in runs {
            if matches!(val, KeyDatum::Null) {
                cuts.push(Cut {
                    value: KeyDatum::Null,
                    after: true,
                });
            } else {
                cuts.push(Cut {
                    value: val.clone(),
                    after: false,
                });
                cuts.push(Cut {
                    value: val,
                    after: true,
                });
            }
        }
        finalize_cuts(&mut cuts);
        cuts.truncate(max_cuts);
        return cuts;
    }

    // Equal-share cuts, isolating NULL/NaN endpoints and giving heavy values their own cell when budget allows.
    let has_null = runs.first().is_some_and(|(v, _)| matches!(v, KeyDatum::Null));
    let has_nan = runs
        .last()
        .is_some_and(|(v, _)| matches!(v, KeyDatum::Float(f) if f.is_nan()));
    if has_null && cuts.len() < max_cuts {
        cuts.push(Cut {
            value: KeyDatum::Null,
            after: true,
        });
    }
    let loop_max_cuts = max_cuts.saturating_sub(usize::from(has_nan && max_cuts >= 2));

    let n = sample.len();
    let mut prefix = Vec::with_capacity(runs.len());
    let mut acc = 0usize;
    for (_, count) in &runs {
        let start = acc;
        acc += *count;
        prefix.push((start, acc));
    }

    let mut k = 1usize;
    while k < max_cells && cuts.len() < loop_max_cuts {
        let pos = (k * n) / max_cells;
        let run_idx = prefix.partition_point(|&(_, end)| end <= pos).min(runs.len() - 1);
        let Some((val, run_len)) = runs.get(run_idx) else {
            break;
        };
        let (run_start, run_end) = prefix.get(run_idx).copied().unwrap_or((0, n));
        let full_share = n / max_cells;
        if *run_len >= full_share && full_share > 0 {
            if !matches!(val, KeyDatum::Null) && run_start > 0 && cuts.len() + 2 <= loop_max_cuts && run_end < n {
                cuts.push(Cut {
                    value: val.clone(),
                    after: false,
                });
                cuts.push(Cut {
                    value: val.clone(),
                    after: true,
                });
            } else if cuts.len() < loop_max_cuts {
                if run_end < n {
                    cuts.push(Cut {
                        value: val.clone(),
                        after: true,
                    });
                } else if run_start > 0 {
                    cuts.push(Cut {
                        value: val.clone(),
                        after: false,
                    });
                }
            }
            while k < max_cells && (k * n) / max_cells < run_end {
                k += 1;
            }
        } else if run_end < n {
            cuts.push(Cut {
                value: val.clone(),
                after: true,
            });
            while k < max_cells && (k * n) / max_cells < run_end {
                k += 1;
            }
        } else if run_start > 0 {
            cuts.push(Cut {
                value: val.clone(),
                after: false,
            });
            k += 1;
        } else {
            k += 1;
        }
    }
    if has_nan && cuts.len() < max_cuts {
        cuts.push(Cut {
            value: KeyDatum::Float(f64::NAN),
            after: false,
        });
    }

    finalize_cuts(&mut cuts);
    if cuts.len() > max_cuts {
        cuts.truncate(max_cuts);
    }
    cuts
}

/// 256-bit bitmap over column cells (`0..256`).
pub type AxisBitmap = [u64; 4];

fn bitmap_set(map: &mut AxisBitmap, bit: usize) {
    if let Some(word) = map.get_mut(bit >> 6) {
        *word |= 1u64 << (bit & 63);
    }
}

fn bitmap_set_range(map: &mut AxisBitmap, lo: usize, hi: usize) {
    for bit in lo..=hi.min(255) {
        bitmap_set(map, bit);
    }
}

fn bitmap_intersects(a: &AxisBitmap, b: &AxisBitmap) -> bool {
    (a[0] & b[0]) != 0 || (a[1] & b[1]) != 0 || (a[2] & b[2]) != 0 || (a[3] & b[3]) != 0
}

/// Lazily computed per-grid per-part per-axis cell bitmaps, indexed by `node_idx`.
pub type CurveZones = Vec<Option<Vec<Vec<AxisBitmap>>>>;

/// Flat curve-grid node (`REBALANCE`, `R-13` bulk cut, or depth-cap flattening).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CurveGrid {
    pub first_axis: u8,
    pub bits: u8,
    pub cuts: Vec<Vec<Cut>>,
    /// Ascending by start curve index; `parts[0].0 == 0`. Second item is a node index
    /// into [`CurveLayout::nodes`].
    pub parts: Vec<(u64, u32)>,
}

impl CurveGrid {
    /// Target child node index for `key`.
    pub fn route_node(&self, kind: CurveKind, key: &[KeyDatum]) -> Option<u32> {
        if self.parts.is_empty() || self.cuts.len() != key.len() {
            return None;
        }
        let mut coords = [0u32; 4];
        for (i, (cuts, val)) in self.cuts.iter().zip(key.iter()).enumerate() {
            if let Some(slot) = coords.get_mut(i) {
                *slot = coord_of(cuts, val, self.bits);
            }
        }
        let idx = coords
            .get(..self.cuts.len())
            .map_or(0, |slice| kind.encode(slice, self.bits, self.first_axis));
        let pos = self.parts.partition_point(|&(start, _)| start <= idx);
        self.parts.get(pos.saturating_sub(1)).map(|&(_, child)| child)
    }

    /// Compute `[AxisBitmap; dims]` for every part in `self.parts`.
    pub fn compute_zones(&self, kind: CurveKind) -> Vec<Vec<AxisBitmap>> {
        let dims = self.cuts.len();
        let total = 1u64 << (dims * usize::from(self.bits));
        let mut out = Vec::with_capacity(self.parts.len());
        for (idx, &(lo, _)) in self.parts.iter().enumerate() {
            let hi = self.parts.get(idx + 1).map_or(total, |&(next, _)| next);
            let mut per_axis = vec![[0u64; 4]; dims];
            if lo < hi {
                visit_aligned_cubes(kind, dims, self.bits, self.first_axis, lo, hi, &mut |c_lo, c_hi| {
                    for (axis, (cuts, map)) in self.cuts.iter().zip(per_axis.iter_mut()).enumerate() {
                        let cells = cuts.len() + 1;
                        let a_lo = c_lo.get(axis).copied().unwrap_or(0);
                        let a_hi = c_hi.get(axis).copied().unwrap_or(0);
                        if let Some((cell_lo, cell_hi)) = project_coord_range(a_lo, a_hi, cells, self.bits) {
                            bitmap_set_range(map, cell_lo, cell_hi);
                        }
                    }
                });
            }
            out.push(per_axis);
        }
        out
    }
}

/// Exact closed-form projection of coordinate box `[c_lo, c_hi]` to cell range `[cell_lo..=cell_hi]`.
pub fn project_coord_range(c_lo: u32, c_hi: u32, cells: usize, bits: u8) -> Option<(usize, usize)> {
    if cells == 0 || c_lo > c_hi {
        return None;
    }
    let scale = 1usize << usize::from(bits);
    let cell_lo = (usize::try_from(c_lo).ok()? * cells).div_ceil(scale);
    let hi_num = (usize::try_from(c_hi).ok()? + 1).checked_mul(cells)?;
    if hi_num == 0 {
        return None;
    }
    let cell_hi = ((hi_num - 1) >> usize::from(bits)).min(cells - 1);
    (cell_lo <= cell_hi).then_some((cell_lo, cell_hi))
}

/// Decompose curve interval `[lo, hi)` into aligned `2^l` cubes, calling `visit(&c_lo, &c_hi)`.
pub fn visit_aligned_cubes(
    kind: CurveKind,
    dims: usize,
    bits: u8,
    first_axis: u8,
    lo: u64,
    hi: u64,
    visit: &mut impl FnMut(&[u32; 4], &[u32; 4]),
) {
    if !(2..=4).contains(&dims) || !(1..=8).contains(&bits) || lo >= hi {
        return;
    }
    let b = usize::from(bits);
    let total = 1u64 << (dims * b);
    let hi = hi.min(total);
    let mut cur = lo;
    while cur < hi {
        let tz_levels = if cur == 0 {
            b
        } else {
            (cur.trailing_zeros() as usize) / dims
        };
        let mut l = tz_levels.min(b);
        while l > 0 && cur.saturating_add(1u64 << (dims * l)) > hi {
            l -= 1;
        }
        let side = 1u32 << l;
        let mask = !(side - 1);
        let corner = kind.decode(cur, dims, bits, first_axis);
        let mut c_lo = [0u32; 4];
        let mut c_hi = [0u32; 4];
        for j in 0..dims {
            let base = corner.get(j).copied().unwrap_or(0) & mask;
            if let Some(s) = c_lo.get_mut(j) {
                *s = base;
            }
            if let Some(s) = c_hi.get_mut(j) {
                *s = base + side - 1;
            }
        }
        visit(&c_lo, &c_hi);
        cur = cur.saturating_add(1u64 << (dims * l));
    }
}

/// Node in a flat [`CurveLayout::nodes`] arena (`u32` indices, zero recursion).
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub enum CurveNode {
    Cluster(u32),
    /// Incremental single-column cut (`RS-30` / `decisions.md`).
    Split {
        axis: u8,
        cut: Cut,
        left: u32,
        right: u32,
    },
    /// Flat curve grid (`REBALANCE`, `R-13` initial cut, or depth-cap flattening).
    Grid(CurveGrid),
}

/// Persistent placement layout for a `PARTITION BY HILBERT` / `ZORDER` table.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct CurveLayout {
    pub kind: CurveKind,
    pub dims: u8,
    pub root: u32,
    pub nodes: Vec<CurveNode>,
    pub state: PlacementState,
}

impl std::ops::Deref for CurveLayout {
    type Target = PlacementState;

    fn deref(&self) -> &Self::Target {
        &self.state
    }
}

impl std::ops::DerefMut for CurveLayout {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut self.state
    }
}

impl CurveLayout {
    /// Initial single-cluster layout (`Cluster(0)`).
    pub fn initial(kind: CurveKind, dims: u8) -> Self {
        Self {
            kind,
            dims,
            root: 0,
            nodes: vec![CurveNode::Cluster(0)],
            state: PlacementState {
                next_cluster_id: 1,
                version: 1,
                unsettled: Vec::new(),
                settled_at: 0,
                trained_on: 0,
            },
        }
    }

    /// Empty layout (`R-28` when 0 clusters remain).
    pub fn empty(kind: CurveKind, dims: u8, state: PlacementState) -> Self {
        Self {
            kind,
            dims,
            root: 0,
            nodes: Vec::new(),
            state,
        }
    }

    /// Route `key` iteratively to its home cluster id.
    pub fn route(&self, key: &[KeyDatum]) -> Option<u32> {
        if self.nodes.is_empty() || key.len() != usize::from(self.dims) {
            return None;
        }
        let mut cur = self.root;
        let mut steps = 0usize;
        let limit = self.nodes.len() + 1;
        while steps < limit {
            steps += 1;
            match self.nodes.get(cur as usize)? {
                CurveNode::Cluster(id) => return Some(*id),
                CurveNode::Split { axis, cut, left, right } => {
                    let val = key.get(usize::from(*axis))?;
                    cur = if cut.is_at_or_before(val) { *right } else { *left };
                }
                CurveNode::Grid(grid) => {
                    cur = grid.route_node(self.kind, key)?;
                }
            }
        }
        None
    }

    /// Collect all reachable cluster ids iteratively.
    pub fn cluster_ids(&self) -> Vec<u32> {
        if self.nodes.is_empty() {
            return Vec::new();
        }
        let mut out = Vec::new();
        let mut stack = vec![self.root];
        let mut seen = vec![false; self.nodes.len()];
        while let Some(idx) = stack.pop() {
            let Some(visited) = seen.get_mut(idx as usize) else {
                continue;
            };
            if *visited {
                continue;
            }
            *visited = true;
            match self.nodes.get(idx as usize) {
                Some(CurveNode::Cluster(id)) => out.push(*id),
                Some(CurveNode::Split { left, right, .. }) => {
                    stack.push(*right);
                    stack.push(*left);
                }
                Some(CurveNode::Grid(grid)) => {
                    for &(_, child) in grid.parts.iter().rev() {
                        stack.push(child);
                    }
                }
                None => {}
            }
        }
        out.sort_unstable();
        out.dedup();
        out
    }

    /// Compute per-grid zone bitmaps for all `CurveNode::Grid` nodes.
    pub fn zones(&self) -> CurveZones {
        self.nodes
            .iter()
            .map(|node| match node {
                CurveNode::Grid(grid) => Some(grid.compute_zones(self.kind)),
                _ => None,
            })
            .collect()
    }

    /// Iterative post-order retention of clusters matching `keep` (`R-28` safe).
    pub fn retain(mut self, keep: &dyn Fn(u32) -> bool) -> Self {
        self.retain_in_place(keep);
        self
    }

    fn retain_in_place(&mut self, keep: &dyn Fn(u32) -> bool) {
        self.state.retain_unsettled(keep);
        if self.nodes.is_empty() {
            return;
        }
        let mut remap: Vec<Option<u32>> = vec![None; self.nodes.len()];
        let mut visited = vec![false; self.nodes.len()];
        let mut new_nodes: Vec<CurveNode> = Vec::with_capacity(self.nodes.len());
        let mut stack: Vec<(u32, bool)> = vec![(self.root, false)];

        while let Some((idx, expanded)) = stack.pop() {
            let i = idx as usize;
            if i >= self.nodes.len() {
                continue;
            }
            if !expanded {
                if visited.get(i).copied().unwrap_or(true) {
                    continue;
                }
                if let Some(v) = visited.get_mut(i) {
                    *v = true;
                }
                stack.push((idx, true));
                match self.nodes.get(i) {
                    Some(CurveNode::Split { left, right, .. }) => {
                        stack.push((*right, false));
                        stack.push((*left, false));
                    }
                    Some(CurveNode::Grid(grid)) => {
                        for &(_, child) in grid.parts.iter().rev() {
                            stack.push((child, false));
                        }
                    }
                    _ => {}
                }
                continue;
            }
            let mapped = match self.nodes.get(i) {
                Some(CurveNode::Cluster(id)) => {
                    if keep(*id) {
                        let pos = u32::try_from(new_nodes.len()).unwrap_or(u32::MAX);
                        new_nodes.push(CurveNode::Cluster(*id));
                        Some(pos)
                    } else {
                        None
                    }
                }
                Some(CurveNode::Split { axis, cut, left, right }) => {
                    let l = remap.get(*left as usize).copied().flatten();
                    let r = remap.get(*right as usize).copied().flatten();
                    match (l, r) {
                        (Some(ln), Some(rn)) => {
                            let pos = u32::try_from(new_nodes.len()).unwrap_or(u32::MAX);
                            new_nodes.push(CurveNode::Split {
                                axis: *axis,
                                cut: cut.clone(),
                                left: ln,
                                right: rn,
                            });
                            Some(pos)
                        }
                        (Some(only), None) | (None, Some(only)) => Some(only),
                        (None, None) => None,
                    }
                }
                Some(CurveNode::Grid(grid)) => {
                    let mut parts: Vec<(u64, u32)> = grid
                        .parts
                        .iter()
                        .filter_map(|&(start, child)| {
                            remap.get(child as usize).copied().flatten().map(|c| (start, c))
                        })
                        .collect();
                    match parts.len() {
                        0 => None,
                        1 => parts.pop().map(|(_, c)| c),
                        _ => {
                            if let Some(first) = parts.first_mut() {
                                first.0 = 0;
                            }
                            let pos = u32::try_from(new_nodes.len()).unwrap_or(u32::MAX);
                            new_nodes.push(CurveNode::Grid(CurveGrid {
                                first_axis: grid.first_axis,
                                bits: grid.bits,
                                cuts: grid.cuts.clone(),
                                parts,
                            }));
                            Some(pos)
                        }
                    }
                }
                None => None,
            };
            if let Some(slot) = remap.get_mut(i) {
                *slot = mapped;
            }
        }

        let new_root = remap.get(self.root as usize).copied().flatten();
        match new_root {
            Some(r) => {
                self.root = r;
                self.nodes = new_nodes;
            }
            None => {
                self.root = 0;
                self.nodes.clear();
            }
        }
    }

    /// Replace the layout root with one flat [`CurveGrid`] (used by `R-13` and `REBALANCE`).
    pub fn set_root_grid(&mut self, grid: CurveGrid, cluster_ids: &[u32], next_cluster_id: u32) {
        let mut nodes = Vec::with_capacity(1 + cluster_ids.len());
        let mut parts = Vec::with_capacity(grid.parts.len());
        for (idx, &(start, _)) in grid.parts.iter().enumerate() {
            let cid = cluster_ids.get(idx).copied().unwrap_or(0);
            let node_idx = u32::try_from(1 + idx).unwrap_or(u32::MAX);
            parts.push((start, node_idx));
            let _ = cid;
        }
        nodes.push(CurveNode::Grid(CurveGrid {
            first_axis: grid.first_axis,
            bits: grid.bits,
            cuts: grid.cuts,
            parts,
        }));
        for &cid in cluster_ids {
            nodes.push(CurveNode::Cluster(cid));
        }
        self.root = 0;
        self.nodes = nodes;
        self.state.next_cluster_id = self.state.next_cluster_id.max(next_cluster_id);
    }

    /// Split `cluster` by a single column `cut` (`RS-30`), auto-balancing any contiguous
    /// same-axis `Split` chain with zero row movement and flattening alternating-axis
    /// chains that reach [`MAX_TREE_DEPTH`] (`R-5`).
    pub fn split_cluster_by_value(
        &mut self,
        cluster: u32,
        axis: u8,
        cut: Cut,
        new_cluster: u32,
        keep_left_in_old: bool,
    ) -> bool {
        let Some(path) = self.find_cluster_path(cluster) else {
            return false;
        };
        let Some(&leaf_idx) = path.last() else {
            return false;
        };
        let (left_id, right_id) = if keep_left_in_old {
            (cluster, new_cluster)
        } else {
            (new_cluster, cluster)
        };
        let left_idx = u32::try_from(self.nodes.len()).unwrap_or(u32::MAX);
        self.nodes.push(CurveNode::Cluster(left_id));
        let right_idx = u32::try_from(self.nodes.len()).unwrap_or(u32::MAX);
        self.nodes.push(CurveNode::Cluster(right_id));
        if let Some(slot) = self.nodes.get_mut(leaf_idx as usize) {
            *slot = CurveNode::Split {
                axis,
                cut,
                left: left_idx,
                right: right_idx,
            };
        }
        self.state.next_cluster_id = self.state.next_cluster_id.max(new_cluster.saturating_add(1));
        self.state.mark_unsettled(cluster);
        self.state.version = self.state.version.saturating_add(1);

        // Auto-balance any contiguous chain of `Split`s on the same `axis` (0 extra row moves).
        let mut anchor_pos = path.len() - 1;
        while anchor_pos > 0 {
            let parent_idx = path.get(anchor_pos - 1).copied().unwrap_or(0);
            match self.nodes.get(parent_idx as usize) {
                Some(CurveNode::Split { axis: pa, .. }) if *pa == axis => anchor_pos -= 1,
                _ => break,
            }
        }
        if anchor_pos < path.len() - 1 {
            if let Some(&anchor_idx) = path.get(anchor_pos) {
                self.rebalance_same_axis_run(anchor_idx, axis);
            }
        }

        // Enforce hard depth cap (`MAX_TREE_DEPTH = 16`) if alternating-axis splits grew too deep.
        if let Some(new_path) = self.find_cluster_path(cluster) {
            if new_path.len() > MAX_TREE_DEPTH {
                let flatten_pos = FLATTEN_TARGET_DEPTH.min(new_path.len().saturating_sub(2));
                if let Some(&target_idx) = new_path.get(flatten_pos) {
                    self.flatten_subtree_to_grid(target_idx);
                }
            }
        }
        self.compact_nodes();
        true
    }

    fn find_cluster_path(&self, cluster: u32) -> Option<Vec<u32>> {
        if self.nodes.is_empty() {
            return None;
        }
        let mut stack: Vec<(u32, usize)> = vec![(self.root, 0)];
        let mut path: Vec<u32> = Vec::new();
        while let Some((idx, depth)) = stack.pop() {
            path.truncate(depth);
            path.push(idx);
            match self.nodes.get(idx as usize) {
                Some(CurveNode::Cluster(id)) if *id == cluster => return Some(path),
                Some(CurveNode::Split { left, right, .. }) => {
                    stack.push((*right, depth + 1));
                    stack.push((*left, depth + 1));
                }
                Some(CurveNode::Grid(grid)) => {
                    for &(_, child) in grid.parts.iter().rev() {
                        stack.push((child, depth + 1));
                    }
                }
                _ => {}
            }
        }
        None
    }

    /// Iteratively collect and rebuild a contiguous same-axis `Split` run rooted at
    /// `anchor_idx` into a height-balanced binary `Split` tree (zero row movement).
    fn rebalance_same_axis_run(&mut self, anchor_idx: u32, axis: u8) {
        let mut cuts: Vec<Cut> = Vec::new();
        let mut leaves: Vec<u32> = Vec::new();
        let mut stack: Vec<(u32, bool)> = vec![(anchor_idx, false)];
        while let Some((idx, right_done)) = stack.pop() {
            match self.nodes.get(idx as usize).cloned() {
                Some(CurveNode::Split {
                    axis: a,
                    cut,
                    left,
                    right,
                }) if a == axis => {
                    if !right_done {
                        stack.push((right, false));
                        stack.push((idx, true));
                        stack.push((left, false));
                    } else {
                        cuts.push(cut);
                    }
                }
                Some(_) => {
                    leaves.push(idx);
                }
                None => {}
            }
        }
        if cuts.len() < 2 || leaves.len() != cuts.len() + 1 {
            return;
        }
        // Build balanced tree iteratively in `nodes`, placing root at `anchor_idx`.
        enum Target {
            Root,
            Left(u32),
            Right(u32),
        }
        let mut work: Vec<(Target, usize, usize)> = vec![(Target::Root, 0, leaves.len())];
        while let Some((target, lo, hi)) = work.pop() {
            let count = hi - lo;
            let assigned_idx = if count == 1 {
                leaves.get(lo).copied().unwrap_or(0)
            } else {
                let mid = lo + (count - 1) / 2;
                let cut = cuts.get(mid).cloned().unwrap_or(Cut {
                    value: KeyDatum::Null,
                    after: false,
                });
                let node_idx = match target {
                    Target::Root => anchor_idx,
                    _ => {
                        let pos = u32::try_from(self.nodes.len()).unwrap_or(u32::MAX);
                        self.nodes.push(CurveNode::Cluster(0));
                        pos
                    }
                };
                if let Some(slot) = self.nodes.get_mut(node_idx as usize) {
                    *slot = CurveNode::Split {
                        axis,
                        cut,
                        left: 0,
                        right: 0,
                    };
                }
                work.push((Target::Right(node_idx), mid + 1, hi));
                work.push((Target::Left(node_idx), lo, mid + 1));
                node_idx
            };
            match target {
                Target::Root => {}
                Target::Left(parent) => {
                    if let Some(CurveNode::Split { left, .. }) = self.nodes.get_mut(parent as usize) {
                        *left = assigned_idx;
                    }
                }
                Target::Right(parent) => {
                    if let Some(CurveNode::Split { right, .. }) = self.nodes.get_mut(parent as usize) {
                        *right = assigned_idx;
                    }
                }
            }
        }
    }

    /// Flatten the subtree at `target_idx` into one [`CurveNode::Grid`] over its clusters.
    fn flatten_subtree_to_grid(&mut self, target_idx: u32) {
        let dims = usize::from(self.dims);
        let mut cluster_ids: Vec<u32> = Vec::new();
        let mut axis_cuts: Vec<Vec<Cut>> = vec![Vec::new(); dims];
        let mut stack = vec![target_idx];
        while let Some(idx) = stack.pop() {
            match self.nodes.get(idx as usize) {
                Some(CurveNode::Cluster(id)) => cluster_ids.push(*id),
                Some(CurveNode::Split {
                    axis,
                    cut,
                    left,
                    right,
                }) => {
                    if let Some(cvec) = axis_cuts.get_mut(usize::from(*axis)) {
                        cvec.push(cut.clone());
                    }
                    stack.push(*right);
                    stack.push(*left);
                }
                Some(CurveNode::Grid(grid)) => {
                    for (ax, gcuts) in grid.cuts.iter().enumerate() {
                        if let Some(cvec) = axis_cuts.get_mut(ax) {
                            cvec.extend(gcuts.iter().cloned());
                        }
                    }
                    for &(_, child) in grid.parts.iter().rev() {
                        stack.push(child);
                    }
                }
                None => {}
            }
        }
        cluster_ids.sort_unstable();
        cluster_ids.dedup();
        if cluster_ids.len() < 2 {
            return;
        }
        let bits = bits_per_axis(cluster_ids.len(), dims);
        let max_cuts = (1usize << usize::from(bits)) - 1;
        for cuts in &mut axis_cuts {
            finalize_cuts(cuts);
            if cuts.len() > max_cuts {
                let step = cuts.len().div_ceil(max_cuts).max(1);
                *cuts = cuts.iter().step_by(step).take(max_cuts).cloned().collect();
            }
        }
        let total = 1u64 << (dims * usize::from(bits));
        let k = cluster_ids.len() as u64;
        let mut parts = Vec::with_capacity(cluster_ids.len());
        for (i, &cid) in cluster_ids.iter().enumerate() {
            let start = ((i as u64) * total) / k;
            let leaf_idx = u32::try_from(self.nodes.len()).unwrap_or(u32::MAX);
            self.nodes.push(CurveNode::Cluster(cid));
            parts.push((start, leaf_idx));
            self.state.mark_unsettled(cid);
        }
        if let Some(slot) = self.nodes.get_mut(target_idx as usize) {
            *slot = CurveNode::Grid(CurveGrid {
                first_axis: 0,
                bits,
                cuts: axis_cuts,
                parts,
            });
        }
    }

    fn compact_nodes(&mut self) {
        self.retain_in_place(&|_| true);
    }
}

/// Choose `k - 1` split positions in sorted `sample_indices` (`len = m`), maximizing
/// `trailing_zeros()` within a quarter-share window around the proportional target (`B4` step 3).
pub fn choose_quarter_share_starts(sample_indices: &[u64], k: usize) -> Vec<u64> {
    let m = sample_indices.len();
    let mut starts = Vec::with_capacity(k);
    starts.push(0u64);
    if k <= 1 || m < 2 {
        return starts;
    }
    let mut prev_pos = 0usize;
    let Some(&first_idx) = sample_indices.first() else {
        return starts;
    };
    let mut prev_idx = first_idx;
    while starts.len() < k && prev_pos + 1 < m {
        let rem_parts = k - (starts.len() - 1);
        let rem_rows = m - prev_pos;
        let step = (rem_rows / rem_parts).max(1);
        let target = (prev_pos + step).min(m - 1);
        let quarter = (rem_rows / (4 * rem_parts)).max(1);
        let lo_pos = target.saturating_sub(quarter).max(prev_pos + 1);
        let max_pos = m.saturating_sub(rem_parts - 1).max(lo_pos).min(m - 1);
        let hi_pos = (target + quarter).min(max_pos);

        let is_boundary = |pos: usize, cur_prev: u64| -> Option<u64> {
            let idx = *sample_indices.get(pos)?;
            let prev_sample = *sample_indices.get(pos - 1)?;
            (idx > cur_prev && idx > prev_sample).then_some(idx)
        };

        let mut best: Option<(u32, usize, usize, u64)> = None;
        for pos in lo_pos..=hi_pos {
            let Some(idx) = is_boundary(pos, prev_idx) else {
                continue;
            };
            let tz = idx.trailing_zeros();
            let dist = pos.abs_diff(target);
            let better = match best {
                None => true,
                Some((btz, bdist, _, _)) => tz > btz || (tz == btz && dist < bdist),
            };
            if better {
                best = Some((tz, dist, pos, idx));
            }
        }
        // Fallback: if the quarter-share window landed inside a uniform duplicate run, pick the
        // closest distinct boundary (preferring the earlier side on ties so later cuts stay balanced).
        if best.is_none() {
            let back = ((prev_pos + 1)..lo_pos)
                .rev()
                .find_map(|pos| is_boundary(pos, prev_idx).map(|idx| (pos, idx)));
            let fwd = ((hi_pos + 1)..m)
                .find_map(|pos| is_boundary(pos, prev_idx).map(|idx| (pos, idx)));
            let chosen = match (back, fwd) {
                (Some((bp, bi)), Some((fp, fi))) => {
                    if bp.abs_diff(target) <= fp.abs_diff(target) {
                        Some((bp, bi))
                    } else {
                        Some((fp, fi))
                    }
                }
                (Some(b), None) => Some(b),
                (None, Some(f)) => Some(f),
                (None, None) => None,
            };
            if let Some((pos, idx)) = chosen {
                best = Some((idx.trailing_zeros(), pos.abs_diff(target), pos, idx));
            }
        }
        if let Some((_, _, pos, idx)) = best {
            starts.push(idx);
            prev_pos = pos;
            prev_idx = idx;
        } else {
            break;
        }
    }
    starts
}

/// Build a flat [`CurveGrid`] from sampled rows `(old_cluster_id, key_datums)`.
///
/// - When `greedy_match == true` (`REBALANCE`): matches each new part 1-to-1 to the
///   `old_cluster_id` with the largest sample overlap, minimizing moved rows.
/// - When `greedy_match == false` (`R-13` initial cut): assigns `0..k` so the lowest/oldest
///   range stays in cluster `0`.
pub fn build_grid_from_sample(
    kind: CurveKind,
    dims: usize,
    first_axis: u8,
    samples: &[(u32, Vec<KeyDatum>)],
    target_parts: usize,
    next_cluster_id: u32,
    greedy_match: bool,
) -> Option<(CurveGrid, Vec<u32>, u32)> {
    if !(2..=4).contains(&dims) || samples.len() < 2 || target_parts < 2 {
        return None;
    }
    let bits = bits_per_axis(target_parts, dims);
    let mut cuts = Vec::with_capacity(dims);
    for axis in 0..dims {
        let axis_vals: Vec<KeyDatum> = samples
            .iter()
            .filter_map(|(_, row)| row.get(axis).cloned())
            .collect();
        cuts.push(cuts_from_sample(&axis_vals, bits));
    }

    let mut encoded: Vec<(u64, u32)> = Vec::with_capacity(samples.len());
    for (old_id, row) in samples {
        if row.len() != dims {
            continue;
        }
        let mut coords = [0u32; 4];
        for (ax, (c, v)) in cuts.iter().zip(row.iter()).enumerate() {
            if let Some(slot) = coords.get_mut(ax) {
                *slot = coord_of(c, v, bits);
            }
        }
        let idx = coords
            .get(..dims)
            .map_or(0, |slice| kind.encode(slice, bits, first_axis));
        encoded.push((idx, *old_id));
    }
    if encoded.len() < 2 {
        return None;
    }
    encoded.sort_by_key(|&(idx, _)| idx);

    let indices: Vec<u64> = encoded.iter().map(|&(idx, _)| idx).collect();
    let starts = choose_quarter_share_starts(&indices, target_parts);
    if starts.len() < 2 {
        return None;
    }
    let k = starts.len();
    let mut cluster_ids = vec![0u32; k];
    let mut next_id = next_cluster_id;

    if greedy_match {
        // Count sample overlaps between each new part `p` and each `old_id`.
        let mut counts: HashMap<(usize, u32), usize> = HashMap::new();
        for &(idx, old_id) in &encoded {
            let p = starts.partition_point(|&s| s <= idx).saturating_sub(1);
            *counts.entry((p, old_id)).or_default() += 1;
        }
        let mut pairs: Vec<(usize, usize, u32)> = counts
            .into_iter()
            .map(|((p, old_id), cnt)| (cnt, p, old_id))
            .collect();
        pairs.sort_by(|a, b| b.0.cmp(&a.0).then(a.1.cmp(&b.1)).then(a.2.cmp(&b.2)));

        let mut used_parts = vec![false; k];
        let mut used_old: HashSet<u32> = HashSet::new();
        for &(_, p, old_id) in &pairs {
            if !used_parts.get(p).copied().unwrap_or(true) && used_old.insert(old_id) {
                if let Some(up) = used_parts.get_mut(p) {
                    *up = true;
                }
                if let Some(cid) = cluster_ids.get_mut(p) {
                    *cid = old_id;
                }
            }
        }
        // Any remaining parts get unused old cluster ids first, then fresh ids.
        let mut all_old: Vec<u32> = samples.iter().map(|&(id, _)| id).collect();
        all_old.sort_unstable();
        all_old.dedup();
        let mut leftover_old = all_old.into_iter().filter(|id| !used_old.contains(id));
        for (p, used) in used_parts.into_iter().enumerate() {
            if !used {
                let cid = leftover_old.next().unwrap_or_else(|| {
                    let id = next_id;
                    next_id = next_id.saturating_add(1);
                    id
                });
                if let Some(slot) = cluster_ids.get_mut(p) {
                    *slot = cid;
                }
            }
        }
    } else {
        for (p, slot) in cluster_ids.iter_mut().enumerate() {
            if p == 0 {
                *slot = 0;
            } else {
                let id = next_id;
                next_id = next_id.saturating_add(1);
                *slot = id;
            }
        }
    }

    let parts: Vec<(u64, u32)> = starts
        .into_iter()
        .enumerate()
        .map(|(i, s)| (s, u32::try_from(1 + i).unwrap_or(u32::MAX)))
        .collect();
    let grid = CurveGrid {
        first_axis,
        bits,
        cuts,
        parts,
    };
    Some((grid, cluster_ids, next_id))
}

/// Choose a single-column split `(axis, cut, keep_left_in_old)` for incremental growth (`RS-30`).
pub fn choose_incremental_split(
    samples: &[Vec<KeyDatum>],
    dims: usize,
    preferred_axis: u8,
) -> Option<(u8, Cut, bool)> {
    if !(2..=4).contains(&dims) || samples.len() < 2 {
        return None;
    }
    let start_ax = usize::from(preferred_axis) % dims;
    let mut best: Option<(usize, usize, u8, Cut, bool)> = None;
    for offset in 0..dims {
        let ax = (start_ax + offset) % dims;
        let mut vals: Vec<KeyDatum> = samples
            .iter()
            .filter_map(|row| row.get(ax).cloned().map(normalize_datum))
            .collect();
        if vals.len() < 2 {
            continue;
        }
        vals.sort_by(cmp_datum);
        let n = vals.len();
        let mid = n / 2;
        let Some(mid_val) = vals.get(mid).cloned() else {
            continue;
        };
        let lo = vals.partition_point(|v| cmp_datum(v, &mid_val) == Ordering::Less);
        let hi = vals.partition_point(|v| cmp_datum(v, &mid_val) != Ordering::Greater);
        // Try cutting before `mid_val` (if lo > 0) or after `mid_val` (if hi < n).
        let candidate = if lo > 0 && (hi >= n || n.abs_diff(2 * lo) <= n.abs_diff(2 * hi)) {
            let cut = Cut {
                value: shorten_datum(mid_val),
                after: false,
            };
            let left_cnt = vals.iter().filter(|v| !cut.is_at_or_before(v)).count();
            (left_cnt, cut)
        } else if hi < n {
            let cut = Cut {
                value: shorten_datum(mid_val),
                after: true,
            };
            let left_cnt = vals.iter().filter(|v| !cut.is_at_or_before(v)).count();
            (left_cnt, cut)
        } else {
            continue;
        };
        let (left_cnt, cut) = candidate;
        let right_cnt = n.saturating_sub(left_cnt);
        if left_cnt == 0 || right_cnt == 0 {
            continue;
        }
        let min_side = left_cnt.min(right_cnt);
        // R-13: on an even tie keep the left (lower/older) side in the existing cluster.
        let keep_left = left_cnt >= right_cnt;
        let better = match &best {
            None => true,
            Some((best_min, best_off, _, _, _)) => {
                min_side > *best_min || (min_side == *best_min && offset < *best_off)
            }
        };
        if better {
            best = Some((min_side, offset, u8::try_from(ax).unwrap_or(0), cut, keep_left));
        }
    }
    best.map(|(_, _, ax, cut, keep_left)| (ax, cut, keep_left))
}

fn split_side_admitted(r: &ColumnRestriction, cut: &Cut, is_right: bool) -> bool {
    if r.never {
        return false;
    }
    if r.is_null {
        if r.points.is_some() || r.lower.is_some() || r.upper.is_some() {
            return false;
        }
        return cut.is_at_or_before(&KeyDatum::Null) == is_right;
    }
    if let Some(pts) = &r.points {
        return pts
            .iter()
            .any(|p| r.admits(p) && (cut.is_at_or_before(p) == is_right));
    }
    if let (Some((lo, li)), Some((hi, hi_inc))) = (&r.lower, &r.upper) {
        match cmp_datum(lo, hi) {
            Ordering::Greater => return false,
            Ordering::Equal if !(*li && *hi_inc) => return false,
            _ => {}
        }
    }
    if is_right {
        // Right side holds x >= cut.value (!after) or x > cut.value (after).
        if let Some((hi, hi_inc)) = &r.upper {
            match cmp_datum(hi, &cut.value) {
                Ordering::Less => return false,
                Ordering::Equal => return !cut.after && *hi_inc,
                Ordering::Greater => {}
            }
        }
        true
    } else {
        // Left side holds x < cut.value (!after) or x <= cut.value (after).
        if let Some((lo, lo_inc)) = &r.lower {
            match cmp_datum(lo, &cut.value) {
                Ordering::Greater => return false,
                Ordering::Equal => return cut.after && *lo_inc,
                Ordering::Less => {}
            }
        }
        true
    }
}

fn admitted_bitmap(cuts: &[Cut], r: &ColumnRestriction) -> AxisBitmap {
    let mut map = [0u64; 4];
    let cells = cuts.len() + 1;
    if r.never {
        return map;
    }
    if r.is_null {
        if r.points.is_none() && r.lower.is_none() && r.upper.is_none() {
            bitmap_set(&mut map, cell_of(cuts, &KeyDatum::Null));
        }
        return map;
    }
    if let Some(pts) = &r.points {
        for p in pts {
            if r.admits(p) {
                bitmap_set(&mut map, cell_of(cuts, p));
            }
        }
        return map;
    }
    if let (Some((lo, li)), Some((hi, hi_inc))) = (&r.lower, &r.upper) {
        match cmp_datum(lo, hi) {
            Ordering::Greater => return map,
            Ordering::Equal if !(*li && *hi_inc) => return map,
            _ => {}
        }
    }
    let c_lo = match &r.lower {
        None => 0,
        Some((v, inc)) => {
            let base = cell_of(cuts, v);
            if !*inc
                && cuts
                    .get(base)
                    .is_some_and(|c| cmp_datum(&c.value, v) == Ordering::Equal && c.after)
            {
                base + 1
            } else {
                base
            }
        }
    };
    let c_hi = match &r.upper {
        None => cells - 1,
        Some((v, inc)) => {
            let base = cell_of(cuts, v);
            if !*inc
                && base > 0
                && cuts
                    .get(base - 1)
                    .is_some_and(|c| cmp_datum(&c.value, v) == Ordering::Equal && !c.after)
            {
                base - 1
            } else {
                base
            }
        }
    };
    if c_lo <= c_hi && c_lo < cells {
        bitmap_set_range(&mut map, c_lo, c_hi.min(cells - 1));
    }
    map
}

/// Return the sorted, deduplicated cluster ids that can contain a row matching `restrictions`.
///
/// Always sound: uses `table_clusters` (sorted ascending physical cluster ids on the table)
/// so clusters absent from `layout.nodes` after `REBALANCE` are still included on branches,
/// `AS OF` scans, snapshots older than `layout.state.settled_at`, and while `unsettled`.
pub(crate) fn curve_partitions(
    layout: &CurveLayout,
    zones: &CurveZones,
    table_clusters: &[u32],
    restrictions: &[ColumnRestriction],
    is_branch: bool,
    is_as_of: bool,
    snapshot_ts: Option<u64>,
) -> Vec<u32> {
    let all_clusters = || {
        let mut out = table_clusters.to_vec();
        out.sort_unstable();
        out.dedup();
        out
    };
    if layout.nodes.is_empty() {
        return all_clusters();
    }
    if is_branch || is_as_of || snapshot_ts.is_some_and(|ts| ts < layout.state.settled_at) {
        return all_clusters();
    }
    if restrictions.iter().any(|r| r.never) {
        return Vec::new();
    }
    let dims = usize::from(layout.dims);
    if restrictions.len() != dims {
        return all_clusters();
    }

    let mut kept = Vec::new();
    let mut stack = vec![layout.root];
    while let Some(idx) = stack.pop() {
        match layout.nodes.get(idx as usize) {
            Some(CurveNode::Cluster(id)) => kept.push(*id),
            Some(CurveNode::Split {
                axis,
                cut,
                left,
                right,
            }) => {
                let r = restrictions.get(usize::from(*axis));
                if r.is_none_or(|r| split_side_admitted(r, cut, true)) {
                    stack.push(*right);
                }
                if r.is_none_or(|r| split_side_admitted(r, cut, false)) {
                    stack.push(*left);
                }
            }
            Some(CurveNode::Grid(grid)) => {
                let admitted: Vec<AxisBitmap> = grid
                    .cuts
                    .iter()
                    .zip(restrictions.iter())
                    .map(|(cuts, r)| admitted_bitmap(cuts, r))
                    .collect();
                let grid_zones = zones.get(idx as usize).and_then(Option::as_ref);
                for (p_idx, &(_, child)) in grid.parts.iter().enumerate() {
                    let keep = match grid_zones.and_then(|gz| gz.get(p_idx)) {
                        Some(part_maps) => part_maps
                            .iter()
                            .zip(admitted.iter())
                            .all(|(pz, adm)| bitmap_intersects(pz, adm)),
                        None => true,
                    };
                    if keep {
                        stack.push(child);
                    }
                }
            }
            None => {}
        }
    }

    if !layout.state.unsettled.is_empty() {
        for &uid in &layout.state.unsettled {
            if table_clusters.binary_search(&uid).is_ok() {
                kept.push(uid);
            }
        }
    }
    kept.sort_unstable();
    kept.dedup();
    kept
}

#[derive(Clone, Default)]
struct AxisBounds {
    lo: Option<(KeyDatum, bool)>,
    hi: Option<(KeyDatum, bool)>,
    grid_summary: Option<String>,
}

/// Human-readable zone summary for `hdb_curve_partitions` (`B8`).
pub fn format_zones(layout: &CurveLayout, zones: &CurveZones, columns: &[String], cluster: u32) -> Option<String> {
    let dims = usize::from(layout.dims);
    if layout.nodes.is_empty() || columns.len() != dims {
        return None;
    }
    let mut stack: Vec<(u32, Vec<AxisBounds>)> = vec![(layout.root, vec![AxisBounds::default(); dims])];
    while let Some((idx, bounds)) = stack.pop() {
        match layout.nodes.get(idx as usize) {
            Some(CurveNode::Cluster(id)) if *id == cluster => {
                let mut parts = Vec::new();
                for (ax, b) in bounds.iter().enumerate() {
                    let col = columns.get(ax).map(String::as_str).unwrap_or("?");
                    if let Some(gs) = &b.grid_summary {
                        parts.push(format!("{col} {gs}"));
                    } else if b.lo.is_some() || b.hi.is_some() {
                        let mut segs = Vec::new();
                        if let Some((v, inc)) = &b.lo {
                            segs.push(format!("{} {}", if *inc { ">=" } else { ">" }, v.to_sql()));
                        }
                        if let Some((v, inc)) = &b.hi {
                            segs.push(format!("{} {}", if *inc { "<=" } else { "<" }, v.to_sql()));
                        }
                        parts.push(format!("{col} {}", segs.join(" AND ")));
                    }
                }
                return Some(if parts.is_empty() {
                    "(all)".to_string()
                } else {
                    parts.join("; ")
                });
            }
            Some(CurveNode::Split {
                axis,
                cut,
                left,
                right,
            }) => {
                let ax = usize::from(*axis);
                let mut rb = bounds.clone();
                if let Some(slot) = rb.get_mut(ax) {
                    slot.lo = Some((cut.value.clone(), !cut.after));
                }
                stack.push((*right, rb));
                let mut lb = bounds;
                if let Some(slot) = lb.get_mut(ax) {
                    slot.hi = Some((cut.value.clone(), cut.after));
                }
                stack.push((*left, lb));
            }
            Some(CurveNode::Grid(grid)) => {
                let gz = zones.get(idx as usize).and_then(Option::as_ref);
                for (p_idx, &(_, child)) in grid.parts.iter().enumerate().rev() {
                    let mut nb = bounds.clone();
                    if let Some(part_maps) = gz.and_then(|g| g.get(p_idx)) {
                        for (ax, (cuts, map)) in grid.cuts.iter().zip(part_maps.iter()).enumerate() {
                            if let Some(desc) = format_axis_bitmap(cuts, map) {
                                if let Some(slot) = nb.get_mut(ax) {
                                    slot.grid_summary = Some(desc);
                                }
                            }
                        }
                    }
                    stack.push((child, nb));
                }
            }
            _ => {}
        }
    }
    None
}

fn format_axis_bitmap(cuts: &[Cut], map: &AxisBitmap) -> Option<String> {
    let cells = cuts.len() + 1;
    let mut set_cells = Vec::new();
    for c in 0..cells {
        if let Some(&w) = map.get(c >> 6) {
            if (w >> (c & 63)) & 1 != 0 {
                set_cells.push(c);
            }
        }
    }
    if set_cells.is_empty() || set_cells.len() == cells {
        return None;
    }
    let first = set_cells.first().copied()?;
    let last = set_cells.last().copied()?;
    let contiguous = set_cells.len() == last - first + 1;
    if !contiguous {
        let mut points = Vec::new();
        for &c in &set_cells {
            if c == 0 && cuts.first().is_some_and(|cut| matches!(cut.value, KeyDatum::Null)) {
                points.push("NULL".to_string());
            } else if let (Some(lo), Some(hi)) = (c.checked_sub(1).and_then(|i| cuts.get(i)), cuts.get(c)) {
                if !lo.after && hi.after && cmp_datum(&lo.value, &hi.value) == Ordering::Equal {
                    points.push(lo.value.to_sql());
                }
            }
        }
        if points.len() == set_cells.len() && !points.is_empty() {
            return Some(format!("IN ({})", points.join(", ")));
        }
    }
    let mut segs = Vec::new();
    if let Some(lo) = first.checked_sub(1).and_then(|i| cuts.get(i)) {
        segs.push(format!(
            "{} {}",
            if lo.after { ">" } else { ">=" },
            lo.value.to_sql()
        ));
    }
    if let Some(hi) = cuts.get(last) {
        segs.push(format!(
            "{} {}",
            if hi.after { "<=" } else { "<" },
            hi.value.to_sql()
        ));
    }
    (!segs.is_empty()).then(|| segs.join(" AND "))
}

#[cfg(test)]
#[allow(
    clippy::unwrap_used,
    clippy::expect_used,
    clippy::panic,
    clippy::indexing_slicing,
    clippy::many_single_char_names
)]
mod tests {
    use std::str::FromStr;

    use super::*;
    use crate::sql::partition::{PartitionKey, PartitionKeyElem, RelationNames};
    use crate::{DataType, Value};

    #[test]
    fn encode_decode_inverse() {
        for kind in [CurveKind::Hilbert, CurveKind::Zorder] {
            for d in 2..=4 {
                for b in 1u8..=4 {
                    let total = 1u64 << (d * usize::from(b));
                    for first_axis in 0..d {
                        for idx in 0..total {
                            let coords = kind.decode(idx, d, b, first_axis as u8);
                            let back = kind.encode(&coords[..d], b, first_axis as u8);
                            assert_eq!(back, idx, "kind={kind:?} d={d} b={b} first={first_axis}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn hilbert_neighbors_differ_by_one_step() {
        for d in 2..=4 {
            for b in 1u8..=4 {
                let total = 1u64 << (d * usize::from(b));
                let mut prev = CurveKind::Hilbert.decode(0, d, b, 0);
                for idx in 1..total {
                    let cur = CurveKind::Hilbert.decode(idx, d, b, 0);
                    let diff_sum: u32 = (0..d).map(|j| cur[j].abs_diff(prev[j])).sum();
                    assert_eq!(diff_sum, 1, "d={d} b={b} idx={idx}");
                    prev = cur;
                }
            }
        }
    }

    #[test]
    fn aligned_blocks_are_cubes() {
        for kind in [CurveKind::Hilbert, CurveKind::Zorder] {
            for (d, b) in [(2usize, 3u8), (3, 2), (4, 2)] {
                let total = 1u64 << (d * usize::from(b));
                for lo in [0, 3, 7, 15, total / 3] {
                    for hi in [lo + 1, (lo + 19).min(total), total] {
                        let mut covered = 0u64;
                        visit_aligned_cubes(kind, d, b, 1, lo, hi, &mut |c_lo, c_hi| {
                            let side = c_hi[0] - c_lo[0] + 1;
                            assert!(side.is_power_of_two());
                            let mut cube_vol = 1u64;
                            for j in 0..d {
                                assert_eq!(c_hi[j] - c_lo[j] + 1, side);
                                assert_eq!(c_lo[j] & (side - 1), 0);
                                cube_vol *= u64::from(side);
                            }
                            covered += cube_vol;
                        });
                        assert_eq!(covered, hi - lo);
                    }
                }
            }
        }
    }

    #[test]
    fn top_bit_rule() {
        for kind in [CurveKind::Hilbert, CurveKind::Zorder] {
            for d in 2..=4 {
                for b in 1..=4 {
                    let total = 1u64 << (d * usize::from(b));
                    let top_shift = d * usize::from(b) - 1;
                    for first in 0..d {
                        for idx in 0..total {
                            let coords = kind.decode(idx, d, b, first as u8);
                            let idx_top = (idx >> top_shift) & 1;
                            let coord_top = u64::from((coords[first] >> (b - 1)) & 1);
                            assert_eq!(idx_top, coord_top, "kind={kind:?} d={d} b={b} first={first} idx={idx}");
                        }
                    }
                }
            }
        }
    }

    #[test]
    fn cuts_for_skew_few_values_null_nan_and_prefix_collision() {
        // Skewed sample + NULL + NaN + -0.0
        let mut float_sample = vec![KeyDatum::Null, KeyDatum::Float(-0.0), KeyDatum::Float(f64::NAN)];
        float_sample.extend(std::iter::repeat_n(KeyDatum::Float(1.0), 50));
        float_sample.extend((2..20).map(|i| KeyDatum::Float(i as f64)));
        let fcuts = cuts_from_sample(&float_sample, 4);
        assert!(fcuts.len() < 16);
        assert_eq!(cell_of(&fcuts, &KeyDatum::Null), 0);
        assert_eq!(cell_of(&fcuts, &KeyDatum::Float(-0.0)), cell_of(&fcuts, &KeyDatum::Float(0.0)));
        assert!(cell_of(&fcuts, &KeyDatum::Float(f64::NAN)) > cell_of(&fcuts, &KeyDatum::Float(100.0)));

        // Boolean {false, true} at b = 2 must not overflow max_cells = 4
        let bool_sample = vec![KeyDatum::Bool(false), KeyDatum::Bool(true)];
        let bcuts = cuts_from_sample(&bool_sample, 2);
        assert!(bcuts.len() <= 3);
        assert!(cell_of(&bcuts, &KeyDatum::Bool(false)) < cell_of(&bcuts, &KeyDatum::Bool(true)));

        // R-26: 32-byte UTF-8 prefix collision keeps sorted order and distinct (p32, false) < (p32, true)
        let prefix = "a".repeat(32);
        let s1 = format!("{prefix}x");
        let s2 = format!("{prefix}y");
        let mut raw_cuts = vec![
            Cut {
                value: KeyDatum::Text(s2.clone()),
                after: false,
            },
            Cut {
                value: KeyDatum::Text(s1.clone()),
                after: true,
            },
            Cut {
                value: KeyDatum::Text(s1),
                after: false,
            },
            Cut {
                value: KeyDatum::Text(s2),
                after: true,
            },
        ];
        finalize_cuts(&mut raw_cuts);
        assert_eq!(raw_cuts.len(), 2);
        assert!(!raw_cuts[0].after && raw_cuts[1].after);
        assert_eq!(cmp_cut(&raw_cuts[0], &raw_cuts[1]), Ordering::Less);

        // Multi-byte UTF-8 boundary check (4-byte emoji at byte 30..34)
        let utf8 = format!("{}😀tail", "b".repeat(30));
        let shortened = shorten_datum(KeyDatum::Text(utf8));
        if let KeyDatum::Text(s) = shortened {
            assert_eq!(s.len(), 30);
        } else {
            panic!("expected text");
        }
    }

    #[test]
    fn bincode_round_trip_all_key_datum_variants() {
        let variants = [
            KeyDatum::Null,
            KeyDatum::Bool(true),
            KeyDatum::Int(-42),
            KeyDatum::Float(3.25),
            KeyDatum::Numeric(rust_decimal::Decimal::from_str("-123456.789012345").unwrap()),
            KeyDatum::Text("hello".to_string()),
            KeyDatum::Bytes(vec![1, 2, 3, 255]),
            KeyDatum::Date(739_000),
            KeyDatum::Timestamp(1_700_000_000_000_000),
            KeyDatum::Time(43_200_000_000),
            KeyDatum::Uuid([7u8; 16]),
        ];
        for v in variants {
            for after in [false, true] {
                let cut = Cut {
                    value: v.clone(),
                    after,
                };
                let bytes = bincode::serialize(&cut).unwrap();
                let back: Cut = bincode::deserialize(&bytes).unwrap();
                assert_eq!(back, cut);
            }
        }
    }

    #[test]
    fn five_thousand_divisions_in_time_order_on_512kb_stack() {
        let handle = std::thread::Builder::new()
            .stack_size(512 * 1024)
            .spawn(|| {
                let mut layout = CurveLayout::initial(CurveKind::Hilbert, 2);
                let mut current = 0u32;
                for step in 1..5000u32 {
                    let cut = Cut {
                        value: KeyDatum::Int(i64::from(step) * 100),
                        after: false,
                    };
                    assert!(layout.split_cluster_by_value(current, 1, cut, step, true));
                    current = step;
                }
                let encoded = bincode::serialize(&layout).unwrap();
                assert!(encoded.len() < 512 * 1024, "encoded size {} too large", encoded.len());
                let decoded: CurveLayout = bincode::deserialize(&encoded).unwrap();
                assert_eq!(decoded.cluster_ids().len(), 5000);
                let zones = decoded.zones();
                let key = vec![KeyDatum::Int(1), KeyDatum::Int(499_950)];
                let routed = decoded.route(&key).unwrap();
                assert_eq!(routed, 4999);
                let kept = curve_partitions(
                    &decoded,
                    &zones,
                    &decoded.cluster_ids(),
                    &[ColumnRestriction::default(), ColumnRestriction::default()],
                    false,
                    false,
                    None,
                );
                assert_eq!(kept.len(), 5000);
            })
            .unwrap();
        handle.join().unwrap();
    }

    #[test]
    fn retain_drops_and_last_partition() {
        let mut samples = Vec::new();
        for i in 0..100i64 {
            samples.push((0, vec![KeyDatum::Int(i % 5), KeyDatum::Int(i)]));
        }
        let (grid, cids, next_id) = build_grid_from_sample(CurveKind::Zorder, 2, 0, &samples, 4, 1, false).unwrap();
        let mut layout = CurveLayout::initial(CurveKind::Zorder, 2);
        layout.set_root_grid(grid, &cids, next_id);

        let drop_first = layout.clone().retain(&|id| id != cids[0]);
        assert_eq!(drop_first.cluster_ids().len(), cids.len() - 1);
        assert!(drop_first.route(&[KeyDatum::Int(0), KeyDatum::Int(0)]).is_some());

        let drop_all = layout.retain(&|_| false);
        assert_eq!(drop_all.cluster_ids(), Vec::<u32>::new());
        assert_eq!(drop_all.route(&[KeyDatum::Int(0), KeyDatum::Int(0)]), None);
    }

    #[test]
    fn alternating_axis_splits_enforce_max_depth() {
        let mut layout = CurveLayout::initial(CurveKind::Zorder, 2);
        let mut cur = 0u32;
        for step in 1..40u32 {
            let axis = u8::try_from(step % 2).unwrap();
            let cut = Cut {
                value: KeyDatum::Int(i64::from(step) * 10),
                after: false,
            };
            assert!(layout.split_cluster_by_value(cur, axis, cut, step, true));
            let path = layout.find_cluster_path(step).unwrap();
            assert!(path.len() <= MAX_TREE_DEPTH, "depth {} exceeded limit", path.len());
            cur = step;
        }
        assert_eq!(layout.cluster_ids().len(), 40);
    }

    #[test]
    fn every_matching_row_is_in_a_kept_part() {
        // Soundness + mutation test (Part D Test 8) across mixed Grid + Split layouts.
        let mut rng = 0x9e37_79b9_7f4a_7c15u64;
        let mut next_u64 = || {
            rng = rng.wrapping_mul(6_364_136_223_846_793_005).wrapping_add(1);
            rng
        };

        let mut samples = Vec::new();
        for i in 0..300 {
            let a = if i % 10 == 0 {
                KeyDatum::Null
            } else {
                KeyDatum::Int(i64::from(i % 13))
            };
            let b = if i % 17 == 0 {
                KeyDatum::Float(f64::NAN)
            } else if i % 19 == 0 {
                KeyDatum::Float(-0.0)
            } else {
                KeyDatum::Float((i as f64) * 0.5)
            };
            samples.push((0, vec![a, b]));
        }
        let (grid, cids, next_id) = build_grid_from_sample(CurveKind::Hilbert, 2, 0, &samples, 8, 1, false).unwrap();
        let mut layout = CurveLayout::initial(CurveKind::Hilbert, 2);
        layout.set_root_grid(grid, &cids, next_id);
        layout.split_cluster_by_value(
            cids[0],
            0,
            Cut {
                value: KeyDatum::Int(4),
                after: false,
            },
            next_id,
            true,
        );
        layout.state.unsettled.clear();
        let zones = layout.zones();

        let key = PartitionKey {
            strategy: PartitionStrategy::Hilbert,
            columns: vec!["a".to_string(), "b".to_string()],
            elems: vec![
                PartitionKeyElem::plain("a".to_string()),
                PartitionKeyElem::plain("b".to_string()),
            ],
        };
        let types = vec![DataType::Int8, DataType::Float8];
        let names = RelationNames::new(["t".to_string()]);

        let mut rows = Vec::with_capacity(200);
        for i in 0..200 {
            let a = if i % 15 == 0 {
                KeyDatum::Null
            } else {
                KeyDatum::Int((next_u64() % 16) as i64)
            };
            let b = match i % 20 {
                0 => KeyDatum::Null,
                1 => KeyDatum::Float(f64::NAN),
                2 => KeyDatum::Float(-0.0),
                _ => KeyDatum::Float(((next_u64() % 400) as f64) * 0.5),
            };
            rows.push([a, b]);
        }

        let mut saw_pruned = false;
        let mut detected_mutation_loss = false;
        for _ in 0..2000 {
            let op_a = next_u64() % 5;
            let op_b = next_u64() % 5;
            let make_pred = |col: &str, op: u64, is_float: bool, val_num: u64| {
                let lit = if is_float {
                    if val_num == 0 {
                        Value::Float8(f64::NAN)
                    } else {
                        Value::Float8((val_num as f64) * 0.5)
                    }
                } else {
                    Value::Int8((val_num % 16) as i64)
                };
                let c = crate::sql::logical_plan::LogicalExpr::Column {
                    table: None,
                    name: col.to_string(),
                };
                let l = crate::sql::logical_plan::LogicalExpr::Literal(lit);
                match op {
                    0 => crate::sql::logical_plan::LogicalExpr::BinaryExpr {
                        left: Box::new(c),
                        op: crate::sql::logical_plan::BinaryOperator::Eq,
                        right: Box::new(l),
                    },
                    1 => crate::sql::logical_plan::LogicalExpr::BinaryExpr {
                        left: Box::new(c),
                        op: crate::sql::logical_plan::BinaryOperator::Lt,
                        right: Box::new(l),
                    },
                    2 => crate::sql::logical_plan::LogicalExpr::BinaryExpr {
                        left: Box::new(c),
                        op: crate::sql::logical_plan::BinaryOperator::GtEq,
                        right: Box::new(l),
                    },
                    3 => crate::sql::logical_plan::LogicalExpr::IsNull {
                        expr: Box::new(c),
                        is_null: true,
                    },
                    _ => crate::sql::logical_plan::LogicalExpr::BinaryExpr {
                        left: Box::new(c),
                        op: crate::sql::logical_plan::BinaryOperator::LtEq,
                        right: Box::new(l),
                    },
                }
            };
            let p1 = make_pred("a", op_a, false, next_u64());
            let p2 = make_pred("b", op_b, true, next_u64() % 300);
            let restrictions = crate::sql::partition::collect_restrictions(
                &key,
                &[],
                &[],
                &types,
                &[None, None],
                &[&p1, &p2],
                &names,
                &[],
            );
            let layout_clusters = layout.cluster_ids();
            let kept = curve_partitions(&layout, &zones, &layout_clusters, &restrictions, false, false, None);
            if kept.len() < layout_clusters.len() {
                saw_pruned = true;
            }
            for row in &rows {
                if restrictions[0].admits(&row[0]) && restrictions[1].admits(&row[1]) {
                    let home = layout.route(row).unwrap();
                    assert!(
                        kept.contains(&home),
                        "row {row:?} routed to {home} missed by kept {kept:?}"
                    );
                }
            }
        }
        assert!(saw_pruned);

        // Mutation check: shrink a grid zone by clearing one bit and verify a matching row is missed.
        let mut shrunk_zones = zones.clone();
        'outer: for g_opt in &mut shrunk_zones {
            if let Some(parts) = g_opt {
                for p in parts {
                    for word in &mut p[0] {
                        if *word != 0 {
                            let bit = word.trailing_zeros();
                            *word &= !(1u64 << bit);
                            break 'outer;
                        }
                    }
                }
            }
        }
        for row in &samples {
            let p1 = match &row.1[0] {
                KeyDatum::Int(v) => crate::sql::logical_plan::LogicalExpr::BinaryExpr {
                    left: Box::new(crate::sql::logical_plan::LogicalExpr::Column {
                        table: None,
                        name: "a".to_string(),
                    }),
                    op: crate::sql::logical_plan::BinaryOperator::Eq,
                    right: Box::new(crate::sql::logical_plan::LogicalExpr::Literal(Value::Int8(*v))),
                },
                KeyDatum::Null => crate::sql::logical_plan::LogicalExpr::IsNull {
                    expr: Box::new(crate::sql::logical_plan::LogicalExpr::Column {
                        table: None,
                        name: "a".to_string(),
                    }),
                    is_null: true,
                },
                _ => continue,
            };
            let restrictions = crate::sql::partition::collect_restrictions(
                &key,
                &[],
                &[],
                &types,
                &[None, None],
                &[&p1],
                &names,
                &[],
            );
            let kept = curve_partitions(
                &layout,
                &shrunk_zones,
                &layout.cluster_ids(),
                &restrictions,
                false,
                false,
                None,
            );
            let home = layout.route(&row.1).unwrap();
            if !kept.contains(&home) {
                detected_mutation_loss = true;
                break;
            }
        }
        assert!(detected_mutation_loss, "shrinking a zone by 1 bit must detect a missed row");
    }

    #[test]
    fn choose_quarter_share_starts_handles_duplicate_runs_and_skew() {
        assert_eq!(choose_quarter_share_starts(&[], 4), vec![0]);
        assert_eq!(choose_quarter_share_starts(&[5], 4), vec![0]);
        assert_eq!(choose_quarter_share_starts(&[1, 2, 3], 1), vec![0]);
        assert_eq!(choose_quarter_share_starts(&vec![7u64; 100], 16), vec![0]);
        assert_eq!(choose_quarter_share_starts(&[10, 10, 20, 30], 4), vec![0, 20, 30]);

        // Duplicate-heavy prefix (120 rows across 30 groups of 4) followed by 140 distinct indices.
        let mut skewed = Vec::with_capacity(260);
        for g in 0..30u64 {
            skewed.extend(std::iter::repeat_n(g * 4, 4));
        }
        for i in 0..140u64 {
            skewed.push(1000 + i * 2);
        }
        let starts = choose_quarter_share_starts(&skewed, 130);
        assert!(starts.windows(2).all(|w| w[0] < w[1]), "starts must be strictly increasing");
        assert!(starts.len() >= 120, "expected >= 120 starts, got {}", starts.len());
        let mut bucket_counts = vec![0usize; starts.len()];
        for &idx in &skewed {
            let p = starts.partition_point(|&s| s <= idx).saturating_sub(1);
            bucket_counts[p] += 1;
        }
        let max_bucket = bucket_counts.iter().copied().max().unwrap_or(0);
        assert!(max_bucket <= 6, "max bucket {max_bucket} collapsed");

        // Large single duplicate run followed by distinct tail must not collapse tail.
        let mut one_run = vec![0u64; 120];
        one_run.extend(1u64..=140);
        let starts_tail = choose_quarter_share_starts(&one_run, 65);
        assert!(
            starts_tail.len() >= 60,
            "expected >= 60 starts with single duplicate run, got {}",
            starts_tail.len()
        );
        let mut tail_counts = vec![0usize; starts_tail.len()];
        for &idx in &one_run {
            let p = starts_tail.partition_point(|&s| s <= idx).saturating_sub(1);
            tail_counts[p] += 1;
        }
        assert!(
            tail_counts[1..].iter().copied().max().unwrap_or(0) <= 6,
            "tail collapsed: {:?}",
            &tail_counts[1..]
        );
    }

    #[test]
    fn curve_partitions_preserves_dropped_table_clusters_when_unsettled_or_historical() {
        let mut samples = Vec::new();
        for i in 0..80i64 {
            samples.push((0, vec![KeyDatum::Int(i % 4), KeyDatum::Int(i % 5)]));
        }
        let (grid, cids, next_id) = build_grid_from_sample(CurveKind::Hilbert, 2, 0, &samples, 6, 1, false).unwrap();
        let mut layout = CurveLayout::initial(CurveKind::Hilbert, 2);
        layout.set_root_grid(grid, &cids, next_id);
        layout.state.settled_at = 500;
        // Simulate physical clusters 0..=10 where clusters 7..=10 are absent from `layout.nodes`.
        let physical_clusters: Vec<u32> = {
            let mut v = cids.clone();
            v.extend([70, 80, 90]);
            v.sort_unstable();
            v.dedup();
            v
        };
        layout.state.unsettled = vec![70, 80];
        let zones = layout.zones();
        let r = ColumnRestriction {
            points: Some(vec![KeyDatum::Int(0)]),
            ..ColumnRestriction::default()
        };
        let restrictions = vec![r, ColumnRestriction::default()];

        // Live scan (`snapshot_ts = None`) includes unsettled physical clusters absent from `layout.nodes`.
        let kept_live = curve_partitions(&layout, &zones, &physical_clusters, &restrictions, false, false, None);
        assert!(kept_live.contains(&70) && kept_live.contains(&80));
        assert!(!kept_live.contains(&90));

        // Settled layout + snapshot older than `settled_at` scans ALL physical clusters including 70, 80, 90.
        layout.state.unsettled.clear();
        let kept_rr = curve_partitions(&layout, &zones, &physical_clusters, &restrictions, false, false, Some(400));
        assert_eq!(kept_rr, physical_clusters);

        // `is_branch` and `is_as_of` likewise include all physical clusters.
        assert_eq!(
            curve_partitions(&layout, &zones, &physical_clusters, &restrictions, true, false, None),
            physical_clusters
        );
        assert_eq!(
            curve_partitions(&layout, &zones, &physical_clusters, &restrictions, false, true, None),
            physical_clusters
        );
    }
}
