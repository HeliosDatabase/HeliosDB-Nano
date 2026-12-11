//! Fast fixed-offset bincode primitive extraction and runtime-dispatched AVX2
//! integer aggregation kernels for row-store aggregate pushdown (`M3` / Top-K).

use crate::storage::prefix_decode::DecodedNumericValue;
use crate::{DataType, Schema};

/// Bincode discriminant tags for `Value` variants (verified in `prefix_decode.rs`).
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum FixedFieldKind {
    Bool,
    Int2,
    Int4,
    Int8,
    Float4,
    Float8,
}

impl FixedFieldKind {
    #[inline]
    const fn from_data_type(dt: &DataType) -> Option<Self> {
        match dt {
            DataType::Boolean => Some(Self::Bool),
            DataType::Int2 => Some(Self::Int2),
            DataType::Int4 => Some(Self::Int4),
            DataType::Int8 => Some(Self::Int8),
            DataType::Float4 => Some(Self::Float4),
            DataType::Float8 => Some(Self::Float8),
            _ => None,
        }
    }

    #[inline]
    const fn tag_u32(self) -> u32 {
        match self {
            Self::Bool => 1,
            Self::Int2 => 2,
            Self::Int4 => 3,
            Self::Int8 => 4,
            Self::Float4 => 5,
            Self::Float8 => 6,
        }
    }

    #[inline]
    const fn value_bytes(self) -> usize {
        match self {
            Self::Bool => 1,
            Self::Int2 => 2,
            Self::Int4 | Self::Float4 => 4,
            Self::Int8 | Self::Float8 => 8,
        }
    }
}

/// Precomputed byte offsets into an unencrypted standard `Tuple` bincode blob
/// when columns `0..=target_col` are all fixed-width non-null primitives.
#[derive(Clone, Debug)]
pub struct FixedNumericColumnLayout {
    target_col: usize,
    /// `(tag_byte_offset, expected_bincode_tag)` for every column `0..=target_col`.
    prefix_checks: Vec<(usize, u32)>,
    target_kind: FixedFieldKind,
    target_val_offset: usize,
    min_blob_len: usize,
}

impl FixedNumericColumnLayout {
    /// Build a fast fixed-offset extractor if columns `0..=target_col` are all
    /// fixed-width primitive types (`Boolean`, `Int2/4/8`, `Float4/8`) and
    /// `target_col` itself is integer or float.
    pub fn for_column(schema: &Schema, target_col: usize) -> Option<Self> {
        let mut prefix_checks = Vec::with_capacity(target_col.saturating_add(1));
        let mut offset = 8usize; // Leading Vec length (`u64` LE)
        let mut target_kind = None;
        let mut target_val_offset = 0usize;

        for idx in 0..=target_col {
            let col = schema.columns.get(idx)?;
            let kind = FixedFieldKind::from_data_type(&col.data_type)?;
            prefix_checks.push((offset, kind.tag_u32()));
            let val_off = offset.checked_add(4)?;
            let next_off = val_off.checked_add(kind.value_bytes())?;
            if idx == target_col {
                if matches!(kind, FixedFieldKind::Bool) {
                    return None;
                }
                target_kind = Some(kind);
                target_val_offset = val_off;
            }
            offset = next_off;
        }

        Some(Self {
            target_col,
            prefix_checks,
            target_kind: target_kind?,
            target_val_offset,
            min_blob_len: offset,
        })
    }

    /// Attempt to extract `target_col` directly from `stored` in O(prefix) tag
    /// checks with zero allocations. Returns `None` if `stored` has `Null`,
    /// fewer stored columns (`ALTER TABLE ADD COLUMN` narrow rows), or any
    /// non-matching bincode layout, so the caller can fall back cleanly.
    #[inline]
    pub fn extract(&self, stored: &[u8]) -> Option<DecodedNumericValue> {
        if stored.len() < self.min_blob_len {
            return None;
        }
        let col_count_bytes: [u8; 8] = stored.get(0..8)?.try_into().ok()?;
        let col_count = u64::from_le_bytes(col_count_bytes);
        if col_count <= self.target_col as u64 {
            return None;
        }
        for &(tag_off, expected_tag) in &self.prefix_checks {
            let tag_bytes: [u8; 4] = stored.get(tag_off..tag_off + 4)?.try_into().ok()?;
            if u32::from_le_bytes(tag_bytes) != expected_tag {
                return None;
            }
        }
        match self.target_kind {
            FixedFieldKind::Int2 => {
                let raw: [u8; 2] = stored
                    .get(self.target_val_offset..self.target_val_offset + 2)?
                    .try_into()
                    .ok()?;
                Some(DecodedNumericValue::Int(i64::from(i16::from_le_bytes(raw))))
            }
            FixedFieldKind::Int4 => {
                let raw: [u8; 4] = stored
                    .get(self.target_val_offset..self.target_val_offset + 4)?
                    .try_into()
                    .ok()?;
                Some(DecodedNumericValue::Int(i64::from(i32::from_le_bytes(raw))))
            }
            FixedFieldKind::Int8 => {
                let raw: [u8; 8] = stored
                    .get(self.target_val_offset..self.target_val_offset + 8)?
                    .try_into()
                    .ok()?;
                Some(DecodedNumericValue::Int(i64::from_le_bytes(raw)))
            }
            FixedFieldKind::Float4 => {
                let raw: [u8; 4] = stored
                    .get(self.target_val_offset..self.target_val_offset + 4)?
                    .try_into()
                    .ok()?;
                Some(DecodedNumericValue::Float(f64::from(f32::from_le_bytes(raw))))
            }
            FixedFieldKind::Float8 => {
                let raw: [u8; 8] = stored
                    .get(self.target_val_offset..self.target_val_offset + 8)?
                    .try_into()
                    .ok()?;
                Some(DecodedNumericValue::Float(f64::from_le_bytes(raw)))
            }
            FixedFieldKind::Bool => None,
        }
    }
}

/// Sum up to ~1024 widened `i32` values (as `i64`) in an `i128` without risk
/// of intermediate 64-bit wrap, using AVX2 `_mm256_add_epi64` when available.
///
/// Safety invariant: every element in `values` MUST fit in `i32` (`i32::MIN..=i32::MAX`)
/// OR callers use a batch length `<= 1024` where `|v| <= i64::MAX / 2048` so 256
/// accumulations per AVX2 lane cannot overflow `i64`.
#[inline]
pub fn sum_safe_i64_batch(values: &[i64]) -> i128 {
    #[cfg(target_arch = "x86_64")]
    {
        if values.len() >= 16 && std::arch::is_x86_feature_detected!("avx2") {
            // SAFETY: runtime check confirms AVX2 support; kernel stays within `values` bounds.
            return unsafe { sum_i64_avx2(values) };
        }
    }
    sum_i64_scalar(values)
}

#[inline]
fn sum_i64_scalar(values: &[i64]) -> i128 {
    let mut acc = 0_i128;
    for &v in values {
        acc += i128::from(v);
    }
    acc
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
unsafe fn sum_i64_avx2(values: &[i64]) -> i128 {
    use std::arch::x86_64::{__m256i, _mm256_add_epi64, _mm256_loadu_si256, _mm256_setzero_si256, _mm256_storeu_si256};

    let mut acc0 = _mm256_setzero_si256();
    let mut acc1 = _mm256_setzero_si256();
    let (chunks, remainder) = values.as_chunks::<8>();
    for chunk in chunks {
        // SAFETY: `[i64; 8]` is 8 contiguous `i64` elements (two 256-bit AVX2 registers).
        let ptr = chunk.as_ptr().cast::<__m256i>();
        let v0 = unsafe { _mm256_loadu_si256(ptr) };
        let v1 = unsafe { _mm256_loadu_si256(ptr.add(1)) };
        acc0 = _mm256_add_epi64(acc0, v0);
        acc1 = _mm256_add_epi64(acc1, v1);
    }
    acc0 = _mm256_add_epi64(acc0, acc1);
    let mut lanes = [0_i64; 4];
    // SAFETY: `lanes` is 4 `i64`s (32 bytes).
    unsafe {
        _mm256_storeu_si256(lanes.as_mut_ptr().cast::<__m256i>(), acc0);
    }
    let mut total = i128::from(lanes[0]) + i128::from(lanes[1]) + i128::from(lanes[2]) + i128::from(lanes[3]);
    for &rem in remainder {
        total += i128::from(rem);
    }
    total
}

/// Widen-sum arbitrary `i64` values (`Int8` / `BIGINT`) directly in `i128` using
/// 4 independent dependency chains (`ILP`) so intermediate 64-bit wrap never
/// occurs and LLVM can emit wide integer vector/unrolled loops safely.
#[inline]
pub fn sum_i64_to_i128_batch(values: &[i64]) -> i128 {
    let mut acc0 = 0_i128;
    let mut acc1 = 0_i128;
    let mut acc2 = 0_i128;
    let mut acc3 = 0_i128;
    let (chunks, remainder) = values.as_chunks::<4>();
    for &[a, b, c, d] in chunks {
        acc0 += i128::from(a);
        acc1 += i128::from(b);
        acc2 += i128::from(c);
        acc3 += i128::from(d);
    }
    let mut total = (acc0 + acc1) + (acc2 + acc3);
    for &rem in remainder {
        total += i128::from(rem);
    }
    total
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn sum_i64_to_i128_handles_extremes_and_cancellation() {
        assert_eq!(sum_i64_to_i128_batch(&[]), 0);
        assert_eq!(sum_i64_to_i128_batch(&[42]), 42);
        assert_eq!(
            sum_i64_to_i128_batch(&[i64::MAX, i64::MAX, i64::MIN, i64::MIN, 7]),
            i128::from(i64::MAX) * 2 + i128::from(i64::MIN) * 2 + 7
        );
        let canceling = [i64::MAX, 1, -1, 0, i64::MIN, i64::MAX, 1];
        assert_eq!(
            sum_i64_to_i128_batch(&canceling),
            i128::from(i64::MAX) + i128::from(i64::MAX) + i128::from(i64::MIN) + 1
        );
        // Sum exceeds i64::MAX without wrapping i128
        let big = [i64::MAX; 11];
        assert_eq!(sum_i64_to_i128_batch(&big), i128::from(i64::MAX) * 11);
    }
}
