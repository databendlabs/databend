// Copyright 2021 Datafuse Labs
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.

use databend_common_column::bitmap::TrueIdxIter;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::F32;
use databend_common_expression::types::VectorColumn;
use databend_common_vector::angular_distance;
use databend_common_vector::l1_distance;
use databend_common_vector::l2_distance;
use databend_common_vector::vector_norm;
use databend_storages_common_table_meta::meta::VectorDistanceType;
use half::f16;
use half::slice::HalfFloatSliceExt;

use crate::DistanceType;
use crate::ScoredPointOffset;

pub fn vector_stat_distance(
    left: &[f32],
    right: &[f32],
    distance_type: VectorDistanceType,
) -> Result<f32> {
    match distance_type {
        VectorDistanceType::L1 => l1_distance(left, right),
        VectorDistanceType::L2 => l2_distance(left, right),
        VectorDistanceType::Dot => angular_distance(left, right),
    }
}

pub fn normalize_vector(vector: &mut [f32]) {
    let norm = vector_norm(vector);
    if norm <= f32::EPSILON {
        return;
    }
    for value in vector {
        *value /= norm;
    }
}

/// Decodes one row of FP16 refine data, little-endian halves, into `out`.
pub fn decode_fp16_row(bytes: &[u8], out: &mut [f32]) -> Result<()> {
    if bytes.len() != out.len() * 2 {
        return Err(ErrorCode::StorageOther("FP16 row size mismatch"));
    }
    for (value, bytes) in out.iter_mut().zip(bytes.as_chunks::<2>().0) {
        *value = f16::from_bits(u16::from_le_bytes(*bytes)).to_f32();
    }
    Ok(())
}

#[derive(Clone, Copy)]
pub struct VectorDistanceKernel {
    implementation: VectorDistanceKernelImpl,
    dim: usize,
}

#[derive(Clone, Copy)]
enum VectorDistanceKernelImpl {
    Scalar,
    #[cfg(target_arch = "x86_64")]
    Avx,
    #[cfg(target_arch = "x86_64")]
    Sse,
    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    Neon,
}

impl VectorDistanceKernel {
    pub fn new(dim: usize) -> Self {
        let implementation = detect_vector_distance_kernel_impl();
        Self {
            implementation,
            dim,
        }
    }

    #[inline]
    pub fn dot(&self, left: &[f32], right: &[f32]) -> f32 {
        debug_assert_eq!(left.len(), self.dim);
        debug_assert_eq!(right.len(), self.dim);
        match self.implementation {
            VectorDistanceKernelImpl::Scalar => scalar_dot(left, right),
            #[cfg(target_arch = "x86_64")]
            VectorDistanceKernelImpl::Avx => unsafe { impl_f32_dot_avx(left, right) },
            #[cfg(target_arch = "x86_64")]
            VectorDistanceKernelImpl::Sse => unsafe { impl_f32_dot_sse(left, right) },
            #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
            VectorDistanceKernelImpl::Neon => unsafe { impl_f32_dot_neon(left, right) },
        }
    }

    #[inline]
    pub fn l2_squared(&self, left: &[f32], right: &[f32]) -> f32 {
        debug_assert_eq!(left.len(), self.dim);
        debug_assert_eq!(right.len(), self.dim);
        match self.implementation {
            VectorDistanceKernelImpl::Scalar => scalar_l2_squared(left, right),
            #[cfg(target_arch = "x86_64")]
            VectorDistanceKernelImpl::Avx => unsafe { impl_f32_l2_sqr_avx(left, right) },
            #[cfg(target_arch = "x86_64")]
            VectorDistanceKernelImpl::Sse => unsafe { impl_f32_l2_sqr_sse(left, right) },
            #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
            VectorDistanceKernelImpl::Neon => unsafe { impl_f32_l2_sqr_neon(left, right) },
        }
    }

    #[inline]
    pub fn l1(&self, left: &[f32], right: &[f32]) -> f32 {
        debug_assert_eq!(left.len(), self.dim);
        debug_assert_eq!(right.len(), self.dim);
        match self.implementation {
            VectorDistanceKernelImpl::Scalar => scalar_l1(left, right),
            #[cfg(target_arch = "x86_64")]
            VectorDistanceKernelImpl::Avx => unsafe { impl_f32_l1_avx(left, right) },
            #[cfg(target_arch = "x86_64")]
            VectorDistanceKernelImpl::Sse => unsafe { impl_f32_l1_sse(left, right) },
            #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
            VectorDistanceKernelImpl::Neon => unsafe { impl_f32_l1_neon(left, right) },
        }
    }
}

fn detect_vector_distance_kernel_impl() -> VectorDistanceKernelImpl {
    #[cfg(target_arch = "x86_64")]
    {
        if is_x86_feature_detected!("avx2") && is_x86_feature_detected!("fma") {
            return VectorDistanceKernelImpl::Avx;
        }
        if is_x86_feature_detected!("sse4.1") {
            return VectorDistanceKernelImpl::Sse;
        }
    }

    #[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
    {
        if std::arch::is_aarch64_feature_detected!("neon") {
            return VectorDistanceKernelImpl::Neon;
        }
    }

    VectorDistanceKernelImpl::Scalar
}

fn scalar_dot(left: &[f32], right: &[f32]) -> f32 {
    left.iter()
        .zip(right.iter())
        .map(|(left, right)| *left * *right)
        .sum()
}

fn scalar_l2_squared(left: &[f32], right: &[f32]) -> f32 {
    left.iter()
        .zip(right.iter())
        .map(|(left, right)| {
            let diff = *left - *right;
            diff * diff
        })
        .sum()
}

fn scalar_l1(left: &[f32], right: &[f32]) -> f32 {
    left.iter()
        .zip(right.iter())
        .map(|(left, right)| (*left - *right).abs())
        .sum()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[target_feature(enable = "fma")]
unsafe fn impl_f32_dot_avx(left: &[f32], right: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let m = left.len() - (left.len() % 8);
    let mut sum = _mm256_setzero_ps();
    for idx in (0..m).step_by(8) {
        let left_values = unsafe { _mm256_loadu_ps(left.as_ptr().add(idx)) };
        let right_values = unsafe { _mm256_loadu_ps(right.as_ptr().add(idx)) };
        sum = _mm256_fmadd_ps(left_values, right_values, sum);
    }

    let mut values = [0.0_f32; 8];
    unsafe { _mm256_storeu_ps(values.as_mut_ptr(), sum) };
    values.iter().sum::<f32>()
        + left[m..]
            .iter()
            .zip(right[m..].iter())
            .map(|(left, right)| *left * *right)
            .sum::<f32>()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[target_feature(enable = "fma")]
unsafe fn impl_f32_l2_sqr_avx(left: &[f32], right: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let m = left.len() - (left.len() % 8);
    let mut sum = _mm256_setzero_ps();
    for idx in (0..m).step_by(8) {
        let left_values = unsafe { _mm256_loadu_ps(left.as_ptr().add(idx)) };
        let right_values = unsafe { _mm256_loadu_ps(right.as_ptr().add(idx)) };
        let diff = _mm256_sub_ps(left_values, right_values);
        sum = _mm256_fmadd_ps(diff, diff, sum);
    }

    let mut values = [0.0_f32; 8];
    unsafe { _mm256_storeu_ps(values.as_mut_ptr(), sum) };
    values.iter().sum::<f32>()
        + left[m..]
            .iter()
            .zip(right[m..].iter())
            .map(|(left, right)| {
                let diff = *left - *right;
                diff * diff
            })
            .sum::<f32>()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "avx2")]
#[target_feature(enable = "fma")]
unsafe fn impl_f32_l1_avx(left: &[f32], right: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let m = left.len() - (left.len() % 8);
    let mut sum = _mm256_setzero_ps();
    let sign_mask = _mm256_set1_ps(-0.0);
    for idx in (0..m).step_by(8) {
        let left_values = unsafe { _mm256_loadu_ps(left.as_ptr().add(idx)) };
        let right_values = unsafe { _mm256_loadu_ps(right.as_ptr().add(idx)) };
        let diff = _mm256_sub_ps(left_values, right_values);
        let abs_diff = _mm256_andnot_ps(sign_mask, diff);
        sum = _mm256_add_ps(sum, abs_diff);
    }

    let mut values = [0.0_f32; 8];
    unsafe { _mm256_storeu_ps(values.as_mut_ptr(), sum) };
    values.iter().sum::<f32>()
        + left[m..]
            .iter()
            .zip(right[m..].iter())
            .map(|(left, right)| (*left - *right).abs())
            .sum::<f32>()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.1")]
unsafe fn impl_f32_dot_sse(left: &[f32], right: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let m = left.len() - (left.len() % 4);
    let mut sum = _mm_setzero_ps();
    for idx in (0..m).step_by(4) {
        let left_values = unsafe { _mm_loadu_ps(left.as_ptr().add(idx)) };
        let right_values = unsafe { _mm_loadu_ps(right.as_ptr().add(idx)) };
        sum = _mm_add_ps(sum, _mm_mul_ps(left_values, right_values));
    }

    let mut values = [0.0_f32; 4];
    unsafe { _mm_storeu_ps(values.as_mut_ptr(), sum) };
    values.iter().sum::<f32>()
        + left[m..]
            .iter()
            .zip(right[m..].iter())
            .map(|(left, right)| *left * *right)
            .sum::<f32>()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.1")]
unsafe fn impl_f32_l2_sqr_sse(left: &[f32], right: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let m = left.len() - (left.len() % 4);
    let mut sum = _mm_setzero_ps();
    for idx in (0..m).step_by(4) {
        let left_values = unsafe { _mm_loadu_ps(left.as_ptr().add(idx)) };
        let right_values = unsafe { _mm_loadu_ps(right.as_ptr().add(idx)) };
        let diff = _mm_sub_ps(left_values, right_values);
        sum = _mm_add_ps(sum, _mm_mul_ps(diff, diff));
    }

    let mut values = [0.0_f32; 4];
    unsafe { _mm_storeu_ps(values.as_mut_ptr(), sum) };
    values.iter().sum::<f32>()
        + left[m..]
            .iter()
            .zip(right[m..].iter())
            .map(|(left, right)| {
                let diff = *left - *right;
                diff * diff
            })
            .sum::<f32>()
}

#[cfg(target_arch = "x86_64")]
#[target_feature(enable = "sse4.1")]
unsafe fn impl_f32_l1_sse(left: &[f32], right: &[f32]) -> f32 {
    use std::arch::x86_64::*;

    let m = left.len() - (left.len() % 4);
    let mut sum = _mm_setzero_ps();
    let sign_mask = _mm_set1_ps(-0.0);
    for idx in (0..m).step_by(4) {
        let left_values = unsafe { _mm_loadu_ps(left.as_ptr().add(idx)) };
        let right_values = unsafe { _mm_loadu_ps(right.as_ptr().add(idx)) };
        let diff = _mm_sub_ps(left_values, right_values);
        let abs_diff = _mm_andnot_ps(sign_mask, diff);
        sum = _mm_add_ps(sum, abs_diff);
    }

    let mut values = [0.0_f32; 4];
    unsafe { _mm_storeu_ps(values.as_mut_ptr(), sum) };
    values.iter().sum::<f32>()
        + left[m..]
            .iter()
            .zip(right[m..].iter())
            .map(|(left, right)| (*left - *right).abs())
            .sum::<f32>()
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
#[target_feature(enable = "neon")]
unsafe fn impl_f32_dot_neon(left: &[f32], right: &[f32]) -> f32 {
    use std::arch::aarch64::*;

    let m = left.len() - (left.len() % 4);
    let mut sum = vdupq_n_f32(0.0);
    for idx in (0..m).step_by(4) {
        let left_values = unsafe { vld1q_f32(left.as_ptr().add(idx)) };
        let right_values = unsafe { vld1q_f32(right.as_ptr().add(idx)) };
        sum = vmlaq_f32(sum, left_values, right_values);
    }

    vaddvq_f32(sum)
        + left[m..]
            .iter()
            .zip(right[m..].iter())
            .map(|(left, right)| *left * *right)
            .sum::<f32>()
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
#[target_feature(enable = "neon")]
unsafe fn impl_f32_l2_sqr_neon(left: &[f32], right: &[f32]) -> f32 {
    use std::arch::aarch64::*;

    let m = left.len() - (left.len() % 4);
    let mut sum = vdupq_n_f32(0.0);
    for idx in (0..m).step_by(4) {
        let left_values = unsafe { vld1q_f32(left.as_ptr().add(idx)) };
        let right_values = unsafe { vld1q_f32(right.as_ptr().add(idx)) };
        let diff = vsubq_f32(left_values, right_values);
        sum = vmlaq_f32(sum, diff, diff);
    }

    vaddvq_f32(sum)
        + left[m..]
            .iter()
            .zip(right[m..].iter())
            .map(|(left, right)| {
                let diff = *left - *right;
                diff * diff
            })
            .sum::<f32>()
}

#[cfg(all(target_arch = "aarch64", target_feature = "neon"))]
#[target_feature(enable = "neon")]
unsafe fn impl_f32_l1_neon(left: &[f32], right: &[f32]) -> f32 {
    use std::arch::aarch64::*;

    let m = left.len() - (left.len() % 4);
    let mut sum = vdupq_n_f32(0.0);
    for idx in (0..m).step_by(4) {
        let left_values = unsafe { vld1q_f32(left.as_ptr().add(idx)) };
        let right_values = unsafe { vld1q_f32(right.as_ptr().add(idx)) };
        let abs_diff = vabsq_f32(vsubq_f32(left_values, right_values));
        sum = vaddq_f32(sum, abs_diff);
    }

    vaddvq_f32(sum)
        + left[m..]
            .iter()
            .zip(right[m..].iter())
            .map(|(left, right)| (*left - *right).abs())
            .sum::<f32>()
}

/// `values` as plain `f32`s, without copying them.
pub(crate) fn as_f32_slice(values: &[F32]) -> &[f32] {
    // SAFETY: `F32` is `OrderedFloat<f32>`, which is `#[repr(transparent)]` over
    // `f32` and permits every value, so both slices have the same layout.
    unsafe { std::slice::from_raw_parts(values.as_ptr().cast::<f32>(), values.len()) }
}

/// Scores vectors against an FP32 query with [`VectorDistanceKernel`]: FP16 data
/// rows (little-endian, one slot per block row, NULLs never scored) and vector
/// columns, exactly or rounded to FP16, which then score as their FP16 data.
pub struct Fp16QueryScorer {
    query: Vec<f32>,
    distance: DistanceType,
    query_norm: f32,
    kernel: VectorDistanceKernel,
}

impl Fp16QueryScorer {
    pub fn new(query: Vec<f32>, distance: DistanceType) -> Self {
        let kernel = VectorDistanceKernel::new(query.len());
        let query_norm = kernel.dot(&query, &query).sqrt();
        Self {
            query,
            distance,
            query_norm,
            kernel,
        }
    }

    pub fn dimension(&self) -> usize {
        self.query.len()
    }

    /// Scores `rows` (valid block rows) of one FP16 page holding rows
    /// `page_start..` as fixed-width little-endian vectors.
    pub fn score_page(
        &self,
        page: &[u8],
        page_start: usize,
        rows: &[u32],
    ) -> Result<Vec<ScoredPointOffset>> {
        let row_bytes = self.query.len() * 2;
        if row_bytes == 0 || !page.len().is_multiple_of(row_bytes) {
            return Err(ErrorCode::StorageOther("Invalid FP16 page"));
        }
        let mut vector = vec![0.0; self.dimension()];
        rows.iter()
            .map(|&row| {
                let bytes = (row as usize)
                    .checked_sub(page_start)
                    .and_then(|local| page.get(local * row_bytes..(local + 1) * row_bytes))
                    .ok_or_else(|| ErrorCode::StorageOther("FP16 row outside page"))?;
                for (value, bytes) in vector.iter_mut().zip(bytes.as_chunks::<2>().0) {
                    *value = f16::from_bits(u16::from_le_bytes(*bytes)).to_f32();
                }
                Ok(ScoredPointOffset {
                    idx: row,
                    score: self.score(&vector),
                })
            })
            .collect()
    }

    /// Scores the valid rows of `rows` (all valid rows without it) of a vector column:
    /// with `as_fp16` as [`Self::score_page`] would, exactly otherwise.
    pub fn score_column(
        &self,
        column: &Column,
        rows: Option<&Bitmap>,
        as_fp16: bool,
    ) -> Result<Vec<ScoredPointOffset>> {
        let (column, validity) = match column {
            Column::Nullable(nullable) => (nullable.column(), Some(nullable.validity())),
            column => (column, None),
        };
        let row_count = column.len();
        if rows.is_some_and(|rows| rows.len() != row_count) {
            return Err(ErrorCode::Internal("Row filter does not match the column"));
        }
        let valid = match (validity, rows) {
            (Some(validity), Some(rows)) => Some(validity & rows),
            (validity, rows) => validity.or(rows).cloned(),
        };
        let rows = TrueIdxIter::new(row_count, valid.as_ref());
        let dimension = self.dimension();
        let mut scores = Vec::with_capacity(valid.as_ref().map_or(row_count, Bitmap::true_count));
        match column {
            Column::Vector(VectorColumn::Float32((values, dim))) if *dim == dimension => {
                let values = as_f32_slice(values);
                // The FP16 values of a row, and their FP32 conversion.
                let mut rounded =
                    as_fp16.then(|| (vec![f16::ZERO; dimension], vec![0.0; dimension]));
                for row in rows {
                    let vector = &values[row * dimension..(row + 1) * dimension];
                    let score = match &mut rounded {
                        Some((fp16, fp32)) => {
                            fp16.convert_from_f32_slice(vector);
                            fp16.convert_to_f32_slice(fp32);
                            self.score(fp32)
                        }
                        None => self.score(vector),
                    };
                    scores.push(ScoredPointOffset {
                        idx: row as u32,
                        score,
                    });
                }
            }
            // Int8 values are exact in FP16.
            Column::Vector(VectorColumn::Int8((values, dim))) if *dim == dimension => {
                let mut vector = vec![0.0; dimension];
                for row in rows {
                    let int8 = &values[row * dimension..(row + 1) * dimension];
                    for (value, &int8) in vector.iter_mut().zip(int8) {
                        *value = int8 as f32;
                    }
                    scores.push(ScoredPointOffset {
                        idx: row as u32,
                        score: self.score(&vector),
                    });
                }
            }
            _ => {
                return Err(ErrorCode::StorageOther(
                    "Vector column does not match the query",
                ));
            }
        }
        Ok(scores)
    }

    /// The distance of `vector` (`dimension` values) to the query.
    fn score(&self, vector: &[f32]) -> f32 {
        let score = match self.distance {
            DistanceType::Dot => {
                let dot = self.kernel.dot(vector, &self.query);
                let norm = self.kernel.dot(vector, vector).sqrt();
                1.0 - dot / (norm * self.query_norm)
            }
            DistanceType::L1 => self.kernel.l1(vector, &self.query),
            DistanceType::L2 => self.kernel.l2_squared(vector, &self.query).sqrt(),
        };
        // Undefined cosine, non-finite query and +-Inf/NaN stored values all map
        // to the sentinel (ranked last) instead of failing the query.
        if score.is_finite() { score } else { f32::MAX }
    }
}

#[cfg(test)]
mod tests {
    use databend_common_vector::cosine_distance;

    use super::*;

    fn column(values: &[f32], dimension: usize) -> Column {
        let values = values.iter().copied().map(F32::from).collect::<Vec<_>>();
        Column::Vector(VectorColumn::Float32((values.into(), dimension)))
    }

    fn fp16_page(values: &[f32]) -> Vec<u8> {
        values
            .iter()
            .flat_map(|value| f16::from_f32(*value).to_le_bytes())
            .collect()
    }

    /// The scores of a column, with the rows.
    fn scores(
        scorer: &Fp16QueryScorer,
        column: &Column,
        rows: Option<&Bitmap>,
        as_fp16: bool,
    ) -> Result<Vec<(u32, f32)>> {
        Ok(scorer
            .score_column(column, rows, as_fp16)?
            .into_iter()
            .map(|score| (score.idx, score.score))
            .collect())
    }

    /// Exactly, a column scores as the distance functions; as FP16, as its FP16 page.
    #[test]
    fn test_score_column_and_page() -> Result<()> {
        // Over the SIMD width with a remainder, and FP16 rounding the values.
        let dimension = 19;
        let query = (0..dimension)
            .map(|i| (i as f32 * 0.7).cos())
            .collect::<Vec<_>>();
        let values = (0..dimension * 3)
            .map(|i| (i as f32 * 0.37).sin() * 3.1)
            .collect::<Vec<_>>();
        let rows = values.chunks_exact(dimension).collect::<Vec<_>>();
        for distance in [DistanceType::Dot, DistanceType::L1, DistanceType::L2] {
            let scorer = Fp16QueryScorer::new(query.clone(), distance);
            let exact = scores(&scorer, &column(&values, dimension), None, false)?;
            for ((row, score), vector) in exact.iter().zip(&rows) {
                let expected = match distance {
                    DistanceType::Dot => cosine_distance(vector, &query)?,
                    DistanceType::L1 => l1_distance(vector, &query)?,
                    DistanceType::L2 => l2_distance(vector, &query)?,
                };
                assert!(
                    (score - expected).abs() <= 1e-5 * expected.abs().max(1.0),
                    "{distance:?} row {row}: {score} != {expected}"
                );
            }
            let rounded = scores(&scorer, &column(&values, dimension), None, true)?;
            let paged = scorer.score_page(&fp16_page(&values), 0, &[0, 1, 2])?;
            assert_eq!(
                rounded,
                paged
                    .iter()
                    .map(|score| (score.idx, score.score))
                    .collect::<Vec<_>>()
            );
            assert_ne!(rounded, exact);
        }
        Ok(())
    }

    /// A column scores its valid rows that pass the filter.
    #[test]
    fn test_score_column_rows() -> Result<()> {
        let scorer = Fp16QueryScorer::new(vec![0.0, 0.0], DistanceType::L2);
        let column = column(&[0.1, 0.0, 1.3, 0.0, 2.7, 0.0, 3.1, 0.0], 2);
        let all = scores(&scorer, &column, None, true)?;
        assert_eq!(all.iter().map(|(row, _)| *row).collect::<Vec<_>>(), [
            0, 1, 2, 3
        ]);
        let only = |rows: &[u32]| {
            all.iter()
                .filter(|(row, _)| rows.contains(row))
                .copied()
                .collect::<Vec<_>>()
        };
        // Row 1 is NULL, and the filter rejects row 2.
        let nullable = column
            .clone()
            .wrap_nullable(Some([true, false, true, true].into_iter().collect()));
        let filter: Bitmap = [true, true, false, true].into_iter().collect();
        assert_eq!(
            scores(&scorer, &nullable, Some(&filter), true)?,
            only(&[0, 3])
        );
        assert_eq!(scores(&scorer, &nullable, None, true)?, only(&[0, 2, 3]));
        // A query of another dimension, or a filter of another length, fails.
        let other = Fp16QueryScorer::new(vec![0.0; 3], DistanceType::L2);
        assert!(other.score_column(&column, None, false).is_err());
        let short: Bitmap = [true].into_iter().collect();
        assert!(scorer.score_column(&column, Some(&short), false).is_err());
        Ok(())
    }
}
