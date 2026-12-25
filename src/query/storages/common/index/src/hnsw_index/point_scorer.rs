// Copyright Qdrant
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

use databend_common_expression::Column;
use databend_common_expression::ScalarRef;
use databend_common_expression::types::Bitmap;
use databend_common_expression::types::F32;
use databend_common_expression::types::VectorScalarRef;

use crate::DistanceType;
use crate::hnsw_index::common::hugepage::HugePageBytes;
use crate::hnsw_index::common::prefetch::MAX_UNPREFETCHED_BATCH;
use crate::hnsw_index::common::prefetch::prefetch_whole_slice;
use crate::hnsw_index::common::types::PointOffsetType;
use crate::hnsw_index::common::types::ScoreType;
use crate::hnsw_index::common::types::ScoredPointOffset;
use crate::hnsw_index::common::utils::is_dense_batch;
use crate::hnsw_index::quantization::EncodedQueryU8;
use crate::hnsw_index::quantization::EncodedVectorsU8;
use crate::hnsw_index::quantization::encoded_vectors::EncodedVectors;
use crate::hnsw_index::spaces::simple::similarity;

pub enum RawScorer<'a> {
    Original(OriginalRawScorer<'a>),
    Quantized(QuantizedRawScorer<'a>),
}

pub struct OriginalRawScorer<'a> {
    pub distance_type: DistanceType,
    pub index: usize,
    pub column: &'a Column,
}

pub struct QuantizedRawScorer<'a> {
    pub query: EncodedQueryU8,
    pub vector: &'a EncodedVectorsU8<HugePageBytes>,
    /// Points scored against the query, by every scorer of this search: a
    /// diagnostic of the search cost (temporary).
    pub scored: std::cell::Cell<usize>,
}

impl RawScorer<'_> {
    pub fn score_point(&self, point_id: PointOffsetType) -> ScoreType {
        match self {
            RawScorer::Original(original) => {
                let self_val = unsafe { original.column.index_unchecked(original.index) };
                let point_val = unsafe { original.column.index_unchecked(point_id as usize) };
                calculate_score(original.distance_type, self_val, point_val)
            }
            RawScorer::Quantized(quantized) => {
                quantized.scored.set(quantized.scored.get() + 1);
                quantized.vector.score_point(&quantized.query, point_id)
            }
        }
    }

    /// Hints the CPU to load the vector of `point_id` ahead of scoring it.
    #[inline]
    pub fn prefetch(&self, point_id: PointOffsetType) {
        match self {
            // The build scores the original vectors, which do not fit in the
            // cache. They are hinted whole.
            RawScorer::Original(original) => {
                let bytes = match unsafe { original.column.index_unchecked(point_id as usize) } {
                    // SAFETY: `F32` and `i8` have no padding, so the bytes of the
                    // vector are initialized and live as long as `values`.
                    ScalarRef::Vector(VectorScalarRef::Float32(values)) => unsafe {
                        std::slice::from_raw_parts(
                            values.as_ptr().cast::<u8>(),
                            std::mem::size_of_val(values),
                        )
                    },
                    ScalarRef::Vector(VectorScalarRef::Int8(values)) => unsafe {
                        std::slice::from_raw_parts(values.as_ptr().cast::<u8>(), values.len())
                    },
                    _ => return,
                };
                prefetch_whole_slice(bytes);
            }
            RawScorer::Quantized(quantized) => quantized.vector.prefetch(point_id),
        }
    }

    /// Like [`Self::prefetch`], but no deeper than L2.
    #[inline]
    pub fn prefetch_l2(&self, point_id: PointOffsetType) {
        if let RawScorer::Quantized(quantized) = self {
            quantized.vector.prefetch_l2(point_id);
        }
    }

    /// The near and far prefetch windows for scoring a batch, in vectors, or
    /// `None` when prefetch does not help.
    pub fn prefetch_windows(&self) -> Option<(usize, usize)> {
        match self {
            // The next original vector is hinted into L1 while the current one
            // is scored, with no L2 window.
            RawScorer::Original(_) => Some((1, 0)),
            RawScorer::Quantized(quantized) => quantized.vector.prefetch_windows(),
        }
    }

    pub fn score_internal(&self, point_a: PointOffsetType, point_b: PointOffsetType) -> ScoreType {
        match self {
            RawScorer::Original(original) => {
                let point_a_val = unsafe { original.column.index_unchecked(point_a as usize) };
                let point_b_val = unsafe { original.column.index_unchecked(point_b as usize) };
                calculate_score(original.distance_type, point_a_val, point_b_val)
            }
            RawScorer::Quantized(quantized) => quantized.vector.score_internal(point_a, point_b),
        }
    }
}

pub struct FilteredScorer<'a> {
    raw_scorer: &'a RawScorer<'a>,
    /// One bit per row marks the points the search may return. `None` allows
    /// every point. Only ACORN and sweeping expand rejected points, see
    /// `SearchAlgorithm`.
    filter_context: Option<&'a Bitmap>,
    points_buffer: Vec<ScoredPointOffset>,
}

impl<'a> FilteredScorer<'a> {
    pub fn new(raw_scorer: &'a RawScorer, filter_context: Option<&'a Bitmap>) -> Self {
        FilteredScorer {
            raw_scorer,
            filter_context,
            points_buffer: Vec::new(),
        }
    }

    /// The filter, `None` when every point passes.
    pub fn filter(&self) -> Option<&'a Bitmap> {
        self.filter_context
    }

    /// A scorer of the same query that passes every point.
    pub fn unfiltered(&self) -> FilteredScorer<'a> {
        FilteredScorer::new(self.raw_scorer, None)
    }

    /// Return true if vector satisfies current search context for given point:
    /// it satisfies the filter context.
    pub fn check_vector(&self, point_id: PointOffsetType) -> bool {
        self.filter_context
            .is_none_or(|filter| filter.get_bit(point_id as usize))
    }

    /// Method filters and calculates scores for the given slice of points IDs
    ///
    /// For performance reasons this function mutates input values.
    /// For result slice allocation this function mutates self.
    ///
    /// # Arguments
    ///
    /// * `point_ids` - list of points to score. *Warn*: This input will be wrecked during the execution.
    /// * `limit` - limits the number of points to process after filtering.
    pub fn score_points(
        &mut self,
        point_ids: &mut Vec<PointOffsetType>,
        limit: usize,
    ) -> &[ScoredPointOffset] {
        point_ids.retain(|&point_id| self.check_vector(point_id));
        if limit != 0 {
            point_ids.truncate(limit);
        }

        self.score_points_unfiltered(point_ids)
    }

    /// Scores `point_ids` as they are: the caller has checked them.
    pub fn score_points_unfiltered(
        &mut self,
        point_ids: &[PointOffsetType],
    ) -> &[ScoredPointOffset] {
        let count = point_ids.len();
        if self.points_buffer.len() < count {
            self.points_buffer
                .resize_with(count, ScoredPointOffset::default);
        }
        // Prefetch `near` vectors ahead into L1 and `far` vectors ahead into L2,
        // so that a bounded number of loads overlap with scoring. Tiny batches and
        // nearly consecutive ids gain nothing from hints.
        let windows = self
            .raw_scorer
            .prefetch_windows()
            .filter(|_| count > MAX_UNPREFETCHED_BATCH && !is_dense_batch(point_ids));
        if let Some((near, far)) = windows {
            for &point_id in point_ids.iter().take(far).skip(near) {
                self.raw_scorer.prefetch_l2(point_id);
            }
            for &point_id in point_ids.iter().take(near) {
                self.raw_scorer.prefetch(point_id);
            }
        }
        for (i, &point_id) in point_ids.iter().enumerate() {
            if let Some((near, far)) = windows {
                if let Some(&upcoming) = point_ids.get(i + far).filter(|_| far > 0) {
                    self.raw_scorer.prefetch_l2(upcoming);
                }
                if let Some(&upcoming) = point_ids.get(i + near) {
                    self.raw_scorer.prefetch(upcoming);
                }
            }
            self.points_buffer[i] = ScoredPointOffset {
                idx: point_id,
                score: self.raw_scorer.score_point(point_id),
            };
        }
        &self.points_buffer[..count]
    }

    pub fn score_point(&self, point_id: PointOffsetType) -> ScoreType {
        self.raw_scorer.score_point(point_id)
    }

    pub fn score_internal(&self, point_a: PointOffsetType, point_b: PointOffsetType) -> ScoreType {
        self.raw_scorer.score_internal(point_a, point_b)
    }
}

fn calculate_score(distance_type: DistanceType, lhs: ScalarRef, rhs: ScalarRef) -> f32 {
    match (lhs, rhs) {
        (
            ScalarRef::Vector(VectorScalarRef::Int8(lhs)),
            ScalarRef::Vector(VectorScalarRef::Int8(rhs)),
        ) => {
            let l: Vec<_> = lhs.iter().map(|v| *v as f32).collect();
            let r: Vec<_> = rhs.iter().map(|v| *v as f32).collect();
            similarity(distance_type, &l, &r)
        }
        (
            ScalarRef::Vector(VectorScalarRef::Float32(lhs)),
            ScalarRef::Vector(VectorScalarRef::Float32(rhs)),
        ) => {
            let l = unsafe { std::mem::transmute::<&[F32], &[f32]>(lhs) };
            let r = unsafe { std::mem::transmute::<&[F32], &[f32]>(rhs) };
            similarity(distance_type, l, r)
        }
        (_, _) => 0.0,
    }
}

#[cfg(test)]
mod tests {
    use std::sync::atomic::AtomicBool;

    use databend_common_expression::types::VectorColumn;

    use super::*;
    use crate::hnsw_index::quantization::VectorParameters;

    /// Scoring a batch with prefetch scores every point as alone, and keeps at
    /// most `limit` points.
    #[test]
    fn test_score_points_with_prefetch() -> databend_common_exception::Result<()> {
        // 4,200 vectors of 260 bytes: over 1 MiB, so prefetch is used.
        let (dim, count) = (256, 4200);
        let data: Vec<f32> = (0..dim * count)
            .map(|i| ((i * 37 % 101) as f32 - 50.0) / 25.0)
            .collect();
        let params = VectorParameters {
            dim,
            count,
            distance_type: DistanceType::L2,
            invert: true,
        };
        let encoded = EncodedVectorsU8::encode(
            data.chunks(dim),
            std::iter::repeat_n(true, count),
            Vec::new(),
            &params,
            None,
            &AtomicBool::new(false),
        )?;
        let vectors = EncodedVectorsU8::<HugePageBytes>::load(
            &encoded.build_data()?,
            &encoded.build_meta()?,
            &params,
        )?;
        assert!(vectors.prefetch_windows().is_some());
        let query: Vec<f32> = (0..dim).map(|i| (i as f32 - 128.0) / 64.0).collect();
        let raw_scorer = RawScorer::Quantized(QuantizedRawScorer {
            query: vectors.encode_query(&query),
            vector: &vectors,
            scored: Default::default(),
        });
        let mut scorer = FilteredScorer::new(&raw_scorer, None);
        for (len, limit) in [(0, 0), (2, 0), (40, 0), (40, 16), (10, 32)] {
            let mut ids: Vec<u32> = (0..len).map(|i| (i * 977 % count) as u32).collect();
            let expected: Vec<ScoredPointOffset> = ids
                .iter()
                .take(if limit == 0 { len } else { limit })
                .map(|&idx| ScoredPointOffset {
                    idx,
                    score: raw_scorer.score_point(idx),
                })
                .collect();
            assert_eq!(scorer.score_points(&mut ids, limit), expected.as_slice());
        }
        Ok(())
    }

    /// A filter keeps the search to its points: the others are neither scored
    /// nor returned, and `check_vector` reports them.
    #[test]
    fn test_score_points_with_filter() {
        let (dim, count) = (4, 16);
        let values: Vec<F32> = (0..dim * count)
            .map(|i| F32::from((i % 7) as f32 - 3.0))
            .collect();
        let column = Column::Vector(VectorColumn::Float32((values.into(), dim)));
        let raw_scorer = RawScorer::Original(OriginalRawScorer {
            distance_type: DistanceType::L2,
            index: 0,
            column: &column,
        });
        // Even rows pass.
        let filter: Bitmap = (0..count).map(|i| i % 2 == 0).collect();
        let mut scorer = FilteredScorer::new(&raw_scorer, Some(&filter));
        assert!(scorer.check_vector(0));
        assert!(!scorer.check_vector(1));
        for limit in [0, 3] {
            let mut ids: Vec<u32> = (0..count as u32).collect();
            let scores = scorer.score_points(&mut ids, limit);
            let expected: Vec<u32> = (0..count as u32)
                .filter(|id| id % 2 == 0)
                .take(if limit == 0 { count } else { limit })
                .collect();
            assert_eq!(
                scores.iter().map(|score| score.idx).collect::<Vec<_>>(),
                expected
            );
            assert!(
                scores
                    .iter()
                    .all(|score| score.score == raw_scorer.score_point(score.idx))
            );
        }
        // Without a filter every point passes.
        let scorer = FilteredScorer::new(&raw_scorer, None);
        assert!((0..count as u32).all(|id| scorer.check_vector(id)));

        // `score_points_unfiltered` scores the points as given, filter or not:
        // ACORN checks them itself.
        let mut scorer = FilteredScorer::new(&raw_scorer, Some(&filter));
        let ids: Vec<u32> = vec![1, 2, 3];
        let scores = scorer.score_points_unfiltered(&ids);
        assert_eq!(
            scores.iter().map(|score| score.idx).collect::<Vec<_>>(),
            ids
        );
        assert!(
            scores
                .iter()
                .all(|score| score.score == raw_scorer.score_point(score.idx))
        );
    }

    /// The build scores original vectors through the same prefetch loop, and
    /// every point still gets the score it has alone.
    #[test]
    fn test_score_points_original_with_prefetch() {
        let (dim, count) = (768, 600);
        let values: Vec<F32> = (0..dim * count)
            .map(|i| F32::from(((i * 37 % 101) as f32 - 50.0) / 25.0))
            .collect();
        let column = Column::Vector(VectorColumn::Float32((values.into(), dim)));
        for distance_type in [DistanceType::Dot, DistanceType::L1, DistanceType::L2] {
            let raw_scorer = RawScorer::Original(OriginalRawScorer {
                distance_type,
                index: 7,
                column: &column,
            });
            assert_eq!(raw_scorer.prefetch_windows(), Some((1, 0)));
            let mut scorer = FilteredScorer::new(&raw_scorer, None);
            for (len, limit) in [(0, 0), (2, 0), (3, 0), (40, 0), (40, 16), (10, 32)] {
                let mut ids: Vec<u32> = (0..len).map(|i| (i * 977 % count) as u32).collect();
                let expected: Vec<ScoredPointOffset> = ids
                    .iter()
                    .take(if limit == 0 { len } else { limit })
                    .map(|&idx| ScoredPointOffset {
                        idx,
                        score: raw_scorer.score_point(idx),
                    })
                    .collect();
                assert_eq!(scorer.score_points(&mut ids, limit), expected.as_slice());
            }
        }
    }
}
