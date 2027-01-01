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

//! Flat K-means regions of a whole table. Every row of a table is assigned with one
//! model, so rows of all input blocks share the regions, and nearby regions are then
//! merged into output blocks by the rows they really got.

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::Column;
use databend_storages_common_table_meta::meta::VectorDistanceType;

use crate::vector::VectorDistanceKernel;
use crate::vector_locality::for_each_vector_row;
use crate::vector_locality::normalize_cosine;
use crate::vector_locality::prepare_point;

const TRAINING_ITERATIONS: usize = 12;
const ABORT_CHECK_STRIDE: usize = 1024;
/// Regions whose means are further apart than this many times the variance of the
/// sample do not share a block. Halves of evenly spread points are 3 times apart (on
/// a line, less in more dimensions), and two separate tight groups at least 4 times.
const FAR_VARIANCES: f64 = 3.5;

/// Row and byte size (or upper bound) of a region or output block.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct RegionSize {
    pub rows: usize,
    pub bytes: usize,
}

impl RegionSize {
    pub const fn new(rows: usize, bytes: usize) -> Self {
        Self { rows, bytes }
    }
}

pub struct VectorRegionModel {
    dimension: usize,
    distance: VectorDistanceType,
    kernel: VectorDistanceKernel,
    /// Rows go to the nearest center: the means, normalized for cosine.
    centers: Vec<f32>,
    means: Vec<f32>,
    /// Mean squared distance of the sample to its mean.
    variance: f64,
}

impl VectorRegionModel {
    /// Trains up to `regions` regions; fewer when the sample has fewer distinct vectors,
    /// and none when it has no valid ones. The same sample gives the same model.
    pub fn train(
        samples: Vec<f32>,
        dimension: usize,
        distance: VectorDistanceType,
        regions: usize,
    ) -> Result<Self> {
        Self::train_with_abort(samples, dimension, distance, regions, || Ok(()))
    }

    /// Like [`Self::train`], checking `check_abort` periodically during seeding and updates.
    pub fn train_with_abort<F: Fn() -> Result<()>>(
        mut samples: Vec<f32>,
        dimension: usize,
        distance: VectorDistanceType,
        regions: usize,
        check_abort: F,
    ) -> Result<Self> {
        if dimension == 0 || samples.len() % dimension != 0 {
            return Err(ErrorCode::InvalidClusterKeys(
                "Invalid vector region training dimension",
            ));
        }
        let mut valid = 0;
        for row in 0..samples.len() / dimension {
            let range = row * dimension..(row + 1) * dimension;
            if prepare_point(&mut samples[range.clone()], distance) {
                samples.copy_within(range, valid * dimension);
                valid += 1;
            }
        }
        samples.truncate(valid * dimension);

        let mut model = Self {
            dimension,
            distance,
            kernel: VectorDistanceKernel::new(dimension),
            centers: Vec::new(),
            means: Vec::new(),
            variance: 0.0,
        };
        if valid == 0 {
            return Ok(model);
        }
        model.seed(&samples, regions.max(1), &check_abort)?;
        model.means = model.centers.clone();
        for _ in 0..TRAINING_ITERATIONS {
            model.update(&samples, &check_abort)?;
        }
        model.variance = variance(&samples, dimension);
        Ok(model)
    }

    pub fn region_count(&self) -> usize {
        self.centers.len() / self.dimension
    }

    /// The region of each row, `region_count()` for rows without a valid vector.
    pub fn assign(&self, column: &Column) -> Result<Vec<u32>> {
        let mut point = vec![0.0; self.dimension];
        let mut regions = Vec::with_capacity(column.len());
        for_each_vector_row(column, self.dimension, |row| {
            let valid = row.is_some_and(|values| {
                for (out, value) in point.iter_mut().zip(values) {
                    *out = value.0;
                }
                prepare_point(&mut point, self.distance)
            });
            let region = if valid { self.nearest(&point) } else { None };
            regions.push(region.unwrap_or(self.region_count()) as u32);
            true
        })?;
        Ok(regions)
    }

    /// Merges the nearest regions while they fit `max`, for the size of each region and,
    /// last, of the rows without a valid vector. Those rows and regions that are far apart
    /// are not merged. A region that alone exceeds `max` is returned as it is.
    pub fn merge(&self, sizes: &[RegionSize], max: RegionSize) -> Vec<Vec<usize>> {
        let count = self.region_count();
        debug_assert_eq!(sizes.len(), count + 1);
        let mut sizes = sizes.to_vec();
        let mut groups: Vec<_> = (0..sizes.len()).map(|region| vec![region]).collect();
        let mut active: Vec<_> = (0..count)
            .filter(|region| sizes[*region].rows > 0)
            .collect();
        let mut gaps = vec![0.0; count * count];
        for (i, &a) in active.iter().enumerate() {
            for &b in &active[i + 1..] {
                let gap = squared_gap(self.point(&self.means, a), self.point(&self.means, b));
                gaps[a * count + b] = gap;
                gaps[b * count + a] = gap;
            }
        }

        let far = FAR_VARIANCES * self.variance;
        loop {
            let mut best: Option<(f64, usize, usize)> = None;
            for (i, &a) in active.iter().enumerate() {
                for &b in &active[i + 1..] {
                    let gap = gaps[a * count + b];
                    if gap > far
                        || sizes[a].rows.saturating_add(sizes[b].rows) > max.rows
                        || sizes[a].bytes.saturating_add(sizes[b].bytes) > max.bytes
                    {
                        continue;
                    }
                    // Ward: how much the merge adds to the squared distances to the mean.
                    let (left, right) = (sizes[a].rows as f64, sizes[b].rows as f64);
                    let cost = gap * left * right / (left + right);
                    if best.is_none_or(|(least, ..)| cost < least) {
                        best = Some((cost, a, b));
                    }
                }
            }
            let Some((_, a, b)) = best else {
                break;
            };
            let total = (sizes[a].rows + sizes[b].rows) as f64;
            let (left, right) = (sizes[a].rows as f64 / total, sizes[b].rows as f64 / total);
            let merged_gap = gaps[a * count + b];
            active.retain(|region| *region != b);
            for &other in &active {
                if other != a {
                    let gap = left * gaps[a * count + other] + right * gaps[b * count + other]
                        - left * right * merged_gap;
                    gaps[a * count + other] = gap.max(0.0);
                    gaps[other * count + a] = gap.max(0.0);
                }
            }
            sizes[a].rows += sizes[b].rows;
            sizes[a].bytes += sizes[b].bytes;
            let members = std::mem::take(&mut groups[b]);
            groups[a].extend(members);
        }

        if sizes[count].rows > 0 {
            active.push(count);
        }
        active
            .into_iter()
            .map(|region| std::mem::take(&mut groups[region]))
            .collect()
    }

    fn point<'a>(&self, points: &'a [f32], index: usize) -> &'a [f32] {
        &points[index * self.dimension..(index + 1) * self.dimension]
    }

    /// Cosine points are normalized, so L2 ranks them as cosine does.
    fn distance(&self, left: &[f32], right: &[f32]) -> f32 {
        match self.distance {
            VectorDistanceType::L1 => self.kernel.l1(left, right),
            VectorDistanceType::Dot | VectorDistanceType::L2 => self.kernel.l2_squared(left, right),
        }
    }

    fn nearest(&self, point: &[f32]) -> Option<usize> {
        self.centers
            .chunks_exact(self.dimension)
            .map(|center| self.distance(point, center))
            .enumerate()
            .min_by(|left, right| left.1.total_cmp(&right.1))
            .map(|(region, _)| region)
    }

    /// K-means++ seeds, drawn with a low-discrepancy sequence instead of random numbers.
    /// Stops when every sample is a seed.
    fn seed<F: Fn() -> Result<()>>(
        &mut self,
        samples: &[f32],
        regions: usize,
        check_abort: &F,
    ) -> Result<()> {
        const GOLDEN_RATIO: f64 = 0.618_033_988_749_894_9;
        let count = samples.len() / self.dimension;
        let mut nearest = vec![f32::INFINITY; count];
        let mut next = (count > 0).then_some(0);
        while let Some(seed) = next {
            check_abort()?;
            let center = self.point(samples, seed);
            self.centers.extend_from_slice(center);
            if self.region_count() >= regions {
                break;
            }
            for (row, least) in nearest.iter_mut().enumerate() {
                if row.is_multiple_of(ABORT_CHECK_STRIDE) {
                    check_abort()?;
                }
                *least = least.min(self.distance(self.point(samples, row), center));
            }
            let total: f64 = nearest.iter().map(|distance| f64::from(*distance)).sum();
            let mut rest = (self.region_count() as f64 * GOLDEN_RATIO).fract() * total;
            next = None;
            for (row, distance) in nearest.iter().enumerate() {
                if *distance > 0.0 {
                    next = Some(row);
                    rest -= f64::from(*distance);
                    if rest < 0.0 {
                        break;
                    }
                }
            }
        }
        Ok(())
    }

    fn update<F: Fn() -> Result<()>>(&mut self, samples: &[f32], check_abort: &F) -> Result<()> {
        let mut sums = vec![0.0f64; self.centers.len()];
        let mut counts = vec![0usize; self.region_count()];
        for (row, point) in samples.chunks_exact(self.dimension).enumerate() {
            if row.is_multiple_of(ABORT_CHECK_STRIDE) {
                check_abort()?;
            }
            let Some(region) = self.nearest(point) else {
                return Ok(());
            };
            counts[region] += 1;
            let start = region * self.dimension;
            for (sum, value) in sums[start..start + self.dimension].iter_mut().zip(point) {
                *sum += f64::from(*value);
            }
        }
        for (((count, sum), mean), center) in counts
            .into_iter()
            .zip(sums.chunks_exact(self.dimension))
            .zip(self.means.chunks_exact_mut(self.dimension))
            .zip(self.centers.chunks_exact_mut(self.dimension))
        {
            if count == 0 {
                continue;
            }
            for (m, &s) in mean.iter_mut().zip(sum) {
                *m = (s / count as f64) as f32;
            }
            center.copy_from_slice(mean);
            if self.distance == VectorDistanceType::Dot {
                normalize_cosine(center);
            }
        }
        Ok(())
    }
}

fn squared_gap(left: &[f32], right: &[f32]) -> f64 {
    left.iter()
        .zip(right)
        .map(|(left, right)| (f64::from(*left) - f64::from(*right)).powi(2))
        .sum()
}

fn variance(samples: &[f32], dimension: usize) -> f64 {
    let count = samples.len() / dimension;
    if count == 0 {
        return 0.0;
    }
    let mut mean = vec![0.0f64; dimension];
    for point in samples.chunks_exact(dimension) {
        for (sum, value) in mean.iter_mut().zip(point) {
            *sum += f64::from(*value);
        }
    }
    for sum in &mut mean {
        *sum /= count as f64;
    }
    samples
        .chunks_exact(dimension)
        .flat_map(|point| point.iter().zip(&mean))
        .map(|(value, mean)| (f64::from(*value) - mean).powi(2))
        .sum::<f64>()
        / count as f64
}

#[cfg(test)]
mod tests {
    use databend_common_expression::types::F32;
    use databend_common_expression::types::VectorColumn;

    use super::*;

    const ALL: RegionSize = RegionSize::new(usize::MAX, usize::MAX);

    fn column(data: &[f32]) -> Column {
        Column::Vector(VectorColumn::Float32((
            data.iter()
                .copied()
                .map(F32::from)
                .collect::<Vec<_>>()
                .into(),
            2,
        )))
    }

    fn sizes(model: &VectorRegionModel, regions: &[u32]) -> Vec<RegionSize> {
        let mut out = vec![RegionSize::default(); model.region_count() + 1];
        for &r in regions {
            out[r as usize].rows += 1;
            out[r as usize].bytes += 10;
        }
        out
    }

    fn group_rows(sizes: &[RegionSize], groups: &[Vec<usize>]) -> Vec<usize> {
        let mut out: Vec<_> = groups
            .iter()
            .map(|g| g.iter().map(|&r| sizes[r].rows).sum())
            .collect();
        out.sort_unstable();
        out
    }

    #[test]
    fn assign_and_merge_respect_distance_and_limits() -> Result<()> {
        // Distant groups stay separate.
        let far = [0.0, 0.0, 1000.0, 0.0].repeat(8);
        let model = VectorRegionModel::train(far.clone(), 2, VectorDistanceType::L2, 8)?;
        let regions = model.assign(&column(&far))?;
        assert_eq!(model.region_count(), 2);
        assert_ne!(regions[0], regions[1]);
        let s = sizes(&model, &regions);
        assert_eq!(group_rows(&s, &model.merge(&s, ALL)), vec![8, 8]);

        // Near regions merge up to the row or byte limit.
        let near: Vec<_> = (0..64).flat_map(|i| [i as f32, 0.0]).collect();
        for dist in [VectorDistanceType::L1, VectorDistanceType::L2] {
            let model = VectorRegionModel::train(near.clone(), 2, dist, 8)?;
            let s = sizes(&model, &model.assign(&column(&near))?);
            assert_eq!(model.region_count(), 8);
            assert_eq!(group_rows(&s, &model.merge(&s, ALL)), vec![64]);
            for max in [
                RegionSize::new(32, usize::MAX),
                RegionSize::new(usize::MAX, 320),
            ] {
                let rows = group_rows(&s, &model.merge(&s, max));
                assert!(rows.len() < 8 && rows.iter().all(|&r| r <= 32));
                assert_eq!(rows.iter().sum::<usize>(), 64);
            }
        }
        Ok(())
    }

    #[test]
    fn invalid_rows_empty_samples_and_abort() -> Result<()> {
        let model = VectorRegionModel::train([3.0, 4.0].repeat(16), 2, VectorDistanceType::Dot, 8)?;
        let points = column(&[6.0, 8.0, 0.0, 0.0, f32::NAN, 1.0, 1.0, 1.0])
            .wrap_nullable(Some(vec![true, true, true, false].into_iter().collect()));
        let regions = model.assign(&points)?;
        assert_eq!(
            (model.region_count(), regions.as_slice()),
            (1, &[0, 1, 1, 1][..])
        );
        assert_eq!(model.merge(&sizes(&model, &regions), ALL), vec![
            vec![0],
            vec![1]
        ]);

        let empty = VectorRegionModel::train(vec![0.0; 8], 2, VectorDistanceType::Dot, 8)?;
        assert_eq!(
            (empty.region_count(), empty.assign(&points)?),
            (0, vec![0; 4])
        );
        assert_eq!(empty.merge(&[RegionSize::new(4, 40)], ALL), vec![vec![0]]);

        let calls = std::cell::Cell::new(0usize);
        let aborted = VectorRegionModel::train_with_abort(
            [1.0, 0.0, 0.0, 1.0].repeat(4),
            2,
            VectorDistanceType::L2,
            2,
            || {
                let n = calls.get();
                calls.set(n + 1);
                if n >= 1 {
                    Err(ErrorCode::AbortedQuery("aborted"))
                } else {
                    Ok(())
                }
            },
        );
        assert!(aborted.is_err());
        assert_eq!(calls.get(), 2);
        Ok(())
    }
}
