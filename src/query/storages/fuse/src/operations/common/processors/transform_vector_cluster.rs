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

use std::sync::Arc;
use std::time::Instant;

use databend_common_exception::Result;
use databend_common_expression::DataBlock;
use databend_common_expression::FromData;
use databend_common_expression::types::UInt64Type;
use databend_common_pipeline_transforms::AccumulatingTransform;
use databend_storages_common_index::INVALID_VECTOR_LAYOUT_KEY;
use databend_storages_common_index::VectorLayoutModel;
use databend_storages_common_index::for_each_vector_row;
use databend_storages_common_index::is_layout_point;
use databend_storages_common_table_meta::meta::VectorDistanceType;
use databend_storages_common_table_meta::table::VECTOR_REFINE_PAGE_ROWS;
use log::info;
use parking_lot::Mutex;

/// Training sample of the layout model: this many bytes, up to `MAX_TRAINING_ROWS` rows.
const TRAINING_BYTES: usize = 16 * 1024 * 1024;
const MAX_TRAINING_ROWS: usize = 16_384;
/// Bytes a lane buffers before the model is trained; beyond, the model is frozen.
const MAX_PENDING_BYTES: usize = 64 * 1024 * 1024;
/// Blocks of `rows_per_block` rows the leaves of the model cover.
const LAYOUT_BLOCK_BUDGET: usize = 64;

/// The layout model of one INSERT or recluster task, shared by its lanes. Each row
/// gets its model leaf as sort key, so rows of all lanes and batches sort together:
/// nearby vectors share a leaf and nearby leaves have close keys.
///
/// A recluster gives every task the model it trained on a sample of all its input
/// blocks, see `create_with_model`. Otherwise, the model is trained once on a
/// sample of the first rows of any lane; a full sample, buffering pressure or the
/// end of input freezes it, so no lane waits for another.
pub struct SharedVectorLayout {
    dimension: usize,
    distance: VectorDistanceType,
    training_rows: usize,
    leaf_budget: usize,
    state: Mutex<LayoutState>,
}

#[derive(Default)]
struct LayoutState {
    samples: Vec<f32>,
    model: Option<Arc<VectorLayoutModel>>,
}

impl SharedVectorLayout {
    pub fn create(
        dimension: usize,
        distance: VectorDistanceType,
        rows_per_block: usize,
    ) -> Arc<Self> {
        let training_rows = (TRAINING_BYTES / dimension.max(1) / std::mem::size_of::<f32>())
            .clamp(1, MAX_TRAINING_ROWS);
        Arc::new(Self {
            dimension,
            distance,
            training_rows,
            leaf_budget: Self::leaf_budget(rows_per_block),
            state: Mutex::new(LayoutState::default()),
        })
    }

    /// A layout that assigns keys with `model` from the first row, without sampling.
    pub fn create_with_model(model: Arc<VectorLayoutModel>) -> Arc<Self> {
        Arc::new(Self {
            dimension: model.dimension(),
            distance: model.distance_type(),
            training_rows: 0,
            leaf_budget: model.leaf_count(),
            state: Mutex::new(LayoutState {
                samples: Vec::new(),
                model: Some(model),
            }),
        })
    }

    /// Leaves for blocks of `rows_per_block` rows: about one FP16 page of rows each
    /// over `LAYOUT_BLOCK_BUDGET` blocks, so a query's candidates share pages; the
    /// model caps it.
    pub fn leaf_budget(rows_per_block: usize) -> usize {
        rows_per_block
            .max(1)
            .saturating_mul(LAYOUT_BLOCK_BUDGET)
            .div_ceil(VECTOR_REFINE_PAGE_ROWS)
    }

    /// Adds the vectors of `block` to the sample; returns whether the model is trained.
    fn observe(&self, block: &DataBlock, input_offset: usize) -> Result<bool> {
        let mut state = self.state.lock();
        if state.model.is_some() {
            return Ok(true);
        }
        let column = block.get_by_offset(input_offset).to_column();
        // Only the vectors that get a leaf are sampled.
        let samples = &mut state.samples;
        for_each_vector_row(&column, self.dimension, |row| {
            if let Some(point) = row {
                let start = samples.len();
                samples.extend(point.iter().map(|v| v.0));
                if !is_layout_point(&samples[start..], self.distance) {
                    samples.truncate(start);
                }
            }
            samples.len() / self.dimension < self.training_rows
        })?;
        if state.samples.len() / self.dimension >= self.training_rows {
            self.freeze_locked(&mut state)?;
        }
        Ok(state.model.is_some())
    }

    /// Trains the model on the sample, once. Without samples there is no model.
    fn freeze_locked(&self, state: &mut LayoutState) -> Result<()> {
        if state.model.is_some() || state.samples.is_empty() {
            return Ok(());
        }
        let start = Instant::now();
        let training_rows = state.samples.len() / self.dimension;
        let model = VectorLayoutModel::train(
            std::mem::take(&mut state.samples),
            self.dimension,
            self.distance,
            self.leaf_budget,
        )?;
        info!(
            "Vector layout model trained: training_rows={training_rows}, leaves={}, elapsed_ms={}",
            model.leaf_count(),
            start.elapsed().as_millis()
        );
        state.model = Some(Arc::new(model));
        Ok(())
    }

    fn freeze(&self) -> Result<()> {
        let mut state = self.state.lock();
        self.freeze_locked(&mut state)
    }

    /// `block` with the sort key column appended.
    fn append_keys(
        &self,
        mut block: DataBlock,
        vector_column_input_offset: usize,
    ) -> Result<DataBlock> {
        let model = self.state.lock().model.clone();
        // Without a model, every sampled row was invalid, and so are these rows.
        let keys = match model {
            Some(model) => {
                model.layout_keys(&block.get_by_offset(vector_column_input_offset).to_column())?
            }
            None => vec![INVALID_VECTOR_LAYOUT_KEY; block.num_rows()],
        };
        block.add_column(UInt64Type::from_data(keys));
        Ok(block)
    }
}

/// Appends each row's layout key (see [`SharedVectorLayout`]) as the vector cluster
/// sort key, buffering rows until the model is trained.
pub struct TransformVectorCluster {
    vector_column_input_offset: usize,
    layout: Arc<SharedVectorLayout>,
    pending_blocks: Vec<DataBlock>,
    pending_bytes: usize,
}

impl TransformVectorCluster {
    /// `layout` is created once per task, outside the factory of the lanes.
    pub fn new(vector_column_input_offset: usize, layout: Arc<SharedVectorLayout>) -> Self {
        Self {
            vector_column_input_offset,
            layout,
            pending_blocks: Vec::new(),
            pending_bytes: 0,
        }
    }

    fn drain(&mut self) -> Result<Vec<DataBlock>> {
        self.pending_bytes = 0;
        std::mem::take(&mut self.pending_blocks)
            .into_iter()
            .map(|block| {
                self.layout
                    .append_keys(block, self.vector_column_input_offset)
            })
            .collect()
    }
}

impl AccumulatingTransform for TransformVectorCluster {
    const NAME: &'static str = "TransformVectorCluster";

    fn transform(&mut self, mut data: DataBlock) -> Result<Vec<DataBlock>> {
        if data.is_empty() {
            data.add_column(UInt64Type::from_data(Vec::<u64>::new()));
            return Ok(vec![data]);
        }
        let ready = self
            .layout
            .observe(&data, self.vector_column_input_offset)?;
        self.pending_bytes = self.pending_bytes.saturating_add(data.memory_size());
        self.pending_blocks.push(data);
        if ready || self.pending_bytes >= MAX_PENDING_BYTES {
            // Buffering pressure freezes the model on the sample so far.
            self.layout.freeze()?;
            return self.drain();
        }
        Ok(Vec::new())
    }

    fn on_finish(&mut self, output: bool) -> Result<Vec<DataBlock>> {
        if !output {
            self.pending_blocks.clear();
            self.pending_bytes = 0;
            return Ok(Vec::new());
        }
        if self.pending_blocks.is_empty() {
            return Ok(Vec::new());
        }
        self.layout.freeze()?;
        self.drain()
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;

    use databend_common_expression::BlockEntry;
    use databend_common_expression::Column;
    use databend_common_expression::ScalarRef;
    use databend_common_expression::types::F32;
    use databend_common_expression::types::Int32Type;
    use databend_common_expression::types::NumberScalar;
    use databend_common_expression::types::StringType;
    use databend_common_expression::types::VectorColumn;

    use super::*;

    /// Rows `start..start + count`: id, vector (`[1, 0]` for even ids, `[-1, 0]` for odd), string.
    fn rows(start: i32, count: usize) -> DataBlock {
        let ids = (start..start + count as i32).collect::<Vec<_>>();
        let vectors: Vec<_> = ids
            .iter()
            .flat_map(|id| {
                [
                    F32::from(if id % 2 == 0 { 1.0 } else { -1.0 }),
                    F32::from(0.0),
                ]
            })
            .collect();
        DataBlock::new(
            vec![
                BlockEntry::from(Int32Type::from_data(ids.clone())),
                Column::Vector(VectorColumn::Float32((vectors.into(), 2))).into(),
                StringType::from_data(ids.iter().map(|id| format!("row-{id}")).collect::<Vec<_>>())
                    .into(),
            ],
            count,
        )
    }

    fn shared(training_rows: usize) -> Arc<SharedVectorLayout> {
        let mut shared = SharedVectorLayout::create(2, VectorDistanceType::Dot, 100_000);
        Arc::get_mut(&mut shared).unwrap().training_rows = training_rows;
        shared
    }

    /// The key of each id; checks that every row is output once and unchanged.
    fn keys(blocks: &[DataBlock]) -> BTreeMap<i32, u64> {
        let mut keys = BTreeMap::new();
        for block in blocks {
            for row in 0..block.num_rows() {
                let Some(ScalarRef::Number(NumberScalar::Int32(id))) =
                    block.get_by_offset(0).index(row)
                else {
                    unreachable!();
                };
                let Some(ScalarRef::Number(NumberScalar::UInt64(key))) =
                    block.get_by_offset(3).index(row)
                else {
                    unreachable!();
                };
                let original = rows(id, 1);
                for column in 0..3 {
                    assert_eq!(
                        block.get_by_offset(column).index(row),
                        original.get_by_offset(column).index(0)
                    );
                }
                assert!(keys.insert(id, key).is_none());
            }
        }
        keys
    }

    /// Even and odd ids get one key each, whatever lane or batch they come in.
    fn assert_two_leaves(keys: &BTreeMap<i32, u64>) {
        let (even, odd) = (keys[&0], keys[&1]);
        assert_ne!(even, odd);
        for (id, key) in keys {
            assert_eq!(*key, if id % 2 == 0 { even } else { odd });
        }
    }

    #[test]
    fn parallel_lanes_and_later_batches_share_one_frozen_model() -> Result<()> {
        let layout = shared(8);
        let mut a = TransformVectorCluster::new(1, layout.clone());
        let mut b = TransformVectorCluster::new(1, layout.clone());
        assert!(a.transform(rows(0, 4))?.is_empty());
        let mut output = b.transform(rows(4, 4))?;
        let model = layout.state.lock().model.clone().unwrap();
        output.extend(a.on_finish(true)?);
        output.extend(b.transform(rows(8, 4))?);
        output.extend(b.on_finish(true)?);
        assert!(Arc::ptr_eq(
            &model,
            layout.state.lock().model.as_ref().unwrap()
        ));
        assert!(layout.state.lock().samples.is_empty());
        let keys = keys(&output);
        assert_eq!(keys.len(), 12);
        assert_two_leaves(&keys);
        Ok(())
    }

    #[test]
    fn concurrent_lanes_keep_one_model() -> Result<()> {
        let layout = shared(8);
        let workers: Vec<_> = (0..4)
            .map(|worker| {
                let layout = layout.clone();
                databend_common_base::runtime::Thread::spawn(move || -> Result<Vec<DataBlock>> {
                    let mut lane = TransformVectorCluster::new(1, layout);
                    let mut output = lane.transform(rows(worker * 8, 8))?;
                    output.extend(lane.on_finish(true)?);
                    Ok(output)
                })
            })
            .collect();
        let mut output = Vec::new();
        for worker in workers {
            output.extend(worker.join()??);
        }
        let keys = keys(&output);
        assert_eq!(keys.len(), 32);
        assert_two_leaves(&keys);
        assert!(layout.state.lock().samples.is_empty());
        Ok(())
    }

    #[test]
    fn early_finish_or_buffer_pressure_freezes_once() -> Result<()> {
        for pressure in [false, true] {
            let layout = shared(1000);
            let mut a = TransformVectorCluster::new(1, layout.clone());
            if pressure {
                a.pending_bytes = MAX_PENDING_BYTES;
            }
            let mut output = a.transform(rows(0, 8))?;
            output.extend(a.on_finish(true)?);
            let model = layout.state.lock().model.clone().unwrap();
            let mut b = TransformVectorCluster::new(1, layout.clone());
            output.extend(b.transform(rows(8, 8))?);
            output.extend(b.on_finish(true)?);
            assert!(Arc::ptr_eq(
                &model,
                layout.state.lock().model.as_ref().unwrap()
            ));
            assert_eq!(keys(&output).len(), 16);
        }
        Ok(())
    }

    #[test]
    fn invalid_prefix_does_not_freeze_a_useless_model_or_drop_rows() -> Result<()> {
        let layout = shared(8);
        let invalid = Column::Vector(VectorColumn::Float32((vec![F32::from(0.0); 8].into(), 2)));
        let block = DataBlock::new(vec![invalid.into()], 4);
        let mut a = TransformVectorCluster::new(0, layout.clone());
        assert!(a.transform(block)?.is_empty());
        let output = a.on_finish(true)?;
        assert!(layout.state.lock().model.is_none());
        for row in 0..4 {
            assert_eq!(
                output[0].get_by_offset(1).index(row),
                Some(ScalarRef::Number(NumberScalar::UInt64(
                    INVALID_VECTOR_LAYOUT_KEY
                )))
            );
        }
        let mut b = TransformVectorCluster::new(1, layout.clone());
        let output = b.transform(rows(0, 8))?;
        assert_eq!(output.iter().map(DataBlock::num_rows).sum::<usize>(), 8);
        assert!(layout.state.lock().model.is_some());
        Ok(())
    }

    /// A layout made with a trained model outputs every batch at once, with the
    /// keys of that model.
    #[test]
    fn a_given_model_needs_no_sample() -> Result<()> {
        let samples: Vec<f32> = rows(0, 16)
            .get_by_offset(1)
            .to_column()
            .as_vector()
            .and_then(|vector| vector.as_float32())
            .map(|(values, _)| values.iter().map(|v| v.0).collect())
            .unwrap();
        let model = Arc::new(VectorLayoutModel::train(
            samples,
            2,
            VectorDistanceType::Dot,
            16,
        )?);
        let layout = SharedVectorLayout::create_with_model(model.clone());
        let mut lane = TransformVectorCluster::new(1, layout.clone());
        let output = lane.transform(rows(0, 4))?;
        assert_eq!(output.iter().map(DataBlock::num_rows).sum::<usize>(), 4);
        assert!(lane.on_finish(true)?.is_empty());
        assert!(Arc::ptr_eq(
            &model,
            layout.state.lock().model.as_ref().unwrap()
        ));
        assert_two_leaves(&keys(&output));
        Ok(())
    }

    #[test]
    fn empty_and_cancelled_inputs() -> Result<()> {
        let layout = shared(8);
        let mut a = TransformVectorCluster::new(1, layout.clone());
        assert_eq!(a.transform(DataBlock::empty())?[0].num_rows(), 0);
        assert!(a.transform(rows(0, 2))?.is_empty());
        assert!(a.on_finish(false)?.is_empty());
        assert!(a.pending_blocks.is_empty());
        assert!(layout.state.lock().model.is_none());
        Ok(())
    }
}
