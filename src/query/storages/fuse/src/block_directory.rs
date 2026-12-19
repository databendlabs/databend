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

//! The blocks covered by a secondary index at one base table snapshot.
//! Segment paths identify unchanged segments across snapshots. Block UUIDs
//! identify blocks even when a segment rewrite moves them to a different path.

use std::collections::HashMap;
use std::collections::HashSet;
use std::sync::Arc;

use arrow_array::Array;
use arrow_array::RecordBatch;
use arrow_array::builder::FixedSizeBinaryBuilder;
use arrow_array::builder::UInt32Builder;
use arrow_array::cast::AsArray;
use arrow_array::types::UInt32Type;
use arrow_schema::DataType;
use arrow_schema::Field;
use arrow_schema::Schema;
use databend_common_catalog::plan::block_id_from_location;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_storages_common_cache::CachePolicy;
use databend_storages_common_cache::Reader;
use databend_storages_common_table_meta::meta::BlockMeta;
use databend_storages_common_table_meta::meta::Location;
use databend_storages_common_table_meta::meta::TableSnapshot;
use futures::StreamExt;
use futures::stream;
use opendal::Operator;
use parquet::arrow::ArrowWriter;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use parquet::file::properties::WriterProperties;
use uuid::Uuid;

use crate::io::SegmentInfoReader;

pub struct BlockDirectory {
    snapshot_id: Uuid,
    segments: HashMap<String, u32>,
    blocks: HashMap<Uuid, u32>,
}

impl BlockDirectory {
    fn for_snapshot(snapshot: &TableSnapshot) -> Result<Self> {
        let mut segments = HashMap::with_capacity(snapshot.segments.len());
        for (idx, (path, _)) in snapshot.segments.iter().enumerate() {
            let ordinal = u32::try_from(idx)
                .map_err(|_| ErrorCode::StorageOther("Too many segments for a block directory"))?;
            if segments.insert(path.clone(), ordinal).is_some() {
                return Err(ErrorCode::StorageOther(format!("Duplicate segment {path}")));
            }
        }
        let mut blocks = HashMap::new();
        blocks
            .try_reserve(snapshot.summary.block_count as usize)
            .map_err(|e| {
                ErrorCode::StorageOther(format!("Cannot allocate block directory: {e}"))
            })?;
        Ok(Self {
            snapshot_id: snapshot.snapshot_id,
            segments,
            blocks,
        })
    }

    /// With no previous directory, every block needs indexing. Otherwise read
    /// only the target segments absent from the previous snapshot.
    ///
    /// Pass each new block and its target segment ordinal to the caller while
    /// the segment is in memory. A full build need not retain all block metas.
    /// Publish the resulting index rows only after the whole build succeeds.
    pub async fn build(
        snapshot: &TableSnapshot,
        previous: Option<&Self>,
        reader: &SegmentInfoReader,
        policy: CachePolicy,
        concurrency: usize,
        mut on_added: impl FnMut(usize, Arc<BlockMeta>) -> Result<()>,
    ) -> Result<Self> {
        let mut directory = Self::for_snapshot(snapshot)?;
        if let Some(old) = previous {
            let mut remap = vec![None; old.segments.len()];
            for (path, &ordinal) in &old.segments {
                remap[ordinal as usize] = directory.segments.get(path).copied();
            }
            for (&id, &ordinal) in &old.blocks {
                if let Some(new_ordinal) = remap[ordinal as usize] {
                    directory.blocks.insert(id, new_ordinal);
                }
            }
        }

        let new_segments = snapshot
            .segments
            .iter()
            .enumerate()
            .filter(|(_, (path, _))| previous.is_none_or(|old| !old.segments.contains_key(path)));
        let mut reads = stream::iter(new_segments)
            .map(|(idx, location)| async move { (idx, reader.read(location, &policy).await) })
            .buffered(concurrency.max(1));
        while let Some((idx, segment)) = reads.next().await {
            for block in segment?.block_metas()? {
                let id = Uuid::from_u128(block_id_from_location(&block.location.0)? as u128);
                directory.insert(id, idx as u32)?;
                // A moved block gets a new ordinal but already has index rows.
                if previous.is_none_or(|old| !old.contains(&id)) {
                    on_added(idx, block)?;
                }
            }
        }
        directory.check_count(snapshot)?;
        Ok(directory)
    }

    pub fn contains(&self, id: &Uuid) -> bool {
        self.blocks.contains_key(id)
    }

    /// Return ordinals in the query snapshot. A new segment can contain both
    /// moved hits and unindexed blocks, even if the index returned no hits.
    pub fn candidate_segments(&self, segments: &[Location], hits: &HashSet<Uuid>) -> Vec<usize> {
        let mut hit_segments = vec![false; self.segments.len()];
        for &ordinal in hits.iter().filter_map(|id| self.blocks.get(id)) {
            hit_segments[ordinal as usize] = true;
        }
        segments
            .iter()
            .enumerate()
            .filter(|(_, (path, _))| {
                self.segments
                    .get(path)
                    .is_none_or(|&i| hit_segments[i as usize])
            })
            .map(|(idx, _)| idx)
            .collect()
    }

    /// Apply only to blocks in the query snapshot. Hits for deleted blocks
    /// therefore never produce candidates.
    pub fn keep_block(&self, id: &Uuid, hits: &HashSet<Uuid>) -> bool {
        hits.contains(id) || !self.contains(id)
    }

    fn insert(&mut self, id: Uuid, ordinal: u32) -> Result<()> {
        if ordinal as usize >= self.segments.len() {
            return Err(ErrorCode::StorageOther(format!(
                "Invalid segment ordinal {ordinal} in block directory"
            )));
        }
        if self.blocks.insert(id, ordinal).is_some() {
            return Err(ErrorCode::StorageOther(format!(
                "Duplicate block {id} in block directory"
            )));
        }
        Ok(())
    }

    fn check_count(&self, snapshot: &TableSnapshot) -> Result<()> {
        if self.blocks.len() as u64 != snapshot.summary.block_count {
            return Err(ErrorCode::StorageOther(format!(
                "Block directory has {} blocks, snapshot {} has {}",
                self.blocks.len(),
                snapshot.snapshot_id,
                snapshot.summary.block_count
            )));
        }
        Ok(())
    }

    fn schema(snapshot_id: Uuid) -> Schema {
        Schema::new(vec![
            Field::new("block_uuid", DataType::FixedSizeBinary(16), false),
            Field::new("segment_ordinal", DataType::UInt32, false),
        ])
        .with_metadata(HashMap::from([(
            "snapshot_id".to_string(),
            snapshot_id.to_string(),
        )]))
    }

    /// Write a complete, unordered directory at a new location. Publication of
    /// the location together with the index rows belongs to the caller.
    pub async fn write(&self, operator: &Operator, path: &str) -> Result<()> {
        let mut ids = FixedSizeBinaryBuilder::with_capacity(self.blocks.len(), 16);
        let mut ordinals = UInt32Builder::with_capacity(self.blocks.len());
        for (id, &ordinal) in &self.blocks {
            ids.append_value(id.as_bytes())?;
            ordinals.append_value(ordinal);
        }
        let schema = Arc::new(Self::schema(self.snapshot_id));
        let batch = RecordBatch::try_new(schema.clone(), vec![
            Arc::new(ids.finish()),
            Arc::new(ordinals.finish()),
        ])?;
        // Each UUID appears exactly once.
        let props = WriterProperties::builder()
            .set_dictionary_enabled(false)
            .build();
        let mut writer = ArrowWriter::try_new(Vec::new(), schema, Some(props))?;
        writer.write(&batch)?;
        operator.write(path, writer.into_inner()?).await?;
        Ok(())
    }

    /// Load the whole directory once. Never interpret its ordinals against a
    /// different snapshot, even if the block and segment counts match.
    pub async fn read(operator: &Operator, path: &str, snapshot: &TableSnapshot) -> Result<Self> {
        let data = operator.read(path).await?.to_bytes();
        let reader = ParquetRecordBatchReaderBuilder::try_new(data)?;
        if reader.schema().as_ref() != &Self::schema(snapshot.snapshot_id) {
            return Err(ErrorCode::StorageOther(format!(
                "Block directory {path} has an invalid schema or belongs to a different snapshot"
            )));
        }
        let mut directory = Self::for_snapshot(snapshot)?;
        for batch in reader.build()? {
            let batch = batch?;
            let ids = batch.column(0).as_fixed_size_binary();
            let ordinals = batch.column(1).as_primitive::<UInt32Type>();
            if ids.null_count() != 0 || ordinals.null_count() != 0 {
                return Err(ErrorCode::StorageOther("Null value in block directory"));
            }
            for (i, &ordinal) in ordinals.values().iter().enumerate() {
                let id = Uuid::from_slice(ids.value(i))
                    .map_err(|e| ErrorCode::StorageOther(e.to_string()))?;
                directory.insert(id, ordinal)?;
            }
        }
        directory.check_count(snapshot)?;
        Ok(directory)
    }
}
