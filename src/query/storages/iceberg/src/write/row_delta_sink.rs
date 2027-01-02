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

//! Distributed-capable Iceberg v2 Merge-on-Read `RowDelta` pipeline processors:
//! - [`TransformIcebergRowIdPack`]: worker-side Port `0` processor that packs matched `_row_id`
//!   blocks (`RowIdKind::Delete` and `RowIdKind::Update`) into compact per-file `RoaringTreemap`
//!   bitmaps inside [`IcebergRowDeleteMeta`] for Flight `Exchange(Merge)` transmission.
//! - [`IcebergRowDeltaSink`]: coordinator commit sink that merges worker delete bitmaps and new
//!   [`IcebergDataFileMeta`] descriptors, writes sorted Iceberg v2 Position Delete Parquet files,
//!   and commits a single atomic `RowDelta` snapshot.

use std::any::Any;
use std::collections::BTreeMap;
use std::collections::HashSet;
use std::sync::Arc;

use async_trait::async_trait;
use databend_common_base::runtime::GlobalQueryRuntime;
use databend_common_catalog::plan::RowIdKind;
use databend_common_catalog::plan::split_prefix;
use databend_common_catalog::plan::split_row_id;
use databend_common_catalog::table::Table;
use databend_common_catalog::table_context::TableContext;
use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::BlockMetaInfo;
use databend_common_expression::BlockMetaInfoDowncast;
use databend_common_expression::Column;
use databend_common_expression::DataBlock;
use databend_common_expression::types::AccessType;
use databend_common_expression::types::UInt64Type;
use databend_common_pipeline::core::Event;
use databend_common_pipeline::core::InputPort;
use databend_common_pipeline::core::OutputPort;
use databend_common_pipeline::core::Processor;
use databend_common_pipeline::core::ProcessorPtr;
use databend_common_storage::MutationStatus;
use databend_storages_common_table_meta::meta::NUM_BLOCK_ID_BITS;
use iceberg::spec::FormatVersion;
use roaring::RoaringTreemap;

use super::commit::deserialize_data_files;
use super::deletion_vector_writer::PreparedDeletionVectors;
use super::deletion_vector_writer::SupersededDvKey;
use super::deletion_vector_writer::write_deletion_vector_files;
use super::occ_rebase::run_occ_rebased_commit;
use super::position_delete::write_position_delete_files;
use super::rolling_writer::IcebergDataFileMeta;
use super::snapshot_commit::allocate_next_snapshot_id;
use super::snapshot_commit::commit_row_delta;
use crate::IcebergTable;
use crate::catalog::commit_client::CatalogInfoCommitBackend;
use crate::meta::cache::evict_table_cache_cluster;

#[derive(serde::Serialize, serde::Deserialize, Clone, Debug, Default, PartialEq)]
pub struct IcebergRowDeleteMeta {
    pub explicit_deletes: BTreeMap<u32, RoaringTreemap>,
    pub update_deletes: BTreeMap<u32, RoaringTreemap>,
}

#[typetag::serde(name = "iceberg_row_delete_meta")]
impl BlockMetaInfo for IcebergRowDeleteMeta {
    fn equals(&self, info: &Box<dyn BlockMetaInfo>) -> bool {
        IcebergRowDeleteMeta::downcast_ref_from(info).is_some_and(|other| self == other)
    }

    fn clone_self(&self) -> Box<dyn BlockMetaInfo> {
        Box::new(self.clone())
    }
}

#[inline]
pub(crate) fn decode_iceberg_row_id(row_id: u64) -> (u32, u64) {
    let (prefix, pos) = split_row_id(row_id);
    let (seg_id, blk_id) = split_prefix(prefix);
    let file_id = ((seg_id << NUM_BLOCK_ID_BITS) | blk_id) as u32;
    (file_id, pos)
}

const MULTI_MATCH_MSG: &str =
    "multi rows from source match one and the same row in the target_table multi times";

#[inline]
fn record_matched_row_id(
    kind: &RowIdKind,
    explicit_deletes: &mut BTreeMap<u32, RoaringTreemap>,
    update_deletes: &mut BTreeMap<u32, RoaringTreemap>,
    row_id: u64,
) -> Result<()> {
    let (file_id, pos) = decode_iceberg_row_id(row_id);
    match kind {
        RowIdKind::Delete => {
            explicit_deletes.entry(file_id).or_default().insert(pos);
        }
        RowIdKind::Update => {
            if !update_deletes.entry(file_id).or_default().insert(pos) {
                return Err(ErrorCode::MultipleSourceRowsMatched(MULTI_MATCH_MSG));
            }
        }
    }
    Ok(())
}

pub(crate) fn pack_row_id_block(
    block: &DataBlock,
    explicit_deletes: &mut BTreeMap<u32, RoaringTreemap>,
    update_deletes: &mut BTreeMap<u32, RoaringTreemap>,
) -> Result<()> {
    let kind = block
        .get_meta()
        .and_then(RowIdKind::downcast_ref_from)
        .cloned()
        .unwrap_or(RowIdKind::Delete);
    let col = block.get_by_offset(0).to_column();
    match &col {
        Column::Nullable(nullable) => {
            let values = UInt64Type::try_downcast_column(nullable.column())?;
            for (idx, &row_id) in values.iter().enumerate() {
                if nullable.validity().get_bit(idx) {
                    record_matched_row_id(&kind, explicit_deletes, update_deletes, row_id)?;
                }
            }
        }
        other => {
            let values = UInt64Type::try_downcast_column(other)?;
            for &row_id in values.iter() {
                record_matched_row_id(&kind, explicit_deletes, update_deletes, row_id)?;
            }
        }
    }
    Ok(())
}

pub(crate) fn merge_row_delete_meta(
    explicit_deletes: &mut BTreeMap<u32, RoaringTreemap>,
    update_deletes: &mut BTreeMap<u32, RoaringTreemap>,
    del_meta: &IcebergRowDeleteMeta,
) -> Result<()> {
    for (&file_id, bm) in &del_meta.explicit_deletes {
        *explicit_deletes.entry(file_id).or_default() |= bm;
    }
    for (&file_id, bm) in &del_meta.update_deletes {
        let dst = update_deletes.entry(file_id).or_default();
        if !dst.is_disjoint(bm) {
            return Err(ErrorCode::MultipleSourceRowsMatched(MULTI_MATCH_MSG));
        }
        *dst |= bm;
    }
    Ok(())
}

pub(crate) fn combine_explicit_and_update_deletes(
    mut explicit_deletes: BTreeMap<u32, RoaringTreemap>,
    update_deletes: BTreeMap<u32, RoaringTreemap>,
) -> Result<(u64, BTreeMap<u32, RoaringTreemap>)> {
    let explicit_delete_rows: u64 = explicit_deletes.values().map(RoaringTreemap::len).sum();
    for (file_id, bm) in update_deletes {
        let dst = explicit_deletes.entry(file_id).or_default();
        if !dst.is_disjoint(&bm) {
            return Err(ErrorCode::MultipleSourceRowsMatched(MULTI_MATCH_MSG));
        }
        *dst |= bm;
    }
    Ok((explicit_delete_rows, explicit_deletes))
}

enum PackState {
    Consume,
    PackBlock(DataBlock),
    Emit(DataBlock),
    Finished,
}

pub struct TransformIcebergRowIdPack {
    input: Arc<InputPort>,
    output: Arc<OutputPort>,
    explicit_deletes: BTreeMap<u32, RoaringTreemap>,
    update_deletes: BTreeMap<u32, RoaringTreemap>,
    state: PackState,
}

impl TransformIcebergRowIdPack {
    pub fn create(input: Arc<InputPort>, output: Arc<OutputPort>) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Box::new(Self {
            input,
            output,
            explicit_deletes: BTreeMap::new(),
            update_deletes: BTreeMap::new(),
            state: PackState::Consume,
        })))
    }
}

#[async_trait]
impl Processor for TransformIcebergRowIdPack {
    fn name(&self) -> String {
        "TransformIcebergRowIdPack".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        if self.output.is_finished() {
            self.input.finish();
            self.state = PackState::Finished;
            return Ok(Event::Finished);
        }

        loop {
            match &self.state {
                PackState::Finished => {
                    self.input.finish();
                    self.output.finish();
                    return Ok(Event::Finished);
                }
                PackState::PackBlock(_) => return Ok(Event::Sync),
                PackState::Emit(_) => {
                    if !self.output.can_push() {
                        return Ok(Event::NeedConsume);
                    }
                    let PackState::Emit(block) =
                        std::mem::replace(&mut self.state, PackState::Finished)
                    else {
                        unreachable!()
                    };
                    self.output.push_data(Ok(block));
                    return Ok(Event::NeedConsume);
                }
                PackState::Consume => {
                    if self.input.has_data() {
                        let block = self.input.pull_data().expect("checked has_data")?;
                        if block.is_empty() {
                            continue;
                        }
                        self.state = PackState::PackBlock(block);
                        return Ok(Event::Sync);
                    }
                    if self.input.is_finished() {
                        if self.explicit_deletes.is_empty() && self.update_deletes.is_empty() {
                            self.state = PackState::Finished;
                            continue;
                        }
                        let meta = IcebergRowDeleteMeta {
                            explicit_deletes: std::mem::take(&mut self.explicit_deletes),
                            update_deletes: std::mem::take(&mut self.update_deletes),
                        };
                        self.state = PackState::Emit(DataBlock::empty_with_meta(Box::new(meta)));
                        continue;
                    }
                    self.input.set_need_data();
                    return Ok(Event::NeedData);
                }
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        let PackState::PackBlock(block) = std::mem::replace(&mut self.state, PackState::Consume)
        else {
            return Ok(());
        };
        pack_row_id_block(&block, &mut self.explicit_deletes, &mut self.update_deletes)
    }
}

struct PreparedRowDeltaCommit {
    explicit_delete_rows: u64,
    data_files_json: Vec<String>,
    all_deletes: BTreeMap<u32, RoaringTreemap>,
    has_deletes: bool,
}

enum RowDeltaSinkState {
    Pull,
    ConsumeBlock(DataBlock),
    FinalizeBitmaps,
    Commit(PreparedRowDeltaCommit),
    Finished,
}

pub struct IcebergRowDeltaSink {
    input: Arc<InputPort>,
    ctx: Arc<dyn TableContext>,
    catalog_info: Arc<databend_common_meta_app::schema::CatalogInfo>,
    iceberg_table: iceberg::table::Table,
    catalog: Arc<dyn iceberg::Catalog>,
    base_snapshot_id: Option<i64>,
    target_files: Arc<Vec<String>>,
    data_files_json: Vec<String>,
    explicit_deletes: BTreeMap<u32, RoaringTreemap>,
    update_deletes: BTreeMap<u32, RoaringTreemap>,
    state: RowDeltaSinkState,
}

impl IcebergRowDeltaSink {
    pub fn try_create(
        input: Arc<InputPort>,
        ctx: Arc<dyn TableContext>,
        table: &IcebergTable,
        base_snapshot_id: Option<i64>,
        target_files: Arc<Vec<String>>,
    ) -> Result<ProcessorPtr> {
        Ok(ProcessorPtr::create(Box::new(Self {
            input,
            ctx,
            catalog_info: table.get_table_info().catalog_info.clone(),
            iceberg_table: table.iceberg_table().clone(),
            catalog: table.catalog().clone(),
            base_snapshot_id,
            target_files,
            data_files_json: Vec::new(),
            explicit_deletes: BTreeMap::new(),
            update_deletes: BTreeMap::new(),
            state: RowDeltaSinkState::Pull,
        })))
    }
}

#[async_trait]
impl Processor for IcebergRowDeltaSink {
    fn name(&self) -> String {
        "IcebergRowDeltaSink".to_string()
    }

    fn as_any(&mut self) -> &mut dyn Any {
        self
    }

    fn event(&mut self) -> Result<Event> {
        match &self.state {
            RowDeltaSinkState::Finished => {
                self.input.finish();
                Ok(Event::Finished)
            }
            RowDeltaSinkState::ConsumeBlock(_) | RowDeltaSinkState::FinalizeBitmaps => {
                Ok(Event::Sync)
            }
            RowDeltaSinkState::Commit(_) => Ok(Event::Async),
            RowDeltaSinkState::Pull => {
                if self.input.has_data() {
                    let block = self.input.pull_data().expect("checked has_data")?;
                    self.state = RowDeltaSinkState::ConsumeBlock(block);
                    return Ok(Event::Sync);
                }
                if self.input.is_finished() {
                    self.state = RowDeltaSinkState::FinalizeBitmaps;
                    return Ok(Event::Sync);
                }
                self.input.set_need_data();
                Ok(Event::NeedData)
            }
        }
    }

    fn process(&mut self) -> Result<()> {
        match std::mem::replace(&mut self.state, RowDeltaSinkState::Pull) {
            RowDeltaSinkState::ConsumeBlock(data_block) => {
                if let Some(meta) = data_block.get_meta() {
                    if let Some(data_meta) = IcebergDataFileMeta::downcast_ref_from(meta) {
                        self.data_files_json
                            .extend(data_meta.data_files_json.iter().cloned());
                    } else if let Some(del_meta) = IcebergRowDeleteMeta::downcast_ref_from(meta) {
                        merge_row_delete_meta(
                            &mut self.explicit_deletes,
                            &mut self.update_deletes,
                            del_meta,
                        )?;
                    }
                }
                Ok(())
            }
            RowDeltaSinkState::FinalizeBitmaps => {
                let data_files_json = std::mem::take(&mut self.data_files_json);
                let explicit_deletes = std::mem::take(&mut self.explicit_deletes);
                let update_deletes = std::mem::take(&mut self.update_deletes);

                let (explicit_delete_rows, all_deletes) =
                    combine_explicit_and_update_deletes(explicit_deletes, update_deletes)?;
                let has_deletes = all_deletes.values().any(|bm| !bm.is_empty());

                if data_files_json.is_empty() && !has_deletes {
                    self.state = RowDeltaSinkState::Finished;
                } else {
                    self.state = RowDeltaSinkState::Commit(PreparedRowDeltaCommit {
                        explicit_delete_rows,
                        data_files_json,
                        all_deletes,
                        has_deletes,
                    });
                }
                Ok(())
            }
            other => {
                self.state = other;
                Ok(())
            }
        }
    }

    #[async_backtrace::framed]
    async fn async_process(&mut self) -> Result<()> {
        let RowDeltaSinkState::Commit(PreparedRowDeltaCommit {
            explicit_delete_rows,
            data_files_json,
            all_deletes,
            has_deletes,
        }) = std::mem::replace(&mut self.state, RowDeltaSinkState::Finished)
        else {
            return Ok(());
        };

        let bound_table = self.iceberg_table.clone();
        let catalog = self.catalog.clone();
        let catalog_info = self.catalog_info.clone();
        let base_snapshot_id = self.base_snapshot_id;
        let target_files = self.target_files.clone();
        let db_name = bound_table.identifier().namespace().to_url_string();
        let table_name = bound_table.identifier().name().to_string();

        GlobalQueryRuntime::run("IcebergRowDeltaSink", async move {
            let added_data_files = deserialize_data_files(&bound_table, &data_files_json)?;
            let mut mutated_data_paths = HashSet::new();
            if has_deletes {
                for (&file_id, bm) in &all_deletes {
                    if !bm.is_empty()
                        && let Some(path) = target_files.get(file_id as usize)
                        && !path.is_empty()
                    {
                        mutated_data_paths.insert(path.clone());
                    }
                }
            }

            type CachedDeletes = (
                Option<i64>,
                Vec<(i32, iceberg::spec::DataFile)>,
                HashSet<SupersededDvKey>,
            );
            let cached_deletes: Arc<tokio::sync::Mutex<Option<CachedDeletes>>> =
                Arc::new(tokio::sync::Mutex::new(None));
            let committer = CatalogInfoCommitBackend(catalog_info.clone());

            run_occ_rebased_commit(
                &bound_table,
                base_snapshot_id,
                &mutated_data_paths,
                false,
                || {
                    let ctl = catalog.clone();
                    let db = db_name.clone();
                    let tbl = table_name.clone();
                    async move { IcebergTable::load_iceberg_table(ctl, &db, &tbl).await }
                },
                |latest_table| {
                    let added_data = added_data_files.clone();
                    let target_files = target_files.clone();
                    let all_deletes = &all_deletes;
                    let cached_deletes = cached_deletes.clone();
                    let committer = &committer;
                    async move {
                        let current_snap_id = latest_table.metadata().current_snapshot_id();
                        let (next_snapshot_id, added_delete_files, superseded_dvs) = if !has_deletes
                        {
                            (None, Vec::new(), HashSet::new())
                        } else {
                            let mut guard = cached_deletes.lock().await;
                            if let Some((prealloc, dels, dvs)) = guard.as_ref() {
                                (*prealloc, dels.clone(), dvs.clone())
                            } else if latest_table.metadata().format_version() >= FormatVersion::V3
                            {
                                let next_id = allocate_next_snapshot_id(latest_table.metadata());
                                let PreparedDeletionVectors {
                                    added_delete_files,
                                    superseded_dvs,
                                } = write_deletion_vector_files(
                                    &latest_table,
                                    current_snap_id,
                                    next_id,
                                    latest_table.metadata().next_sequence_number(),
                                    target_files.as_slice(),
                                    all_deletes,
                                )
                                .await?;
                                *guard = Some((
                                    Some(next_id),
                                    added_delete_files.clone(),
                                    superseded_dvs.clone(),
                                ));
                                (Some(next_id), added_delete_files, superseded_dvs)
                            } else {
                                let files = write_position_delete_files(
                                    &latest_table,
                                    current_snap_id,
                                    target_files.as_slice(),
                                    all_deletes,
                                )
                                .await?;
                                *guard = Some((None, files.clone(), HashSet::new()));
                                (None, files, HashSet::new())
                            }
                        };

                        commit_row_delta(
                            latest_table,
                            committer,
                            current_snap_id,
                            next_snapshot_id,
                            added_data,
                            added_delete_files,
                            superseded_dvs,
                            std::collections::HashMap::new(),
                        )
                        .await
                    }
                },
            )
            .await?;
            evict_table_cache_cluster(&catalog_info, &db_name, &table_name).await;
            Ok::<(), ErrorCode>(())
        })
        .await?;

        if explicit_delete_rows > 0 {
            self.ctx
                .mutation_state()
                .add_mutation_status(MutationStatus {
                    insert_rows: 0,
                    update_rows: 0,
                    deleted_rows: explicit_delete_rows,
                });
        }
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use databend_common_catalog::plan::InternalColumn;
    use databend_common_catalog::plan::InternalColumnMeta;
    use databend_common_catalog::plan::InternalColumnType;
    use databend_common_catalog::plan::NUM_ROW_ID_PREFIX_BITS;
    use databend_common_expression::TableSchema;

    use super::*;

    #[test]
    fn test_iceberg_row_id_encode_decode_round_trip() {
        let col = InternalColumn::new("_row_id", InternalColumnType::RowId);
        let schema = TableSchema::empty();
        let max_offset = (1u64 << (64 - NUM_ROW_ID_PREFIX_BITS)) - 1;
        for file_id in [0u32, 1, 511, 1023, 2047, 2048, 1_048_575, u32::MAX] {
            let mut offsets = RoaringTreemap::new();
            let expected_positions = [0u64, 1, 42, 65_535, max_offset];
            for &p in &expected_positions {
                offsets.insert(p);
            }
            let meta = InternalColumnMeta {
                segment_idx: (file_id as usize) >> NUM_BLOCK_ID_BITS,
                block_id: (file_id as usize) & ((1 << NUM_BLOCK_ID_BITS) - 1),
                offsets: Some(offsets),
                ..Default::default()
            };
            let dummy_block = DataBlock::new(vec![], expected_positions.len());
            let entry = col
                .generate_column_values(&meta, &dummy_block, &schema)
                .unwrap();
            let values = entry
                .value()
                .try_downcast::<UInt64Type>()
                .unwrap()
                .into_column()
                .unwrap();
            let decoded: Vec<(u32, u64)> = values
                .iter()
                .map(|&rid| decode_iceberg_row_id(rid))
                .collect();
            let expected: Vec<(u32, u64)> =
                expected_positions.iter().map(|&p| (file_id, p)).collect();
            assert_eq!(decoded, expected);
        }
    }

    #[test]
    fn test_pack_nullable_row_ids_and_reject_duplicate_or_mixed_update_matches() {
        use databend_common_catalog::plan::compute_row_id;
        use databend_common_catalog::plan::compute_row_id_prefix;
        use databend_common_expression::FromData;

        let prefix = compute_row_id_prefix(0, 3);
        let rid_a = compute_row_id(prefix, 10);
        let rid_b = compute_row_id(prefix, 20);

        // Outer-join Nullable(UInt64) _row_id column with idempotent duplicate delete on rid_a.
        let nullable_col = UInt64Type::from_opt_data(vec![Some(rid_a), None, Some(rid_a)]);
        let del_block = DataBlock::new_with_meta(
            vec![nullable_col.into()],
            3,
            Some(Box::new(RowIdKind::Delete)),
        );

        let mut explicit = BTreeMap::new();
        let mut updates = BTreeMap::new();
        pack_row_id_block(&del_block, &mut explicit, &mut updates).unwrap();
        assert_eq!(explicit[&3].len(), 1);
        assert!(explicit[&3].contains(10));

        // First update on rid_b succeeds; second update on rid_b fails with MultipleSourceRowsMatched.
        let upd_block = DataBlock::new_with_meta(
            vec![UInt64Type::from_data(vec![rid_b]).into()],
            1,
            Some(Box::new(RowIdKind::Update)),
        );
        pack_row_id_block(&upd_block, &mut explicit, &mut updates).unwrap();
        let dup_err = pack_row_id_block(&upd_block, &mut explicit, &mut updates).unwrap_err();
        assert_eq!(dup_err.code(), ErrorCode::MULTIPLE_SOURCE_ROWS_MATCHED);

        // Disjoint delete(10) + update(20) combines cleanly with explicit_delete_rows == 1.
        let (del_cnt, combined) =
            combine_explicit_and_update_deletes(explicit.clone(), updates).unwrap();
        assert_eq!(del_cnt, 1);
        assert_eq!(combined[&3].len(), 2);

        // Mixed delete(10) + update(10) on the same row fails closed with MultipleSourceRowsMatched.
        let mut colliding_updates = BTreeMap::new();
        colliding_updates.entry(3).or_insert_with(|| {
            let mut bm = RoaringTreemap::new();
            bm.insert(10);
            bm
        });
        let mix_err = combine_explicit_and_update_deletes(explicit, colliding_updates).unwrap_err();
        assert_eq!(mix_err.code(), ErrorCode::MULTIPLE_SOURCE_ROWS_MATCHED);
    }
}
