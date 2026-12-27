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

use std::borrow::Cow;
use std::collections::HashMap;
use std::collections::HashSet;

use databend_common_exception::ErrorCode;
use databend_common_exception::Result;
use databend_common_expression::ColumnId;
use databend_common_frozen_api::FrozenAPI;
use serde::Deserialize;
use serde::Serialize;

use crate::meta::ColumnMeta;
use crate::meta::ColumnStatistics;
use crate::meta::Compression;
use crate::meta::Location;
use crate::meta::v2::BlockMeta;

/// Bloom index file of one column group file.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct ColumnGroupBloomMeta {
    pub location: Location,
    pub file_size: u64,
}

/// One data file serving a subset of a block's leaf columns.
///
/// Every group file of a block has `BlockMeta::row_count` rows in the same row order, so a
/// reader stitches columns from different group files by row position.
#[derive(Serialize, Deserialize, Clone, Debug, PartialEq, Eq, FrozenAPI)]
pub struct ColumnGroupFileMeta {
    pub location: Location,
    /// Size of the whole file, not only of the chunks listed in `leaf_column_metas`.
    pub file_size: u64,
    /// Chunk positions of the leaf columns this file serves. Each column id appears in exactly
    /// one group of a block. This is not an inventory of the file: a chunk that a later group
    /// superseded is dropped from this map but stays in the file.
    pub leaf_column_metas: HashMap<ColumnId, ColumnMeta>,
    pub bloom: Option<ColumnGroupBloomMeta>,
    /// Codec of this file. The table compression option can change between the writes of two
    /// groups, so each group records its own.
    pub compression: Compression,
}

/// A data file holding column chunks of a block, as a reader sees it.
#[derive(Clone, Copy, Debug)]
pub struct BlockDataFile<'a> {
    pub location: &'a str,
    /// Chunks the reader may read from this file. A column absent here is not in this file.
    pub col_metas: &'a HashMap<ColumnId, ColumnMeta>,
    pub compression: Compression,
}

/// A leaf column chunk of a block and the file that stores it.
#[derive(Clone, Copy, Debug)]
pub struct ColumnChunkRef<'a> {
    pub location: &'a str,
    pub meta: &'a ColumnMeta,
    pub compression: Compression,
}

impl BlockMeta {
    /// A split block stores its columns across the group files in `column_groups`.
    /// A legacy block stores all columns in the single file at `location`.
    pub fn is_split(&self) -> bool {
        !self.column_groups.is_empty()
    }

    /// The files the columns of this block are read from: the single data file of a legacy
    /// block, or the group files of a split block.
    pub fn data_files(&self) -> Vec<BlockDataFile<'_>> {
        if !self.is_split() {
            return vec![BlockDataFile {
                location: &self.location.0,
                col_metas: &self.col_metas,
                compression: self.compression,
            }];
        }
        self.column_groups
            .iter()
            .map(|group| BlockDataFile {
                location: &group.location.0,
                col_metas: &group.leaf_column_metas,
                compression: group.compression,
            })
            .collect()
    }

    /// The bloom index files this block reads: that of a legacy block, and those of the group
    /// files of a split block.
    pub fn bloom_index_locations(&self) -> impl Iterator<Item = &Location> {
        self.bloom_filter_index_location.iter().chain(
            self.column_groups
                .iter()
                .filter_map(|group| group.bloom.as_ref())
                .map(|bloom| &bloom.location),
        )
    }

    /// The chunk of a leaf column, with the file of the block that stores it.
    pub fn column_chunk(&self, column_id: &ColumnId) -> Option<ColumnChunkRef<'_>> {
        if !self.is_split() {
            return self.col_metas.get(column_id).map(|meta| ColumnChunkRef {
                location: &self.location.0,
                meta,
                compression: self.compression,
            });
        }
        self.column_groups.iter().find_map(|group| {
            group
                .leaf_column_metas
                .get(column_id)
                .map(|meta| ColumnChunkRef {
                    location: &group.location.0,
                    meta,
                    compression: group.compression,
                })
        })
    }

    /// The chunk of a leaf column, in whichever file of the block stores it.
    pub fn column_meta(&self, column_id: &ColumnId) -> Option<&ColumnMeta> {
        self.column_chunk(column_id).map(|chunk| chunk.meta)
    }

    /// The chunks of all leaf columns the block stores. Each column appears in one group, so
    /// the chunks of a split block do not collide.
    pub fn column_metas(&self) -> Cow<'_, HashMap<ColumnId, ColumnMeta>> {
        if !self.is_split() {
            return Cow::Borrowed(&self.col_metas);
        }
        Cow::Owned(
            self.column_groups
                .iter()
                .flat_map(|group| group.leaf_column_metas.iter())
                .map(|(id, meta)| (*id, meta.clone()))
                .collect(),
        )
    }

    /// Records that `group` now serves every column it stores.
    ///
    /// A legacy block first folds its single data file into group 0 so that no column loses
    /// its chunk. Older groups stop serving the columns `group` stores, and a group left with
    /// no column is dropped.
    pub fn append_column_group(&mut self, group: ColumnGroupFileMeta) -> Result<()> {
        if group.leaf_column_metas.is_empty() {
            return Err(ErrorCode::Internal(format!(
                "column group {} serves no column",
                group.location.0
            )));
        }
        if !self.is_split() {
            if self.col_metas.is_empty() {
                return Err(ErrorCode::Internal(format!(
                    "legacy block {} has no column metas to fold into a column group",
                    self.location.0
                )));
            }
            let legacy = ColumnGroupFileMeta {
                location: self.location.clone(),
                file_size: self.file_size,
                leaf_column_metas: std::mem::take(&mut self.col_metas),
                compression: self.compression,
                bloom: self.bloom_filter_index_location.take().map(|location| {
                    ColumnGroupBloomMeta {
                        location,
                        file_size: self.bloom_filter_index_size,
                    }
                }),
            };
            self.column_groups.push(legacy);
        }
        for older in &mut self.column_groups {
            older
                .leaf_column_metas
                .retain(|id, _| !group.leaf_column_metas.contains_key(id));
        }
        self.column_groups
            .retain(|older| !older.leaf_column_metas.is_empty());
        self.location = group.location.clone();
        self.column_groups.push(group);
        self.file_size = self.column_groups.iter().map(|g| g.file_size).sum();
        self.col_metas = HashMap::new();
        self.bloom_filter_index_location = None;
        self.bloom_filter_index_size = self.column_groups_bloom_size();
        debug_assert!(self.check_column_groups().is_ok());
        Ok(())
    }

    /// Records that `group` holds new values of the columns it stores, with `col_stats` the
    /// statistics of those values, as a partial UPDATE writes them.
    ///
    /// The statistics of the rewritten columns are replaced. `block_size` changes by the
    /// difference of the in-memory sizes of the columns in `col_stats`. A rewritten column
    /// without new statistics counts as keeping its size.
    pub fn append_rewritten_column_group(
        &mut self,
        group: ColumnGroupFileMeta,
        col_stats: HashMap<ColumnId, ColumnStatistics>,
    ) -> Result<()> {
        if let Some(id) = col_stats
            .keys()
            .find(|id| !group.leaf_column_metas.contains_key(id))
        {
            return Err(ErrorCode::Internal(format!(
                "column group {} has statistics of column {id}, which it does not store",
                group.location.0
            )));
        }
        let rewritten = group
            .leaf_column_metas
            .keys()
            .copied()
            .collect::<HashSet<_>>();
        self.append_column_group(group)?;

        let old_size: u64 = col_stats
            .keys()
            .filter_map(|id| self.col_stats.get(id))
            .map(|stats| stats.in_memory_size)
            .sum();
        let new_size: u64 = col_stats.values().map(|stats| stats.in_memory_size).sum();
        self.block_size = (self.block_size + new_size).saturating_sub(old_size);
        self.col_stats.retain(|id, _| !rewritten.contains(id));
        self.col_stats.extend(col_stats);
        Ok(())
    }

    /// A dual-write block is a split block whose legacy fields also describe a whole copy of
    /// its data. Its first group is that whole block, serving the columns no later group
    /// serves. This binary reads the groups; an older binary, which does not know
    /// `column_groups`, reads the whole block.
    pub fn is_dual_write(&self) -> bool {
        self.is_split() && !self.col_metas.is_empty()
    }

    /// Whether a binary that does not know `column_groups` reads this block correctly: a
    /// legacy block, or a dual-write block. Its legacy fields then describe all of its data.
    pub fn is_legacy_readable(&self) -> bool {
        !self.is_split() || self.is_dual_write()
    }

    /// Turns `self`, a whole block just written, into a dual-write block whose columns of
    /// `group` are served by `group`, a column group file written from the same rows.
    ///
    /// The block becomes `[self, group]`. Every other field keeps describing the whole block,
    /// so an older binary reads the whole block and its statistics.
    pub fn into_dual_write(mut self, group: ColumnGroupFileMeta) -> Result<Self> {
        if self.is_split() || self.col_metas.is_empty() {
            return Err(ErrorCode::Internal(format!(
                "block {} is not a whole block to dual-write",
                self.location.0
            )));
        }
        if group.leaf_column_metas.is_empty() {
            return Err(ErrorCode::Internal(format!(
                "column group {} serves no column",
                group.location.0
            )));
        }
        if let Some(id) = group
            .leaf_column_metas
            .keys()
            .find(|id| !self.col_metas.contains_key(id))
        {
            return Err(ErrorCode::Internal(format!(
                "column group {} stores column {id}, which block {} does not",
                group.location.0, self.location.0
            )));
        }
        let whole_block_columns = self
            .col_metas
            .iter()
            .filter(|(id, _)| !group.leaf_column_metas.contains_key(id))
            .map(|(id, meta)| (*id, meta.clone()))
            .collect::<HashMap<_, _>>();
        if whole_block_columns.is_empty() {
            return Err(ErrorCode::Internal(format!(
                "column group {} stores every column of block {}",
                group.location.0, self.location.0
            )));
        }
        let whole_block = ColumnGroupFileMeta {
            location: self.location.clone(),
            file_size: self.file_size,
            leaf_column_metas: whole_block_columns,
            bloom: self
                .bloom_filter_index_location
                .clone()
                .map(|location| ColumnGroupBloomMeta {
                    location,
                    file_size: self.bloom_filter_index_size,
                }),
            compression: self.compression,
        };
        self.column_groups = vec![whole_block, group];
        debug_assert!(self.check_column_groups().is_ok());
        Ok(self)
    }

    /// Checks the invariants a split block read from storage must satisfy.
    pub fn check_column_groups(&self) -> Result<()> {
        if !self.is_split() {
            return Ok(());
        }
        let block = &self.location.0;
        let fail = |what: String| Err(ErrorCode::Internal(format!("block {block}: {what}")));
        let mut served = HashSet::new();
        for group in &self.column_groups {
            if group.leaf_column_metas.is_empty() {
                return fail(format!(
                    "column group {} serves no column",
                    group.location.0
                ));
            }
            if let Some(id) = group
                .leaf_column_metas
                .keys()
                .find(|id| !served.insert(**id))
            {
                return fail(format!(
                    "column {id} is served by more than one column group"
                ));
            }
        }
        let newest = &self.column_groups[self.column_groups.len() - 1];
        if self.is_dual_write() {
            return self.check_dual_write();
        }
        if self.location != newest.location {
            return fail(format!(
                "location differs from the newest column group {}",
                newest.location.0
            ));
        }
        let file_size: u64 = self.column_groups.iter().map(|g| g.file_size).sum();
        if self.file_size != file_size {
            return fail(format!(
                "file_size {} differs from the column group total {file_size}",
                self.file_size
            ));
        }
        if !self.col_metas.is_empty() {
            return fail("col_metas must be empty, column groups own the chunks".to_string());
        }
        if self.bloom_filter_index_location.is_some() {
            return fail("bloom_filter_index_location must be None".to_string());
        }
        let bloom_size = self.column_groups_bloom_size();
        if self.bloom_filter_index_size != bloom_size {
            return fail(format!(
                "bloom_filter_index_size {} differs from the column group total {bloom_size}",
                self.bloom_filter_index_size
            ));
        }
        Ok(())
    }

    /// The invariants of a dual-write block beyond those of every split block: the legacy
    /// fields describe the whole block, which is the first group, and serve every column the
    /// groups serve, so an older binary that reads only them reads the whole block.
    fn check_dual_write(&self) -> Result<()> {
        let block = &self.location.0;
        let fail = |what: String| Err(ErrorCode::Internal(format!("block {block}: {what}")));
        let whole_block = &self.column_groups[0];
        if self.location != whole_block.location {
            return fail(format!(
                "dual-write location differs from the first column group {}",
                whole_block.location.0
            ));
        }
        if self.file_size != whole_block.file_size || self.compression != whole_block.compression {
            return fail("dual-write file differs from the first column group".to_string());
        }
        let bloom = self
            .bloom_filter_index_location
            .clone()
            .map(|location| ColumnGroupBloomMeta {
                location,
                file_size: self.bloom_filter_index_size,
            });
        if bloom != whole_block.bloom {
            return fail("dual-write Bloom index differs from the first column group".to_string());
        }
        if let Some((id, _)) = whole_block
            .leaf_column_metas
            .iter()
            .find(|(id, meta)| self.col_metas.get(id) != Some(meta))
        {
            return fail(format!(
                "column {id} of the first column group is not the chunk in col_metas"
            ));
        }
        let served = self
            .column_groups
            .iter()
            .map(|group| group.leaf_column_metas.len())
            .sum::<usize>();
        let all_served = self.column_groups.iter().all(|group| {
            group
                .leaf_column_metas
                .keys()
                .all(|id| self.col_metas.contains_key(id))
        });
        if served != self.col_metas.len() || !all_served {
            return fail(
                "dual-write column groups do not serve the columns of col_metas".to_string(),
            );
        }
        Ok(())
    }

    fn column_groups_bloom_size(&self) -> u64 {
        self.column_groups
            .iter()
            .filter_map(|g| g.bloom.as_ref())
            .map(|b| b.file_size)
            .sum()
    }
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use databend_common_expression::Scalar;
    use databend_common_expression::TableSchema;
    use databend_common_expression::types::NumberScalar;

    use super::*;
    use crate::meta::SegmentInfo;
    use crate::meta::SegmentInfoVersion;
    use crate::meta::Statistics;
    use crate::meta::Versioned;
    use crate::meta::v0;
    use crate::readers::VersionedReader;

    const ID: ColumnId = 0;
    const A: ColumnId = 1;
    const B: ColumnId = 2;

    fn col_metas(ids: &[ColumnId]) -> HashMap<ColumnId, ColumnMeta> {
        ids.iter()
            .map(|id| {
                (
                    *id,
                    ColumnMeta::Parquet(v0::ColumnMeta {
                        offset: *id as u64 * 10,
                        len: 10,
                        num_values: 3,
                    }),
                )
            })
            .collect()
    }

    fn legacy_block_with(col_metas: HashMap<ColumnId, ColumnMeta>) -> BlockMeta {
        BlockMeta::new(
            3,
            300,
            100,
            HashMap::new(),
            col_metas,
            None,
            ("d0.parquet".to_string(), 2),
            Some(("d0_bloom.parquet".to_string(), 4)),
            7,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            None,
            Compression::Lz4,
            None,
        )
    }

    fn legacy_block() -> BlockMeta {
        legacy_block_with(col_metas(&[ID, A, B]))
    }

    fn group(name: &str, ids: &[ColumnId]) -> ColumnGroupFileMeta {
        ColumnGroupFileMeta {
            location: (format!("{name}.parquet"), 2),
            file_size: 10 * ids.len() as u64,
            leaf_column_metas: col_metas(ids),
            bloom: None,
            compression: Compression::Zstd,
        }
    }

    fn served(block: &BlockMeta) -> Vec<(String, Vec<ColumnId>)> {
        block
            .column_groups
            .iter()
            .map(|g| {
                let mut ids: Vec<_> = g.leaf_column_metas.keys().copied().collect();
                ids.sort();
                (g.location.0.clone(), ids)
            })
            .collect()
    }

    #[test]
    fn append_follows_design_example() -> Result<()> {
        let bloom_files = |block: &BlockMeta| {
            block
                .bloom_index_locations()
                .map(|location| location.0.clone())
                .collect::<Vec<_>>()
        };
        let mut block = legacy_block();
        assert!(!block.is_split());
        block.check_column_groups()?;
        assert_eq!(bloom_files(&block), vec!["d0_bloom.parquet"]);

        let mut with_bloom = group("d1", &[A]);
        with_bloom.bloom = Some(ColumnGroupBloomMeta {
            location: ("d1_bloom.parquet".to_string(), 4),
            file_size: 3,
        });
        let mut split = block.clone();
        split.append_column_group(with_bloom)?;
        assert_eq!(bloom_files(&split), vec![
            "d0_bloom.parquet",
            "d1_bloom.parquet"
        ]);

        block.append_column_group(group("d1", &[A]))?;
        assert_eq!(served(&block), vec![
            ("d0.parquet".to_string(), vec![ID, B]),
            ("d1.parquet".to_string(), vec![A]),
        ]);
        let legacy = &block.column_groups[0];
        assert_eq!(legacy.file_size, 100);
        assert_eq!(
            legacy.bloom,
            Some(ColumnGroupBloomMeta {
                location: ("d0_bloom.parquet".to_string(), 4),
                file_size: 7,
            })
        );

        block.append_column_group(group("d2", &[B]))?;
        assert_eq!(served(&block), vec![
            ("d0.parquet".to_string(), vec![ID]),
            ("d1.parquet".to_string(), vec![A]),
            ("d2.parquet".to_string(), vec![B]),
        ]);

        block.append_column_group(group("d3", &[A]))?;
        assert_eq!(served(&block), vec![
            ("d0.parquet".to_string(), vec![ID]),
            ("d2.parquet".to_string(), vec![B]),
            ("d3.parquet".to_string(), vec![A]),
        ]);

        assert!(block.is_split());
        assert_eq!(block.location, ("d3.parquet".to_string(), 2));
        assert_eq!(block.file_size, 100 + 10 + 10);
        assert!(block.col_metas.is_empty());
        assert_eq!(block.bloom_filter_index_location, None);
        assert_eq!(block.bloom_filter_index_size, 7);
        block.check_column_groups()
    }

    #[test]
    fn readers_find_each_column_in_its_file() -> Result<()> {
        let legacy = legacy_block();
        let files = legacy.data_files();
        assert_eq!(files.len(), 1);
        assert_eq!(files[0].location, "d0.parquet");
        assert_eq!(files[0].compression, Compression::Lz4);
        assert_eq!(files[0].col_metas, &col_metas(&[ID, A, B]));
        assert_eq!(legacy.column_chunk(&A).unwrap().location, "d0.parquet");
        assert!(matches!(legacy.column_metas(), Cow::Borrowed(_)));

        let mut split = legacy_block();
        split.append_column_group(group("d1", &[A]))?;
        let files = split
            .data_files()
            .iter()
            .map(|f| (f.location, f.compression))
            .collect::<Vec<_>>();
        assert_eq!(files, vec![
            ("d0.parquet", Compression::Lz4),
            ("d1.parquet", Compression::Zstd)
        ]);
        let chunk = split.column_chunk(&A).unwrap();
        assert_eq!(
            (chunk.location, chunk.compression),
            ("d1.parquet", Compression::Zstd)
        );
        assert_eq!(chunk.meta, &col_metas(&[A])[&A]);
        let chunk = split.column_chunk(&B).unwrap();
        assert_eq!(
            (chunk.location, chunk.compression),
            ("d0.parquet", Compression::Lz4)
        );
        assert!(split.column_chunk(&42).is_none());
        assert_eq!(split.column_metas().into_owned(), col_metas(&[ID, A, B]));
        Ok(())
    }

    fn col_stats(sizes: &[(ColumnId, u64)]) -> HashMap<ColumnId, ColumnStatistics> {
        sizes
            .iter()
            .map(|(id, size)| {
                let value = Scalar::Number(NumberScalar::Int64(*size as i64));
                (
                    *id,
                    ColumnStatistics::new(value.clone(), value, 0, *size, None),
                )
            })
            .collect()
    }

    #[test]
    fn append_rewritten_replaces_statistics_of_rewritten_columns() -> Result<()> {
        let mut block = legacy_block();
        block.col_stats = col_stats(&[(ID, 10), (A, 20), (B, 30)]);
        block.block_size = 60;

        // `B` gets no new statistics. Its old ones describe old values and go.
        block.append_rewritten_column_group(group("d1", &[A, B]), col_stats(&[(A, 50)]))?;
        assert_eq!(served(&block), vec![
            ("d0.parquet".to_string(), vec![ID]),
            ("d1.parquet".to_string(), vec![A, B]),
        ]);
        assert_eq!(block.col_stats, col_stats(&[(ID, 10), (A, 50)]));
        assert_eq!(block.block_size, 60 - 20 + 50);
        block.check_column_groups()
    }

    #[test]
    fn append_rewritten_rejects_statistics_of_other_columns() {
        let mut block = legacy_block();
        let before = block.clone();
        assert!(
            block
                .append_rewritten_column_group(group("d1", &[A]), col_stats(&[(B, 1)]))
                .is_err()
        );
        assert_eq!(block, before);
    }

    #[test]
    fn append_rejects_empty_group() {
        let mut block = legacy_block();
        assert!(block.append_column_group(group("d1", &[])).is_err());
        assert!(!block.is_split());
    }

    #[test]
    fn append_rejects_legacy_block_without_col_metas() {
        let mut block = legacy_block_with(HashMap::new());
        assert!(block.append_column_group(group("d1", &[A])).is_err());
        assert!(!block.is_split());
        assert_eq!(block.location, ("d0.parquet".to_string(), 2));
    }

    #[test]
    fn check_detects_broken_invariants() -> Result<()> {
        let mut valid = legacy_block();
        valid.append_column_group(group("d1", &[A]))?;
        valid.check_column_groups()?;

        let mut twice = valid.clone();
        twice.column_groups[1] = group("d1", &[A, B]);
        assert!(twice.check_column_groups().is_err());

        let mut stale_location = valid.clone();
        stale_location.location = ("d0.parquet".to_string(), 2);
        assert!(stale_location.check_column_groups().is_err());

        let mut wrong_size = valid.clone();
        wrong_size.file_size += 1;
        assert!(wrong_size.check_column_groups().is_err());

        let mut legacy_fields = valid.clone();
        legacy_fields.col_metas = col_metas(&[ID]);
        assert!(legacy_fields.check_column_groups().is_err());

        let mut legacy_bloom = valid.clone();
        legacy_bloom.bloom_filter_index_location = Some(("x".to_string(), 4));
        assert!(legacy_bloom.check_column_groups().is_err());

        let mut wrong_bloom_size = valid;
        wrong_bloom_size.bloom_filter_index_size = 0;
        assert!(wrong_bloom_size.check_column_groups().is_err());
        Ok(())
    }

    #[test]
    fn message_pack_round_trip() -> Result<()> {
        let mut block = legacy_block();
        block.append_column_group(group("d1", &[A]))?;
        block.append_column_group(group("d2", &[B]))?;

        let bytes = rmp_serde::to_vec_named(&block).unwrap();
        let decoded: BlockMeta = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(decoded, block);
        Ok(())
    }

    #[test]
    fn metadata_without_the_field_reads_as_legacy() {
        let mut json = serde_json::to_value(legacy_block()).unwrap();
        json.as_object_mut().unwrap().remove("column_groups");
        let decoded: BlockMeta = serde_json::from_value(json).unwrap();
        assert_eq!(decoded, legacy_block());
    }

    #[test]
    fn readers_without_the_field_skip_it() -> Result<()> {
        #[derive(Deserialize)]
        struct OlderBlockMeta {
            row_count: u64,
            location: Location,
        }

        let mut block = legacy_block();
        block.append_column_group(group("d1", &[A]))?;
        let bytes = rmp_serde::to_vec_named(&block).unwrap();
        let older: OlderBlockMeta = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(older.row_count, 3);
        assert_eq!(older.location, ("d1.parquet".to_string(), 2));
        Ok(())
    }

    fn dual_write_block() -> Result<BlockMeta> {
        legacy_block().into_dual_write(group("g1", &[A]))
    }

    #[test]
    fn dual_write_reads_the_group_and_keeps_the_whole_block() -> Result<()> {
        let block = dual_write_block()?;
        assert!(block.is_split());
        assert!(block.is_dual_write());
        assert_eq!(served(&block), vec![
            ("d0.parquet".to_string(), vec![ID, B]),
            ("g1.parquet".to_string(), vec![A]),
        ]);
        assert_eq!(
            block.column_groups[0].bloom,
            Some(ColumnGroupBloomMeta {
                location: ("d0_bloom.parquet".to_string(), 4),
                file_size: 7,
            })
        );
        let chunk = block.column_chunk(&A).unwrap();
        assert_eq!(
            (chunk.location, chunk.compression),
            ("g1.parquet", Compression::Zstd)
        );
        assert_eq!(block.column_chunk(&B).unwrap().location, "d0.parquet");

        // The legacy fields still describe the whole block.
        let whole = legacy_block();
        assert_eq!(block.location, whole.location);
        assert_eq!(block.col_metas, whole.col_metas);
        assert_eq!(block.file_size, whole.file_size);
        assert_eq!(
            block.bloom_filter_index_location,
            whole.bloom_filter_index_location
        );
        assert_eq!(block.bloom_filter_index_size, whole.bloom_filter_index_size);
        block.check_column_groups()
    }

    #[test]
    fn readers_without_the_field_read_the_whole_block_of_dual_write() -> Result<()> {
        #[derive(Deserialize)]
        struct OlderBlockMeta {
            location: Location,
            col_metas: HashMap<ColumnId, ColumnMeta>,
            bloom_filter_index_location: Option<Location>,
        }

        let block = dual_write_block()?;
        let bytes = rmp_serde::to_vec_named(&block).unwrap();
        let older: OlderBlockMeta = rmp_serde::from_slice(&bytes).unwrap();
        assert_eq!(older.location, ("d0.parquet".to_string(), 2));
        assert_eq!(older.col_metas, col_metas(&[ID, A, B]));
        assert_eq!(
            older.bloom_filter_index_location,
            Some(("d0_bloom.parquet".to_string(), 4))
        );

        // An older binary that rewrites the segment drops the groups and keeps a legacy block.
        let mut json = serde_json::to_value(&block).unwrap();
        json.as_object_mut().unwrap().remove("column_groups");
        let rewritten: BlockMeta = serde_json::from_value(json).unwrap();
        assert_eq!(rewritten, legacy_block());
        Ok(())
    }

    #[test]
    fn into_dual_write_rejects_bad_inputs() -> Result<()> {
        assert!(legacy_block().into_dual_write(group("g1", &[])).is_err());
        assert!(
            legacy_block()
                .into_dual_write(group("g1", &[A, 42]))
                .is_err()
        );
        assert!(
            legacy_block()
                .into_dual_write(group("g1", &[ID, A, B]))
                .is_err()
        );
        assert!(
            legacy_block_with(HashMap::new())
                .into_dual_write(group("g1", &[A]))
                .is_err()
        );
        assert!(
            dual_write_block()?
                .into_dual_write(group("g2", &[A]))
                .is_err()
        );
        let mut split = legacy_block();
        split.append_column_group(group("d1", &[A]))?;
        assert!(split.into_dual_write(group("g2", &[B])).is_err());
        Ok(())
    }

    #[test]
    fn check_detects_broken_dual_write() -> Result<()> {
        let valid = dual_write_block()?;
        valid.check_column_groups()?;

        let mut location = valid.clone();
        location.location = ("g1.parquet".to_string(), 2);
        assert!(location.check_column_groups().is_err());

        let mut file_size = valid.clone();
        file_size.file_size += 1;
        assert!(file_size.check_column_groups().is_err());

        let mut bloom = valid.clone();
        bloom.bloom_filter_index_location = None;
        assert!(bloom.check_column_groups().is_err());

        let mut bloom_size = valid.clone();
        bloom_size.bloom_filter_index_size += 1;
        assert!(bloom_size.check_column_groups().is_err());

        let mut chunk = valid.clone();
        chunk.col_metas.insert(B, col_metas(&[A])[&A].clone());
        assert!(chunk.check_column_groups().is_err());

        let mut missing = valid.clone();
        missing.col_metas.remove(&A);
        assert!(missing.check_column_groups().is_err());

        let mut extra = valid;
        extra.col_metas.extend(col_metas(&[42]));
        assert!(extra.check_column_groups().is_err());
        Ok(())
    }

    #[test]
    fn append_to_dual_write_drops_the_legacy_fields() -> Result<()> {
        let mut block = dual_write_block()?;
        block.append_column_group(group("d2", &[B]))?;
        assert!(!block.is_dual_write());
        assert_eq!(served(&block), vec![
            ("d0.parquet".to_string(), vec![ID]),
            ("g1.parquet".to_string(), vec![A]),
            ("d2.parquet".to_string(), vec![B]),
        ]);
        assert_eq!(block.location, ("d2.parquet".to_string(), 2));
        assert!(block.col_metas.is_empty());
        assert_eq!(block.bloom_filter_index_location, None);
        assert_eq!(block.file_size, 100 + 10 + 10);
        assert_eq!(block.bloom_filter_index_size, 7);
        block.check_column_groups()
    }

    fn split_block() -> Result<BlockMeta> {
        let mut block = legacy_block();
        block.append_column_group(group("d1", &[A]))?;
        Ok(block)
    }

    fn segment_of(blocks: Vec<BlockMeta>) -> SegmentInfo {
        SegmentInfo::new(
            blocks.into_iter().map(Arc::new).collect(),
            Statistics::default(),
        )
    }

    #[test]
    fn segment_version_follows_its_blocks() -> Result<()> {
        let legacy = segment_of(vec![legacy_block(), dual_write_block()?]);
        assert_eq!(legacy.format_version, SegmentInfo::VERSION);
        assert_eq!(legacy.location("s".to_string()), ("s".to_string(), 4));

        let split = segment_of(vec![legacy_block(), dual_write_block()?, split_block()?]);
        assert_eq!(split.format_version, SegmentInfo::SPLIT_BLOCKS_VERSION);
        assert_eq!(split.location("s".to_string()), ("s".to_string(), 5));
        Ok(())
    }

    #[test]
    fn split_blocks_version_round_trips() -> Result<()> {
        let segment = segment_of(vec![split_block()?]);
        let bytes = segment.to_bytes()?;
        assert_eq!(bytes[..8], 5u64.to_le_bytes());

        let version = SegmentInfoVersion::try_from(5)?;
        assert_eq!(version.version(), 5);
        let read = (version, Arc::new(TableSchema::empty())).read(bytes.as_slice())?;
        assert_eq!(read.format_version, 5);
        let blocks = read.block_metas()?;
        assert_eq!(served(&blocks[0]), served(&segment.blocks[0]));
        Ok(())
    }

    #[test]
    fn readers_reject_unknown_segment_versions() {
        let err = SegmentInfoVersion::try_from(6).err().unwrap();
        assert!(err.message().contains("unknown segment version 6"), "{err}");
    }
}
